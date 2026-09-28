# Q1. Indexed Data Distribution Service

# https://claude.ai/artifact/2Hg2aW1otiw5GQ7wDfPoLb

> **The question (from the PDF):** A separate service calculates indexed data (`index_id, average, percentage, weight, ...`) once per day and stores it in a database. When it finishes, it notifies our system that data for certain indexes is ready. Design a system that (1) receives those notifications, (2) fetches the corresponding data, and (3) sends it to subscribed users according to their preferences: which `index_id`s, which columns, and which format (JSON, CSV, XML).

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min · deep dive 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"Before designing, let me pin down what the system has to do."*

1. **Receive "data ready" notifications** from the index-calculation service. A notification says which `index_id`s are ready for which date.
2. **Fetch the indexed data** for those indexes from the index database (owned by the other service; we only read it).
3. **Manage user preferences**: a user subscribes to a set of `index_id`s, picks the columns they want, and picks a format (JSON / CSV / XML).
4. **Deliver personalised data**: for every user subscribed to at least one of the ready indexes, send only their indexes, only their columns, in their format.

**Assumptions I'd state out loud (and ask the interviewer to confirm):**

- **How users receive data.** The question says "sends", so I'll **push** to a delivery endpoint the user registers (a webhook URL; email or SFTP would plug in the same way). I'll also keep each generated file in object storage so a user can **pull** it again if a push failed.
- **Notifications may be partial.** The calculation service may say "1001 and 1003 are ready" now and "1002 is ready" an hour later. I'll deliver per notification: each user gets the rows from that notification that they care about.
- **Rough scale** (I'll ask, but plan for): ~10K indexes, ~100K subscriptions, each subscribing to 1–500 indexes. Data is produced **once per day**, so traffic is a big **burst** after each notification, not a steady stream.
- Out of scope: computing the index data, billing, authentication details.

## 2. Non-Functional Requirements

| Requirement | Why it matters here |
|---|---|
| **Reliability / no missed deliveries** | This is financial data that users run their day on. A lost notification or a dropped delivery is the worst failure. |
| **Correctness** | A user must get exactly the indexes and columns they asked for, from the correct date. Sending the wrong day's numbers is worse than being late. |
| **Idempotency (effectively-once)** | Retries are inevitable (notifications, workers, webhooks). Duplicates must be harmless and detectable. |
| **Burst scalability** | All work arrives at once after the daily calculation. We need to fan out to 100K users within minutes, then sit mostly idle. |
| **Isolation** | One slow or broken customer endpoint must not delay everyone else. |
| **Latency** | Minutes, not milliseconds. This is a daily batch; "delivered within ~5 minutes of the trigger" is a reasonable target. |

**Key trade-off:** I'm choosing **reliability and correctness over latency**. That lets me use queues, retries and asynchronous processing freely. It's an **at-least-once** system made safe by idempotency, rather than chasing true exactly-once.

## 3. Core Entities and Data Model (≈3–4 min)

Four entities of our own, plus one we read from.

**`index_data`** (owned by the calculation service, we only read it)
```sql
index_data (
  index_id     BIGINT,
  as_of_date   DATE,
  average      NUMERIC,
  percentage   NUMERIC,
  weight       NUMERIC,
  -- ... other columns
  PRIMARY KEY (index_id, as_of_date)
)
```
The composite key means one query, `WHERE as_of_date = ? AND index_id IN (...)`, fetches a whole notification's worth of data.

**`subscriptions`**: one user preference (a set of indexes + columns + format + where to send it).
```sql
subscriptions (
  subscription_id  UUID PRIMARY KEY,
  user_id          UUID NOT NULL REFERENCES users(user_id),
  columns          TEXT[] NOT NULL,        -- e.g. {index_id, average}; validated against an allow-list
  format           VARCHAR(8) NOT NULL,    -- JSON | CSV | XML
  delivery_type    VARCHAR(16) NOT NULL,   -- WEBHOOK (EMAIL/SFTP later)
  endpoint_url     TEXT NOT NULL,
  is_active        BOOLEAN NOT NULL DEFAULT TRUE,
  updated_at       TIMESTAMP NOT NULL
)
INDEX (user_id)
```
Columns are stored as an array: we always read them as a whole and never query by them, so normalising them buys nothing.

**`subscription_indexes`**: which indexes each subscription wants (many-to-many).
```sql
subscription_indexes (
  subscription_id  UUID REFERENCES subscriptions(subscription_id),
  index_id         BIGINT,
  PRIMARY KEY (subscription_id, index_id)
)
INDEX (index_id, subscription_id)   -- the fan-out query: "who subscribes to index 1001?"
```
Unlike columns, index ids **are** normalised, because the hottest query in the system is "given these ready index ids, find every subscription." The reverse index `(index_id, subscription_id)` makes that an index-only lookup.

**`update_batches`**: one row per notification we receive.
```sql
update_batches (
  batch_id     VARCHAR PRIMARY KEY,   -- supplied by the calculation service
  as_of_date   DATE NOT NULL,
  index_ids    BIGINT[] NOT NULL,
  status       VARCHAR(16) NOT NULL,  -- RECEIVED | PLANNED | COMPLETED
  received_at  TIMESTAMP NOT NULL
)
```
The primary key on `batch_id` is the **dedup key**: if the calculation service sends the same notification twice, the second insert conflicts and we ignore it.

**`deliveries`**: one row per (batch, subscription). It tracks delivery status and gives us idempotency and an audit trail.
```sql
deliveries (
  delivery_id      UUID PRIMARY KEY,
  batch_id         VARCHAR NOT NULL REFERENCES update_batches(batch_id),
  subscription_id  UUID NOT NULL REFERENCES subscriptions(subscription_id),
  status           VARCHAR(16) NOT NULL,   -- PENDING | SENT | FAILED
  attempts         INT NOT NULL DEFAULT 0,
  file_url         TEXT,                   -- object-storage location of the rendered payload
  last_error       TEXT,
  delivered_at     TIMESTAMP,
  UNIQUE (batch_id, subscription_id)       -- a subscription gets each batch at most once
)
INDEX (status) WHERE status <> 'SENT'      -- for retry/reconciliation sweeps
```

**Relationships:** `users 1—N subscriptions`, `subscriptions N—M index ids` (via `subscription_indexes`), `update_batches 1—N deliveries`, `subscriptions 1—N deliveries`.

## 4. API Design (≈3 min)

**1) Trigger endpoint (internal, called by the calculation service)**

`POST /internal/v1/index-updates`: this is how FR1 enters the system.
```json
// Request
{ "batch_id": "calc-2026-09-28-run-1", "as_of_date": "2026-09-28", "index_ids": [1001, 1002, 1003] }
// Response 202 Accepted
{ "batch_id": "calc-2026-09-28-run-1", "status": "RECEIVED" }
```
- `202`: accepted, processed asynchronously. `200`: duplicate `batch_id`, already received (safe for the caller to retry). `400`: bad payload. `401/403`: caller isn't the calculation service.
- It returns `202` rather than doing the work inline because fanning out to 100K users can't happen inside an HTTP request.

**2) Subscription management (user-facing)**

`POST /v1/subscriptions`: create a preference (FR3).
```json
// Request
{ "index_ids": [1001, 1003], "columns": ["index_id", "average"], "format": "JSON",
  "delivery": { "type": "WEBHOOK", "url": "https://userA.example.com/hooks/index" } }
// Response 201 Created
{ "subscription_id": "7c1e...", "index_ids": [1001, 1003], "columns": ["index_id", "average"], "format": "JSON" }
```
- `201` created, `400` unknown column or format, `404` unknown index_id.
- `GET / PATCH / DELETE /v1/subscriptions/{subscription_id}` are the usual CRUD. PATCH lets a user change columns or format without re-subscribing.

**3) Delivery history / pull fallback**

`GET /v1/subscriptions/{subscription_id}/deliveries?as_of_date=2026-09-28`
```json
{ "deliveries": [ { "batch_id": "calc-2026-09-28-run-1", "status": "SENT",
    "download_url": "https://files.example.com/...signed...", "delivered_at": "2026-09-28T18:02:11Z" } ] }
```
This is needed because push can fail. A user whose endpoint was down can still get the data, and support can answer "did I get today's file?"

**4) Outbound delivery (we call the user)**

`POST {user endpoint_url}` with headers `Content-Type: application/json | text/csv | application/xml` and `Idempotency-Key: {batch_id}:{subscription_id}`.
```
User A (JSON):  [{"index_id":1001,"average":102.4},{"index_id":1003,"average":98.1}]
User B (CSV):   index_id,percentage,weight
                1002,1.25,0.30
```
The idempotency key lets the receiver drop duplicates if we retry after a timeout.

No WebSockets/SSE: the data changes once a day, so a persistent connection per user would be wasted cost. Push-on-ready via webhook fits the problem.

## 5. High-Level Design (≈13 min)

```mermaid
flowchart LR
    CALC[Index Calculation Service] -->|POST /index-updates| RECV[Trigger Receiver API]
    CALC -->|writes| IDXDB[(Index Data DB<br/>read replica)]

    RECV -->|insert batch, dedupe on batch_id| META[(Postgres<br/>subscriptions, update_batches, deliveries)]
    RECV -->|publish batch event| Q1[[Batch Queue]]

    Q1 --> PLAN[Fan-out Planner]
    PLAN -->|one query for all ready indexes| IDXDB
    PLAN -->|store day's snapshot| CACHE[(Snapshot Cache<br/>Redis / object store)]
    PLAN -->|find subscribers by index_id,<br/>create PENDING deliveries| META
    PLAN -->|one job per subscription| Q2[[Delivery Queue]]

    Q2 --> DW[Delivery Workers<br/>filter · project · format]
    DW -->|read rows| CACHE
    DW -->|save rendered file| S3[(Object Storage)]
    DW -->|webhook POST| USERS[User Endpoints]
    DW -->|update status| META
    DW -->|after N failures| DLQ[[Dead-letter Queue]]

    CLIENT[Users / UI] -->|CRUD subscriptions,<br/>delivery history| SUBAPI[Subscription API]
    SUBAPI --> META
    SUBAPI -->|signed download URL| S3
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Trigger Receiver** | Authenticates the calculation service, dedupes, persists, enqueues. Stateless, runs behind a load balancer. | Writes `update_batches` |
| **Batch Queue** (Kafka or SQS) | Makes the notification durable once we ack it; decouples receipt from processing. | — |
| **Fan-out Planner** | Turns one notification into N delivery jobs. Reads each index **once**. | Reads `index_data`, `subscription_indexes`, `subscriptions`; writes `deliveries`, snapshot |
| **Snapshot Cache** | Holds the day's rows for the ready indexes so delivery workers never hit the index DB. | Written by Planner, read by workers |
| **Delivery Queue** | One message per subscription; lets us scale workers horizontally and retry per user. | — |
| **Delivery Workers** | For one subscription: filter rows, project columns, serialise, upload, push, record result. | Reads snapshot; writes `deliveries`, object storage |
| **Subscription API** | User CRUD for preferences, delivery history, download links. | `subscriptions`, `subscription_indexes`, `deliveries` |
| **Postgres (metadata)** | Relational data with foreign keys and unique constraints. Small (100K subscriptions), so a single primary with replicas is plenty. | — |
| **Object storage** | Durable copies of every rendered file, for re-delivery, pull and audit. | — |

### Workflow A: Notification arrives

1. The calculation service calls `POST /internal/v1/index-updates` with `batch_id`, `as_of_date`, `index_ids`.
2. The Receiver runs `INSERT INTO update_batches ... ON CONFLICT (batch_id) DO NOTHING`.
   - If the row already existed, it's a duplicate. Return `200`, done.
3. It publishes `{batch_id}` to the Batch Queue and returns `202`.
   - To avoid "saved in DB but never enqueued" if we crash between steps 2 and 3, the enqueue can be done via a **transactional outbox**: the batch row itself is the outbox, and a sweeper re-publishes any batch stuck in `RECEIVED` for more than a minute.

### Workflow B: Fan-out planning

1. The Planner consumes `{batch_id}` and loads `as_of_date` and `index_ids` from `update_batches`.
2. **Fetch the data once**: `SELECT * FROM index_data WHERE as_of_date = :d AND index_id = ANY(:ids)`. 10K indexes × ~1 KB is about 10 MB, which is trivial. It writes the result to the snapshot cache, keyed by `batch_id`.
3. **Find affected subscriptions**:
   ```sql
   SELECT DISTINCT si.subscription_id
   FROM subscription_indexes si
   JOIN subscriptions s ON s.subscription_id = si.subscription_id
   WHERE si.index_id = ANY(:ready_ids) AND s.is_active;
   ```
4. For each subscription, it inserts `deliveries(batch_id, subscription_id, status='PENDING')` (`ON CONFLICT DO NOTHING`, so re-running the planner is safe). Then it enqueues a job `{batch_id, subscription_id}` in chunks of, say, 1,000.
5. It marks the batch `PLANNED`.

### Workflow C: Delivering to one user

1. A Delivery Worker takes `{batch_id, subscription_id}`. If `deliveries.status = 'SENT'`, it skips (duplicate message).
2. It loads the subscription (`columns`, `format`, `endpoint_url`) and its `index_ids`.
3. **Filter:** rows in the snapshot where `index_id ∈ (subscription's indexes ∩ batch's indexes)`.
   **Project:** keep only `columns`.
   **Format:** pass the result to a formatter (`JsonFormatter`, `CsvFormatter`, `XmlFormatter`) behind a common interface.
4. It uploads the result to object storage at `/{as_of_date}/{batch_id}/{subscription_id}.{ext}` and writes `file_url`.
5. It POSTs to the user's endpoint with `Idempotency-Key`, using a timeout of a few seconds.
   - **2xx:** set `status='SENT', delivered_at=now()`, ack the message.
   - **Failure:** increment `attempts`, record `last_error`, and requeue with exponential backoff. After N attempts, set `status='FAILED'`, move the message to the DLQ and alert. The file is still available via the pull API.

### Workflow D: User manages preferences

The Subscription API validates columns against an allow-list (with `index_id` always included), validates `index_id`s exist, and writes `subscriptions` + `subscription_indexes` in one transaction. Changes take effect from the next batch.

### Flow diagrams

**End-to-end sequence (one notification → User A):**

```mermaid
sequenceDiagram
    autonumber
    participant C as Calc Service
    participant R as Trigger Receiver
    participant DB as Postgres
    participant Q1 as Batch Queue
    participant P as Planner
    participant IDX as Index DB
    participant SN as Snapshot
    participant Q2 as Delivery Queue
    participant W as Delivery Worker
    participant S3 as Object Storage
    participant U as User A endpoint

    C->>R: POST /index-updates {batch_id, date, [1001,1002,1003]}
    R->>DB: INSERT update_batches (dedupe on batch_id)
    R->>Q1: publish batch_id
    R-->>C: 202 Accepted
    Q1->>P: batch_id
    P->>IDX: SELECT * WHERE date=d AND index_id IN (1001,1002,1003)
    IDX-->>P: 3 rows
    P->>SN: store rows under batch_id
    P->>DB: find subscriptions for 1001/1002/1003
    DB-->>P: sub_A, sub_B
    P->>DB: INSERT deliveries (PENDING) x2
    P->>Q2: job(batch, sub_A), job(batch, sub_B)
    Q2->>W: job(batch, sub_A)
    W->>SN: read rows
    Note over W: keep 1001, 1003, keep index_id + average, format JSON
    W->>S3: save file
    W->>U: POST JSON + Idempotency-Key
    U-->>W: 200 OK
    W->>DB: status = SENT
```

**Fan-out planning (Workflow B):**

```mermaid
flowchart TD
    A["Consume batch_id"] --> B["Load as_of_date, index_ids"]
    B --> C["One query to Index DB for all ready indexes"]
    C --> D{"Row for every index_id?"}
    D -- "no (replica lag)" --> D1["Retry with backoff / read primary"] --> C
    D -- yes --> E["Store rows in Snapshot Cache"]
    E --> F["Find subscribers via subscription_indexes(index_id)"]
    F --> G["INSERT deliveries PENDING, ON CONFLICT DO NOTHING"]
    G --> H["Enqueue one job per subscription"]
    H --> I["Batch status = PLANNED"]
```

**Delivery with retries (Workflow C):**

```mermaid
flowchart TD
    A["Take job {batch_id, subscription_id}"] --> B{"Already SENT?"}
    B -- yes --> B1["Ack and skip"]
    B -- no --> C["Load subscription: indexes, columns, format"]
    C --> D["Filter rows → project columns → format"]
    D --> E["Save file to object storage"]
    E --> F["POST with Idempotency-Key"]
    F --> G{"2xx?"}
    G -- yes --> H["SENT, ack"]
    G -- no --> I{"attempts < max?"}
    I -- yes --> J["Requeue with backoff"] --> A
    I -- no --> K["FAILED → DLQ + alert, file still downloadable"]
```

**Delivery row lifecycle:**

```mermaid
stateDiagram-v2
    [*] --> PENDING: planner creates row
    PENDING --> SENT: endpoint returned 2xx
    PENDING --> PENDING: failure, retry with backoff
    PENDING --> FAILED: retries used up
    FAILED --> PENDING: admin redelivers
    SENT --> [*]
```

**Example walk-through:** A notification for `[1001, 1002, 1003]` arrives. The Planner reads the three rows once. User A (subscribed to 1001 and 1003) gets one JSON payload with `index_id, average` for both. User B (subscribed to 1002) gets one CSV with `index_id, percentage, weight`.

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

I'd pick three topics to go deep on, because they're where this system actually breaks: **fan-out efficiency**, **delivery guarantees**, and **trigger reliability / data correctness**.

### 6.1 Fan-out efficiency: don't hammer the index DB

**Problem.** The naive design loops over users and queries the index DB for each user's indexes. With 100K subscriptions × up to 500 indexes, that's millions of reads against a database **we don't own**, all at the same moment, for data that is identical for everyone.

**Solution.** Separate *reading* from *personalising*:
- The Planner reads each ready index **exactly once** per batch into a snapshot.
- Workers only do CPU work (filter → project → serialise) against that snapshot.
- Optional: **render deduplication.** Many users share the same (index set, columns, format), for example "all FTSE indexes, all columns, CSV". Hash that triple into a `render_key`, render each unique combination once, and have all matching subscriptions point to the same stored file. At 100K users there may only be a few thousand distinct renders.

**Why it fits.** The data is small (~10 MB/day) and read-heavy with a huge fan-out ratio, the classic case for "compute once, distribute many."

**Trade-offs.** The snapshot is another moving part (it needs a TTL and must be keyed by batch so days never mix). Render dedup adds complexity, so I'd only add it if profiling shows serialisation cost matters.

**Alternative.** If the per-day data were huge (GBs, like tick data), I wouldn't snapshot it in Redis. I'd have the calculation service write a columnar file (Parquet) to object storage, and workers would read only the partitions they need.

### 6.2 Delivery guarantees, idempotency and slow customers

**Problem.** Queues deliver **at least once**; workers crash mid-send; user endpoints time out after actually receiving the data. Meanwhile one customer's endpoint being slow could tie up workers and delay everyone.

**Solution.**
- **Effectively-once** through layered idempotency:
  - `UNIQUE(batch_id, subscription_id)` in `deliveries` stops duplicate *jobs*.
  - The worker checks `status = 'SENT'` before sending, which stops duplicate *messages*.
  - The `Idempotency-Key` header lets the *receiver* drop duplicate *HTTP calls*. This last layer matters because if we time out after the user got the data, we genuinely can't know whether it arrived.
- **Retries** with exponential backoff and jitter, then a **DLQ** plus alert after N attempts.
- **Isolation:** short timeouts; a **per-endpoint concurrency cap** (for example, at most 5 in-flight requests per host); and a **circuit breaker**. If a host keeps failing, park its jobs in a delayed-retry queue so they don't occupy workers.

**Why it fits.** Losing a delivery is unacceptable; a duplicate delivery with an idempotency key is harmless. At-least-once plus idempotency is the standard, cheap way to get that.

**Trade-offs.** True exactly-once across an HTTP boundary is impossible without the receiver's cooperation, so we depend on customers honouring the key. The pull API and delivery history are our safety net.

**Alternative.** If customers can't handle webhooks, deliver to a customer-owned S3 bucket or SFTP drop. Writing the same object key twice is naturally idempotent.

### 6.3 Trigger reliability and data correctness

**Problem.** What if the notification is **duplicated**, **lost**, or arrives **before the data is visible** (for example, we read from a replica that's a few seconds behind)?

**Solution.**
- **Duplicated:** dedupe on `batch_id` (primary key).
- **Lost:** we can't be told about something we never received, so run a small **reconciliation job**. For example, every 15 minutes after the expected calculation window, compare `SELECT DISTINCT index_id FROM index_data WHERE as_of_date = today` against the indexes covered by today's `update_batches`, and alert on (or auto-create) a batch for any gap. Durability *after* receipt is handled by persisting before acking, plus the outbox sweeper.
- **Data not visible yet:** the Planner verifies it received a row for **every** `index_id` in the notification with the right `as_of_date`. If any are missing (replica lag), it retries with backoff, or reads from the primary for that one query. It **never delivers a partial or stale batch silently**. Keying reads by `as_of_date` also guarantees we can't accidentally send yesterday's numbers.

**Trade-offs.** Reconciliation couples us slightly to the other service's schema. Retrying on missing rows adds latency. I'm accepting both in exchange for correctness.

### 6.4 Scaling the burst (short)

Everything between the two queues is stateless, so we **autoscale Delivery Workers on queue depth**. The metadata DB sees one fan-out query per batch plus 100K small status updates, which fits comfortably on a single Postgres primary (batch the status writes if needed). Partitioning the Delivery Queue by `subscription_id` spreads load evenly. The real limit is usually **customers' endpoints**, not our servers, which is why isolation (6.2) matters more than raw throughput.

## 7. Interviewer Follow-ups

**1. "Traffic grows 100×: 10M subscriptions. What breaks first?"**
- *Testing:* identifying the real bottleneck.
- *Answer:* Index reads don't grow at all, because we read once per batch. What grows is fan-out: the `subscription_indexes` lookup, `deliveries` writes and outbound HTTP. I'd (a) turn on render dedup so work scales with distinct preferences rather than users, (b) partition `deliveries` by `as_of_date` and archive old partitions, (c) have the planner stream subscription IDs in pages instead of loading them all, and (d) scale workers horizontally. Outbound connections become the cost driver, so batching many small users behind one endpoint helps.
- *Trade-off:* Sharding Postgres by `user_id` is possible but I'd delay it. Partitioning plus read replicas gets very far first.

**2. "A delivery worker crashes after POSTing to the user but before marking SENT. What happens?"**
- *Testing:* at-least-once semantics and idempotency.
- *Answer:* The message isn't acked, so it's redelivered. Another worker sees `PENDING` and sends again with the **same** `Idempotency-Key`, so the user can dedupe. The file in object storage is overwritten with identical content. No loss; at worst a harmless duplicate.
- *Alternative:* Marking SENT *before* sending would give at-most-once, which risks silent loss. That's wrong for financial data.

**3. "A big customer's endpoint is down for 6 hours. How does that affect others?"**
- *Testing:* isolation and backpressure.
- *Answer:* The per-host concurrency cap and circuit breaker stop it from consuming worker capacity. Its jobs move to a delayed retry queue with increasing backoff, and after the retry budget they go to the DLQ with an alert. The data stays downloadable via the pull API, and a "redeliver" admin action can replay from `deliveries` once they're back.

**4. "The notification arrives but the replica hasn't caught up. How do you avoid sending incomplete data?"**
- *Testing:* read-after-write consistency across services.
- *Answer:* The planner checks the row count for `(index_ids, as_of_date)` against the notification and retries with backoff (or reads from the primary) until everything is there. An even better contract is for the calculation service to include a **version or checksum per index** in the notification, so we can verify we're reading exactly what they published.

**5. "The calculation service publishes a correction for index 1001 later the same day. What do you do?"**
- *Testing:* handling requirement changes and data versioning.
- *Answer:* It arrives as a new notification with a new `batch_id`, so the same pipeline re-delivers 1001 to its subscribers. I'd add a `revision` (or `is_correction`) field to the payload so users know it replaces the earlier value. `deliveries` records both, so the audit trail stays intact.

**6. "Users now want ONE file per day containing all their indexes, not one per notification. How does the design change?"**
- *Testing:* adapting to changed requirements.
- *Answer:* Add a per-user **aggregation step**. The planner still records which indexes are ready, but a subscription becomes deliverable only when all of its indexes for `as_of_date` are ready, or at a cutoff time (for example 20:00) with whatever is available, flagged as partial. That's a "readiness" check (count of ready ∩ subscribed = subscribed) plus a scheduled sweep for the cutoff.
- *Trade-off:* It adds latency (users wait for the slowest index) in exchange for simplicity on their side.

**7. "Why not have the calculation service publish directly to Kafka and skip your HTTP receiver?"**
- *Testing:* justifying components.
- *Answer:* That's a fine alternative if both teams share Kafka, and it removes a hop. I kept an HTTP endpoint because the question says the other service "sends a notification," and an API gives us authentication, validation and a stable contract. Either way, the key properties (persist before ack, dedupe on `batch_id`) are the same.

**8. "How would you add a new format like Parquet, or a new delivery channel like email?"**
- *Testing:* extensibility.
- *Answer:* Formats sit behind a `Formatter` interface (strategy pattern), and channels behind a `DeliveryChannel` interface. Adding one is a new class plus a new enum value in validation. No pipeline changes.

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** Trigger Receiver → Batch Queue → Fan-out Planner → Delivery Queue → stateless Delivery Workers → user webhooks. There's a Subscription API for preferences, delivery history and pull downloads.
- **Storage:** The index DB is read-only for us, read **once per batch** into a snapshot. Postgres holds `subscriptions`, `subscription_indexes` (with an `index_id` index for fan-out), `update_batches` (deduped by `batch_id`) and `deliveries` (`UNIQUE(batch_id, subscription_id)`). Object storage keeps every rendered file.
- **Critical flow:** notification → persist + dedupe → read ready indexes once → find subscribers by `index_id` → one job per subscription → filter/project/format → store → push with an idempotency key → record status.
- **Key trade-offs:**
  1. Asynchronous at-least-once delivery with idempotency, rather than synchronous "exactly once": reliability over latency.
  2. Read once, personalise many (snapshot) versus per-user queries: protects a DB we don't own.
  3. Delivering per notification versus waiting for a full day's set: simpler and faster, with aggregation as an extension.
- **Biggest bottleneck:** the fan-out burst and slow customer endpoints. Handled by queue-driven horizontal workers, per-endpoint isolation (caps, circuit breakers, DLQ), and optionally render dedup so work scales with distinct preferences rather than user count.

---

## Learning Notes (concepts worth being able to explain)

- **Fan-out:** one event (a notification) becomes many jobs (a delivery per subscriber). The central idea in this design is to do the shared work (reading data) *before* fan-out and only the personal work (filter, format, send) *after* it.
- **At-least-once + idempotency = effectively once:** queues and retries can duplicate but never lose. You make duplicates harmless with unique keys (`batch_id`, `(batch_id, subscription_id)`) and an `Idempotency-Key` for the receiver. Interviewers love asking "what if it crashes right *here*?"; walk through Workflow C step 5.
- **Transactional outbox:** the fix for "wrote to the DB but crashed before publishing to the queue." Treat the DB row as the source of truth and have a sweeper publish anything not yet published.
- **Projection:** database vocabulary for "choosing columns." Here it happens in the worker, in memory, not in SQL, because many users with different columns share one snapshot.
- **Why no WebSockets:** real-time channels are for data that changes continuously. Data that changes once a day is a push-on-event (webhook) problem.
- **How to present it:** start with Workflows A–C on the diagram (simple and correct), then *volunteer* 6.1 and 6.2 as "the two things I'd worry about at scale." That shows judgement about which problems matter.
