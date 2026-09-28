# Q18. Custom Indexes (with pub/sub)

> **The question (from the PDF):** "Design a system to manage custom indexes for our users. A custom index is an arithmetic expression which calculates a value based on the current prices of one or more securities (financial instruments). For example, 'IBM equity + BP equity' is a custom index composed of the sum of the prices of IBM and BP stocks."

**Duplicates of this question in the PDF (both skipped, both covered here):**
- **Q19** is the same feature described as "a Bloomberg terminal feature": a user creates `myIndex = MSFT * AAPL / GOOG + AMZN`, gets its value, and can **subscribe to be notified whenever the value changes**. It adds: any arithmetic operation, any number of companies. Covered by the expression parser (section 5, Workflow A) and the pub/sub extension (Part 2).
- **Q20** is Q18 word for word, plus the explicit list: create/modify/delete, return the current value, name the components, APIs and stored data, and then the **"additional requirement": extend it into a pub/sub system** so users subscribe to their indexes and get notified when the value changes. That is exactly how this answer is laid out: Part 1 is the base system, Part 2 is the extension.

**Related but not duplicates:** Q14 (stock alerts) evaluates a threshold on **one** security; here the value is an expression over **many** securities, and the pub/sub side streams values rather than firing one-off alerts. The comparison table is at the end of section 6.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min (base system first, then pub/sub) · deep dive (compute on read vs. push, sharding evaluation, hot securities, edits and delivery) 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"I'll build this in two steps, the way the question does: first a service that stores index definitions and returns their current value, then the pub/sub extension on top."*

**Part 1: base system**
1. **Create, modify and delete** a custom index: a name plus an arithmetic expression over securities, e.g. `(IBM US Equity + BP/ LN Equity) / 2`.
   Supported: `+ - * /`, parentheses, numeric constants, any number of securities (with a practical cap I'll confirm, e.g. 500).
2. **Validate on save:** reject syntax errors and unknown securities with a clear message.
3. **Get the current value** of one of my indexes, computed from the latest prices.
4. **List** my indexes.

**Part 2: pub/sub extension (Q19, Q20)**
5. **Subscribe / unsubscribe** to an index and **receive the new value whenever it changes**: streamed live to an open terminal, and optionally as a push/email alert when it moves by more than a threshold.

**Assumptions I'd state and confirm:**
- Prices come from an **existing market data feed** (the Q2 system): a stream of last-trade prices per security, plus a latest-price cache. I don't build the feed.
- "Current price" = last traded price (could be mid). The index uses **raw prices in each security's own quote currency**; if the user wants `IBM + BP` in dollars they include an FX rate as an operand (`BP/ LN Equity * GBPUSD Curncy / 100`, BP trades in pence). That's the Bloomberg convention and keeps the engine free of hidden conversions.
- Indexes are **private to their owner** (sharing is a follow-up).
- No history of index values in the base scope (follow-up 5).

*Out of scope:* functions like `avg()`/`max()`, cross-referencing other custom indexes (follow-up 3), backtesting.

## 2. Non-Functional Requirements

| Requirement | Target | Why it matters here |
|---|---|---|
| **Correctness** | Deterministic evaluation, exact decimal math, defined behavior for divide-by-zero and missing prices | A trader will act on this number. Wrong silently is the worst outcome. |
| **Low read latency** | `GET value` p99 < 50 ms | It's shown on a screen and in launchpad panels. |
| **Freshness of pushed values** | Update reaches an open terminal < 1 s after the price tick | "Notified whenever the value changes" is only useful in near real time. |
| **Bounded update rate** | ≤ 4 updates/s per index to a client (conflation) | A basket of 50 liquid stocks changes hundreds of times a second; nobody can read that, and it would melt the delivery path. |
| **Availability** | Definitions: strong consistency, 99.9%. Values: available over perfectly consistent | A value a few hundred ms old is fine; a lost or corrupted definition is not. |
| **Scalability** | Grows with number of indexes and price tick rate | The hard part is fan-in: one AAPL tick touches every index that contains AAPL. |

**Scale assumptions (to size things, confirm with the interviewer):**
- 300K terminal users × ~10 indexes = **3M indexes**, avg 5 securities (a few with hundreds) → **~15M index→security edges**.
- ~50K actively traded securities; conflated price stream **~50K updates/s** at peak.
- ~20% of indexes subscribed → **~600K subscribed indexes**; ~100K users online.
- Value reads ~5K/s; definition writes ~10/s (tiny).

**Key trade-off:** the definitions are a small, boring CRUD problem. All the difficulty is in Part 2: re-evaluating the right expressions when prices move, without doing it millions of times a second. I'll keep Part 1 simple and spend the deep dive on Part 2.

---

## 3. Core Entities and Data Model (≈4 min)

*"Three tables of my own, plus the security reference data and the latest-price cache that already exist."*

```sql
-- Existing reference data (owned by the market data team). Referenced by id, never by ticker text.
securities (
  security_id   BIGINT PRIMARY KEY,           -- stable id (FIGI-like); tickers can change
  ticker        VARCHAR(40) UNIQUE NOT NULL,  -- 'IBM US Equity', 'BP/ LN Equity'
  currency      CHAR(3),
  price_unit    VARCHAR(8),                   -- 'UNIT' or 'PENCE' (shown to users when mixing)
  status        VARCHAR(10)                   -- ACTIVE | HALTED | DELISTED
)

-- A user's index definition. Source of truth.
custom_indexes (
  index_id          BIGINT PRIMARY KEY,
  user_id           BIGINT NOT NULL,
  name              VARCHAR(64) NOT NULL,
  expression        TEXT NOT NULL,               -- what the user typed, for display/editing
  ast               JSONB NOT NULL,              -- parsed tree with security_ids resolved
  version           INT NOT NULL DEFAULT 1,      -- bumped on every modify; optimistic locking
  status            VARCHAR(10) NOT NULL,        -- ACTIVE | INVALID (component delisted)
  precision         SMALLINT NOT NULL DEFAULT 4, -- decimals used for display and change detection
  subscriber_count  INT NOT NULL DEFAULT 0,      -- > 0 means the evaluation engine must track it
  created_at        TIMESTAMPTZ NOT NULL,
  updated_at        TIMESTAMPTZ NOT NULL,
  UNIQUE (user_id, name)                         -- also serves "list my indexes"
)

-- Which securities each index uses. Lets us answer "which indexes use BP?" (delisting, ticker change).
index_components (
  index_id     BIGINT REFERENCES custom_indexes ON DELETE CASCADE,
  security_id  BIGINT REFERENCES securities,
  PRIMARY KEY (index_id, security_id)
)
CREATE INDEX ix_components_security ON index_components (security_id);  -- the reverse index

-- Part 2: durable subscriptions.
subscriptions (
  subscription_id  BIGINT PRIMARY KEY,
  index_id         BIGINT NOT NULL REFERENCES custom_indexes ON DELETE CASCADE,
  user_id          BIGINT NOT NULL,
  mode             VARCHAR(8) NOT NULL,     -- STREAM (live to open terminal) | ALERT (push/email)
  min_change_pct   NUMERIC(6,3),            -- ALERT only: notify when value moves >= this since last alert
  channel          VARCHAR(8),              -- ALERT only: PUSH | EMAIL
  last_alert_value NUMERIC(38,10),          -- ALERT only: baseline for the next threshold check
  created_at       TIMESTAMPTZ NOT NULL,
  UNIQUE (index_id, user_id, mode)          -- subscribing twice is a no-op
)

-- Transactional outbox: every definition or subscription change produces one event, in the same txn.
index_outbox (
  id         BIGSERIAL PRIMARY KEY,
  index_id   BIGINT NOT NULL,
  payload    JSONB NOT NULL,               -- full definition snapshot: ast, version, precision, subscriber_count, status
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
)
```

**Derived / cached data (rebuildable):**
- **Latest prices** (existing, from the feed): Redis `px:{security_id}` → `{price, ts}`.
- **Kafka `index-defs`** (log-compacted, key = `index_id`): the latest definition of every index. The evaluation engine rebuilds its state from it.
- **Evaluation workers' memory:** all prices + their shard of subscribed indexes + a reverse map `security_id → [index_ids]`.

**Relationships:** a user has many indexes; an index has many components (many-to-many with securities) and many subscriptions. Everything hangs off `index_id`.

**Why Postgres:** 3M definitions and ~1M subscriptions is a few GB. One primary with a sync standby and read replicas is plenty; the load is on the evaluation path, not the database. No sharding needed at this scale.

**Why store the AST and not only the text:** parse once, on save. The AST has security ids resolved, so a ticker rename doesn't break stored indexes, and no reader ever re-parses user input.

---

## 4. API Design (≈3 min)

All endpoints are scoped to the authenticated user; accessing someone else's index returns 404.

### Create an index
`POST /v1/indexes`
```json
{ "name": "myIndex", "expression": "MSFT US Equity * AAPL US Equity / GOOGL US Equity + AMZN US Equity" }
```
`201 Created`
```json
{
  "index_id": 91822,
  "name": "myIndex",
  "expression": "MSFT US Equity * AAPL US Equity / GOOGL US Equity + AMZN US Equity",
  "normalized": "((MSFT * AAPL) / GOOGL) + AMZN",
  "components": [
    {"ticker": "MSFT US Equity", "security_id": 2001},
    {"ticker": "AAPL US Equity", "security_id": 2002},
    {"ticker": "GOOGL US Equity", "security_id": 2003},
    {"ticker": "AMZN US Equity", "security_id": 2004}
  ],
  "version": 1,
  "value": {"value": "1043.2275", "status": "OK", "as_of": "2026-09-28T14:30:01.250Z"}
}
```
Returning `normalized` shows the user how precedence was applied (`*` and `/` before `+`), which catches "that's not what I meant" immediately.
Errors: `400 PARSE_ERROR` (with character position), `422 UNKNOWN_SECURITY` (with the ticker), `422 LIMIT_EXCEEDED` (too many securities / too long), `409 NAME_TAKEN`.

### List / get definition
`GET /v1/indexes?cursor=...` → my indexes (name, expression, version). `GET /v1/indexes/{id}` → one definition. `200`, `404`.

### Modify
`PUT /v1/indexes/{id}` with header `If-Match: "1"`
```json
{ "expression": "(MSFT US Equity + AAPL US Equity) / 2" }
```
`200` with `version: 2`. `412 Precondition Failed` if someone (another window) changed it first; `400/422` as for create.

### Delete
`DELETE /v1/indexes/{id}` → `204`. Subscriptions are removed with it and live subscribers receive `index_deleted`.

### Get the current value
`GET /v1/indexes/{id}/value`
```json
{
  "index_id": 91822, "version": 2,
  "value": "412.8350", "status": "OK",
  "as_of": "2026-09-28T14:30:01.250Z",
  "components": [
    {"ticker": "MSFT US Equity", "price": "428.1200", "as_of": "2026-09-28T14:30:01.250Z"},
    {"ticker": "AAPL US Equity", "price": "397.5500", "as_of": "2026-09-28T14:30:00.980Z"}
  ]
}
```
`status` is `OK`, `STALE` (a component hasn't updated in a while during market hours), `UNDEFINED` (division by zero) or `INVALID` (a component was delisted). The API always returns 200 with a status rather than an error for these, because they are facts about the value, not failures of the request.

### Part 2: subscribe
`POST /v1/indexes/{id}/subscriptions`
```json
{ "mode": "STREAM" }
```
or
```json
{ "mode": "ALERT", "min_change_pct": 1.0, "channel": "PUSH" }
```
`201` with `subscription_id` (`200` if it already existed: idempotent). `DELETE /v1/subscriptions/{id}` → `204`.

### Part 2: live stream
`wss://api.example.com/v1/stream` (authenticated WebSocket)

On connect the gateway attaches all of the user's `STREAM` subscriptions and sends a snapshot per index, then deltas:
```json
{"type": "value", "index_id": 91822, "version": 2, "value": "412.8375", "status": "OK", "as_of": "2026-09-28T14:30:01.500Z"}
{"type": "index_changed", "index_id": 91822, "version": 3}
{"type": "index_deleted", "index_id": 91822}
```
Client → server: `{"op": "subscribe", "index_ids": [91822]}` / `{"op": "unsubscribe", ...}` for indexes the user opens and closes in the UI (backed by the same subscription rows).

**Why WebSocket and not SSE:** the client adds and removes indexes on the same connection as the user opens panels; SSE would need a separate REST call for each change. SSE would also be fine; nothing here depends on it.

**Why each message carries the full value, not a delta:** any message makes all earlier ones irrelevant. That's what lets delivery be best-effort (section 6.5).

---

## 5. High-Level Design (≈13 min)

### Part 1: the base system

*"Without pub/sub this is a CRUD service plus a calculator. The trick is to not precompute anything: parse on save, evaluate on read."*

```mermaid
flowchart LR
    C["Terminal / web client"] -- "REST" --> LB["Load balancer"]
    LB --> IS["Index Service<br/>(stateless)<br/>parse, validate, CRUD,<br/>evaluate on read"]
    IS --> PG[("Postgres<br/>custom_indexes<br/>index_components")]
    IS --> RD[("Redis<br/>px:{security_id}<br/>latest prices")]
    IS --> REF["Security reference data<br/>(existing)"]
    MD["Market data feed<br/>(existing, Q2)"] --> RD
```

**Workflow A: Create an index**
1. Client sends `POST /v1/indexes` with `name` and `expression`.
2. **Tokenize and parse** with a recursive-descent parser (grammar: `expr := term (('+'|'-') term)*`, `term := factor (('*'|'/') factor)*`, `factor := number | security | '(' expr ')' | '-' factor`). This gives the usual precedence without ever calling `eval()` on user input.
3. **Resolve securities:** each security token (`MSFT US Equity`) is looked up in reference data → `security_id`. Unknown → `422` with the ticker. Enforce limits: ≤ 500 distinct securities, ≤ 4 KB text, depth ≤ 50.
4. In one transaction:
   ```sql
   INSERT INTO custom_indexes (index_id, user_id, name, expression, ast, version, status, precision, created_at, updated_at)
   VALUES (:id, :user, 'myIndex', :text, :ast_json, 1, 'ACTIVE', 4, now(), now());
   INSERT INTO index_components (index_id, security_id) VALUES (:id, 2001), (:id, 2002), (:id, 2003), (:id, 2004);
   INSERT INTO index_outbox (index_id, payload) VALUES (:id, :definition_snapshot);   -- used by Part 2
   ```
   `UNIQUE (user_id, name)` turns a duplicate name into `409`.
5. Evaluate once (Workflow C) and return the definition with its first value.

**Workflow B: Modify or delete**
1. `PUT` with `If-Match: "1"`. Parse and validate the new expression exactly as in A.
2. ```sql
   UPDATE custom_indexes
      SET expression = :text, ast = :ast, version = version + 1, updated_at = now()
    WHERE index_id = :id AND user_id = :user AND version = 1      -- optimistic lock
   RETURNING version;
   ```
   No row → `412` (or `404` if it doesn't exist). Replace its `index_components` rows and write an outbox row, same transaction.
3. `DELETE` removes the row (components and subscriptions cascade) and writes an outbox **tombstone** event.

**Workflow C: Get the current value (evaluate on read)**
1. Load the definition: `SELECT ast, version, precision, status FROM custom_indexes WHERE index_id = :id AND user_id = :user`. The service keeps an in-process LRU of parsed ASTs keyed by `(index_id, version)`, so this is usually a primary-key read on a replica (or skipped).
2. `MGET px:2001 px:2002 px:2003 px:2004` from Redis: one round trip regardless of how many securities.
3. Evaluate the AST bottom-up in **decimal arithmetic** (e.g. 34 significant digits). Division by zero → `status = UNDEFINED`, value null. A component with no price at all → `STALE` using its previous close if available.
4. `as_of` = the **oldest** component timestamp (the value is only as fresh as its stalest input). Round to `precision`, return.

Cost: one cached lookup, one `MGET`, a few microseconds of arithmetic. p99 well under 50 ms, and the service is stateless, so it scales horizontally. Nothing to keep in sync, nothing to invalidate.

### Part 2: the pub/sub extension

*"Now the value has to reach the user when it changes, which means evaluation has to be driven by price ticks, not by requests. I'll add three things: an event stream of index definitions, a sharded evaluation engine that keeps prices and subscribed indexes in memory, and a delivery layer."*

```mermaid
flowchart TB
    MD["Market data feed<br/>(existing)"] --> CF["Price conflator<br/>(existing)"]
    CF --> RD[("Redis: px:{security_id}")]
    CF --> KP[["Kafka: prices<br/>key = security_id"]]
    IS["Index Service"] --> PG[("Postgres<br/>custom_indexes, index_components,<br/>subscriptions, index_outbox")]
    PG -- "outbox relay" --> KD[["Kafka: index-defs<br/>compacted, key = index_id"]]
    KP -- "every worker reads<br/>all partitions" --> EW["Evaluation Workers<br/>(sharded by index_id)<br/>prices + reverse map<br/>+ dirty set, 250 ms flush"]
    KD -- "each worker reads<br/>its partitions" --> EW
    EW -- "SPUBLISH idx:{index_id}" --> PS[("Redis sharded pub/sub")]
    EW -- "threshold crossed" --> KA[["Kafka: index-alerts"]]
    KA --> NS["Notification Service<br/>(push / email, existing)"]
    PS --> WG["WebSocket Gateways"]
    C["Terminal client"] -- "WSS /v1/stream" --> WG
    C -- "REST" --> IS
    WG -- "snapshot on subscribe" --> IS
    IS --> RD
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Index Service** | CRUD, parsing, validation, evaluate-on-read, subscriptions. Every change writes an outbox row in the same transaction. | writes `custom_indexes`, `index_components`, `subscriptions`, `index_outbox`; reads `px:*` |
| **Outbox relay** | Publishes outbox rows to `index-defs` in order, deletes them. | reads/deletes `index_outbox` |
| **`index-defs` topic** | Compacted: always holds the latest definition of every index (tombstone on delete). 64 partitions by `index_id`. | |
| **Price conflator** (existing) | Turns the raw feed into ≤ 1 update per security per 100 ms; keeps `px:*` current. | writes `px:*`, `prices` topic |
| **Evaluation Workers** | One consumer group on `index-defs` (so each owns a set of partitions = a shard of indexes). Each also reads **all** of `prices`. Keeps every price, its subscribed indexes' compiled expressions, and a reverse map. Re-evaluates dirty indexes every 250 ms and publishes changed values. | in memory; publishes `idx:*` and `index-alerts` |
| **Redis sharded pub/sub** | Routes `idx:{index_id}` messages to the gateways that asked for them. Fire-and-forget. | |
| **WebSocket Gateways** | Hold connections; on connect load the user's `STREAM` subscriptions, `SSUBSCRIBE` once per index (shared by all local connections), forward values. | reads `subscriptions`; calls Index Service for snapshots |
| **Notification Service** (existing, Q14/Q30) | Delivers `ALERT` subscriptions by push/email with retries and dedupe. | |

**Workflow D: Subscribe**
1. `POST /v1/indexes/91822/subscriptions {"mode": "STREAM"}`.
2. One transaction:
   ```sql
   INSERT INTO subscriptions (subscription_id, index_id, user_id, mode, created_at)
   VALUES (:sid, 91822, :user, 'STREAM', now())
   ON CONFLICT (index_id, user_id, mode) DO NOTHING
   RETURNING subscription_id;
   -- only if a row was inserted:
   UPDATE custom_indexes SET subscriber_count = subscriber_count + 1 WHERE index_id = 91822 RETURNING *;
   INSERT INTO index_outbox (index_id, payload) VALUES (91822, :definition_with_subscriber_count);
   ```
3. The relay publishes the definition to `index-defs` (partition = hash(91822) % 64). The owning worker sees `subscriber_count = 1` and **starts tracking** the index (Workflow E, step 1).
4. If the user's terminal is connected, the client also sends `{"op": "subscribe", "index_ids": [91822]}`; the gateway `SSUBSCRIBE idx:91822`, fetches a **snapshot** with `GET /value`, sends it, and forwards everything after.

**Workflow E: A price tick becomes a notification (the core loop)**

State in each worker: `prices: security_id → (price, ts)` for **all** securities (50K × ~64 B ≈ 3 MB); `indexes: index_id → (compiled RPN, version, precision, last_published, alert rules)` for its shard's subscribed indexes; `reverse: security_id → [index_id]` for its shard; `dirty: set<index_id>`.

1. **Definition event** from `index-defs`: compile the AST to a flat postfix (RPN) array; add/replace it in `indexes`; update `reverse` (remove old components, add new); mark it dirty so it's evaluated in the next flush. `subscriber_count = 0` or tombstone → drop it (tombstone also publishes `index_deleted` on `idx:{id}`).
2. **Price event** `{security_id: 2002, price: 397.56, ts}`: update `prices[2002]`; add every `index_id` in `reverse[2002]` to `dirty`. That's O(dependents) set inserts, no arithmetic yet.
3. **Every 250 ms, flush:** for each dirty index, evaluate the RPN against `prices` (a few µs), round to `precision`. If the rounded value differs from `last_published` (or the version changed):
   - `SPUBLISH idx:91822 {"type":"value","index_id":91822,"version":2,"value":"412.8375","as_of":...}`
   - For each `ALERT` rule: if `|value − last_alert_value| / |last_alert_value| ≥ min_change_pct`, produce to `index-alerts` keyed by `subscription_id` with an idempotency key `(subscription_id, version, as_of)`.
   - `last_published = value`. Clear `dirty`.
4. **Gateway:** receives on `idx:91822`, looks up its local connections for that index, drops the message if the client already has a newer `(version, as_of)`, writes the frame to each socket.
5. **Notification Service** consumes `index-alerts`, sends the push, and on success updates `subscriptions.last_alert_value` (the next threshold is relative to what the user was last told).

Freshness: tick → conflator (≤ 100 ms) → Kafka (~10 ms) → worker dirty → flush (≤ 250 ms) → Redis pub/sub → gateway → client. **Well under a second end to end.**

**Workflow F: Modify an index someone is watching**
1. `PUT` bumps `version` to 3 and writes the outbox row.
2. The worker replaces the RPN and components, marks it dirty, and on the next flush publishes a value with `version: 3` even if the number didn't change.
3. The gateway also forwards `index_changed` so the UI can refresh the expression text; the client drops any late version-2 values.

**Workflow G: Reconnect**
1. Client reconnects to any gateway. The gateway loads `SELECT index_id FROM subscriptions WHERE user_id = :u AND mode = 'STREAM'`, subscribes to each channel **first**, then fetches snapshots via `GET /value`, then forwards live messages. Subscribing before snapshotting means nothing can fall into the gap; a live message older than the snapshot is dropped by the `(version, as_of)` check.

### Flow diagrams

```mermaid
sequenceDiagram
    autonumber
    participant F as Price conflator
    participant KP as Kafka prices
    participant W as Evaluation Worker (shard 7)
    participant PS as Redis pub/sub
    participant G as WS Gateway
    participant C as Terminal
    F->>KP: AAPL 397.56 @14:30:01.40
    KP->>W: price event
    W->>W: prices[AAPL]=397.56; dirty += reverse[AAPL] (3,120 indexes)
    Note over W: flush every 250 ms
    W->>W: evaluate 3,120 RPNs (~10 ms), compare to last_published
    W->>PS: SPUBLISH idx:91822 {v2, 412.8375}
    PS->>G: message (only gateways that subscribed)
    G->>C: value frame to 1 connection
```

```mermaid
sequenceDiagram
    autonumber
    participant C as Terminal
    participant IS as Index Service
    participant PG as Postgres
    participant KD as index-defs (compacted)
    participant W as Evaluation Worker
    C->>IS: POST /v1/indexes/91822/subscriptions {STREAM}
    IS->>PG: INSERT subscription; subscriber_count+1; outbox row (one txn)
    IS-->>C: 201
    PG-->>KD: relay publishes definition (key 91822)
    KD->>W: definition, subscriber_count=1
    W->>W: compile RPN, add to reverse map, mark dirty
    W->>W: next flush publishes first value
```

---

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

### 6.1 Compute on read vs. precompute on tick (the central decision)

**Problem:** where does evaluation happen? There are 3M indexes and 50K price updates a second.

**Solution:** both, for different jobs.
- **`GET value` evaluates on read.** It costs one `MGET` and microseconds of math, is always fresh, needs no state and no invalidation.
- **Pub/sub evaluates on tick, only for subscribed indexes.** A value has to be pushed when a price moves, so something must react to prices. But only ~20% of indexes have a subscriber, so only those are tracked.

**Why it fits:** evaluation is cheap; what's expensive is doing it for things nobody is looking at. Precomputing all 3M indexes on every tick would spend most of the work on values nobody reads.

**Trade-offs:** two code paths compute the same number, so they must share one evaluator library (same parser, same decimal context, same rounding), or the snapshot and the stream can disagree in the last digit. The two paths can also be a few hundred ms apart (Redis price vs. worker's price), which `as_of` makes visible and the client resolves by keeping the newest.

**Alternative:** if reads were much heavier than ticks (say every index shown on a public dashboard), I'd evaluate everything on tick and serve reads from a `value` cache. And for `STREAM` only, the terminal could compute the value **itself** from component price streams it already receives (follow-up 7).

### 6.2 Sharding the evaluation engine

**Problem:** one index depends on several securities, and one security feeds many indexes. How do we split the work across machines?

**Option 1: shard by security.** A worker owns AAPL and re-evaluates indexes containing AAPL. But `MSFT * AAPL / GOOG` needs MSFT and GOOG prices too, which live on other workers → cross-shard reads on every tick. Rejected.

**Option 2 (chosen): shard by index, replicate prices.** Each worker owns a set of indexes (via `index-defs` partitions) and holds **every** price. That's possible because the price table is tiny (~3 MB for 50K securities, ~64 MB even for 1M instruments), and each worker reading the whole conflated stream (50K msg/s) is well within one Kafka consumer's capacity. Every evaluation is then local, no network call.

**Sizing:** 600K subscribed indexes over 16 workers ≈ 40K indexes each. Worst case every index is dirty every flush: 40K × 4 flushes/s = 160K evaluations/s per worker × ~2 µs ≈ 0.3 of a core. The real limits are memory for the reverse map and outbound publish volume, not CPU.

**Trade-offs:** every worker pays to ingest every price (16 × 50K/s = 800K msg/s of fan-out from Kafka). If the instrument universe or tick rate grew 20×, I'd filter at the source: each worker subscribes only to the securities its indexes use (a per-worker interest set), or I'd put a price-fan-out tier in front.

### 6.3 Hot securities and conflation

**Problem:** AAPL is in 100K subscribed indexes. If AAPL ticks 50 times a second and we re-evaluate and publish on every tick, that's 5M evaluations and 5M messages a second from one stock.

**Solution: dirty set + fixed flush interval.** A tick only marks dependents dirty (set insert). Every 250 ms each dirty index is evaluated **once**, using the latest prices. So work per index is bounded at 4 evaluations/s no matter how many of its components tick or how often. Then **change detection on the rounded value**: `412.83751 → 412.83749` both round to `412.8375` and publish nothing.

**Why it fits:** users want the latest value, not every intermediate one. Conflation is also what the market data layer already does for quotes (Q2).

**Trade-offs:** up to 250 ms of added delay; intermediate values are skipped, so a spike inside one window can be invisible. For `ALERT` rules that must never miss a crossing, the worker checks the threshold on **every evaluation**, and could evaluate alert-bearing indexes on each tick instead of per flush (they're few).

**Consistency within one evaluation:** a worker processes events on one thread per shard, so an evaluation sees one coherent set of prices as of that moment in its stream. It doesn't need a cross-security transaction; `as_of` = oldest component timestamp tells the user how fresh it is.

### 6.4 Definitions as an event stream (edits, deletes, restarts)

**Problem:** workers must learn about new, modified, deleted and newly subscribed indexes, in order, and rebuild everything after a crash.

**Solution:** the **transactional outbox → compacted Kafka topic** keyed by `index_id`. The Postgres write and the outbox row commit together, so an event is never lost or published for a rolled-back change. Keying by `index_id` keeps all changes for one index in order on one partition. **Compaction** means the topic always holds exactly the latest definition per index, so a worker that starts (or takes over a partition) reads its partitions from the beginning and has its full state in seconds (~40K small records), then continues live.

**Trade-offs:** the relay adds ~100 ms before a new subscription is live (the snapshot from `GET value` covers that gap for the user). Postgres remains the source of truth; if the topic were ever corrupted, a job re-publishes every row.

**Alternative:** workers could load their shard from Postgres at startup and poll for changes. Simpler to explain, but a poll loop is racy with edits and slower to react; the compacted topic gives ordering and replay for free.

### 6.5 Delivery guarantees

**Problem:** Redis pub/sub is at-most-once: if a gateway is briefly disconnected, messages are gone.

**Solution:** make that acceptable instead of making delivery reliable. Every `value` message carries the **full current value**, not a delta, so one lost message is fixed by the next one. The two remaining gaps are closed explicitly:
- **Joining or reconnecting:** subscribe first, then snapshot via `GET value` (Workflow G).
- **A lost message followed by silence** (the index stops changing): the worker re-publishes each tracked index's current value every 30 s as a keyframe, so a stale screen is bounded to 30 s.

`ALERT`s are different: a missed "your index fell 5%" is a real miss. They go through **Kafka** (`index-alerts`, durable), and the Notification Service delivers at-least-once with dedupe on `(subscription_id, version, as_of)`, the same pattern as Q14.

**Why Redis sharded pub/sub (`SPUBLISH`, Redis 7) and not classic pub/sub or Kafka for the stream:** classic cluster pub/sub broadcasts every message to every node; sharded pub/sub routes a channel to one shard, so it scales with shards. Kafka would give durability we don't need and makes "one channel per index" awkward (600K topics is not an option; one topic means every gateway filters everything).

### 6.6 Correctness of the expression engine

- **Never `eval()`.** Own parser, whitelisted tokens, limits on length, securities and depth. User input can't execute code or blow up the stack.
- **Decimal, not float.** `0.1 + 0.2` must not display as `0.30000000000000004`. Evaluate in decimal with fixed precision; round once at the end with a stated rounding mode (half-even).
- **Division by zero / no price:** `UNDEFINED` or `STALE` status, never an exception that kills a worker or a silent zero.
- **Units and currencies:** reference data knows BP trades in pence; the API shows the unit per component so `IBM + BP` isn't silently mixing dollars and pence. Conversion is the user's explicit choice (FX operand).
- **Securities by id:** a ticker change (`FB → META`) updates reference data; stored ASTs still point at the same `security_id`. A **delisting** event from reference data → `SELECT index_id FROM index_components WHERE security_id = :s` → mark those indexes `INVALID`, notify owners.

### 6.7 How this compares with Q14 (stock alerts)

| | Q14 stock alerts | Q18 custom indexes (pub/sub) |
|---|---|---|
| Condition depends on | One security | An expression over many securities |
| Sharding key | Symbol (all alerts for AAPL together) | Index (every worker holds all prices) |
| Per-tick work | Pop crossed thresholds from a sorted list, O(log n + k) | Mark dependents dirty; evaluate once per flush |
| What is delivered | A one-off trigger | A stream of values (plus optional threshold alerts) |
| Delivery guarantee | At-least-once, durable, deduped | Stream: best-effort, full-state messages + snapshots. Alerts: same as Q14 |
| Shared pieces | Price conflator, Notification Service, idempotency keys | Same |

---

## 7. Interviewer Follow-ups

**1. "AAPL is in a million subscribed indexes and ticks 100 times a second. What happens?"**
*Testing:* fan-in and the hot key.
*Answer:* Each tick costs one price update plus a million set inserts spread over 16 workers (~60K each), which is cheap and idempotent: a second tick in the same window re-inserts the same ids. At the flush each index is evaluated once, so AAPL's tick rate doesn't multiply the work; it's bounded at 1M × 4/s spread across workers. If that became the bottleneck, the first lever is a longer flush interval for indexes nobody is currently viewing, the second is more workers (indexes shard perfectly). Delivery is the other half: rounding-based change detection means many of those evaluations publish nothing.

**2. "An evaluation worker dies. What do users see?"**
*Testing:* stateful workers and recovery.
*Answer:* The Kafka consumer group reassigns its `index-defs` partitions to other workers (or a replacement) within seconds. The new owner reads those partitions from the start (compacted, ~40K definitions), loads all prices from the Redis `px:*` cache, then joins the live `prices` stream at the latest offset (old ticks are irrelevant; the snapshot is newer). It marks everything dirty and publishes fresh values. Users see their values pause for a few seconds, then continue. Nothing is lost because the worker held only derived state. If I needed faster failover I'd run two workers per shard in hot standby, both evaluating, with gateways taking the newest `as_of`.

**3. "Users want indexes that reference other custom indexes, like `myIndex * 2`."**
*Testing:* extending the model without breaking it.
*Answer:* At save time I'd **inline** the referenced index's AST (compile-time expansion) and record the dependency in an `index_dependencies(parent, child)` table. Cycle detection is a DFS over that table on save. Evaluation stays unchanged, since the worker still sees a flat expression over securities. The cost is on edits: changing the child means recompiling every parent, found by walking `index_dependencies` backwards, and each produces an outbox event. I'd cap nesting depth. The alternative, evaluating a DAG at runtime, keeps edits cheap but makes one worker depend on another worker's output, which breaks the "every evaluation is local" property.

**4. "One index becomes popular: it's shared and 100K users subscribe to it."**
*Testing:* per-index vs. per-user fan-out.
*Answer:* Nothing changes in evaluation: it's still one index, evaluated once per flush. In delivery, every gateway with a viewer subscribes to `idx:{id}` once and fans out locally to its own connections, so Redis sends one message per gateway, not per user. With ~50 gateways that's 50 messages per update. The only new thing I'd add for sharing is an `index_shares` table and the permission check in the Index Service and at gateway subscribe.

**5. "Now they want a chart of the index value over the day."**
*Testing:* a requirement change that adds history.
*Answer:* For subscribed indexes the worker already computes values, so it can also emit one value per index per minute into an `index_values_1m(index_id, minute, open, high, low, close)` table in a time-series store (TimescaleDB), partitioned by day. For an unsubscribed index, or a period before it existed, compute it on demand from the components' 1-minute bars (Q2's history path): same evaluator, applied per minute. Caveat: an index of bars isn't the same as bars of the index (high of the sum ≠ sum of the highs), so on-demand charts use close prices only.

**6. "Traffic grows 10×: 30M indexes, 6M subscribed."**
*Testing:* what scales and what doesn't.
*Answer:* The Index Service and gateways are stateless and scale out. Postgres goes from a few GB to tens of GB, still a single primary, but I'd partition `custom_indexes` and `subscriptions` by `user_id` if write volume grew. Evaluation workers scale with subscribed indexes: 160 instead of 16, and `index-defs` goes to 256 partitions. The piece that doesn't scale linearly is "every worker reads every price": 160 × 50K/s is 8M msg/s of fan-out. At that point each worker would subscribe only to the securities its shard uses, or I'd group indexes onto workers by their securities to shrink each worker's interest set.

**7. "Why not compute it on the terminal? It already streams prices."**
*Testing:* questioning the premise, client vs. server.
*Answer:* For the live `STREAM` view that's a real option: the terminal subscribes to the components' prices and evaluates locally with the same library, no evaluation engine needed. It works for small indexes but not for a 500-security basket (500 streams per index to the client), it gives different answers on different devices if versions differ, and it can't do `ALERT`s when the user is offline. So the server engine stays for alerts and large indexes; client-side evaluation is a good optimization for small indexes that are on screen.

**8. "A ticker in someone's index is delisted, or renamed."**
*Testing:* reference data changes.
*Answer:* Renames are invisible because indexes store `security_id`, not text; the display expression is regenerated from the AST with current tickers. A delisting event triggers `SELECT index_id FROM index_components WHERE security_id = :s` (the reverse index), marks those indexes `INVALID`, and publishes an outbox event so workers publish `status: INVALID` to subscribers and the owner is notified to edit the expression. The last value stays visible, marked, rather than disappearing.

---

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** a stateless **Index Service** parses expressions into ASTs on save and evaluates on read from the latest-price cache. For pub/sub, every change goes through a **transactional outbox** into a **compacted `index-defs` topic**; **Evaluation Workers** sharded by `index_id` hold all prices in memory plus their subscribed indexes and a reverse map, re-evaluate dirty indexes every 250 ms, and publish changed values over **Redis sharded pub/sub** to **WebSocket Gateways**; threshold alerts go through Kafka to the existing Notification Service.
- **Storage decisions:** Postgres (single primary + standby) for `custom_indexes` (with the parsed AST and version), `index_components` (reverse index on `security_id`), `subscriptions`; Redis for latest prices; everything in worker memory is rebuildable from the compacted topic and the price cache.
- **Critical data flow:** price tick → mark dependent indexes dirty → flush: evaluate once, round, compare → `SPUBLISH idx:{id}` → gateway → client. Reads: definition (cached) + `MGET` prices + evaluate.
- **Main trade-offs:**
  1. **Evaluate on read for queries, on tick only for subscribed indexes:** no precompute for values nobody watches, at the cost of two paths that must share one evaluator.
  2. **Shard by index and replicate all prices:** every evaluation is local; costs every worker ingesting the full price stream, which is fine until the universe grows a lot.
  3. **Best-effort streaming of full values + snapshots:** simple, stateless gateways; durability only where it matters (alerts).
- **Biggest bottleneck:** fan-in from hot securities (one AAPL tick → hundreds of thousands of indexes). Handled with the dirty set and fixed flush interval (≤ 4 evaluations per index per second regardless of tick rate) and rounding-based change detection.

---

## Learning Notes (concepts worth being able to explain)

- **Parsing an expression safely.** Recursive descent (or shunting-yard) turns `MSFT * AAPL / GOOG + AMZN` into a tree with the right precedence. Compile the tree to postfix (RPN) once; evaluating RPN is a tight loop with a stack. Never `eval()` user input.
- **Reverse index (dependency map).** `security_id → [index_ids]` is the same idea as an inverted index in search (Q16's per-topic timeline) and as the dependency graph in a spreadsheet: when a cell changes, recompute only the cells that depend on it.
- **Dirty set + periodic flush = conflation.** Mark on change, compute once per interval. It bounds work by the number of things that changed, not by the number of changes. Same principle as Q2's quote conflation and a UI framework batching re-renders.
- **Transactional outbox + compacted topic.** The outbox makes "write to DB and publish an event" atomic. Compaction turns the topic into a replayable table of latest state, which is how stateful stream workers rebuild after a crash.
- **State messages vs. delta messages.** If every message is the full current value, losing one is harmless and at-most-once delivery is enough. Deltas would need sequence numbers and gap recovery (like Q2's feed).
- **Sharding by the unit of computation.** Shard by what one computation needs together (an index and all its prices), and replicate the small shared input (prices) instead of splitting it.
- **Compared with earlier questions:** Q2 streams raw prices, Q14 fires one-off alerts on one security's price, Q18 streams a derived value over many securities. Knowing why Q14 shards by symbol and Q18 shards by index is the transferable skill.
