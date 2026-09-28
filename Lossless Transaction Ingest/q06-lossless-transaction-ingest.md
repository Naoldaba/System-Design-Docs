# Q6. Lossless Transaction Ingestion

# https://claude.ai/code/project/chan_01Lpa4WSvxiqSsfFtfhm4Afh?thread=cmsg_01Lpa4WSvxiqSsfFtfhm4Afh6z7ToEqRbH6o2Q2wiCqY5z

> **The question (from the PDF):** There are services that tell us about user transactions, and there is a database. Our goal is to store every transaction in that database without losing data. The services can send many requests per second. How do you design a system for this?

**Duplicate of this question in the PDF:** **Q26** ("a logging service for the audit system that receives data and writes it to the database; make it safe to write, since the input is a stream of stock logs which may or may not be legal") is the same system: a high-rate stream that must land in a database safely. Q26 adds **validation of bad or illegal records** and **audit-grade storage** (append-only, tamper-evident). Those are covered in section 6.4 and follow-up 7, so Q26 can be skipped. Q25 (log processing into a warehouse) and Q27 (distributed logging) share the "don't lose anything" pipeline but add a processing stage, a warehouse and search, so they are not duplicates.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min · deep dive 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"This is a short question, so most of the work is pinning down what 'without losing data' promises."*

1. **Accept transactions** from many upstream services over an API, at a high and bursty rate.
2. **Store every accepted transaction durably** in the database. Once we say "accepted", the transaction must end up in the DB, even if any of our servers crash.
3. **Store each transaction exactly once.** Upstream services will retry, so the same transaction can arrive two or more times. It must appear in the DB once.
4. **Tell the sender clearly** whether we took responsibility for the transaction (so it knows whether to retry).
5. **Let a sender look up a transaction** by its id, to confirm it was stored (useful for reconciliation and support).

**The contract I'd state out loud:** *"Until we return 2xx, the sender owns the transaction and must retry. After we return 2xx, we own it and guarantee it reaches the database."* Everything in the design exists to make the second half true.

**Assumptions I'd state out loud:**

- **Scale.** ~20 upstream services (payments, cards, transfers, trading). **~5K transactions/s on average, bursts to ~30K/s** (market open, payroll runs, batch jobs flushing). Each record is ~0.5 KB. That's ~430M transactions/day, roughly **200–250 GB/day** including indexes.
- Each transaction has a **unique id from its source** (`source_txn_id`), and the source's event time (`occurred_at`). If a source can't give one, see follow-up 6.
- **Latency:** the sender needs a fast ack (p99 < 50 ms). The transaction should be **queryable in the DB within a few seconds** normally; minutes are acceptable during an incident, **loss is never acceptable**.
- **Out of scope:** computing balances, fraud checks, analytics. We store; others read.

## 2. Non-Functional Requirements

| Requirement | Why it matters here |
|---|---|
| **Durability (zero loss after ack)** | The whole point of the question. Every acked transaction survives any single machine, disk or process failure. |
| **High, bursty write throughput** | 30K/s bursts. The database must not be the thing that decides whether we accept a transaction. |
| **Exactly-once effect** | Retries happen at every hop. Duplicates in a transactions table are money bugs. |
| **Availability of ingest** | If the DB is slow or down for maintenance, senders should still be able to hand off transactions. |
| **Low ack latency** | Senders are often in a user-facing request path. |
| **Auditability** | We must be able to prove nothing was lost (reconciliation), and, for Q26, that nothing was changed after it was written. |

**Key trade-off:** **durability vs. ack latency.** The safest ack is "it's committed in the DB", but then the ack is as slow as the DB and every DB hiccup rejects traffic. Instead I ack once the transaction is **replicated in a durable log** (Kafka, 3 replicas, `acks=all`). That's just as durable, a few ms fast, and it decouples accepting from storing. The cost is that "acked" and "queryable in the DB" are a few seconds apart, which I'd confirm is fine.

## 3. Core Entities and Data Model (≈4 min)

*"One main table, one table for records we couldn't store as valid, and a small table to prove nothing went missing."*

**Database:** **PostgreSQL** (the question says "there is a database"; I'm assuming a relational one because transactions are structured, need a uniqueness guarantee, and get queried by account and time). One primary with a **synchronous standby** so a committed row survives losing the primary.

**Transaction message** (in Kafka topic `transactions`, key = `account_id`):
```json
{
  "source_service": "card-payments",
  "source_txn_id": "cp-20260928-000481223",
  "account_id": 7712093,
  "amount": "-42.50",
  "currency": "GBP",
  "txn_type": "CARD_PURCHASE",
  "occurred_at": "2026-09-28T09:31:12.418Z",
  "payload": { "merchant": "Tesco", "mcc": "5411" }
}
```

**`transactions`**: the system of record.
```sql
CREATE TABLE transactions (
  source_service  VARCHAR(64)    NOT NULL,
  source_txn_id   VARCHAR(64)    NOT NULL,
  occurred_at     TIMESTAMPTZ    NOT NULL,   -- sender's event time; partition key
  account_id      BIGINT         NOT NULL,
  amount          NUMERIC(19,4)  NOT NULL,   -- never FLOAT for money
  currency        CHAR(3)        NOT NULL,
  txn_type        VARCHAR(32)    NOT NULL,
  payload         JSONB,                     -- source-specific extras
  ingested_at     TIMESTAMPTZ    NOT NULL DEFAULT now(),
  kafka_partition INT            NOT NULL,   -- where it came from, for audit/replay
  kafka_offset    BIGINT         NOT NULL,
  PRIMARY KEY (source_service, source_txn_id, occurred_at)   -- the idempotency key
) PARTITION BY RANGE (occurred_at);            -- one partition per day

CREATE INDEX ON transactions (account_id, occurred_at);
```
- **Why this primary key:** `(source_service, source_txn_id)` is what identifies a transaction globally; two services can reuse the same id. A retry of the same transaction carries the same key, so the second insert is a no-op.
- **Why `occurred_at` is in the key:** Postgres requires the partition key in any unique constraint on a partitioned table. That's safe here because a retry carries the **same** `occurred_at` (it's the sender's event time, not our receive time). I'd call this out; it's a classic gotcha.
- **Why daily partitions:** inserts only touch today's partition (small, hot indexes), and old data is moved to cold storage by detaching a partition instead of running huge `DELETE`s.
- **Index on `(account_id, occurred_at)`:** the most likely read ("this account's transactions this month").

**`rejected_transactions`**: records we received and acked but that are not valid transactions. We **never drop** them (that would be data loss by another name).
```sql
CREATE TABLE rejected_transactions (
  kafka_partition INT          NOT NULL,
  kafka_offset    BIGINT       NOT NULL,
  source_service  VARCHAR(64),
  source_txn_id   VARCHAR(64),
  raw_payload     JSONB        NOT NULL,     -- exactly what we received
  reason          VARCHAR(256) NOT NULL,     -- 'UNKNOWN_CURRENCY', 'AMOUNT_OUT_OF_RANGE', ...
  received_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
  status          VARCHAR(16)  NOT NULL DEFAULT 'OPEN',   -- OPEN, REPLAYED, DISCARDED
  PRIMARY KEY (kafka_partition, kafka_offset)             -- idempotent on re-processing
);
```

**`reconciliation_runs`**: proof that nothing was lost.
```sql
CREATE TABLE reconciliation_runs (
  source_service VARCHAR(64) NOT NULL,
  hour_bucket    TIMESTAMPTZ NOT NULL,
  expected_count BIGINT      NOT NULL,   -- what the source says it got 2xx for
  stored_count   BIGINT      NOT NULL,   -- transactions + rejected for that source/hour
  status         VARCHAR(16) NOT NULL,   -- MATCH, MISSING, EXTRA
  checked_at     TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (source_service, hour_bucket)
);
```

**Relationships:** there are no foreign keys between these tables on purpose. `account_id` belongs to another service; enforcing it here would make an unknown account block ingestion (it goes to `rejected_transactions` with a reason instead). The only link is logical: every Kafka offset ends up in exactly one of `transactions` or `rejected_transactions`.

## 4. API Design (≈3 min)

**1. Submit transactions (batch)**, called by upstream services.
```
POST /v1/transactions
Idempotency is per record: (source_service, source_txn_id)
Authorization: service token (identifies source_service)

{
  "transactions": [
    { "source_txn_id": "cp-20260928-000481223", "account_id": 7712093, "amount": "-42.50",
      "currency": "GBP", "txn_type": "CARD_PURCHASE", "occurred_at": "2026-09-28T09:31:12.418Z",
      "payload": { "merchant": "Tesco" } },
    { "source_txn_id": "cp-20260928-000481224", ... }
  ]
}

→ 202 Accepted
{ "accepted": 2, "results": [
    { "source_txn_id": "cp-20260928-000481223", "status": "ACCEPTED" },
    { "source_txn_id": "cp-20260928-000481224", "status": "ACCEPTED" } ] }
```
- **Batch endpoint** because at 30K/s, one HTTP request per transaction wastes most of the cost on overhead. Senders batch up to ~500 records or 20 ms, whichever comes first. A single-record call is just a batch of one.
- **202, not 201:** "we own it now, it will be in the DB shortly". The ack is only sent **after** Kafka confirms the write on all in-sync replicas.
- `source_service` comes from the auth token, not the body, so one service can't write as another.
- **Status codes:**
  - `202` every record is durably accepted.
  - `207 Multi-Status` some records failed **schema** checks (missing field, malformed amount); `results` says which. The valid ones are accepted.
  - `400` whole body malformed. `401/403` bad service token. `413` batch too large.
  - `429` this source is over its quota (retry with backoff).
  - `503` we could not make it durable (Kafka unavailable). **Nothing in this request was accepted; retry all of it.**

**2. Look up a transaction**
```
GET /v1/transactions/{source_service}/{source_txn_id}
→ 200 { "source_txn_id": "...", "status": "STORED", "ingested_at": "2026-09-28T09:31:13.02Z", ... }
→ 200 { "status": "REJECTED", "reason": "UNKNOWN_CURRENCY" }
→ 404 not in the DB (yet)
```
Used by senders for reconciliation and by support. A 404 a few seconds after a 202 is normal lag; a 404 an hour later shows up as a reconciliation mismatch.

No WebSockets or push: senders are backend services doing request/response, and nothing needs to be delivered back to them in real time.

## 5. High-Level Design (≈13 min)

*"Let me start with the naive version, then fix what breaks."*

**Naive:** services call an API, the API does `INSERT` and returns 200. It works at low volume, but: (1) every burst above what the DB can write becomes timeouts and rejected transactions, (2) a DB failover means minutes of errors, (3) one insert per transaction is the slowest way to write to a database. The fix is to put a **durable log** between accepting and storing.

```mermaid
flowchart LR
    S["Upstream services<br/>(payments, cards, trading)"]
    LB["Load balancer"]
    subgraph ACCEPT["1 · Accept (fast, durable)"]
      API["Ingest API<br/>stateless, validates schema"]
      K[["Kafka: transactions<br/>RF=3, acks=all<br/>key = account_id"]]
    end
    subgraph STORE["2 · Store (batched, idempotent)"]
      W["DB Writer workers<br/>consumer group"]
      DLQ[["Kafka: transactions-dlq"]]
    end
    DB[("PostgreSQL primary<br/>+ sync standby<br/>transactions · rejected_transactions")]
    R["Reconciliation job<br/>hourly"]
    Q["Lookup API"]

    S -- "POST /v1/transactions" --> LB --> API
    API -- "produce, wait for acks" --> K
    API -- "202 after Kafka ack" --> S
    K --> W
    W -- "batch INSERT … ON CONFLICT DO NOTHING<br/>then commit offset" --> DB
    W -- "poison records" --> DLQ
    DLQ --> DB
    R -- "count per source per hour" --> DB
    R -- "expected counts" --> S
    S -- "GET /v1/transactions/…" --> Q --> DB
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Ingest API** | Authenticates the source, checks the schema, writes to Kafka, acks only after Kafka confirms. Stateless, so we scale it by adding instances. | writes Kafka `transactions` |
| **Kafka `transactions`** | The durable buffer. 3 replicas across availability zones, `min.insync.replicas=2`, 7-day retention. Absorbs bursts and DB outages. | written by API, read by writers |
| **DB Writer workers** | A consumer group. Each owns some partitions, reads batches, inserts them idempotently, **then** commits the offset. | reads Kafka, writes `transactions`, `rejected_transactions` |
| **DLQ topic** | Holds records that can never be inserted (bad data), so they don't block the partition. A small consumer writes them to `rejected_transactions`. | |
| **PostgreSQL** | System of record. Synchronous standby so a commit is on two machines. | |
| **Reconciliation job** | Hourly, compares what each source says it sent (and got 2xx for) against what's in the DB. | reads DB, writes `reconciliation_runs` |
| **Lookup API** | Reads a single transaction by its key. Served from a read replica. | reads DB |

### Workflow A: A service submits transactions (the accept path)

1. `card-payments` batches 500 transactions and calls `POST /v1/transactions`.
2. The Ingest API authenticates the token → `source_service = card-payments`.
3. It **checks the schema** of each record: required fields present, `amount` a decimal, `currency` 3 letters, `occurred_at` a valid time, record < 16 KB. Records that fail are reported back in the `207` result (the sender has a bug and must fix it; we don't take ownership of malformed data).
4. For valid records it produces to Kafka topic `transactions`, **key = `account_id`**, with an **idempotent producer** and `acks=all`. Kafka returns only once the record is on the leader and at least one follower (min ISR 2).
5. When every produce in the batch is confirmed, the API returns **202**. If any produce fails or times out, it returns **503** for the whole request (or per-record failures in the `207`), and the sender retries.

At this point the transaction is safe: it's on at least two machines in two zones.

### Workflow B: Writing to the database (the store path)

1. A DB Writer owns, say, partitions 0–3. It polls up to 1,000 records or 100 ms.
2. It does **business validation** that the DB relies on (known currency, amount within sane limits, `occurred_at` not years in the future). Invalid records go to `rejected_transactions` in the same batch, with a reason.
3. It writes the valid records in **one multi-row insert** in one DB transaction:
   ```sql
   INSERT INTO transactions (source_service, source_txn_id, occurred_at, account_id,
                             amount, currency, txn_type, payload, kafka_partition, kafka_offset)
   VALUES ($1, $2, ...), ($11, $12, ...), ...       -- 1,000 rows, parameterised
   ON CONFLICT (source_service, source_txn_id, occurred_at) DO NOTHING;

   INSERT INTO rejected_transactions (kafka_partition, kafka_offset, source_service,
                                      source_txn_id, raw_payload, reason)
   VALUES (...)
   ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING;
   COMMIT;   -- synchronous_commit = on: returns once the standby has the WAL
   ```
4. **Only after `COMMIT` succeeds**, it commits the Kafka offset for those partitions.
5. If the writer crashes between steps 3 and 4, the next owner re-reads the same records and inserts them again; `ON CONFLICT DO NOTHING` makes that a no-op. That's **at-least-once delivery + idempotent write = exactly-once effect**.

Who writes which fields: the sender provides everything except `ingested_at` (DB default) and `kafka_partition`/`kafka_offset` (the writer, from the record's position). Those two make every row traceable back to the exact log entry.

### Workflow C: A record that can't be written (poison message)

1. The insert fails. The writer looks at the error.
2. **Transient** (connection lost, DB failover, lock timeout, disk full): retry the whole batch with exponential backoff, **forever**, without committing the offset. Consumption pauses; Kafka keeps buffering. We never skip a record because the DB is unhealthy.
3. **Permanent for one record** (e.g. a value that violates a check constraint that validation missed): split the batch in half and retry to isolate the bad record, then publish it to `transactions-dlq` with the error, and continue. The rest of the partition isn't blocked.
4. A small DLQ consumer writes the record to `rejected_transactions` (status `OPEN`) and alerts. After a fix, ops can replay it into the main topic; its idempotency key makes a double replay harmless.

### Workflow D: Proving nothing was lost (reconciliation)

1. Each source already keeps a count of transactions for which it got a 2xx from us, per hour (most payment systems have this for their own ledgers).
2. Every hour, for the hour that ended 15 minutes ago, the job runs:
   ```sql
   SELECT source_service, COUNT(*) FROM (
     SELECT source_service FROM transactions
       WHERE occurred_at >= :h AND occurred_at < :h + INTERVAL '1 hour'
     UNION ALL
     SELECT source_service FROM rejected_transactions
       WHERE (raw_payload->>'occurred_at')::timestamptz >= :h
         AND (raw_payload->>'occurred_at')::timestamptz <  :h + INTERVAL '1 hour'
   ) t GROUP BY source_service;
   ```
3. It compares with the source's count and writes a row to `reconciliation_runs`. `MISSING` pages someone; the list of missing ids comes from the source's side and can be re-sent (idempotent).

This is how we **know** we didn't lose data, instead of just believing the design.

### Flow diagrams

```mermaid
sequenceDiagram
    autonumber
    participant S as card-payments
    participant A as Ingest API
    participant K as Kafka (3 replicas)
    participant W as DB Writer
    participant D as PostgreSQL (+ sync standby)
    S->>A: POST /v1/transactions (500 records)
    A->>A: auth + schema check
    A->>K: produce key=account_id, acks=all
    K-->>A: ack (leader + 1 follower have it)
    A-->>S: 202 Accepted
    Note over S,A: sender stops owning the data here
    K->>W: poll batch (≤1000 records)
    W->>D: BEGIN, multi-row INSERT … ON CONFLICT DO NOTHING
    D-->>W: COMMIT ok (standby has WAL)
    W->>K: commit offset
```

```mermaid
flowchart TD
    A["Writer polls batch"] --> B["Business validation"]
    B -- "invalid" --> R["Add to rejected_transactions rows"]
    B -- "valid" --> I["Multi-row INSERT<br/>ON CONFLICT DO NOTHING"]
    R --> I
    I --> C{"COMMIT result"}
    C -- "ok" --> O["Commit Kafka offset"]
    C -- "transient error" --> T["Backoff, retry same batch<br/>offset NOT committed"] --> I
    C -- "permanent error" --> P["Split batch to isolate record"] --> Q["Bad record → DLQ<br/>rest → retry insert"] --> I
    O --> A
```

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

### 6.1 Where can data be lost? Walk every hop.

*"When the interviewer says 'without losing data', I walk the path and name the guarantee at each step."*

| Hop | What could lose data | Guarantee |
|---|---|---|
| Sender → Ingest API | Network drop, API crash before ack | **Sender retries until 2xx.** We only ack after Kafka confirms, so no ack = sender still owns it. If the sender has its own DB, it should use a **transactional outbox** (write the transaction and an "to send" row in one local transaction, a relay sends it) so a sender crash doesn't lose it either. |
| Ingest API → Kafka | Broker dies after leader write, before replication | `acks=all` + `min.insync.replicas=2` + `unclean.leader.election=false`: a record is acked only once on 2 replicas, and a replica that doesn't have it can never become leader. |
| Inside Kafka | Disk failure, zone failure | RF=3 across 3 zones. 7-day retention is also our **replay buffer**. |
| Kafka → DB Writer | Writer crashes mid-batch | Offset committed **after** the DB commit, so an uncommitted batch is simply re-read. |
| DB Writer → PostgreSQL | Primary dies right after `COMMIT` | `synchronous_commit=on` with a synchronous standby: `COMMIT` returns only when the standby has the WAL. Failover loses nothing. |
| Bad data | Record can't be inserted | Goes to `rejected_transactions`, never dropped. |
| "We think it's fine" | A bug we didn't foresee | Hourly **reconciliation** against the source's own counts. |

**Why not write directly to the DB and skip Kafka?** At a few hundred per second with a DB that's always up, that's the right design: simpler and one fewer system. It breaks when bursts exceed DB write capacity or during DB failover/maintenance, because then we must reject transactions and push the problem back onto every sender. With the log in front, the DB only needs to keep up with the **average** rate, and bursts just become lag for a few minutes.

### 6.2 Duplicates and the exactly-once effect

**Problem:** retries happen at three places: the sender retries after a timeout (the first attempt might have succeeded), the idempotent Kafka producer prevents most duplicates from one API instance but not a retry that lands on a *different* API instance, and the writer re-reads a batch after a crash.

**Solution:** don't try to prevent duplicates in transit; make the **final write idempotent** with a natural key from the source. `PRIMARY KEY (source_service, source_txn_id, occurred_at)` + `ON CONFLICT DO NOTHING` means any number of copies becomes one row.

**Why it fits:** one mechanism covers every retry source, it's enforced by the database (can't be bypassed by a bug in our code), and it needs no extra infrastructure. Compare with Q3: there the write was `reads = reads + n`, which is not idempotent, so the offset had to live in the same DB transaction. Here the insert **is** idempotent, so committing the offset afterwards to Kafka is enough.

**Trade-offs:** we trust the source to make `source_txn_id` unique and stable across retries. If a source reuses ids, we'd silently drop a real transaction as a "duplicate". Mitigation: when a conflict happens, compare the payload hash; if it differs, route it to `rejected_transactions` with reason `ID_REUSED_DIFFERENT_PAYLOAD` and alert. (`ON CONFLICT DO NOTHING RETURNING` tells us which rows were skipped.)

**Alternative:** a Redis "seen" set at the API to reject duplicates early. It saves some Kafka and DB work, but it's a cache: it can be flushed or lose writes, so it can't be the guarantee. I'd only add it if duplicate volume were large.

### 6.3 Throughput: making the database keep up

**Problem:** the DB is the bottleneck. At 5K/s average and 30K/s bursts, row-at-a-time inserts with a commit each would need thousands of fsyncs per second.

**Solutions, in order:**
1. **Batching.** One commit per 1,000 rows turns 5K commits/s into ~5. Multi-row `INSERT` (or `COPY` into a staging table followed by `INSERT … SELECT … ON CONFLICT DO NOTHING`) gets a single Postgres primary into the tens of thousands of rows/s.
2. **Kafka as a shock absorber.** Size the DB for the **average** rate plus catch-up headroom, not the peak. A 30K/s burst for 10 minutes with the DB writing at 15K/s builds ~9M records of lag, drained in about 15 minutes after the burst.
3. **Parallel writers.** Throughput scales with partitions: 24 partitions → up to 24 writers, each doing its own batches. Partitions keyed by `account_id` keep one account's transactions in order (helps any downstream consumer computing balances; for pure storage, order doesn't matter).
4. **Lean indexes.** Every index costs write throughput. Only the primary key and `(account_id, occurred_at)`. Daily partitions keep the hot index small enough for memory.
5. **When one node isn't enough** (sustained write rate beyond ~30–50K/s, or tens of TB hot): **shard by `hash(account_id)`** across N Postgres clusters. Kafka is already keyed by `account_id`, so each writer maps partitions to a shard. A retry always lands on the same shard because it has the same `account_id`, so idempotency still works per shard. Alternatively move to a store built for write scale (Cassandra, DynamoDB with conditional puts), giving up easy SQL and joins.

**Storage growth:** ~200–250 GB/day. Keep ~90 days hot in Postgres; a nightly job exports the oldest daily partition to object storage (Parquet) or the warehouse, verifies row counts match, then `DETACH`es and drops it. Queries over older data go to the warehouse.

### 6.4 Validating input safely (the Q26 twist: "logs which may or may not be legal")

**Problem:** the stream can contain malformed, invalid or malicious records, and for an audit system we must both **protect the DB** and **keep evidence** of what we received.

**Solution, in layers:**
- **At the API (synchronous, cheap):** authentication per service, strict schema check (types, lengths, max size), rate limit per source. Malformed → `207`/`400`; the sender must fix it. We never ack what we can't parse.
- **In the writer (business rules):** unknown instrument or currency, negative quantity, trade outside market hours, price far outside the day's range. These are **not dropped**: they go to `rejected_transactions` (or for an audit log, stored with `status = 'FLAGGED'` in the main table) with the reason. For an audit system, "we received an illegal trade" is itself the important record.
- **SQL safety:** only parameterised statements, never string concatenation; `payload` stored as JSONB, never executed.
- **Audit-grade storage:** the table is **append-only**. The writer's DB role has `INSERT` only, no `UPDATE`/`DELETE`; corrections are new rows referencing the original. For tamper evidence, each row can carry `row_hash = sha256(prev_row_hash || row)` per partition (a hash chain), so any later edit breaks the chain and is detectable.

**Trade-off:** validating in the writer keeps the API fast and lets us change rules without touching senders, but the sender learns about business rejections only via the lookup API or reconciliation, not in the 202. If senders need an immediate answer ("this trade is illegal, stop"), those checks move into the API and add latency.

### 6.5 Backpressure and a consumer falling behind

**Problem:** the DB is slow (vacuum, index rebuild, failover), writers fall behind, lag grows.

**What happens:** senders keep getting fast 202s, Kafka holds the backlog (7 days at ~430M/day is ~3B records, ~1.5 TB, fine for a Kafka cluster). Data in the DB is stale, not missing. We alert on **consumer lag in seconds**, not records (e.g. page if > 5 minutes).

**Catch-up math:** a 1-hour DB outage at 5K/s = 18M records. If writers can do 20K/s when the DB is back, net drain is 15K/s → **~20 minutes** to catch up. That's the number I'd give the interviewer, and the reason to keep write headroom of at least 3–4× the average.

**If Kafka itself is the problem** (cluster down): the API returns 503 and senders retry with backoff. Senders keep ownership, so nothing is lost; ingest is unavailable, which is the correct failure for a no-loss system (see follow-up 1).

## 7. Interviewer Follow-ups

**1. "The whole Kafka cluster is down. What happens?"**
*Testing:* whether you understand where ownership sits.
*Answer:* the API can't make anything durable, so it returns 503 and acks nothing. Senders retry with exponential backoff and jitter; their outbox holds the data. No loss, but ingest is unavailable until Kafka recovers. For a no-loss system, refusing is correct; acking something we can't protect would be the real failure.
*Alternative:* the API spools to a local replicated disk (a small write-ahead log) and forwards later. That keeps ingest up, but now every API node is stateful and a node's disk becomes a single point of loss unless it's replicated. I'd only do it if senders can't retry (e.g. fire-and-forget devices).

**2. "The API wrote to Kafka, then crashed before sending 202. Now what?"**
*Testing:* duplicates from retries.
*Answer:* the sender times out and retries, possibly to another API instance, so Kafka now has the transaction twice. Both copies reach the writer; the second `INSERT … ON CONFLICT DO NOTHING` is a no-op. One row in the DB. This is exactly why idempotency lives at the final write and not in transit.

**3. "The database is down for an hour. Walk me through it."**
*Testing:* consumer lag, recovery, whether you drop data.
*Answer:* writers get connection errors, retry with backoff, and don't commit offsets. Senders are unaffected (still 202 in a few ms). Lag grows to ~18M records. When the DB is back (standby promoted, or primary restarted), writers resume from their committed offsets; a batch that may have half-committed before the failure just re-inserts as no-ops. At 20K/s write capacity it drains in ~20 minutes. Lookups return 404 for recent transactions during that time, which reconciliation tolerates because it checks hours that ended 15+ minutes ago (I'd make that delay larger than max expected lag, or have it skip hours past the writers' current position).

**4. "Traffic goes up 10×, to 50K/s average."**
*Testing:* bottleneck identification.
*Answer:* API and Kafka scale horizontally (more instances, more partitions, more brokers). The DB is what breaks: 50K/s sustained with indexes and sync replication is beyond one Postgres primary. I'd shard by `hash(account_id)` into e.g. 4–8 clusters, map Kafka partitions to shards, and keep the same idempotent insert per shard. Storage (~2 TB/day) also pushes hot retention down to a few weeks with older partitions in the warehouse. If queries are simple key/time lookups, a wide-column store like Cassandra is a reasonable alternative, with a lightweight-transaction or "insert if not exists" for idempotency (which is slower) or a deterministic row key that makes a duplicate write overwrite itself with identical data (which is idempotent for free).

**5. "How would you actually prove to an auditor that nothing was lost?"**
*Testing:* whether "no loss" is measured or assumed.
*Answer:* three layers. (1) **End-to-end reconciliation**: per source, per hour, the source's count of 2xx responses equals our `transactions + rejected_transactions` count; mismatches are listed by id from the source side and re-sent. (2) **Log-to-DB check**: every Kafka offset in a partition appears in exactly one of the two tables (we store `kafka_partition`, `kafka_offset`), so a gap in offsets is detectable. (3) **Monitoring**: consumer lag, DLQ size, 5xx rate. Results live in `reconciliation_runs` for the audit trail.

**6. "Some sources don't send a unique id. What now?"**
*Testing:* designing idempotency when the requirement's assumption fails.
*Answer:* first choice is to ask the source to add one (it's a small change that fixes the problem at the root). Otherwise: the source sends an `Idempotency-Key` per request and we derive per-record ids as `key + index in batch`, which is stable if the retry sends the same batch. Last resort is a **content hash** of the canonical record (account, amount, time, type, merchant), which risks merging two genuinely identical transactions (two £2.50 coffees in the same millisecond is rare but possible), so I'd use it only with a precise timestamp and say the risk out loud.

**7. "(Q26) The input is a stream of trade logs, some illegal. How do you make writing to the DB safe?"**
*Testing:* validation, security, audit thinking.
*Answer:* separate **malformed** from **illegal**. Malformed (can't parse) is rejected at the API with a 4xx and never acked. Illegal (parses fine, breaks a rule: unknown instrument, trade outside hours, quantity over limit) is still evidence, so it's stored with a reason and flagged, never dropped. The DB is protected by parameterised statements, size limits, an insert-only DB role, and append-only tables; a per-partition hash chain makes tampering detectable. Illegal records also go to a `flagged-trades` topic for the compliance team, so detection isn't coupled to storage.

**8. "Do you need Kafka exactly-once transactions?"**
*Testing:* knowing when a heavier guarantee is unnecessary.
*Answer:* no. Kafka transactions give exactly-once **between Kafka topics**. Our side effect is a Postgres insert, which Kafka can't include in its transaction. The idempotent insert already gives an exactly-once **effect**, which is what matters. I'd only need Kafka transactions if the writer also produced derived events to another topic atomically with consuming.

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** upstream services batch transactions to a stateless **Ingest API**, which validates the schema, writes them to a **replicated Kafka topic** (keyed by `account_id`) and acks with 202 only after Kafka confirms. **DB Writer** workers consume in batches, insert idempotently into **PostgreSQL**, and commit offsets only after the DB commit. Bad records go to a rejected table via a DLQ; an hourly **reconciliation** job proves counts match the sources.
- **Storage decisions:** one `transactions` table, **primary key = source's idempotency key** (`source_service, source_txn_id, occurred_at`), daily partitions, one secondary index on `(account_id, occurred_at)`, synchronous standby for zero-loss failover; `rejected_transactions` so nothing is ever dropped; Kafka's 7-day retention as the replay buffer.
- **Critical data flow:** POST batch → schema check → Kafka `acks=all` (2+ replicas) → 202 → writer batch → `INSERT … ON CONFLICT DO NOTHING` → `COMMIT` (standby has it) → commit offset.
- **Main trade-offs:**
  1. **Ack after the log, not after the DB:** fast acks and DB outages become lag instead of errors, at the cost of a few seconds before a transaction is queryable.
  2. **At-least-once + idempotent write** instead of trying for exactly-once delivery: simple, enforced by the DB, but relies on the source's id being unique and stable.
  3. **Refuse (503) when we can't be durable** instead of buffering locally: keeps our nodes stateless and the guarantee clean, at the cost of ingest availability during a Kafka outage.
- **Biggest bottleneck:** database write throughput. Addressed by batching, sizing for the average with Kafka absorbing bursts, parallel writers per partition, lean indexes and daily partitions, and sharding by `account_id` when one node isn't enough.

---

## Learning Notes (concepts worth being able to explain)

- **Handover of ownership:** the single most useful sentence in this interview is "until we return 2xx the sender owns it; after, we do." It turns a vague "don't lose data" into a precise promise with a precise moment, and it tells you when it's safe to ack (only once the data is durable).
- **Durable means replicated, not just written:** a write on one disk is lost if that disk dies. `acks=all` + `min.insync.replicas=2` in Kafka and `synchronous_commit` with a sync standby in Postgres are the same idea at two layers: don't confirm until two machines have it.
- **At-least-once + idempotency = exactly-once effect:** exactly-once *delivery* across a network is impractical; instead allow duplicates and make the last write ignore them. Know the ordering rule: **side effect first, offset commit second.** The reverse order (commit offset, then write) is at-most-once, which loses data on a crash.
- **Idempotent vs non-idempotent writes (vs Q3):** `INSERT … ON CONFLICT DO NOTHING` can be repeated safely, so the offset can live in Kafka. Q3's `reads = reads + n` can't, so its offset had to be in the same DB transaction.
- **A queue as a shock absorber:** the DB only has to keep up with the average rate; peaks and outages turn into lag. Always be ready to do the catch-up arithmetic (backlog ÷ spare write capacity).
- **Transient vs permanent failures:** retry transient errors forever without moving on (never skip data because the DB is sick); isolate permanent, record-specific errors into a DLQ so one bad record doesn't block a partition.
- **Transactional outbox (sender side):** if the sender writes its own DB and calls us, a crash between the two loses the call. Writing an outbox row in the same local transaction and relaying it later closes that gap. Mentioning it shows you think about the whole path, not just your box.
- **Reconciliation:** the design argues nothing is lost; reconciliation *measures* it. Interviewers at financial firms like hearing this.
- **How to present it:** start with the naive direct insert, name what breaks (bursts, failover, per-row commits), add the log, then walk every hop with the guarantee table in 6.1. Volunteer duplicates (6.2) before being asked.
- **Compared with Q1–Q3:** Q1 was guaranteed fan-out delivery, Q2 low-latency streaming where only the latest value matters, Q3 exactly-once counting. Q6 is the purest form of the durability problem: every single record matters, latency matters less, and the answer is replication + idempotency + reconciliation.
