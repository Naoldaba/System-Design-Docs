# Q25. Reliable, Low-Latency Log Processing Pipeline into a Warehouse

> **The question (from the PDF):** "Given defined input of data (logs) and a defined output (the logs were to be stored in a warehouse after being processed). Design a processing system that has reliability and low latency. The processing also had to be accurate (if a log has reached the warehouse, it must have been processed) to satisfy SLAs."

**Duplicates later in the PDF:** **Q27 "Distributed logging system"** is the same pipeline asked more vaguely (collect logs from many machines, store them, let people query them). Everything Q27 needs is here, plus two extras covered in section 6.7: a **searchable log store** for engineers next to the warehouse, and **retention tiers**. So Q27 is skipped.

**How this differs from Q6 and Q24** (in case the interviewer compares):
- **Q6 (lossless transaction ingest)** was "accept a record, never lose it, write it once". There was no transformation. Q25 adds a **processing stage in the middle**, and the hard part is the guarantee *across* stages: a row in the warehouse must be the processed version, exactly once, never the raw one and never half-processed.
- **Q24 (distributed tracing)** had the same "agent on every host → Kafka" front end, but loss was acceptable and sampling was the point. Here **every log line counts** (SLAs), so nothing is sampled and nothing is dropped silently.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min (collect, buffer, process, load, verify) · deep dive (the end-to-end exactly-once chain, latency vs batching, bad data, falling behind, completeness and reconciliation, reprocessing) 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"The input and output are fixed: logs come in, processed logs land in a warehouse. So the design is the pipe in between, and the three words that matter are reliable, low latency and accurate. I'll read 'accurate' as: nothing reaches the warehouse unprocessed, nothing is lost, and nothing is counted twice, because an SLA report built on the warehouse would be wrong otherwise."*

1. **Collect logs** from the defined sources (application servers writing log files, plus a few services that push logs over HTTP).
2. **Process each log**: parse the raw line into a structured record, validate it, enrich it (for example, add service owner, region, customer tier from reference tables) and normalize it to the warehouse schema.
3. **Load processed logs into the warehouse**, where analysts and SLA reports query them with SQL.
4. **Accuracy guarantee**: a log is visible in the warehouse **only after it has been fully processed**, and each log appears **exactly once**. No loss, no duplicates, no raw rows.
5. **Handle bad logs**: logs that can't be parsed or fail validation are **quarantined, not dropped**, so they can be fixed and replayed.
6. **Report completeness**: consumers of the warehouse can ask "is hour X for source Y complete?" before running their SLA reports.

**Assumptions I'd state and confirm:**
- ~2,000 hosts, ~50 services. **~300K log lines/s average, 1M/s peak**, ~1 KB per raw line → ~300 MB/s average, ~25 TB/day raw (~3–5 TB/day as compressed Parquet in the warehouse).
- "Low latency" = a log is **queryable in the warehouse within ~2 minutes (p99)** of being written. Not sub-second; a warehouse is a batch-friendly sink, and I'd confirm that.
- The warehouse is a lakehouse table (Apache Iceberg on S3, queried with Trino/Spark) or a managed one (Snowflake/BigQuery). What matters is that it supports **atomic commits** of a batch.
- Processing is **per-record** (parse, validate, enrich). No joins across logs or windowed aggregates in the pipeline; those are warehouse queries.

*Out of scope:* dashboards and alerting on logs, full-text search (that's the Q27 extension in 6.7), metrics and tracing (Q24).

## 2. Non-Functional Requirements

| Requirement | Target | Why it matters here |
|---|---|---|
| **Accuracy (exactly-once, processed-only)** | 0 lost, 0 duplicated, 0 unprocessed rows in the warehouse | SLA reports (error rates, uptime, latency per customer) are computed from these rows. A duplicate inflates errors; a lost log hides a breach. |
| **Durability / reliability** | No loss once a log is acknowledged, through any single server, broker or AZ failure | The pipeline is the system of record for SLA evidence. |
| **Low latency** | p99 ~2 min from write to queryable | People react to SLA breaches; a daily batch is too slow. |
| **Throughput and scalability** | 1M lines/s peak, scale by adding partitions and workers | Log volume grows with traffic and with new services. |
| **Availability of ingest** | Sources never block on the pipeline | A logging problem must not slow the applications. |
| **Recoverability** | Replay any time range; reprocess with new logic | Parser bugs happen; we must be able to correct history. |

**Key trade-offs I'd say out loud:**
- **Accuracy beats latency.** When they conflict, I delay a batch rather than publish something unprocessed or duplicated. Exactly-once commits cost latency (we can only make output visible at a checkpoint), which is why the target is ~2 minutes, not seconds.
- **Consistency of each batch, not of the whole table.** Each commit is atomic, but a given hour is only "complete" once late logs are in. So I expose completeness explicitly instead of pretending the table is always complete.

## 3. Core Entities and Data Model (≈4 min)

- **Log source**: a registered producer of logs (service + format). Defines which parser and schema apply.
- **Raw log**: a line exactly as the application wrote it, plus an envelope with where it came from. It gets a **deterministic `log_id`** at collection time. This ID is the backbone of every dedupe step.
- **Processed log**: the structured record that lands in the warehouse.
- **Quarantined log**: a raw log that failed processing, with the reason.
- **Load batch**: one atomic commit to the warehouse, with the Kafka offsets it covers.
- **Completeness record**: per (source, hour) counts that prove nothing was lost.

### `log_id`: the deterministic identity
```
log_id = sha256(source_id || host || file_inode || byte_offset)[0:16]    -- file tailing
log_id = sha256(source_id || client_batch_id || index_in_batch)[0:16]    -- HTTP push
```
The same physical line always gets the same ID, even when the agent re-reads it after a crash. That's what makes retries safe all the way to the warehouse. I don't hash the content, because two identical lines ("GET /health 200") written a millisecond apart are two real events.

### Raw log (Kafka topic `raw-logs`, and archived to S3)
```
key:   source_id + host        -- keeps one host's lines in order within a partition
value: { log_id, source_id, host, file, offset, collected_at, raw_line }
```

### Log sources (Postgres, small)
```sql
CREATE TABLE log_sources (
  source_id         TEXT PRIMARY KEY,         -- 'checkout-api'
  owner_team        TEXT NOT NULL,
  format            TEXT NOT NULL,            -- JSON | NGINX_COMBINED | LOG4J_PATTERN
  parser_version    INT  NOT NULL,            -- which parser build processes it
  schema_version    INT  NOT NULL,            -- warehouse schema it maps to
  sla_minutes       INT  NOT NULL DEFAULT 2,  -- freshness target, drives lag alerts
  enabled           BOOLEAN NOT NULL DEFAULT true
);
```

### Processed logs (warehouse fact table, Iceberg)
```sql
CREATE TABLE warehouse.logs (
  log_id             BINARY(16)   NOT NULL,   -- logical primary key (not enforced by the engine)
  event_time         TIMESTAMP    NOT NULL,   -- from the log line, UTC
  event_date         DATE         NOT NULL,   -- partition column
  source_id          STRING       NOT NULL,
  service            STRING       NOT NULL,
  host               STRING       NOT NULL,
  level              STRING       NOT NULL,   -- INFO | WARN | ERROR
  request_id         STRING,
  customer_id        STRING,
  http_status        INT,
  latency_ms         INT,
  message            STRING,                  -- truncated to 8 KB, PII redacted
  attributes         MAP<STRING,STRING>,
  -- processing lineage: proves every row was processed, and by what
  processor_version  INT          NOT NULL,
  processed_at       TIMESTAMP    NOT NULL,
  load_batch_id      STRING       NOT NULL
)
PARTITIONED BY (event_date, source_id)
SORTED BY (service, event_time);
```
- `processor_version`, `processed_at`, `load_batch_id` are **NOT NULL**. Only the processor sets them, and the loader rejects any record missing them. That makes "every warehouse row was processed" something you can check with a query, not just a promise.
- Partitioned by `event_date` (when it happened), not load time, because SLA reports ask "what happened on Tuesday".
- `log_id` uniqueness isn't enforced by Iceberg, so the pipeline guarantees it (section 6.1) and a daily check verifies it.

### Quarantine (warehouse table, separate from `logs`)
```sql
CREATE TABLE warehouse.quarantined_logs (
  log_id            BINARY(16) NOT NULL,
  source_id         STRING     NOT NULL,
  raw_line          STRING     NOT NULL,
  error_code        STRING     NOT NULL,   -- PARSE_ERROR | MISSING_FIELD | SCHEMA_MISMATCH | TOO_LARGE
  error_detail      STRING,
  processor_version INT        NOT NULL,
  quarantined_at    TIMESTAMP  NOT NULL,
  replayed_at       TIMESTAMP              -- set when fixed and reprocessed
) PARTITIONED BY (days(quarantined_at), source_id);
```

### Load batches (the loader's ledger; stored in the Iceberg snapshot + a Postgres copy)
```sql
CREATE TABLE load_batches (
  load_batch_id   TEXT PRIMARY KEY,               -- 'processed-logs/p17/88410000-88460000'
  topic_partition INT    NOT NULL,
  start_offset    BIGINT NOT NULL,                -- inclusive
  end_offset      BIGINT NOT NULL,                -- exclusive
  row_count       INT    NOT NULL,
  snapshot_id     BIGINT NOT NULL,                -- Iceberg snapshot that committed it
  committed_at    TIMESTAMPTZ NOT NULL,
  UNIQUE (topic_partition, start_offset)
);
```
The source of truth for "which offsets are loaded" is the Iceberg snapshot summary (written in the same atomic commit as the data files). The Postgres copy is for dashboards.

### Completeness (Postgres)
```sql
CREATE TABLE completeness (
  source_id         TEXT NOT NULL,
  hour              TIMESTAMPTZ NOT NULL,         -- event-time hour
  collected_count   BIGINT NOT NULL DEFAULT 0,    -- reported by agents
  processed_count   BIGINT NOT NULL DEFAULT 0,
  quarantined_count BIGINT NOT NULL DEFAULT 0,
  loaded_count      BIGINT NOT NULL DEFAULT 0,    -- counted in the warehouse
  status            TEXT NOT NULL DEFAULT 'OPEN', -- OPEN | COMPLETE | MISMATCH | RESTATED
  closed_at         TIMESTAMPTZ,
  PRIMARY KEY (source_id, hour)
);
```

**Relationships:** a source has many raw logs; each raw log becomes exactly one processed log **or** one quarantined log (never both, never neither); each processed log belongs to one load batch; completeness aggregates all of them per (source, hour).

## 4. API Design (≈3 min)

Most traffic isn't an API call: agents tail files and the warehouse is queried with SQL. The pipeline only needs a handful of endpoints.

### Push ingest (for sources that can't write files)
`POST /v1/logs` — batched, compressed. Needed for serverless functions and appliances.
```json
{ "source_id": "payments-lambda", "client_batch_id": "b-7f3a9c", 
  "logs": [ {"ts": "2026-09-28T12:01:03.114Z", "line": "{\"level\":\"ERROR\",\"msg\":\"card declined\",\"customer_id\":\"c_981\"}"} ] }
```
- `202 Accepted` only **after Kafka acknowledged** with `acks=all`. Retrying the same `client_batch_id` produces the same `log_id`s, so it's safe.
- `400` malformed envelope, `413` batch too large, `429`/`503` with `Retry-After` (client buffers and retries).

### Completeness (for SLA report jobs)
`GET /v1/completeness?source_id=checkout-api&from=2026-09-28T10:00Z&to=2026-09-28T12:00Z`
```json
200 { "hours": [ {"hour": "2026-09-28T10:00Z", "status": "COMPLETE", "collected": 1080211, "loaded": 1080190, "quarantined": 21},
                 {"hour": "2026-09-28T11:00Z", "status": "OPEN",     "collected": 1101553, "loaded": 1101100, "quarantined": 3} ] }
```
The SLA job waits for `COMPLETE` before publishing a monthly number.

### Reprocess a range
`POST /v1/reprocess` — after a parser fix or to replay quarantined logs.
```json
{ "source_id": "checkout-api", "from": "2026-09-27T00:00Z", "to": "2026-09-28T00:00Z",
  "processor_version": 43, "mode": "REPLACE" }
```
`202 { "job_id": "rp_1182" }`, then `GET /v1/reprocess/{job_id}` for progress. `409` if a job already covers that range.

### Source registration (admin)
`PUT /v1/sources/{source_id}` with format, parser version and SLA → `200`. Needed so a new service can onboard without code changes.

All request/response. Nothing needs push to clients.

## 5. High-Level Design (≈13 min)

*"I'll build it as five stages with a durable buffer between each: collect, buffer, process, load, verify. The accuracy rule shapes one decision more than any other: the warehouse loader reads only from a topic that the processor alone writes to, so there's no path for a raw log to reach the warehouse."*

```mermaid
flowchart LR
  subgraph Host["Every app host (x 2,000)"]
    APP["App writes log files"]
    AG["Log agent<br/>tail + checkpoint<br/>log_id = hash(host, inode, offset)"]
    APP --> AG
  end
  PUSH["Push sources"] --> IA["Ingest API"]
  AG -- "batches" --> RAW
  IA -- "acks=all" --> RAW[("Kafka raw-logs<br/>RF 3, 7 days")]
  RAW --> ARCH["Archiver"] --> S3R[("S3 raw archive<br/>(replay forever)")]
  RAW --> PROC["Stream processor (Flink)<br/>parse · validate · enrich<br/>exactly-once"]
  REF[("Reference data<br/>services, customers")] -.-> PROC
  PROC -- "Kafka txn" --> PRO[("Kafka processed-logs")]
  PROC -- "Kafka txn" --> QT[("Kafka quarantine")]
  PRO --> LD["Warehouse loader<br/>1 min micro-batches"]
  QT --> QL["Quarantine loader"]
  LD -- "atomic commit<br/>files + offsets" --> WH[("Warehouse<br/>Iceberg logs")]
  QL --> WHQ[("Warehouse<br/>quarantined_logs")]
  RECON["Reconciler"] -.-> WH
  RECON -.-> CP[("Postgres<br/>completeness")]
  SLA["SLA reports / analysts"] --> WH
  SLA -.-> CP
```

### Components
- **Log agent** (Fluent Bit or Vector) on every host. Tails files, assigns `log_id`, batches and compresses, sends to Kafka, and **checkpoints the file offset only after Kafka acknowledged**. Also reports per-hour line counts per source (for reconciliation).
- **Ingest API.** Stateless, for push sources. Returns 202 only after Kafka acks.
- **Kafka `raw-logs`.** Replication factor 3, `min.insync.replicas=2`, 7-day retention, ~200 partitions. It absorbs bursts and decouples collection from processing. If the processor stops, collection keeps going.
- **Archiver.** Writes `raw-logs` to S3 as hourly compressed files. Kafka keeps 7 days; S3 keeps raw forever (or per policy), so we can reprocess any range.
- **Stream processor** (Flink, one job, parallelism = partitions). Stateless per record: parse by the source's parser, validate against the schema, enrich from reference data cached in memory, redact PII, stamp `processor_version` and `processed_at`. Writes good records to `processed-logs` and bad ones to `quarantine`, **both in one Kafka transaction** tied to its checkpoint.
- **Kafka `processed-logs` and `quarantine`.** Consumers read with `isolation.level=read_committed`, so they never see output from an uncommitted (possibly rolled-back) processor transaction.
- **Warehouse loader.** Consumes `processed-logs`, writes Parquet files every ~60 s (or 256 MB), and commits them to Iceberg **together with the offsets they cover** in one atomic snapshot.
- **Reconciler.** Every few minutes, compares counts at each stage per (source, hour) and marks hours `COMPLETE` or `MISMATCH`.

### Workflow A: a log line is collected
1. `checkout-api` on host `ip-10-2-3-4` appends a line to `/var/log/checkout/app.log`.
2. The agent reads it at byte offset 88,213,004 of inode 5512 and computes `log_id = hash('checkout-api', host, 5512, 88213004)`.
3. It batches ~1,000 lines or 200 ms, compresses (zstd), and produces to `raw-logs` with key `checkout-api|ip-10-2-3-4` and `acks=all`, producer idempotence on.
4. Only after the ack does it save the checkpoint `{inode: 5512, offset: 88214110}` to local disk. A crash before that means those lines are re-read and re-sent with the **same `log_id`s**: duplicates are possible here, loss isn't.
5. If Kafka is unreachable, the agent keeps reading files lazily; the files on disk are the buffer. Log rotation keeps rotated files until the agent has checkpointed past them (e.g. keep 24 h). The app never blocks.

### Workflow B: processing (exactly-once)
1. Flink reads `raw-logs` partitions. For each record: look up `log_sources[source_id]` → parser; parse; validate required fields and types; enrich (`service`, `owner_team`, `customer_tier`) from in-memory reference tables; redact; truncate `message`; stamp `processor_version = 42`, `processed_at = now()`.
2. **Dedupe on `log_id`**: Flink keeps a keyed state of `log_id`s seen in the last ~1 hour (RocksDB state, TTL 1 h). A re-sent line from an agent crash is dropped here. (A duplicate older than an hour is caught by the loader's safety net, section 6.1.)
3. Valid records → `processed-logs`; invalid → `quarantine` with an `error_code`. Every raw log goes to **exactly one** of the two.
4. Every 30 s Flink takes a **checkpoint**: it snapshots its input offsets and dedupe state, and **commits the Kafka transaction** that contains all output since the last checkpoint. Output and input offsets move together, atomically.
5. If a Flink task crashes, the job restarts from the last checkpoint: offsets rewind, dedupe state rewinds, and the uncommitted transaction is aborted. Consumers never saw it (`read_committed`), so re-processing it creates no duplicates.

### Workflow C: loading into the warehouse
1. The loader, one instance per group of `processed-logs` partitions, reads committed records and writes Parquet files to the table's S3 location, grouped by `event_date` and `source_id`.
2. Every 60 s (or 256 MB), it does **one Iceberg commit**: add the new data files and write `{partition: 17, end_offset: 88460000}` into the snapshot summary. The commit is atomic: queries see all of the batch or none of it.
3. On start or after a crash, the loader reads the **last committed snapshot's offsets** and resumes from there. Files written but not committed are orphans, invisible to queries, cleaned up later. So a batch is never loaded twice and never half-loaded.
4. It records the batch in `load_batches` (for dashboards) and adds `loaded_count` per (source, hour) to `completeness`.

### Workflow D: reconciliation and completeness
1. Agents report `collected_count` per (source, hour); the processor emits `processed_count` and `quarantined_count` per (source, hour) as metrics records; the reconciler runs `SELECT source_id, date_trunc('hour', event_time), count(*) FROM logs ... GROUP BY 1, 2` for recent hours (cheap on Iceberg metadata + small partitions).
2. An hour becomes **`COMPLETE`** when the pipeline's event-time watermark has passed `hour + 15 min` (late-data allowance) **and** `collected = loaded + quarantined`.
3. If counts don't match after a grace period → **`MISMATCH`**, alert the on-call with the source and hour. The raw archive has the answer: diff `log_id`s for that source-hour between S3 raw and the warehouse.
4. SLA jobs poll `GET /v1/completeness` and only publish numbers for `COMPLETE` hours.

### Workflow E: a bad log is fixed and replayed
1. A new release of `checkout-api` changes its timestamp format; Flink quarantines its logs with `PARSE_ERROR`. Quarantine rate for that source jumps → alert to the owning team.
2. Engineers ship parser version 43. `POST /v1/reprocess {source_id, from, to, mode: "QUARANTINE_ONLY"}`.
3. A batch Flink job reads those `quarantined_logs` rows (they carry `raw_line` and `log_id`), processes them with v43 and writes them through the same loader path. Because the `log_id` is unchanged, they're not duplicates of anything; `completeness` for those hours moves from `MISMATCH`/`OPEN` to `COMPLETE`, and the quarantine rows get `replayed_at`.

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

### 6.1 The accuracy guarantee is a chain: every hop must hold it
**Problem.** "Exactly once, processed only" isn't one feature; it's a property of the whole path. Any hop that retries without being idempotent adds duplicates; any hop that acknowledges before it's durable loses logs; any path around the processor lets raw data in.

**Solution: at-least-once delivery everywhere, made exactly-once by identity and atomic commits.**

| Hop | Delivery | Why no loss | Why no duplicate |
|---|---|---|---|
| File → agent → `raw-logs` | at-least-once | checkpoint only after `acks=all` | deterministic `log_id` so repeats are recognizable |
| `raw-logs` → Flink → `processed-logs` | exactly-once | offsets in checkpoint | Kafka transaction commits output + offsets together; `log_id` dedupe state drops agent repeats |
| `processed-logs` → Iceberg | exactly-once | resume from committed offsets | files + offsets in one atomic snapshot |
| Safety net | daily | reconciliation counts | daily job: `log_id` duplicates per `event_date` must be 0; if not, `MERGE`-dedupe that partition and alert |

**"Processed only" is structural, not procedural.** The loader's only input is `processed-logs`; only the Flink job has write ACLs to it; the loader rejects records without `processor_version`; and `read_committed` means half-finished processor output is never visible. There's simply no path for a raw line to reach `warehouse.logs`.

**Why it fits.** Each mechanism is standard (Flink's two-phase commit Kafka sink, Iceberg's atomic snapshot commit), so I'm not building a distributed transaction myself. The cost is latency: output becomes visible only at checkpoints and commits.

**Alternative.** Skip `processed-logs` and have Flink write to Iceberg directly with its two-phase-commit Iceberg sink (commit on checkpoint). One less hop and lower cost. I'd keep the topic because it decouples processing from the warehouse (a warehouse outage doesn't stall processing), and other consumers, like the Q27 search store, can read processed logs too. With a single sink, the direct write is a fine choice.

### 6.2 Low latency vs exactly-once vs small files
**Problem.** Exactly-once means output appears only at commit points. Frequent commits give low latency but create many small Parquet files, which make warehouse queries slow and metadata heavy.

**Latency budget (p99):**

| Stage | Budget |
|---|---|
| Agent batching + send | ~1 s |
| Kafka + Flink processing | ~1 s |
| Wait for Flink checkpoint (30 s interval) | up to 30 s |
| Loader micro-batch (60 s) + Iceberg commit | up to 70 s |
| **Total** | **~100 s, under the 2-minute target** |

**Solution.** 30 s checkpoints and 60 s loader batches, then an **hourly compaction job** that rewrites the last hour's small files into ~512 MB files (an Iceberg `rewrite_data_files` commit; queries keep working during it). Files are grouped by `(event_date, source_id)` so each commit touches few partitions.

**Trade-off.** Halving latency (15 s checkpoints, 30 s loads) doubles commits and small files, and each Kafka transaction has overhead. If the requirement becomes "seconds", the warehouse is the wrong sink for that path: I'd add a real-time store (ClickHouse, or the search store in 6.7) fed from `processed-logs`, and keep the warehouse at minutes.

### 6.3 Bad data: quarantine, don't drop, don't block
**Problem.** Some logs will be malformed: a new log format, a truncated line, a huge stack trace. Dropping them breaks "no loss"; retrying them forever blocks the partition (a poison pill).

**Solution.**
- Each raw log gets **one attempt** by the current processor version. Parse or validation failure → `quarantine` with `error_code`, in the same transaction as the good output. The partition keeps moving.
- Per-source **quarantine rate** metric; alert the owning team when it jumps (usually a format change).
- **Schema evolution**: sources declare `schema_version`; adding a nullable column to the warehouse table is a metadata-only Iceberg change. A breaking change needs a new parser version before deploy.
- Oversized lines are truncated with `message_truncated = true` in attributes rather than rejected, since the rest of the record is still valid.
- **Transient errors are different** (reference data service down): those must not quarantine. Reference data is cached in Flink memory and refreshed every minute; if it's stale, we process with the stale copy and log the version used. If a truly required dependency is down, the job pauses (backpressure), never quarantines good data.

**Why it fits.** Quarantine keeps the invariant "every raw log becomes exactly one processed or one quarantined record", which is what reconciliation checks.

### 6.4 A consumer falls behind, or traffic spikes 3×
**Problem.** A spike or a slow warehouse makes lag grow, and the latency SLA is missed.

**Solution.**
- **Kafka is the shock absorber.** 7 days of retention means a slow stage never loses data; it just gets later. Agents are also buffered by the log files themselves.
- **Scale by partitions.** 200 partitions → Flink parallelism up to 200 and loader instances up to 200. Processing is per record and stateless except for dedupe state, so it scales linearly. I size partitions for ~3× peak so we can add workers without repartitioning.
- **Lag alert tied to the SLA**: alert when *event-time lag* (now minus the oldest unloaded event) passes 50% of `sla_minutes`, not on raw offset counts.
- **Warehouse down**: the loader pauses and retries commits; Flink keeps processing into `processed-logs`; nothing is lost; when it recovers, the loader commits larger batches to catch up.
- **Priority for SLA sources**: if a few sources carry hard SLAs, give them their own topic and loader so a noisy debug-log source can't delay them. I'd do this only if lag actually shows up.
- **Hot key**: one chatty host floods a partition. The key is `source_id + host`, so one host maps to one partition; if a host is extreme, add a salt suffix (ordering per host isn't needed for correctness, because `event_time` is in the record).

### 6.5 Completeness: late logs and "is this hour done?"
**Problem.** A host that was offline for 3 hours sends yesterday's logs today. The warehouse table is correct row by row, but an SLA report that ran at 10:05 for the 9:00 hour may have missed them.

**Solution.**
- Partition by **event time**, so late logs land in the right hour.
- An hour is `COMPLETE` only when the watermark passed plus a 15-min grace **and** counts reconcile. Reports use only complete hours.
- Agents that were offline report their counts late too, so an offline host shows up as a count mismatch, not as a silent gap. Hosts that report nothing at all are caught by a heartbeat check (expected hosts vs reporting hosts).
- If late logs arrive for a `COMPLETE` hour, they're loaded normally, the hour becomes **`RESTATED`**, and downstream reports for that hour are flagged to rerun. This is honest: SLA numbers can change, and we say when.

**Trade-off.** A longer grace window means fewer restatements but later "complete" signals. 15 minutes covers normal delays; restatement covers the rest.

### 6.6 Reprocessing history
**Problem.** A parser bug put wrong values in `http_status` for three days. Accuracy requires fixing history, without a window where rows are missing or doubled.

**Solution.**
1. Fix the parser (version 43). `POST /v1/reprocess {mode: "REPLACE", from, to}`.
2. A **batch** Flink/Spark job reads the **S3 raw archive** for that range (Kafka may no longer have it), processes with v43 and writes files for the affected `(event_date, source_id)` partitions.
3. One Iceberg **`overwrite` commit per partition** swaps old files for new ones atomically. Queries see either the old or the new version, never a mix. Iceberg's snapshot history keeps the old version for rollback.
4. Because `log_id`s are deterministic, counts must match exactly; the job verifies `count(old) = count(new) + newly_quarantined` before committing.

**Why the raw archive matters.** Without the unprocessed original, a processing bug is permanent. It's the cheapest insurance in the design.

**Determinism.** Enrichment from reference data can change over time (a customer changes tier). For replays to be exact, the processor enriches with the reference data **as of `event_time`** (reference tables keep `valid_from`/`valid_to`), not "whatever is current".

### 6.7 Covering Q27: a distributed logging system
Q27 asks for "a distributed logging system", which is this pipeline plus what engineers need day to day:
- **Search for engineers.** A second consumer of `processed-logs` indexes into a search store (OpenSearch, or ClickHouse with a token index) partitioned by day, kept **7–14 days hot**. API: `GET /v1/logs/search?q="card declined"&service=payments&level=ERROR&from=..&to=..&cursor=..`. It's idempotent on `log_id` (the document ID), so replays are safe. Logs appear in search within seconds, because it doesn't wait for warehouse batches.
- **Retention tiers.** Hot search 14 days → warehouse (Parquet) 13 months for analysis and SLA → S3 raw archive in cold storage (Glacier) per compliance. Each tier is a different cost and query speed.
- **Tail/live view** (`kubectl logs -f` for the fleet): a WebSocket that filters `processed-logs` for one service; best effort.
- **Volume control.** In Q27 the interviewer usually asks about cost; answers: per-service quotas at ingest, drop DEBUG in production by default, and index only allow-listed fields.

| | Q6 lossless ingest | Q24 distributed tracing | Q25 log pipeline (+Q27) |
|---|---|---|---|
| Unit | Transaction record | Span, grouped per trace | Independent log line |
| Transformation | None (validate only) | Sample per trace | Parse, validate, enrich per record |
| Loss allowed? | No | Yes, small | No |
| Duplicates allowed? | No (PK dedupe) | Harmless overwrite | No (log_id + atomic commits) |
| Key guarantee | Ack after durable write | Never slow the services | Processed-only, exactly once, provable completeness |
| Sink | OLTP Postgres | Cassandra + ClickHouse | Iceberg warehouse (+ search store for Q27) |

---

## 7. Interviewer Follow-ups

**1. "How do you guarantee a log in the warehouse was processed?"**
*Testing:* whether the guarantee is structural or just hoped for.
*Answer:* There's only one path in: the loader reads only `processed-logs`, only the processor can write that topic, and it reads with `read_committed`, so uncommitted output from a crashed processor is invisible. Every row carries NOT NULL `processor_version` and `processed_at`, which the loader checks, and I can prove it with a query. Raw data lives in a different topic and bucket that the warehouse loader has no access to.

**2. "The Flink job crashes halfway through a batch. What does the warehouse see?"**
*Testing:* exactly-once mechanics.
*Answer:* Nothing from that half-batch. Flink's output since the last checkpoint is in an open Kafka transaction; the crash aborts it. On restart, Flink rewinds input offsets and dedupe state to the checkpoint and reprocesses. The loader only ever read committed records. Same idea one hop later: if the loader crashes after writing Parquet files but before the Iceberg commit, those files are orphans and the loader restarts from the offsets in the last snapshot.

**3. "An agent crashes and resends 10 minutes of logs."**
*Testing:* idempotency at the edge.
*Answer:* They carry the same `log_id`s because the ID comes from host, inode and byte offset, not from the time of sending. Flink's dedupe state (last hour of IDs per key) drops them. If the resend is older than an hour (a host offline for a day), it can pass Flink; the daily duplicate check on `log_id` per `event_date` catches it and a `MERGE` dedupes that partition. In practice the offset checkpoint makes resends small, seconds rather than hours.

**4. "Traffic triples during a big incident, which is exactly when people need the logs."**
*Testing:* scaling and priorities under load.
*Answer:* Kafka takes the burst; the agents' files buffer if even Kafka is slow, so apps never block. Flink and the loader are sized for 3× by partition count and autoscale on event-time lag. If we still fall behind, the SLA sources on their own topic keep their latency, and ERROR logs can be prioritized in the search path. Latency degrades, accuracy doesn't: nothing is dropped, everything lands late.

**5. "Why not just write raw logs to the warehouse and process them with SQL (ELT)?"**
*Testing:* ETL vs ELT judgment.
*Answer:* ELT is simpler and often right for analytics. But this question's rule is that a log in the warehouse must already be processed, and raw rows would be queryable by someone. It also pushes parsing of 1M lines/s into warehouse compute every few minutes, which is expensive and slow. Stream processing gives per-record validation and quarantine before landing. I do keep the raw data, just in S3, outside the warehouse.

**6. "The requirement changes: dashboards need logs within 5 seconds."**
*Testing:* adapting to a latency change.
*Answer:* The warehouse commit cadence can't reasonably go that low (small files, commit overhead). I'd add a real-time sink reading `processed-logs` (ClickHouse or the search store), where rows appear within a few seconds; the warehouse stays the accurate, complete system of record at ~2 minutes. The real-time view is labelled "provisional" until the hour is complete.

**7. "An SLA report says 99.95% availability last month. How do you know no logs were missing?"**
*Testing:* verifiability of accuracy.
*Answer:* The completeness table: for every (source, hour), agent-reported line counts equal loaded plus quarantined, and every expected host reported. The report only uses `COMPLETE` hours and lists any `RESTATED` or `MISMATCH` hours. Quarantined logs are counted and inspectable, not silently lost; if the quarantine rate for a source is non-zero, the report says so.

**8. "A parser bug corrupted three days of data. Fix it."**
*Testing:* reprocessing and atomic replacement.
*Answer:* Ship the fixed parser, run a batch reprocess from the S3 raw archive for those days, and replace each affected `(event_date, source_id)` partition with one atomic Iceberg overwrite commit. Same `log_id`s, so counts must match before commit. Enrichment uses reference data as of event time, so the replay is deterministic. Downstream reports for those days are flagged as restated.

---

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** a **log agent per host** that tails files and assigns a deterministic `log_id`; an **Ingest API** for push sources; **Kafka `raw-logs`** (RF 3, 7 days) plus an **S3 raw archive**; a **Flink processor** that parses, validates, enriches and dedupes, writing to `processed-logs` or `quarantine` in **one Kafka transaction per checkpoint**; a **warehouse loader** committing micro-batches to **Iceberg** with offsets in the same snapshot; a **reconciler** that marks hours complete.
- **Storage decisions:** **Iceberg** `logs` table partitioned by `(event_date, source_id)` with NOT NULL processing lineage columns; `quarantined_logs` beside it; Kafka as the durable buffer; S3 raw archive for replay; small **Postgres** tables for sources, load batches and completeness. (Plus a search store for Q27.)
- **Critical data flow:** line written → agent assigns `log_id`, sends with `acks=all`, then checkpoints → Flink processes, commits output and offsets together every 30 s → loader reads committed records, commits Parquet files + offsets atomically every 60 s → reconciler checks counts → hour marked `COMPLETE` → SLA reports.
- **Main trade-offs:**
  1. **Exactly-once commits over lowest latency:** output is visible only at checkpoints and commits, giving ~100 s p99 instead of seconds, in exchange for no duplicates and no half-processed data.
  2. **Quarantine instead of drop or retry forever:** keeps partitions moving and the "one raw log → exactly one output" invariant, at the cost of a fix-and-replay workflow.
  3. **Explicit completeness instead of pretending the table is always complete:** reports wait for `COMPLETE` hours and restatements are visible.
- **Biggest bottleneck:** sustained throughput at peak (1M lines/s) while keeping commit points frequent. Addressed with partitioned, stateless processing that scales horizontally, Kafka as a 7-day buffer, micro-batching with hourly compaction, and event-time lag alerts tied to each source's SLA.

---

## Learning Notes (concepts worth being able to explain)

- **Exactly-once = at-least-once + idempotence or atomic commit.** No network gives exactly-once delivery. What you build is "retries are safe": a deterministic ID so repeats are recognized, or a transaction so output and progress (offsets) commit together.
- **Deterministic IDs.** `hash(host, inode, offset)` identifies a physical line; the same line always gets the same ID. Content hashes don't work because identical lines are distinct events.
- **Kafka transactions and `read_committed`.** A producer writes to several topics and commits consumer offsets in one transaction; readers with `read_committed` never see aborted writes. Flink's Kafka sink uses this as a two-phase commit tied to checkpoints.
- **Flink checkpoint.** A consistent snapshot of input offsets and operator state across the whole job. On failure, everything rewinds to the snapshot together.
- **Iceberg atomic commit.** A table is a pointer to a snapshot (a list of files). A commit swaps the pointer, so a batch of many files appears all at once. Storing the Kafka offsets in the snapshot makes "data loaded" and "offset advanced" one event.
- **Event time vs processing time, watermarks.** Partition and reason by when the log happened; the watermark is the pipeline's estimate of "no more logs older than this are coming", used to close hours.
- **Reconciliation.** Accuracy you can prove: count at every stage, per source and hour, and compare. Same idea as Q6's reconciliation runs, applied across a multi-stage pipeline.
- **Compared with earlier questions:** Q3 and Q7 committed aggregates and Kafka offsets in one DB transaction; here the same idea is applied twice, in Kafka (Flink transactions) and in the warehouse (offsets in the Iceberg snapshot). Q6 had one hop to protect; Q25 has four, and the guarantee is only as strong as the weakest one.
