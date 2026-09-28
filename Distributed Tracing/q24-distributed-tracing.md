# Q24. Distributed Tracing System That Scales

> **The question (from the PDF):** "Building a distributed tracing system that scales."

**Duplicates later in the PDF:** none. Q27 (distributed logging) and Q25 (log processing pipeline) share the ingest shape (agent on each host → collectors → Kafka → store), but they store independent log lines. Tracing is different because the unit you care about is a **trace**: spans from dozens of machines that must be grouped by `trace_id`, sampled as a whole, and shown as one tree. A short comparison is at the end of section 6.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min (instrument and propagate, collect, sample, store, query) · deep dive (overhead on services, head vs tail sampling, tail sampler state and recovery, storage and search, clock skew and broken traces) 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"The question is one line, so I'll pin down what 'a tracing system' means: something like Dapper, Jaeger or Zipkin. Engineers use it to see where time went in one request that crossed many services, and to find the slow or failing requests."*

1. **Instrument services and propagate context.** Each service records **spans** (one unit of work: an HTTP handler, a DB query, a Kafka publish) and passes the trace context to the next service over HTTP, gRPC and message queues, so all spans of one request share a `trace_id`.
2. **Collect spans** from thousands of services and hosts, and **assemble them into traces**.
3. **View a trace by `trace_id`**: the full tree as a waterfall (which call, how long, which failed, with attributes like `http.status_code`).
4. **Search traces**: by service, operation, time range, minimum duration, error status and a few indexed tags (for example, `customer_id`), returning a list of matching traces.
5. **Sampling**: we can't keep every request, so the system decides what to keep, and it **always keeps errors and very slow requests**.

**Assumptions I'd state and confirm:**
- Internal, company-wide system: ~2,000 services on ~50K hosts, polyglot (Java, Go, Python). We ship an SDK per language (in practice OpenTelemetry) and a small agent per host.
- Scale: ~**500K requests/s** at the edge, ~**20 spans per request** → **~10M spans/s** produced, ~400 bytes per span.
- Retention **7 days** for sampled traces. Traces are for debugging, not billing or audit, so losing a small fraction is acceptable.
- A trace appears in the UI within **about a minute** of the request finishing.

*Out of scope:* metrics and logs products (I'll mention how traces link to them), alerting, a full APM with profiling, multi-tenant billing.

## 2. Non-Functional Requirements

| Requirement | Target | Why it matters here |
|---|---|---|
| **Near-zero overhead on services** | < 1% CPU, ~no added latency, **never block or fail a request** | Tracing sits inside every production request. If the tracing backend is down, checkout must still work. |
| **High write throughput** | ~10M spans/s ingest (~4 GB/s raw), bursts 2× | It's a write-heavy system: huge writes, very few reads (engineers debugging). |
| **Horizontal scalability** | Every tier scales by adding nodes | Traffic and the number of services only grow. |
| **Availability over consistency** | Best effort; small loss OK, no big gaps | A missing span is annoying; a stalled service is an outage. |
| **Freshness** | Trace searchable in ~1 min | Used during incidents. |
| **Query latency** | Trace by ID < 1 s; search < 3 s over 7 days | Interactive debugging. |
| **Cost** | Store ~5% of traces, but the right 5% | Storing 10M spans/s for 7 days is ~2.4 PB before replication. Sampling is the main cost lever. |

**Key trade-off I'd say out loud:** the services' health beats the tracing data. Everywhere in the path, when something is full, we **drop spans and count the drops** rather than block. And cost versus usefulness: we can afford to keep only a few percent, so the whole design is about keeping the *interesting* few percent, which pushes me toward **tail-based sampling**.

## 3. Core Entities and Data Model (≈4 min)

- **Trace**: one end-to-end request. It isn't stored as its own row; it's the set of spans with the same `trace_id` (16 random bytes, generated at the entry point).
- **Span**: one timed operation in one service. It has its own `span_id` (8 bytes) and a `parent_span_id`, which makes the tree.
- **Trace context**: what travels between services: `trace_id`, current `span_id`, and a sampled flag. Standard W3C header:
  `traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01`
- **Trace index row**: a small summary per (trace, service, operation) for search.
- **Sampling policy**: the rules the tail sampler applies.

### Span store (Cassandra; Bigtable/ScyllaDB are equivalent)
The only read pattern is "give me all spans of this trace", so the partition key is `trace_id`.

```sql
CREATE TABLE spans (
  trace_id        BLOB,         -- 16 bytes, partition key: whole trace in one partition
  span_id         BLOB,         -- 8 bytes, clustering key
  parent_span_id  BLOB,         -- NULL for the root span
  service         TEXT,         -- 'checkout'
  operation       TEXT,         -- 'POST /orders'
  kind            TINYINT,      -- SERVER, CLIENT, PRODUCER, CONSUMER, INTERNAL
  start_time_us   BIGINT,       -- epoch microseconds, host clock
  duration_us     BIGINT,
  status          TINYINT,      -- UNSET, OK, ERROR
  host            TEXT,
  attributes      MAP<TEXT,TEXT>,  -- http.status_code, db.statement (scrubbed), ...
  events          BLOB,         -- compressed list of timestamped events / exception stack
  PRIMARY KEY ((trace_id), span_id)
) WITH default_time_to_live = 604800            -- 7 days
  AND compaction = {'class': 'TimeWindowCompactionStrategy',
                    'compaction_window_unit': 'DAYS', 'compaction_window_size': 1};
```
- `(trace_id, span_id)` is unique, so a replayed write is an idempotent overwrite.
- TTL + time-window compaction: whole SSTables expire together, so deletes cost nothing. Data is write-once, never updated.

### Trace index (ClickHouse, columnar)
Search needs filters on service, operation, time, duration, error and tags. Indexing every span would cost as much as storing it, so I index **one row per (trace, service, operation)**, about 8 rows per trace instead of 20 spans with full attributes.

```sql
CREATE TABLE trace_index (
  service           LowCardinality(String),
  operation         LowCardinality(String),
  start_time        DateTime64(6),       -- start of this service's first span in the trace
  trace_id          FixedString(16),
  duration_us       UInt64,               -- longest span of this (service, operation) in the trace
  trace_duration_us UInt64,               -- root span duration
  root_service      LowCardinality(String),
  root_operation    LowCardinality(String),
  has_error         UInt8,
  span_count        UInt32,               -- spans of the whole trace
  sample_reason     LowCardinality(String), -- 'error' | 'slow' | 'baseline' | 'debug' | 'rare'
  tag_keys          Array(LowCardinality(String)),  -- allow-listed tags only
  tag_values        Array(String)
) ENGINE = ReplacingMergeTree
PARTITION BY toDate(start_time)
ORDER BY (service, operation, start_time, trace_id)
TTL toDateTime(start_time) + INTERVAL 7 DAY;
```
- The sort key matches the common query ("service X, operation Y, last hour") so ClickHouse reads a narrow range.
- `ReplacingMergeTree` on the sort key collapses duplicate rows from replays.
- Tags are **allow-listed** (`http.status_code`, `customer_id`, `region`, `version`...). Indexing arbitrary tags explodes cardinality and cost.
- A materialized view keeps `service_operations(service, operation, last_seen)` for the UI dropdowns.

### Sampling policies (Postgres, tiny)
```sql
CREATE TABLE sampling_policies (
  policy_id    BIGSERIAL PRIMARY KEY,
  service      TEXT NULL,          -- NULL = applies to all services
  operation    TEXT NULL,
  policy_type  TEXT NOT NULL,      -- ERROR | LATENCY | PROBABILISTIC | RATE_LIMIT | ATTRIBUTE
  params       JSONB NOT NULL,     -- {"threshold_ms": 800} or {"rate": 0.01}
  priority     INT NOT NULL,
  enabled      BOOLEAN NOT NULL DEFAULT true,
  updated_at   TIMESTAMPTZ NOT NULL
);
CREATE INDEX ON sampling_policies (service, operation);
```
Samplers cache it and refresh every 30 s. It changes a few times a day, so Postgres is plenty.

**Relationships:** a trace has 1..N spans (same `trace_id`); a span has 0..1 parent span; a trace has 1..N index rows (one per service/operation it touched); policies are matched by service/operation.

## 4. API Design (≈3 min)

### Span ingest (agent → collector)
`POST /v1/traces` — OTLP over gRPC or HTTP, protobuf, **batched and compressed**. Needed because this is how spans enter the system.
```json
{ "resource": {"service": "checkout", "host": "ip-10-2-3-4", "version": "2026.09.1"},
  "spans": [
    {"trace_id": "4bf92f35...e4736", "span_id": "00f067aa0ba902b7", "parent_span_id": "a1b2c3d4e5f60718",
     "name": "POST /orders", "kind": "SERVER", "start_time_us": 1790000000123456, "duration_us": 84210,
     "status": "ERROR", "attributes": {"http.status_code": "500", "customer_id": "c_981"}}
  ] }
```
- `200` accepted (written to Kafka), `400` malformed batch (dropped, counted), `429` or `503` with `Retry-After`: back off (the agent buffers, then drops oldest).

### Get a trace
`GET /api/traces/{trace_id}` — the waterfall view. Also the target of "trace ID in the log line" and "exemplar on the latency graph" links.
```json
200 { "trace_id": "4bf92f35...e4736", "duration_us": 912000, "span_count": 23, "services": ["gateway","checkout","payments"],
      "spans": [ {"span_id": "...", "parent_span_id": null, "service": "gateway", "operation": "POST /api/checkout",
                  "start_offset_us": 0, "duration_us": 912000, "status": "OK", "attributes": {...}},
                 ... ],
      "warnings": ["clock skew adjusted on 2 spans", "1 span has a missing parent"] }
```
- `404` not found: never sampled, still being assembled (< 1 min), or older than 7 days.

### Search traces
`GET /api/traces?service=payments&operation=POST%20/charge&min_duration_ms=500&error=true&tag=region:eu-west&start=2026-09-28T10:00Z&end=2026-09-28T11:00Z&limit=20`
```json
200 { "traces": [ {"trace_id": "...", "root": "gateway POST /api/checkout", "start_time": "2026-09-28T10:14:03.512Z",
                   "duration_ms": 1240, "span_count": 31, "has_error": true, "sample_reason": "error"} ],
      "next_cursor": "..." }
```
- `400` if the time range is over 7 days or has no service (unbounded scans are refused).

### Services and operations (UI dropdowns)
`GET /api/services` and `GET /api/services/{service}/operations`.

### Sampling policies (admin)
`PUT /api/sampling-policies/{id}` with `{ "service": "payments", "policy_type": "LATENCY", "params": {"threshold_ms": 800}, "priority": 10 }` → `200`. Lets a team say "keep all `payments` requests slower than 800 ms".

Everything is request/response. The UI doesn't need push; an engineer searches, clicks, reads.

## 5. High-Level Design (≈13 min)

*"The path has five stages: instrument in-process, ship off the host, buffer, decide what to keep, then store and query. I'll draw it left to right."*

```mermaid
flowchart LR
  subgraph Host["Every host (x 50K)"]
    SVC["Service + tracing SDK<br/>(spans, context propagation)"]
    AG["Host agent<br/>(batch, compress, buffer)"]
    SVC -- "localhost gRPC" --> AG
  end
  AG -- "OTLP batches" --> LB["Load balancer"]
  LB --> COL["Collectors (stateless)<br/>validate, scrub PII, quotas"]
  COL -- "key = trace_id" --> K[("Kafka: spans<br/>~1 GB/s compressed, 6 h")]
  K --> TS["Tail samplers<br/>buffer per trace, decide"]
  PG[("Postgres<br/>sampling_policies")] -.-> TS
  TS -- "kept spans" --> CS[("Cassandra<br/>spans by trace_id, TTL 7d")]
  TS -- "index rows" --> CH[("ClickHouse<br/>trace_index")]
  UI["Trace UI / engineers"] --> Q["Query Service"]
  Q -- "search" --> CH
  Q -- "trace by id" --> CS
```

### Components
- **Tracing SDK (in each service).** Starts a span on each incoming request, reads or creates the trace context, injects it into outgoing HTTP/gRPC headers and Kafka message headers, records spans into a **bounded in-memory queue**, and exports asynchronously in batches. Never blocks the request.
- **Host agent (daemon or sidecar).** Receives spans on localhost, adds host metadata, batches, compresses, retries to collectors, buffers briefly (memory + small disk), drops oldest when full.
- **Collectors.** Stateless behind a load balancer. Validate, cap attribute sizes, **scrub PII** (redaction rules), enforce **per-service quotas**, and produce to Kafka **keyed by `trace_id`** so all spans of a trace land on one partition.
- **Kafka `spans` topic.** Absorbs bursts, decouples ingest from storage, allows replay after a sampler crash. ~6 h retention.
- **Tail samplers.** Consumer group over `spans`. Each holds the traces of its partitions in memory until the trace looks complete, applies policies, writes kept spans and index rows, drops the rest.
- **Cassandra span store.** All spans of a kept trace in one partition. ~500K spans/s written.
- **ClickHouse trace index.** Columnar store for search. ~200K rows/s.
- **Query Service + UI.** Search → trace IDs → fetch trace → build tree, adjust clock skew → render waterfall.

### Workflow A: a request is traced across services
1. A request hits the **gateway** with no `traceparent`. The SDK generates `trace_id` and a root `span_id`, and makes the **head decision** (sampled flag; default 1 for most traffic, 0 for health checks and a few huge-volume endpoints).
2. The gateway calls **checkout** with `traceparent: 00-<trace_id>-<gateway_span_id>-01`. Checkout's SDK starts a SERVER span whose `parent_span_id` = the gateway's CLIENT span.
3. Checkout publishes an `OrderPlaced` message to Kafka with `traceparent` in the **message headers**. Later, **payments** consumes it and starts a CONSUMER span with that parent. Async hops stay in the same trace.
4. Each span, when it ends, goes into its SDK's queue with `trace_id, span_id, parent_span_id, service, operation, start_time_us, duration_us, status, attributes`.
5. The service writes `trace_id` into its **log lines** too, so logs and traces link both ways.

### Workflow B: spans leave the host
1. The SDK exporter flushes every 1 s or every 512 spans to the local agent over localhost gRPC. If the queue is full (agent down), new spans are **dropped and counted** (`spans_dropped_total`).
2. The agent batches across all services on the host, compresses (zstd, ~4×) and sends to a collector. On `429/503` it backs off; its buffer holds a few minutes, then drops oldest.
3. The collector validates, truncates oversized attributes, redacts, checks the service's quota (token bucket), and produces to Kafka with **key = `trace_id`**, `acks=all`. It returns `200` only after Kafka acks, so the agent retries anything unacknowledged.

### Workflow C: tail sampling and storage
1. A sampler consumes its partitions and appends each span to an in-memory **trace buffer** keyed by `trace_id` (spans, first Kafka offset, last-seen time, running flags: has_error, root duration).
2. A trace is **decided** when no new span has arrived for **30 s** (inactivity timeout; there is no reliable "trace finished" signal), or when it hits the hard caps (2 min age or 10K spans).
3. Policies in priority order: debug flag → **keep**; any span `status = ERROR` → keep (`error`); root duration over the operation's threshold → keep (`slow`); rare operation (seen < N times this hour) → keep (`rare`); otherwise **probabilistic baseline**: keep if `hash(trace_id) < rate` (~1–2%) → `baseline`. Else drop.
4. Kept: batch-insert the spans into Cassandra `spans`, and insert one `trace_index` row per (service, operation) into ClickHouse. Remember `trace_id` in a **kept-traces cache** (10 min) for late spans.
5. Dropped: free the memory. Nothing is written.
6. Commit Kafka offsets up to the **low watermark**: the smallest first-offset of any trace still in the buffer (section 6.3).

### Workflow D: view a trace
1. The engineer clicks a trace or pastes an ID from a log line. `GET /api/traces/{id}`.
2. Query Service reads the one Cassandra partition `WHERE trace_id = ?` (a single-partition read, ~5–20 ms).
3. It builds the tree from `parent_span_id`, **adjusts clock skew** (a child shown starting before its parent is shifted into the parent's window), lists orphan spans separately, and returns spans with offsets from the root start.

### Workflow E: search traces
1. `GET /api/traces?service=payments&operation=POST /charge&min_duration_ms=500&error=true&start..end`.
2. Query Service runs on ClickHouse:
   ```sql
   SELECT DISTINCT trace_id, root_service, root_operation, start_time, trace_duration_us, span_count, has_error, sample_reason
   FROM trace_index
   WHERE service = 'payments' AND operation = 'POST /charge'
     AND start_time BETWEEN :start AND :end
     AND duration_us >= 500000 AND has_error = 1
   ORDER BY start_time DESC LIMIT 20;
   ```
3. The sort key `(service, operation, start_time)` makes it a narrow range scan. Results are shown as a list; clicking one is Workflow D.

### Workflow F: a late span arrives
A span can arrive after its trace was decided (slow async consumer, agent retry after a network blip).
1. The sampler looks up `trace_id` in the kept-traces cache.
2. **Kept**: write the span straight to Cassandra (the trace just gets one more span; index rows are idempotent).
3. **Not in cache** (dropped, or cache expired): start a new buffer. Usually the policies drop it; if it's an error, it's kept as a **partial trace**, which is still useful.

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

### 6.1 Near-zero overhead on the services
**Problem.** Tracing code runs inside every request of every service. If export is synchronous, or the backend outage blocks threads, tracing causes the outage it was meant to debug.

**Solution.**
- **Recording is in memory and cheap**: creating a span is an object allocation and two clock reads (~1 µs). Attributes are capped (128 per span, 1 KB per value).
- **Export is asynchronous** via a bounded queue and a background thread. Full queue → drop the span and increment a counter. Never block, never throw into application code.
- **Ship to a local agent**, not across the network: localhost is fast and reliable, and the agent handles batching, compression, retries and backpressure once per host instead of once per process.
- **Head sampling as a volume dial**: health checks sampled at 0, a few extremely high-volume read endpoints at 10%. An unsampled request still propagates the context (so IDs stay in logs) but records nothing.

**Why it fits.** The rule "tracing may lose data, services may not slow down" is enforced at every buffer.

**Trade-off.** Under heavy stress we lose spans exactly when things are interesting. I mitigate by monitoring drop counters per service, and by sizing agents so that drops only happen when the backend is truly down.

### 6.2 Sampling: head-based vs tail-based
**Problem.** 10M spans/s for 7 days is ~2.4 PB before replication, and 99% of traces are fast, successful and boring. We must keep a few percent, and the valuable ones are the errors and slow outliers, which are often under 1% of requests.

**Option 1: head-based sampling.** Decide at the entry point (e.g. keep 1%), propagate the decision in the `traceparent` flags, every service obeys. Cheap: dropped traces are never even recorded, and traces are always complete. **But** the decision is made before anything happens, so 99% of errors and slow requests are thrown away.

**Option 2: tail-based sampling (my choice).** Record and ship (almost) everything, and decide after the trace is complete, when we know if it had an error or was slow.

| | Head-based | Tail-based |
|---|---|---|
| When decided | At the root, before the request runs | After the trace completes |
| Keeps errors / slow traces | Only by luck (1%) | Always |
| Cost | Cheapest: nothing unsampled leaves the service | Pipeline carries 100%; storage only ~5% |
| Complexity | Stateless | Needs all spans of a trace in one place, buffered ~30 s |
| Complete traces | Always | Almost; late spans can arrive after the decision |

**How tail sampling is made to work:**
- **All spans of a trace must meet on one sampler.** Collectors partition Kafka by `trace_id`, so there's no coordination between samplers.
- **When is a trace complete?** There's no signal (a service might never send its span), so use **inactivity: 30 s with no new span**, plus hard caps. Most traces finish in under a second, so 30 s covers nearly all.
- **Deterministic baseline:** "keep 1%" uses `hash(trace_id) < 0.01`, not a random number, so a replay after a crash makes the same decision, and a different system (e.g. a head sampler somewhere) can agree with it.
- **Policies are per service/operation** (from `sampling_policies`) plus a global **rate limit** of stored traces per service, so one noisy service in an incident can't fill the store.

**Combining both.** Head sampling stays as the cheap dial for very high-volume, low-value traffic; tail sampling decides the rest. Keeping ~5% of traces cuts storage ~20× and keeps every error.

**Important consequence: metrics come from before sampling.** If someone computes p99 latency or error rate from stored traces, the numbers are biased (we kept the errors on purpose). A small **span-metrics consumer** on the same Kafka topic computes RED metrics (rate, errors, duration per service/operation, per minute) and the **service dependency graph** from 100% of spans, before the sampler drops anything.

**When I'd go the other way.** If the pipeline cost of carrying 100% (~1 GB/s in Kafka) is too high, go head-based at 1–5% and add **"always sample on error" at the SDK** for the local span, accepting partial error traces.

### 6.3 The tail sampler's state: memory, offsets and recovery
**Problem.** Samplers hold ~30–40 s of spans in memory. That's state: what happens on a crash, a rebalance, or a trace that never ends?

**Memory.** 10M spans/s × ~40 s × 400 B ≈ **160 GB across the fleet**, e.g. 64 samplers with 4 GB of buffer each. Scaling = more Kafka partitions and more samplers; each partition's traces are independent.

**Offsets: commit the low watermark.** A sampler can't commit offset N just because it read it; the trace containing that span might still be in memory. Each buffered trace remembers the **offset of its first span**. Per partition, the sampler commits `min(first_offset of all undecided traces)`. Everything below it belongs to traces already written or dropped.

**Crash.** The replacement sampler resumes from the committed watermark and **re-reads ~30–40 s** of data. It rebuilds the same buffers and, because the decisions are deterministic (`hash(trace_id)`, same policies), makes the same decisions. Writes are **idempotent**: Cassandra upserts on `(trace_id, span_id)`, ClickHouse `ReplacingMergeTree` collapses duplicate index rows. Result: effectively once, no lost traces.

**Rebalance.** Adding a sampler moves partitions. The new owner starts from the committed watermark, rebuilds the buffers, and continues; the old owner drops its buffers for revoked partitions. A few traces may be written twice, which is harmless.

**Pathological traces.** A batch job with 1M spans, or a trace that keeps growing for an hour, would pin the watermark and eat memory. Caps: **10K spans or 2 min age → decide now**, write what we have, and later spans follow the late-span path. Spans beyond the cap are counted and dropped (with a warning shown on the trace).

**Hot partition?** Partitioning by random 16-byte `trace_id` spreads load evenly; there's no hot key the way there would be with `service` as the key. The only skew is huge traces, handled by the caps.

**Trade-off.** 30 s timeout vs freshness and memory: a shorter timeout means less memory and faster visibility, but more long traces are split. I'd make it configurable per root operation (async workflows get longer).

### 6.4 Storage and search: why two stores
**Problem.** Two very different reads: (1) all spans of one trace, quickly; (2) filters over millions of traces by service, operation, duration, error, tags.

**Solution.**
- **Span store: Cassandra partitioned by `trace_id`.** Write path is sequential (LSM tree), ~500K spans/s spread evenly by random trace IDs. Read-by-ID is one partition. TTL + time-window compaction makes the 7-day expiry free. Roughly 500K × 400 B ≈ 17 TB/day raw, ~35 TB for 7 days after compression, ×3 replicas ≈ **100 TB**.
- **Search index: ClickHouse with one row per (trace, service, operation).** Columnar, compresses well, very fast range scans over the sort key `(service, operation, start_time)`. ~8 rows per kept trace ≈ 200K rows/s.
- **Why not Elasticsearch on every span?** It would index every attribute of every span: the index becomes larger than the data, and write throughput for 500K docs/s is expensive. Indexing only summary rows and allow-listed tags gives ~90% of the searches at a fraction of the cost.
- **Cheaper alternative at larger scale:** store spans in **object storage** as compressed blocks grouped by trace, with a per-block bloom filter on `trace_id` (the Grafana Tempo design). Much cheaper per TB and retention can be 30+ days, but lookup by ID is slower (check bloom filters, then fetch a block), and search still needs a separate index. I'd move to it if retention grows or cost dominates.

**Trade-off.** Two stores can disagree briefly (index row written, spans not yet): the UI shows "trace still loading, retry". Writing spans first and index rows second makes that window tiny.

### 6.5 Ingest scaling and backpressure
**Problem.** 10M spans/s, bursty (deploys, incidents cause retries and errors, which produce more spans at the worst moment).

**Solution.**
- **Collectors are stateless** and scale on CPU. ~4 GB/s raw; each collector handles ~100–200 MB/s, so ~30–50 collectors with headroom.
- **Kafka absorbs bursts**: ~1 GB/s compressed, partitions sized for throughput (e.g. 256). If samplers or Cassandra slow down, lag grows instead of anything upstream failing. 6 h retention covers a storage outage.
- **Per-service quotas** at the collector: a service suddenly producing 10× spans (a retry storm, a bug creating a span per loop iteration) gets `429`, and its agent drops. Other services are unaffected.
- **Backpressure order:** Cassandra slow → samplers slow → Kafka lag grows (not a problem for hours) → if lag threatens freshness, samplers switch to **"errors only" mode** temporarily. Kafka down → collectors `503` → agents buffer minutes → then drop oldest. At no point do services block.

**Trade-off.** Kafka is the most expensive piece (it carries 100% before sampling). The alternative is collectors doing tail sampling directly with a consistent-hash load balancer by `trace_id` (the OpenTelemetry "load-balancing exporter" pattern): no Kafka, lower cost, but a sampler crash loses its buffered traces and there's no replay. For best-effort debugging data, that's an acceptable choice too; I'd pick Kafka at this scale for the burst absorption.

### 6.6 Correctness of the trace itself: clock skew and broken context
**Clock skew.** Spans are timed on different hosts; clocks differ by milliseconds. A child might appear to start before its parent. The UI adjusts using the CLIENT/SERVER span pair: the server span must lie inside the client span, so if it doesn't, shift the server subtree by the difference (Jaeger does exactly this). Durations are reliable (measured on one host with a monotonic clock); only offsets between hosts are adjusted.

**Broken context.** Context is lost when a service isn't instrumented, a thread pool drops the thread-local context, or a queue doesn't carry headers. The result is **orphan spans** (parent missing) or a trace split in two. The UI shows orphans under the root with a warning, and a per-service **"% traces with orphans"** metric points teams to their instrumentation bugs. The SDK's auto-instrumentation for common HTTP, gRPC and Kafka clients prevents most of it.

### 6.7 How this relates to Q27 (distributed logging)

| | Q24 distributed tracing | Q27 distributed logging |
|---|---|---|
| Unit of data | Span, meaningful only in its trace | Independent log line |
| Grouping | Must gather all spans of a `trace_id` | None needed |
| Sampling | Tail-based, per trace, keep errors/slow | Usually keep everything (or by level) |
| Main read | Get one trace by ID, search summaries | Full-text search over lines |
| Shared pattern | Agent per host → collectors → Kafka → store | Same |
| Link | `trace_id` in every log line connects the two | |

---

## 7. Interviewer Follow-ups

**1. "How do spans from 30 different machines end up in the same trace?"**
*Testing:* context propagation.
*Answer:* The entry point creates a `trace_id`, and every call carries it in a `traceparent` header (HTTP/gRPC) or message header (Kafka). Each service's SDK reads it, uses the incoming span as the parent and creates its own span ID. The backend never "joins" anything: all spans simply carry the same `trace_id`, the collector routes them to the same Kafka partition, and the tree is rebuilt from `parent_span_id`. The weak spots are uninstrumented hops and thread pools, which produce orphans.

**2. "Tracing backend is completely down for 20 minutes. What happens to the services?"**
*Testing:* whether tracing can hurt production.
*Answer:* Nothing visible. The SDK's export queue fills and drops spans; it never blocks. The agent buffers for a few minutes, then drops oldest. We lose most traces from that window, and drop counters show it. If only storage is down, Kafka holds 6 h and nothing is lost; samplers catch up afterwards.

**3. "Why not just sample 1% at the start of each request?"**
*Testing:* head vs tail sampling.
*Answer:* Because the traces people look for are errors and slow requests, maybe 0.5% of traffic, and 1% head sampling keeps only 1% of those. Tail sampling waits until the trace is complete and keeps all errors and slow ones plus a 1–2% baseline. The cost is carrying 100% through the pipeline and buffering ~30 s per trace. I still use head sampling to switch off tracing for health checks and a few huge-volume endpoints.

**4. "A sampler node dies with 4 GB of traces in memory."**
*Testing:* stateful stream processing, offsets and idempotency.
*Answer:* It only committed offsets up to the low watermark, the first offset of the oldest undecided trace. The partition moves to another sampler, which replays from there (~30–40 s of data), rebuilds the same buffers, and makes the same decisions because the baseline is `hash(trace_id)` and the policies are the same. Writes that already happened are repeated harmlessly: Cassandra upserts by `(trace_id, span_id)`, ClickHouse replaces by sort key. Nothing is lost and nothing is duplicated in what the user sees.

**5. "Traffic grows 10×."**
*Testing:* where the bottleneck is.
*Answer:* Collectors and samplers scale horizontally, and Kafka by partitions and brokers, but the cost of carrying 100% grows linearly, so that's what bites first. I'd move filtering earlier: raise head sampling on high-volume, low-value endpoints, or let the agents drop known-boring endpoints (an agent can't do full tail sampling, because it only sees one host's spans). Storage grows much less, because tail sampling keeps a fixed rate per service (rate limits), not a fixed percentage. And I'd consider object storage for spans to keep cost down.

**6. "An engineer asks for the p99 latency of checkout from the tracing data."**
*Testing:* sampling bias.
*Answer:* Stored traces are biased: we kept every slow and failed one on purpose, so p99 from them would be far too high. Latency and error metrics are computed by a span-metrics consumer from 100% of spans in Kafka, before sampling, and exposed as normal metrics. Those metrics carry exemplar trace IDs, so a spike on the graph links to a real stored trace.

**7. "Product wants 30 days of retention instead of 7."**
*Testing:* requirement change and storage economics.
*Answer:* 4× the Cassandra footprint (~400 TB) is expensive for rarely read data. I'd tier it: last 7 days in Cassandra for fast lookups, older span blocks moved to object storage as compressed trace-grouped files with bloom filters, and the ClickHouse index (small) kept for 30 days. Old trace lookups take a second or two longer, which is fine for looking back at an old incident.

**8. "Some traces show payments starting before checkout called it."**
*Testing:* clock skew.
*Answer:* Host clocks differ. Durations are measured locally with a monotonic clock and are right; offsets between hosts aren't. The Query Service adjusts: a SERVER span must fit inside its parent CLIENT span, so if it doesn't, it shifts that subtree by the difference and shows a "skew adjusted" warning. I wouldn't change stored data; it's a display-time correction.

---

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** an **SDK in every service** that records spans and propagates `traceparent` over HTTP, gRPC and message headers; a **host agent** that batches and buffers; **stateless collectors** that validate, scrub and apply quotas; **Kafka partitioned by `trace_id`**; **tail samplers** that buffer each trace ~30 s and decide; a **span store** and a **search index**; a **Query Service** with the waterfall UI.
- **Storage decisions:** **Cassandra** `spans` partitioned by `trace_id` (one-partition trace reads, TTL 7 days, time-window compaction); **ClickHouse** `trace_index` with one row per (trace, service, operation) sorted by `(service, operation, start_time)` for search; small **Postgres** table for sampling policies. Object storage + bloom filters as the cheaper option for long retention.
- **Critical data flow:** request → spans in memory → local agent → collector → Kafka by `trace_id` → sampler buffer → decision (error, slow, rare, `hash(trace_id)` baseline) → spans to Cassandra, summaries to ClickHouse → search → fetch by ID → tree with skew adjustment.
- **Main trade-offs:**
  1. **Tail over head sampling:** keeps every error and slow trace at the cost of carrying 100% of spans through the pipeline and holding ~30 s of state.
  2. **Availability of services over completeness of traces:** every buffer drops instead of blocking; loss is counted, not prevented.
  3. **Summary index instead of indexing every span:** cheap, fast search on the common fields, at the cost of not searching arbitrary attributes.
- **Biggest bottleneck:** the pre-sampling ingest volume (~10M spans/s, ~1 GB/s in Kafka). Addressed by batching and compression on the agent, horizontally scaled collectors and samplers keyed by random `trace_id` (no hot keys), per-service quotas, and head sampling as a volume dial for the lowest-value traffic.

---

## Learning Notes (concepts worth being able to explain)

- **Trace, span, parent.** A trace is a tree of spans; each span is one timed operation with an ID and a parent ID. Nothing in the backend stores the tree explicitly: it's rebuilt from `parent_span_id` at read time.
- **Context propagation / W3C `traceparent`.** `00-<trace_id 32 hex>-<parent span_id 16 hex>-<flags>`. The flags' last bit is "sampled". Put it in HTTP headers, gRPC metadata and message headers; an uninstrumented hop breaks the chain.
- **Head vs tail sampling.** Head: decide before the request runs, cheap, blind. Tail: decide after the trace completes, smart, but needs all spans in one place and buffering. Partitioning by `trace_id` is what makes tail sampling possible without coordination.
- **Consistent (deterministic) sampling.** Using `hash(trace_id) < rate` means every component and every replay makes the same keep/drop choice for the same trace.
- **Low-watermark offset commit.** When a consumer holds records in memory across a window, it may only commit up to the oldest record it still needs. Same idea as Flink checkpoints, done by hand.
- **Sampling bias.** Metrics computed from deliberately biased samples are wrong; compute metrics before sampling and link to traces via exemplars.
- **Clock skew.** Durations are local and trustworthy; cross-host offsets are not. Fix at display time using the client/server span pair.
- **Compared with earlier questions:** Q3 and Q7 aggregated events by key in Kafka consumers with offsets committed alongside results; here the consumer holds a window of state per trace and commits a low watermark instead. Q6 was "never lose a record"; here loss is acceptable, and the priority is protecting the services being traced.
