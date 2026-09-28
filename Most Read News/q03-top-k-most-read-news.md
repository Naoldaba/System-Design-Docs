# Q3. Most-Read News by Time Window (Top-K News)

# https://claude.ai/code/project/chan_01Lpa4WSvxiqSsfFtfhm4Afh?thread=cmsg_01Lpa4WSvxiqSsfFtfhm4Afh4A1frnkYhvBun2SHcEx3c5

> **The question (from the PDF):** You have an existing API that returns a news article for a given `news_id`. Users see a list of news; when a user clicks an item they see the detail, and that counts as one read. Design a system that returns the news in the past 1 hr, 2 hr, 6 hr, 8 hr, 1 day and a custom day range, sorted in descending order of number of reads. For every query except the hour windows, optimise by aggregating and precomputing on a separate database.
> **Follow-up:** the detail page gets a Share button; support "most shared" the same way as reads, without creating a new database, only by modifying the current one. The interviewer also asked for SQL queries (logic matters, syntax doesn't).

**Duplicates of this question in the PDF:** **Q4** and **Q17** are the same system. Q4 adds "what if the window is months or years" and asks for the most-shared follow-up and SQL. Q17 adds "how does the event listener work", "how do you store snapshots in a key-value store", "rows grow forever, what about old news", and "what if servers fail". All of those are answered below (section 6 and the follow-ups), so Q4 and Q17 can be skipped.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min · deep dive 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"Let me restate what the system has to do, and check one ambiguity."*

1. **Record a read** every time a user opens a news detail page (one click = one read).
2. **Top news for an hour window**: return the most-read news for the last 1, 2, 6 or 8 hours, sorted by reads, descending.
3. **Top news for day windows**: the last 1 day and a **custom range of days** (e.g. 2026-09-01 to 2026-09-20), sorted by reads, descending. These must be served from **precomputed aggregates in a separate database**.
4. **Show the list**: each item needs its headline, so we hydrate `news_id`s using the **existing News API** (we don't own article content).

**The ambiguity I'd raise:** does "news in the past 6 hours" mean *articles published* in the last 6 hours ranked by total reads, or *reads that happened* in the last 6 hours? I'll go with **reads that happened in the window** ("what are people reading right now"), because that's what a "Most Read" tab shows and it's the harder version. The other interpretation is the same design with a `published_at` filter instead of a read-time filter.

**Assumptions I'd state out loud:**

- **Scale.** ~300K Terminal users. **~20M reads/day** → ~230 reads/s on average, **~3K reads/s peaks** when big news breaks. ~10K new articles/day; ~50K distinct articles get at least one read on a given day (old articles still get read).
- **Top-K** means the top **50** (the UI shows a page of 20; 50 gives room to page).
- **The list is global**, not personalised. Every user asking for "6 hours" sees the same list. This is the most important fact for scaling (section 6.3).
- **Freshness:** the list can be **up to ~1 minute stale**. Nobody needs a read counted in the ranking within milliseconds.
- **Out of scope:** the news content itself, search, personalisation, per-user "already read" state.

## 2. Non-Functional Requirements

| Requirement | Why it matters here |
|---|---|
| **Low read-path latency** | The Most Read tab should load in < 200 ms. Users switch windows a lot. |
| **Write throughput and hot keys** | Breaking news concentrates thousands of reads/s on **one** `news_id`. Counting must not become a single-row lock. |
| **Accuracy (approximately exact)** | Counts should not double-count on retries or lose events when a server crashes. A few seconds of delay is fine; drift is not. |
| **Availability of the list** | If counting falls behind, users should still see a (slightly stale) list, not an error. |
| **Bounded storage** | Read events grow forever. Storage must stay bounded while long ranges (months, years) still work. |

**Key trade-off:** **freshness vs. cost**. Counting every read synchronously into one row per article would be exact and instant but collapses under hot articles. Instead we accept **~1 minute of delay** and in exchange batch counts, pre-aggregate them into time buckets, and cache results. The ranking is a "trending" view, so that trade is clearly right.

## 3. Core Entities and Data Model (≈4 min)

*"The core idea: don't count per article, count per article **per time bucket**. Any window is then a sum of buckets."*

Two databases, as the question asks:
- **Live DB** (Postgres): fine-grained, short-lived counts for the hour windows.
- **Analytics DB** (a separate Postgres instance, or a columnar store such as ClickHouse at larger scale): rolled-up counts and precomputed top-K lists for day windows and custom ranges.

The raw events live in **Kafka** (the durable log), not in a table.

**Read event** (message in Kafka topic `news-reads`, key = `news_id`):
```json
{ "event_id": "7f3c…", "news_id": 88123, "user_id": "u_4411", "read_at": "2026-09-28T09:31:12Z" }
```
`event_id` is generated by the client per click, so retries of the same click can be dropped.

**`news_reads_minute`** (Live DB): reads per article per minute. Serves 1h–8h windows.
```sql
news_reads_minute (
  bucket_minute  TIMESTAMP NOT NULL,   -- read_at truncated to the minute
  news_id        BIGINT    NOT NULL,
  reads          INT       NOT NULL DEFAULT 0,
  PRIMARY KEY (bucket_minute, news_id)
)
-- partitioned by day on bucket_minute; partitions older than 2 days are dropped
```
The key starts with `bucket_minute` because every query is "all articles in these minutes". A read replica serves the queries; the primary takes the writes.

**`news_reads_hourly`, `news_reads_daily`, `news_reads_monthly`** (Analytics DB): the same shape at coarser grain.
```sql
news_reads_hourly  (bucket_hour  TIMESTAMP, news_id BIGINT, reads INT,    PRIMARY KEY (bucket_hour, news_id))   -- keep 30 days
news_reads_daily   (bucket_day   DATE,      news_id BIGINT, reads INT,    PRIMARY KEY (bucket_day, news_id))    -- keep 2 years
news_reads_monthly (bucket_month DATE,      news_id BIGINT, reads BIGINT, PRIMARY KEY (bucket_month, news_id))  -- keep forever
```
Each coarser table is a rollup of the finer one. Only the finest tier is written by the stream; the others are written by scheduled rollup jobs.

**`top_news`** (Analytics DB): precomputed ranked lists for the fixed windows.
```sql
top_news (
  window_key   VARCHAR(16) NOT NULL,  -- '1d', '7d', '30d'
  rank         SMALLINT    NOT NULL,  -- 1..50
  news_id      BIGINT      NOT NULL,
  reads        BIGINT      NOT NULL,
  computed_at  TIMESTAMP   NOT NULL,
  PRIMARY KEY (window_key, rank)
)
```
The job replaces all 50 rows of a window in one transaction, so readers never see half a list.

**`consumer_offsets`** (Live DB): where the aggregator is in each Kafka partition. Written **in the same transaction** as the counts, which is what makes counting exactly-once (section 6.2).
```sql
consumer_offsets (
  topic       VARCHAR(64) NOT NULL,
  partition   INT         NOT NULL,
  next_offset BIGINT      NOT NULL,
  PRIMARY KEY (topic, partition)
)
```

**Relationships.** All count tables reference `news_id` from the external News service. There's no foreign key because the article lives in another system; `news_id` is a logical reference. Each tier is derived from the tier below: minute → hour → day → month.

**Row counts to sanity-check:** ~3K distinct articles read per minute at peak → 8 hours of minute buckets is at most ~1.4M rows, usually far fewer. One day of `news_reads_daily` is ~50K rows. One month of `news_reads_monthly` is ~300K rows.

## 4. API Design (≈3 min)

**1. Record a read**, called by the Terminal when the detail page opens.
```
POST /v1/news/{news_id}/reads
{ "event_id": "7f3c9a2e-…" }
→ 202 Accepted
```
- 202, not 200: the read is accepted into the log, and it'll show up in rankings within about a minute.
- `event_id` makes retries safe. `user_id` comes from the auth token.
- Codes: `202`, `400` bad id, `401` not signed in, `429` rate-limited (one client hammering an article).

I'd keep this **separate from fetching the article**. `GET /news/{id}` from the existing API stays side-effect free, so prefetching, caching or a page refresh don't accidentally count as reads.

**2. Top news for a preset window**
```
GET /v1/news/top?window=6h&limit=20&offset=0
→ 200
{
  "window": "6h",
  "as_of": "2026-09-28T09:31:00Z",
  "items": [
    { "rank": 1, "news_id": 88123, "headline": "ECB holds rates…", "published_at": "2026-09-28T07:02:00Z", "reads": 18234 },
    { "rank": 2, "news_id": 88001, "headline": "Oil jumps 4%…",    "published_at": "2026-09-28T06:40:00Z", "reads": 15990 }
  ]
}
```
- `window` ∈ `1h, 2h, 6h, 8h, 1d` (and `7d`, `30d` if the product adds them).
- `as_of` tells the client how fresh the list is.
- Codes: `200`, `400` unknown window or limit > 50.

**3. Top news for a custom day range**
```
GET /v1/news/top?from=2026-09-01&to=2026-09-20&limit=20
→ 200  (same shape, with "from"/"to" instead of "window")
```
- Inclusive whole days in UTC (or the user's timezone, if we're told to; then the day buckets are per timezone, which I'd flag as a cost).
- Codes: `200`, `400` if `from > to` or the range is beyond retention of the tier needed.

No WebSockets: the ranking changes gradually, and the client can refresh the tab or poll every 60 s. Push would add connection management for no user-visible gain.

## 5. High-Level Design (≈13 min)

```mermaid
flowchart LR
    T["Terminal clients"] -- "POST /reads" --> RS["Read Ingest Service"]
    RS -- "SET NX event_id" --> DD[("Redis: dedupe keys")]
    RS -- "produce key=news_id" --> K[["Kafka: news-reads"]]
    K --> AG["Count Aggregator<br/>batch per 5 s"]
    AG -- "upsert counts + offset<br/>one transaction" --> LDB[("Live DB<br/>news_reads_minute")]
    LDB -- "hourly rollup" --> RJ["Rollup and Top-K Jobs"]
    RJ --> ADB[("Analytics DB<br/>hourly · daily · monthly<br/>top_news")]
    T -- "GET /top" --> TQ["Top News Service"]
    TQ --> C[("Redis: result cache<br/>+ headline cache")]
    TQ -- "hour windows" --> LDB
    TQ -- "day windows, ranges" --> ADB
    TQ -- "hydrate headlines" --> NA["Existing News API"]
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Read Ingest Service** | Stateless. Validates the request, drops duplicate `event_id`s, produces the event to Kafka, returns 202. | writes Redis `dedupe:{event_id}`, Kafka |
| **Kafka `news-reads`** | Durable, replayable log of every read. Keyed by `news_id`, so one article's events go to one partition. Retains 7 days (plus an S3 archive if we want long replay). | |
| **Count Aggregator** | The "event listener". Consumes events, sums them in memory per `(minute, news_id)` for a few seconds, then writes the sums and its offset to the Live DB in one transaction. | writes `news_reads_minute`, `consumer_offsets` |
| **Live DB** (Postgres + read replica) | Minute buckets for the last 2 days. Serves the hour windows directly, as the question requires. | |
| **Rollup and Top-K Jobs** | Scheduled. Minute → hour every hour, hour → day daily, day → month monthly. Recomputes `top_news` for `1d/7d/30d` every few minutes. | read Live DB, write Analytics DB |
| **Analytics DB** | Separate database holding rollups and precomputed lists. Isolated from the ingest write load. | |
| **Top News Service** | Picks the right source for the window, caches the ranked ids, hydrates headlines. | reads both DBs, Redis, News API |
| **Redis** | Dedupe keys (24 h TTL), cached ranked lists per window (TTL 30–60 s, or long for past ranges), cached headlines per `news_id`. | |

### Workflow A: A user reads an article

1. The user clicks a headline. The Terminal fetches the article from the existing News API **and** fires `POST /v1/news/88123/reads` with a new `event_id`.
2. The Read Ingest Service runs `SET dedupe:{event_id} 1 NX EX 86400`. If the key already exists, it's a retry: return 202 and stop.
3. It produces `{event_id, news_id, user_id, read_at}` to Kafka with key `news_id` and `acks=all`, then returns 202. If Kafka is unreachable it deletes the dedupe key and returns 503, so the client's retry with the same `event_id` isn't mistaken for a duplicate.
4. The Count Aggregator consumes a batch. For each event it adds 1 to an in-memory map keyed by `(date_trunc('minute', read_at), news_id)`.
5. Every ~5 seconds (or 10K events) it opens one DB transaction: upsert every entry into `news_reads_minute` (`reads = reads + n`), set `consumer_offsets.next_offset`, commit. Then it commits the offset to Kafka as well (just a hint; the DB copy is the truth).

A breaking story with 2,000 reads in 5 seconds becomes **one** row update, not 2,000.

### Workflow B: Top news for an hour window (1h, 2h, 6h, 8h)

1. `GET /v1/news/top?window=6h`. The Top News Service checks Redis `top:6h`.
2. On a miss it queries the **Live DB replica**:
```sql
SELECT news_id, SUM(reads) AS total_reads
FROM news_reads_minute
WHERE bucket_minute >= date_trunc('minute', now()) - INTERVAL '6 hours'
GROUP BY news_id
ORDER BY total_reads DESC
LIMIT 50;
```
3. It stores the 50 `(news_id, reads)` pairs in `top:6h` with a 30 s TTL. Only one request recomputes on expiry (a lock key `top:6h:lock` via `SET NX`); others serve the old value.
4. It hydrates headlines: `MGET headline:{id}` from Redis; misses are fetched from the News API in parallel and cached for an hour (headlines rarely change).
5. It returns the requested page with `as_of`.

The window slides minute by minute, so "last 6 hours" is exact to the minute.

### Workflow C: Rollups and precomputation (Analytics DB)

1. **Hourly rollup** at hh:02 (after the aggregator has flushed the previous hour):
```sql
INSERT INTO news_reads_hourly (bucket_hour, news_id, reads)
SELECT date_trunc('hour', bucket_minute), news_id, SUM(reads)
FROM news_reads_minute
WHERE bucket_minute >= :hour_start AND bucket_minute < :hour_start + INTERVAL '1 hour'
GROUP BY 1, 2
ON CONFLICT (bucket_hour, news_id) DO UPDATE SET reads = EXCLUDED.reads;
```
It **overwrites** (`= EXCLUDED.reads`), not adds, so running it twice for the same hour gives the same result. That makes the job safe to retry. (The query reads from the Live DB and writes to the Analytics DB; in practice the job reads the result set and bulk-inserts it.)
2. **Daily rollup** at 00:10 UTC: same pattern, hourly → `news_reads_daily`. **Monthly rollup** on the 1st: daily → `news_reads_monthly`.
3. **Top-K refresh** every 5 minutes for the preset day windows:
```sql
-- '1d' = the last 24 closed hours
BEGIN;
DELETE FROM top_news WHERE window_key = '1d';
INSERT INTO top_news (window_key, rank, news_id, reads, computed_at)
SELECT '1d', ROW_NUMBER() OVER (ORDER BY SUM(reads) DESC), news_id, SUM(reads), now()
FROM news_reads_hourly
WHERE bucket_hour >= date_trunc('hour', now()) - INTERVAL '24 hours'
GROUP BY news_id
ORDER BY SUM(reads) DESC
LIMIT 50;
COMMIT;
```
`7d` and `30d` are the same query over `news_reads_daily` and run once a day, since their inputs only change daily.

### Workflow D: Top news for "1 day" and custom day ranges

1. `window=1d` → read `top_news WHERE window_key='1d' ORDER BY rank` (50 rows, primary key lookup). Cache in Redis for 60 s.
2. `from=2026-09-01&to=2026-09-20` → the service checks Redis `top:range:2026-09-01:2026-09-20`. On a miss:
```sql
SELECT news_id, SUM(reads) AS total_reads
FROM news_reads_daily
WHERE bucket_day BETWEEN '2026-09-01' AND '2026-09-20'
GROUP BY news_id
ORDER BY total_reads DESC
LIMIT 50;
```
3. If the range ends **before today**, the answer can never change, so it's cached for 24 h or more. If it includes today, the TTL is 60 s.
4. For long ranges (many months or years), the service splits the range into whole months plus leftover days, so it scans far fewer rows (section 6.1).
5. Hydrate headlines and respond, as in Workflow B.

### Flow diagrams

End-to-end, one read to one ranked list:
```mermaid
sequenceDiagram
    autonumber
    participant T as Terminal
    participant RS as Read Ingest
    participant R as Redis
    participant K as Kafka
    participant AG as Aggregator
    participant L as Live DB
    participant J as Rollup Jobs
    participant A as Analytics DB
    participant TQ as Top News Service
    T->>RS: POST /news/88123/reads {event_id}
    RS->>R: SET dedupe:event_id NX
    RS->>K: produce key=88123
    RS-->>T: 202
    K->>AG: batch of events
    AG->>AG: sum per (minute, news_id)
    AG->>L: upsert counts + offset, one txn
    J->>L: read closed hour
    J->>A: write hourly, then daily, top_news
    T->>TQ: GET /top?window=6h
    TQ->>R: top:6h ?
    TQ->>L: SUM over last 360 minutes (on miss)
    TQ-->>T: ranked list with headlines
```

Which tier answers which window:
```mermaid
flowchart TD
    Q["GET /v1/news/top"] --> W{"Window"}
    W -- "1h, 2h, 6h, 8h" --> M["Live DB: news_reads_minute<br/>sum last N×60 buckets"]
    W -- "1d, 7d, 30d" --> P["Analytics DB: top_news<br/>precomputed, read 50 rows"]
    W -- "custom days, under ~2 months" --> D["Analytics DB: news_reads_daily"]
    W -- "custom, months or years" --> MO["Analytics DB: monthly for whole months<br/>+ daily for edge days"]
    M --> C["Cache ranked ids in Redis"]
    P --> C
    D --> C
    MO --> C
    C --> H["Hydrate headlines, respond"]
```

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

*"The three things I'd worry about are: long ranges, counting correctly when things fail, and hot articles."*

### 6.1 Long ranges and unbounded growth (the Q4 / Q17 twist)

**Problem.** Summing reads per article over a year from daily buckets means scanning 365 × ~50K ≈ 18M rows per query. And if we kept every event or every minute bucket forever, storage would grow without bound. Deleting old data naïvely ("drop everything after 30 days") breaks long ranges and old articles.

**Solution: hierarchical time buckets with a retention per tier.**

| Tier | Resolution | Kept for | Answers |
|---|---|---|---|
| Kafka events | per read | 7 days (S3 archive optional) | replay, rebuilding counts |
| `news_reads_minute` | 1 minute | 2 days | 1h–8h |
| `news_reads_hourly` | 1 hour | 30 days | 1d, and edge hours if needed |
| `news_reads_daily` | 1 day | 2 years | custom day ranges, 7d, 30d |
| `news_reads_monthly` | 1 month | forever | ranges in months or years |

A range is decomposed into the coarsest buckets that fit. For 2025-11-15 → 2026-09-20:
```sql
SELECT news_id, SUM(reads) AS total_reads FROM (
  SELECT news_id, reads FROM news_reads_daily
   WHERE bucket_day BETWEEN '2025-11-15' AND '2025-11-30'      -- leading edge days
  UNION ALL
  SELECT news_id, reads FROM news_reads_monthly
   WHERE bucket_month BETWEEN '2025-12-01' AND '2026-08-01'    -- 9 whole months
  UNION ALL
  SELECT news_id, reads FROM news_reads_daily
   WHERE bucket_day BETWEEN '2026-09-01' AND '2026-09-20'      -- trailing edge days
) t
GROUP BY news_id
ORDER BY total_reads DESC
LIMIT 50;
```
That's ~36 daily buckets + 9 monthly buckets instead of ~310 daily buckets.

**"What about old news that's still referenced?"** Retention deletes **count buckets**, never **articles**. An article from 2019 read today is counted in today's minute bucket like any other. And its old reads survive in the monthly tier forever. Rows per tier are bounded by (buckets kept × articles read per bucket), so storage stays roughly flat.

**Why this fits.** Hour queries need precision; year queries need speed, not minute precision. Same pattern as time-series rollups.

**Trade-offs.** More jobs to operate, and a custom range that starts mid-hour can't be answered from hourly or daily tiers (we define custom ranges as whole days, which matches the question).

**Alternative.** A columnar store (ClickHouse, BigQuery) can sum 18M daily rows in well under a second, so at larger scale I'd put the Analytics DB there and keep fewer tiers. Also, an **approximate** method: keep only the top ~1,000 articles per day as candidates and sum those; articles outside every day's top 1,000 almost never make a range's top 50.

### 6.2 Counting correctly when things fail (exactly-once effect)

**Problem.** `reads = reads + n` is **not idempotent**. If the aggregator writes a batch and crashes before recording its Kafka offset, it'll re-read and re-add the same batch after restart: double counting. At the other end, a client retrying a timed-out POST would create a second event.

**Solution.**
- **At the edge:** client-generated `event_id` plus `SET NX` in Redis with a 24 h TTL drops retries of the same click.
- **In the aggregator:** store the Kafka offset **in the Live DB in the same transaction** as the count upserts:
```sql
BEGIN;
INSERT INTO news_reads_minute (bucket_minute, news_id, reads) VALUES
  ('2026-09-28 09:31', 88123, 2004),
  ('2026-09-28 09:31', 88001, 311)
ON CONFLICT (bucket_minute, news_id) DO UPDATE SET reads = news_reads_minute.reads + EXCLUDED.reads;

UPDATE consumer_offsets SET next_offset = 5120442
WHERE topic = 'news-reads' AND partition = 7;
COMMIT;
```
On restart the aggregator reads `next_offset` from the DB and seeks Kafka there. Either both the counts and the offset committed or neither did, so each event is counted exactly once.
- **In the rollups:** they overwrite (`= EXCLUDED.reads`), so re-running is harmless.

**Why this fits.** It gives exact counts using only Postgres transactions, with no distributed-transaction machinery.

**Trade-offs.** The aggregator is tied to one DB; it only works because the counts and offset live in the same database. The Redis dedupe is best effort: if Redis is down we skip dedupe rather than refuse reads (a handful of duplicates is better than losing reads).

**Alternative.** Kafka Streams / Flink with exactly-once state would do the same, at the cost of running a stream processor. Worth it if the pipeline grows beyond counting.

**Server failures, box by box:**
- **Ingest service dies:** it's stateless; the load balancer routes around it; clients retry with the same `event_id`.
- **Kafka broker dies:** replication factor 3 with `acks=all`, so accepted events survive.
- **Aggregator dies:** its partitions move to another instance, which resumes from `consumer_offsets`. Rankings pause for the lag, nothing is lost.
- **Live DB primary dies:** failover to the replica. The aggregator retries its uncommitted batch; the offsets make it safe.
- **Analytics DB or jobs are down:** hour windows still work. Day windows serve the last `top_news` rows and cached ranges. Jobs catch up afterwards because they're idempotent and driven by "which buckets are missing", not "what time is it now".

### 6.3 Hot articles and read traffic

**Problem (writes).** A rate decision hits and 5K reads/s land on one `news_id`. One row updated 5K times/s means lock contention.

**Solution.** Kafka key = `news_id`, so **one** aggregator owns each article, and it **pre-aggregates** in memory: 5 seconds × 5K reads = one `UPDATE … + 25000`. The DB sees a few thousand row updates per flush at most, regardless of traffic shape.

**Trade-off.** Up to ~5 s extra delay, plus one partition gets busier than others. That's fine because the aggregator's per-event work is a hash-map increment. If one article ever exceeded a partition's throughput, we'd salt the key (`news_id#0..7`) and sum on the way out.

**Problem (reads).** 300K users opening the tab.

**Solution.** The result is **global**: every user asking for `6h` gets the same 50 ids. Cache them in Redis per window with a 30–60 s TTL and a single-flight lock, so each window hits the DB about once a minute regardless of user count. Past custom ranges are immutable and cached for a long time. Headlines are cached separately per `news_id`, so the News API isn't called per request.

**Alternative.** A Redis sorted set per minute (`ZINCRBY`) and `ZUNIONSTORE` over the last 360 minutes gives sub-ms top-K with no Live DB. I'd mention it, but the question explicitly wants a database for hour queries and precomputation for the rest, and SQL is easier to reason about for recovery.

## 7. Interviewer Follow-ups

**1. "Now add a Share button and rank by most shared, without a new database."**
*Testing:* whether the schema generalises cheaply.
*Answer:* shares are just another event type on the same pipeline. Add a column to every count table and to `top_news`:
```sql
ALTER TABLE news_reads_minute  ADD COLUMN shares INT    NOT NULL DEFAULT 0;
ALTER TABLE news_reads_hourly  ADD COLUMN shares INT    NOT NULL DEFAULT 0;
ALTER TABLE news_reads_daily   ADD COLUMN shares INT    NOT NULL DEFAULT 0;
ALTER TABLE news_reads_monthly ADD COLUMN shares BIGINT NOT NULL DEFAULT 0;
ALTER TABLE top_news ADD COLUMN metric VARCHAR(8) NOT NULL DEFAULT 'reads';
-- top_news primary key becomes (window_key, metric, rank)
```
Events get `"type": "share"` and a new endpoint `POST /v1/news/{id}/shares`. The aggregator increments `shares` instead of `reads`. Queries take `?metric=shares` and use `SUM(shares)`:
```sql
SELECT news_id, SUM(shares) AS total_shares
FROM news_reads_minute
WHERE bucket_minute >= date_trunc('minute', now()) - INTERVAL '6 hours'
GROUP BY news_id
HAVING SUM(shares) > 0
ORDER BY total_shares DESC
LIMIT 50;
```
(I'd rename the tables to `news_engagement_*` over time.)
*Alternative:* add `event_type` to the primary key instead of a column. That's more generic (likes, bookmarks later without a migration) but doubles rows and makes "reads and shares together" a pivot. With two or three metrics, columns are simpler.

**2. "Should the same user opening an article five times count five times?"**
*Testing:* whether you clarify the metric.
*Answer:* the question says each click is one read, so yes. If product wants unique readers, I'd dedupe at the edge with `SET read:{news_id}:{user_id} NX EX 3600` (one read per user per hour). For exact unique counts over long ranges I'd use HyperLogLog per bucket, since unique counts can't simply be summed across buckets.

**3. "Traffic grows 50×. What breaks first?"**
*Testing:* bottleneck identification.
*Answer:* the ingest path scales horizontally (stateless service, more Kafka partitions, more aggregators). The first real pressure is the hour query over minute buckets: 8 hours at 50× traffic could be tens of millions of rows. Fixes, in order: 5-minute buckets instead of 1-minute; precompute the four hour windows every 30 s like `top_news`; or move to Redis sorted sets. The read side is already cached and doesn't grow with users.

**4. "The aggregator falls an hour behind. What do users see?"**
*Testing:* failure behaviour and freshness honesty.
*Answer:* rankings freeze at their last state; nothing is lost because events wait in Kafka. The API still returns 200 with an older `as_of`, which the UI can show ("updated 58 min ago"). We alert on consumer lag. When it catches up, the hourly rollup for any hour that was incomplete is re-run (it overwrites, so that's safe). The rollup job only runs for an hour once the aggregator's position has passed its end.

**5. "How exact is 'last 6 hours'?"**
*Testing:* understanding of bucketing.
*Answer:* exact to the minute, plus up to ~5 s aggregator delay and 30 s cache. That's the precision/freshness trade I chose. `1d` from hourly buckets is exact to the hour. If the interviewer needs a rolling 24h to the minute, I'd compute `1d` from minute buckets too (1,440 buckets; still fine since it's precomputed every few minutes).

**6. "A bot inflates reads for one article."**
*Testing:* data accuracy under abuse.
*Answer:* rate-limit per user per article at ingest (the per-user dedupe above), and since Kafka keeps the raw events with `user_id`, we can recompute affected buckets without the offending user and re-run rollups. Terminal users are authenticated paid users, so this is a smaller risk than on the public web.

**7. "Why not just `SELECT … FROM reads GROUP BY news_id` on a raw events table?"**
*Testing:* whether the pre-aggregation is justified.
*Answer:* at 20M events/day, a 1-day query would scan 20M rows and a month 600M. Raw events are also mostly useless after aggregation. Bucketed counts turn that into tens of thousands of rows, and the raw log still exists in Kafka for replay. For a tiny system a raw table plus an index on `read_at` would be fine; I'd say that as the starting point.

**8. "News is published in many time zones; 'today' for a London user differs from Tokyo."**
*Testing:* handling a requirement change.
*Answer:* hour windows are timezone-free. For day ranges, the simplest correct approach is to build custom ranges from **hourly** buckets aligned to the user's offset (30-day retention covers most custom ranges) and fall back to UTC days for long ranges, stating that edge days are UTC. Precomputing daily buckets per timezone multiplies storage by the number of zones, so I wouldn't.

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** reads are posted to a stateless ingest service, written to Kafka keyed by `news_id`, and counted by an aggregator into per-minute buckets in a Live DB. Scheduled jobs roll minutes into hours, days and months in a separate Analytics DB and precompute top-K lists. A Top News Service picks the right tier for the window, caches the ranked ids, and hydrates headlines from the existing News API.
- **Storage decisions:** counts per `(time bucket, news_id)`, never a single counter per article. Minute buckets (2 days) for hour windows; hourly, daily and monthly rollups plus `top_news` in the Analytics DB for day windows and long ranges. Raw events only in Kafka.
- **Critical data flow:** click → `POST /reads` with `event_id` → Kafka → aggregator (batch, in-memory sum) → one transaction writing counts and offset → rollups → cached top-K.
- **Main trade-offs:**
  1. **~1 minute of freshness for scalability**: batching and caching instead of synchronous per-read updates.
  2. **Hierarchical buckets** vs. raw events: fast queries and bounded storage, at the cost of fixed granularity (minutes, hours, days).
  3. **Exactly-once via offsets in the same DB transaction** vs. a stream processor: simple and exact, but ties the aggregator to one database.
- **Biggest bottleneck:** hot articles during breaking news. Handled by partitioning by `news_id` and pre-aggregating in memory, so each article is at most one row update per flush; and by caching the global ranked lists so read load doesn't depend on user count.

---

## Learning Notes (concepts worth being able to explain)

- **Time-bucketed counters:** instead of `reads` per article, store `reads` per article per minute. Any window is `SUM` over the buckets in it, and old buckets can be rolled up or deleted independently. This single idea answers "any window", "sliding window", and "storage keeps growing".
- **Rollups (downsampling):** minute → hour → day → month. Short windows use fine buckets, long ones use coarse buckets. It's the same idea as Q2's ticks → 1-minute bars → daily bars.
- **Idempotent vs. non-idempotent writes:** `reads = reads + n` is dangerous to retry; `reads = 42` is safe. The aggregator uses the first, so it needs the offset in the same transaction. The rollups use the second, so they can simply re-run.
- **Pre-aggregation for hot keys:** summing in memory before writing turns thousands of updates to one row into one. Partitioning by `news_id` guarantees only one process writes that row.
- **Global results cache well:** the list is the same for every user, so the database cost depends on the number of windows, not the number of users.
- **Event listener, concretely (Q17's sticking point):** "a consumer group reading the `news-reads` Kafka topic. Each instance owns some partitions, reads events in order, sums them for 5 seconds, writes counts plus its position in one DB transaction, and on restart resumes from that position."
- **How to present it:** start with the naive version (a `reads` table and a `GROUP BY`), say why it fails at scale and for long ranges, then introduce buckets, then the two databases the question asks for. Volunteer 6.2 (double counting) before the interviewer asks.
- **Compared with Q1 and Q2:** Q1 was batch fan-out with guaranteed delivery; Q2 was a low-latency stream where only the latest value matters. Q3 is a **counting and aggregation** problem: correctness means "count each event once", and speed comes from precomputing sums, not from pushing data.
