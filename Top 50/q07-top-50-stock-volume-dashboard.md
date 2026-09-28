# Q7. Real-Time Top-50 Stock Volume Dashboard

# https://claude.ai/code/project/chan_01Lpa4WSvxiqSsfFtfhm4Afh?thread=cmsg_01Lpa4WSvxiqSsfFtfhm4Afh7ZKmqPq2to8wGxq68Fk4ja

> **The question (from the PDF):** Design a system that aggregates stock data for specific companies and displays it in real time on a dashboard for subscribed users. The system pulls data from API services that report stocks bought for a company, e.g. `[Amazon_stock, 12 units, 10 USD]`. For each company, compute the **volume** = sum of (units × price) and store it in a database. Subscribed users see a dashboard of the **top 50 companies by volume over the past 24 hours**. If a user subscribes to fewer than 50 companies, the dashboard shows only those; otherwise it shows the top 50. The dashboard updates in real time. *(The reporter's interviewer cared mostly about the ranking algorithm: they proposed sharding companies across servers, merging per-shard sorted lists like "merge k sorted lists", and pushing to dashboards over WebSockets.)*

**Duplicates of this question in the PDF:** none. Q2 (LSE feed to the terminal) and Q14 (stock alerts) also consume market data, but Q2 is about per-symbol quotes and history, and Q14 is about per-user price thresholds. Neither ranks companies over a sliding window, so both stay on the list.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min · deep dive (the algorithm) 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"Two ideas carry this question: a rolling 24-hour sum per company, and a per-user top 50 that stays live. I'll pin down both before drawing anything."*

1. **Ingest trades** from external trade API services: `(company, units, price)` plus a trade id and timestamp.
2. **Compute each company's 24-hour volume**: `volume = Σ units × price` over trades in the last 24 hours (a **rolling** window, so old trades drop out as time passes).
3. **Store volume per company** in a database (the question asks for this explicitly).
4. **Let users subscribe and unsubscribe** to companies.
5. **Show each user a dashboard** of their subscribed companies ranked by 24h volume: all of them if they follow fewer than 50, otherwise the top 50.
6. **Update the dashboard in real time** as volumes change.

**Interpretation I'd confirm out loud:** "top 50" means **top 50 among the user's subscribed companies**, because the question makes the list depend on how many companies the user subscribed to. If the interviewer meant a **global** top 50 shown to every subscriber, the design gets simpler (one shared list, broadcast), and I'll show that variant in follow-up 5.

**Assumptions I'd state out loud:**

- **Scale.** ~10,000 listed companies. Trades arrive at **~10K/s on average, ~50K/s peaks** (market open/close). ~1M users, **~200K dashboards open at peak**; a typical user follows ~20–200 companies, a power user up to all 10K.
- The trade APIs are **pull-based** (we poll them with a cursor) and each trade has a **unique id** from the source. If they push instead, the ingest side just becomes a webhook; nothing else changes.
- **"Real time" = within about 1 second.** Humans read a dashboard; sub-second updates for 50 rows would just flicker.
- Prices are in one currency (USD). Multi-currency would add an FX conversion step at ingest.
- **Out of scope:** charts, historical analytics beyond 24h, alerts.

## 2. Non-Functional Requirements

| Requirement | Why it matters here |
|---|---|
| **Freshness (≈1 s end to end)** | The dashboard is "real time". A trade should move the ranking within a second or two. |
| **Accuracy of the volume** | It's money: count each trade exactly once (no duplicates after retries), use exact decimals, expire trades at the right time. |
| **Scalable fan-out** | 200K open dashboards, each with its own list. Recomputing everything per user per trade would melt. |
| **Availability** | Dashboards should keep working (maybe a few seconds stale) if one component fails. |
| **Recoverability** | If the aggregator crashes, it must rebuild the 24h state without re-reading 24 hours of raw trades from scratch. |

**Key trade-off: freshness vs. cost.** Updating every dashboard on every trade is 50K trades/s × thousands of affected users, mostly for changes nobody can perceive. I **conflate**: aggregate trades continuously, but publish volume snapshots **once per second**, and push each user at most one diff per second. That caps the work at "number of companies that changed per second", no matter how many trades arrive.

**Second trade-off: exact vs. bucketed sliding window.** An exact rolling window needs every trade of the last 24h in memory (~860M trades/day at average). I use **1-minute buckets** (1,440 per company), which means a trade expires between 24h00m and 24h01m after it happened. I'd call that out and confirm it's acceptable; follow-up 4 covers the exact version.

## 3. Core Entities and Data Model (≈4 min)

*"Raw trades for audit and replay, per-minute volume buckets as the durable form of the window, one current-volume row per company, and subscriptions."*

**Storage choices:**

- **PostgreSQL** (or TimescaleDB, which is Postgres with time partitioning) for trades, minute buckets, current volume and subscriptions. Everything is structured and relational, and the volumes are small.
- **Kafka** between ingest and aggregation: a durable, replayable log keyed by company.
- **Redis** for the live, in-memory view gateways and APIs read: current volume per company and a global sorted set.

```sql
-- Reference data
CREATE TABLE companies (
  company_id   INT PRIMARY KEY,
  symbol       VARCHAR(16) NOT NULL UNIQUE,     -- 'AMZN'
  name         VARCHAR(200) NOT NULL
);

-- Raw trades: audit trail and replay source. Written by the Ingestor.
CREATE TABLE trades (
  source        VARCHAR(32)   NOT NULL,          -- which trade API
  trade_id      VARCHAR(64)   NOT NULL,          -- id from that API
  company_id    INT           NOT NULL REFERENCES companies,
  units         BIGINT        NOT NULL CHECK (units > 0),
  price         NUMERIC(18,6) NOT NULL CHECK (price > 0),
  traded_at     TIMESTAMPTZ   NOT NULL,          -- event time from the source
  ingested_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
  PRIMARY KEY (source, trade_id, traded_at)     -- dedupe; traded_at is the partition key
) PARTITION BY RANGE (traded_at);               -- daily partitions, drop after N days

-- The 24h window, durably: one row per company per minute. Written by the Aggregator.
CREATE TABLE company_volume_minute (
  company_id    INT           NOT NULL REFERENCES companies,
  minute_start  TIMESTAMPTZ   NOT NULL,
  volume        NUMERIC(24,6) NOT NULL,          -- Σ units × price in that minute
  trade_count   INT           NOT NULL,
  PRIMARY KEY (company_id, minute_start)
);

-- Current rolling 24h volume per company ("stored in a database for each company").
CREATE TABLE company_volume (
  company_id    INT PRIMARY KEY REFERENCES companies,
  volume_24h    NUMERIC(24,6) NOT NULL,
  as_of         TIMESTAMPTZ   NOT NULL           -- snapshot time
);

-- Who follows what. Written by the Subscription API.
CREATE TABLE subscriptions (
  user_id       BIGINT NOT NULL,
  company_id    INT    NOT NULL REFERENCES companies,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, company_id)
);
CREATE INDEX subscriptions_by_company ON subscriptions (company_id, user_id);

-- Where each poller left off in each trade API. Written by the Ingestor.
CREATE TABLE ingest_cursors (
  source        VARCHAR(32) PRIMARY KEY,
  cursor        VARCHAR(128) NOT NULL,
  updated_at    TIMESTAMPTZ NOT NULL
);

-- Aggregator's position in Kafka, committed in the same DB transaction as its buckets.
CREATE TABLE aggregator_offsets (
  kafka_partition INT PRIMARY KEY,
  next_offset     BIGINT NOT NULL
);
```

**Relationships and why:**

- `companies 1 — N trades`, `companies 1 — N company_volume_minute`, `companies 1 — 1 company_volume`, `users N — M companies` through `subscriptions`.
- `subscriptions` PK `(user_id, company_id)` answers "what does this user follow" (dashboard load); the reverse index `(company_id, user_id)` answers "who follows this company" if we ever need targeted fan-out.
- `trades` PK includes the source's id, so a re-polled trade is inserted once. `volume` is **derived, never updated in place from the API**, so it can always be rebuilt from trades.
- **Money types:** `NUMERIC`, never float. 12 units × 10.10 USD must sum exactly across millions of trades.
- **Size:** `company_volume_minute` is at most 10K × 1,440 = 14.4M rows per day, and in practice far fewer because most companies don't trade every minute. Tiny.

The SQL definition of the requirement, which I'd write if asked (fine for a page load, too slow as the real-time path):

```sql
-- Dashboard for user :uid, computed straight from the minute buckets
SELECT c.symbol, SUM(m.volume) AS volume_24h
FROM subscriptions s
JOIN company_volume_minute m ON m.company_id = s.company_id
JOIN companies c            ON c.company_id = s.company_id
WHERE s.user_id = :uid
  AND m.minute_start > now() - INTERVAL '24 hours'
GROUP BY c.symbol
ORDER BY volume_24h DESC
LIMIT 50;           -- fewer than 50 subscriptions → returns all of them
```

With `company_volume` maintained, it's just a join and a sort:

```sql
SELECT c.symbol, v.volume_24h
FROM subscriptions s
JOIN company_volume v ON v.company_id = s.company_id
JOIN companies c      ON c.company_id = s.company_id
WHERE s.user_id = :uid
ORDER BY v.volume_24h DESC
LIMIT 50;
```

## 4. API Design (≈3 min)

*"Three REST endpoints and one WebSocket. The trade APIs are external, so we're a client of theirs, not a server."*

**Subscribe / unsubscribe**

```
PUT /v1/users/me/subscriptions/{symbol}        → 204 No Content (idempotent)
DELETE /v1/users/me/subscriptions/{symbol}     → 204 No Content
GET /v1/users/me/subscriptions                 → 200 {"symbols": ["AMZN","AAPL", ...]}
```
Status codes: 204, 401 (not logged in), 404 (unknown symbol), 409 is never needed because PUT is idempotent. `PUT` on a resource path means a double click or retry doesn't create two subscriptions.

**Dashboard snapshot** (initial load, and the fallback if WebSockets are blocked)

```
GET /v1/dashboard
200 OK
{
  "as_of": "2026-09-28T14:03:07Z",
  "version": 88412,                     // snapshot sequence; WS diffs continue from it
  "window": "24h",
  "subscribed_count": 214,
  "rows": [
    {"rank": 1, "symbol": "AAPL", "volume_24h": "18422093311.50"},
    {"rank": 2, "symbol": "NVDA", "volume_24h": "17110022019.00"},
    ...                                  // up to 50 rows
  ]
}
```
Status codes: 200, 401. Volumes are strings so JSON doesn't round them to floats.

**Live updates: WebSocket**

```
GET /v1/dashboard/stream   (Upgrade: websocket)

server → client, first message:
{"type":"snapshot","version":88412,"rows":[ ... ]}

server → client, at most once per second, only when the user's list changed:
{"type":"diff","version":88413,
 "rows":[ {"rank":2,"symbol":"TSLA","volume_24h":"17190000000.00"},
          {"rank":3,"symbol":"NVDA","volume_24h":"17110022019.00"} ],
 "removed":["META"]}          // fell out of this user's top 50
```

**Why a WebSocket:** updates are server-initiated and frequent, so polling would either be stale or waste requests. **Server-Sent Events** would also work, since the stream is one-way; I pick WebSockets because the client can also send "I subscribed to X, refresh my list" on the same connection, but I'd say SSE is a fine alternative. If `version` in a diff isn't `last + 1` (a missed message), the client re-requests a snapshot.

## 5. High-Level Design (≈13 min)

*"I'll start with the simplest thing that works and grow it: poll APIs, sum per company, rank per user. Then I'll show where each piece breaks at scale."*

**The naive version:** one service polls the APIs, inserts trades, and every dashboard polls the SQL above every second. It's correct, but 200K users × 1 query/s over a 24h sum is 200K heavy aggregations per second, and expiry is implicit in the query. So I precompute the rolling volume, and push instead of poll.

```mermaid
flowchart LR
    subgraph EXT["External"]
      API1["Trade API A"]
      API2["Trade API B"]
    end
    ING["Ingestors<br/>poll with cursor, dedupe"]
    K1[["Kafka: trades<br/>key = company_id"]]
    AGG["Volume Aggregators<br/>1,440 minute buckets per company"]
    DB[("PostgreSQL<br/>trades, company_volume_minute,<br/>company_volume, subscriptions")]
    K2[["Kafka: volume-ticks<br/>1 snapshot per second"]]
    R[("Redis<br/>volume hash + global ZSET")]
    GW["WebSocket Gateways<br/>per-user top 50"]
    SUB["Subscription + Dashboard API"]
    U["User dashboards"]

    API1 --> ING
    API2 --> ING
    ING -- "insert trades" --> DB
    ING --> K1 --> AGG
    AGG -- "minute buckets + offsets" --> DB
    AGG -- "changed volumes, every 1 s" --> K2
    K2 --> R
    K2 --> GW
    U -- "REST" --> SUB
    SUB --> DB
    SUB --> R
    U <-- "WebSocket diffs" --> GW
    GW -- "load subscriptions" --> SUB
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Ingestors** | Poll each trade API with a saved cursor, normalize to `(company_id, units, price, traded_at, trade_id)`, insert into `trades` (dedupe on PK), publish **only newly inserted** trades to Kafka, then advance the cursor. | writes `trades`, `ingest_cursors`, Kafka `trades` |
| **Kafka `trades`** | Durable, replayable buffer. **Keyed by `company_id`** so all trades for a company go to one partition, one aggregator: no cross-server locking on a company's sum. | |
| **Volume Aggregators** | Each owns some partitions, so some companies. Per company it keeps a ring of 1,440 minute buckets and a running `volume_24h`. Adds trades, expires old minutes, flushes buckets to the DB, and emits changed volumes once per second. | writes `company_volume_minute`, `company_volume`, `aggregator_offsets`, Kafka `volume-ticks` |
| **Kafka `volume-ticks`** | Once per second, each aggregator publishes `{company_id: volume_24h}` for companies whose volume changed. At most 10K entries/s total, ~300 KB/s. Every gateway reads **all** of it. | |
| **Redis** | Current volume per company (`HSET vol`) and a global sorted set (`ZADD rank`). Serves snapshot requests and new connections fast. | written by a small tick consumer |
| **WebSocket Gateways** | Hold user connections. Keep an **in-memory copy of all 10K company volumes** (it's tiny) and, per connected user, their subscription set and current top-50. On each tick, recompute only the affected users and push diffs. | reads `volume-ticks`, subscriptions via API |
| **Subscription + Dashboard API** | Subscribe/unsubscribe, snapshot endpoint. Notifies the user's gateway when subscriptions change. | reads/writes `subscriptions`, reads Redis |

### Workflow A: Ingesting trades

1. An Ingestor polls `GET /trades?after=<cursor>` on Trade API A (one ingestor owns each source, via a lease, so two don't double-poll).
2. For the page of trades it maps symbol → `company_id` and validates `units > 0`, `price > 0`.
3. `INSERT INTO trades ... ON CONFLICT DO NOTHING RETURNING trade_id`. Only rows actually inserted are new.
4. It publishes the new trades to Kafka `trades` with key `company_id`, waiting for `acks=all`.
5. Only then does it write the new `ingest_cursors.cursor`. If it crashes before that, it re-polls the same page; the DB dedupes and nothing is double-counted.

*Edge:* crash **after** the insert but **before** publishing would lose the trades from the stream (they'd be in `trades` but the insert now returns nothing on retry). Fix: publish every trade in the page, not just new ones, and let the aggregator dedupe on `(source, trade_id)` too, or use a transactional outbox. I'd take the simpler "aggregator dedupes" route: it keeps a set of trade ids seen in the last few minutes, and re-polls only repeat recent pages.

### Workflow B: Aggregating the rolling 24h volume (the core)

Per company, in memory on its aggregator:

```
buckets[1440]      // volume per minute, indexed by minute % 1440
bucket_minute[1440]// which absolute minute each slot currently holds
volume_24h         // running sum of the live buckets
```

1. A trade arrives for AMZN: `v = units × price` (12 × 10 = 120 USD), `m = floor(traded_at / 60 s)`.
2. If `m` is older than `now − 24h`, it's too late to count: drop it (and log it).
3. If slot `m % 1440` holds an older minute, that minute has expired: subtract it from `volume_24h` and reset the slot.
4. Add: `buckets[slot] += v`, `volume_24h += v`, mark AMZN dirty.
5. **Every minute**, a timer expires the minute that just left the window for **every** company, even ones with no trades (otherwise a quiet company's volume would never go down). Expired companies are marked dirty too.
6. **Every second**, the aggregator publishes `{company_id, volume_24h, as_of}` for dirty companies to `volume-ticks`, and clears the dirty set.
7. **Every few seconds**, it flushes dirty buckets: in one DB transaction, `UPSERT company_volume_minute`, `UPSERT company_volume`, and `UPDATE aggregator_offsets` to the Kafka offset it has processed. Offset and state commit together, so a replay after a crash never double-adds (same trick as Q3).

Each operation is **O(1)** per trade and **O(companies)** per minute. 10K companies × 1,440 buckets × 16 bytes ≈ 230 MB in total, split across aggregators.

### Workflow C: Opening a dashboard

1. The client calls `GET /v1/dashboard`. The API reads the user's subscriptions (`WHERE user_id = ?`, ~200 rows) and their volumes from Redis (`HMGET vol ...`), selects the top 50 with a heap, and returns the snapshot with the current tick `version`.
2. The client opens the WebSocket. The gateway loads the user's subscription set, computes the same top 50 from its in-memory volumes, sends a `snapshot` message and registers the user in `company → local users` maps.

### Workflow D: Pushing live updates

1. Every second, each gateway consumes one tick: the set `C` of companies whose volume changed, with their new volumes. It updates its in-memory volume table.
2. For each changed company `c` in `C`, it looks up **locally connected** users who follow `c` (a per-gateway inverted index `company_id → [connection]`).
3. For each affected user it updates their top 50 (algorithm in 6.2) and, if the visible list or its numbers changed, sends one `diff` with `version + 1`.
4. A user whose companies didn't change gets nothing that second.

### Workflow E: Subscribing to a new company

1. `PUT /v1/users/me/subscriptions/TSLA` inserts into `subscriptions` (idempotent PK).
2. The API publishes a small `subscription-changed` event (or calls the user's gateway, found via a Redis `user → gateway` key).
3. The gateway adds TSLA to that user's set and index, re-ranks, and pushes a diff. If TSLA beats the user's 50th company, it appears immediately.

### Flow diagrams

The published diagram page has these rendered: architecture, data model, end-to-end sequence, per-workflow flowcharts, the ranking algorithm, and failure paths. The end-to-end path in one picture:

```mermaid
sequenceDiagram
    autonumber
    participant T as Trade API
    participant I as Ingestor
    participant K as Kafka trades
    participant A as Aggregator (AMZN's partition)
    participant V as Kafka volume-ticks
    participant G as WS Gateway
    participant U as User dashboard
    I->>T: GET /trades?after=cursor
    T-->>I: [AMZN, 12 units, 10 USD, id 991]
    I->>I: INSERT trades ON CONFLICT DO NOTHING
    I->>K: publish key=AMZN (acks=all)
    I->>I: save cursor
    K->>A: trade
    A->>A: bucket[14:03] += 120, volume_24h += 120
    Note over A: once per second
    A->>V: {AMZN: 4,210,337,120.00}
    V->>G: tick v88413
    G->>G: users following AMZN: re-rank their top 50
    G-->>U: diff v88413 (AMZN moves 7 to 6)
```

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

*"This is where the reporter's interviewer spent the time, so I'd go deepest on the ranking."*

### 6.1 The sliding window: why buckets, and what they cost

**Problem.** A 24-hour **rolling** sum must go up when trades arrive and go down when trades age out, for every company, continuously.

**Solution.** Per company, a ring of 1,440 one-minute buckets plus a running total (Workflow B). Add is O(1); expiry is O(1) per company per minute.

**Why it fits.** Constant memory per company regardless of trade rate, exact to the minute, and the buckets double as the durable table `company_volume_minute`, so recovery is "load 1,440 rows per company", not "re-read 24h of trades".

**Trade-offs.** A trade expires up to one minute late. Volumes **decrease**, which matters for ranking (6.2). A running total accumulates floating-point error, so I use exact decimals (or integer micro-dollars) and periodically recompute `volume_24h` from the buckets as a check.

**Alternatives.** Exact window: keep a per-company queue of individual trades and pop from the front as they turn 24h old; exact, but memory grows with trade count (tens of GB at peak). A stream processor (Flink sliding windows, e.g. 24h window with 1-minute slide) gives the same bucketed semantics with built-in checkpointing; I'd mention it as the "buy, don't build" option and note it handles watermarks for late trades.

### 6.2 The ranking algorithm (the heart of the interview)

Two separate problems hide here: **(a) rank companies globally**, and **(b) give each user the top 50 of their own set.**

**(a) Global ranking.** Naive: sort 10K companies on every change, O(N log N). Better: an ordered structure keyed by volume (a balanced BST / skip list, which is what a Redis sorted set is). Each volume change is a delete + insert, **O(log N)**; top 50 is a walk of 50 nodes. With N = 10K this fits comfortably on **one** node; I'd say so rather than shard prematurely.

**When would you shard, and how?** If N were millions (e.g. every instrument worldwide), I'd use the reporter's idea with one correction:

1. **Shard by `hash(company_id)`, not by first letter.** Letters are skewed (lots of "S" and "A" companies, and AAPL, AMZN get the most trades), so letter-based shards would be hot and uneven.
2. Each shard keeps its companies ordered and publishes its **local top K** (K = 50) every second.
3. A merger combines S shard lists with a **min-heap of size S** (the "merge k sorted lists" technique) and stops after 50 pops: **O(K log S)**.
4. **Why it's correct:** any company in the global top 50 must be in its own shard's top 50 (otherwise 50 companies in that shard alone beat it). So the union of local top-50s always contains the global top 50.

**(b) Per-user top 50 of subscribed companies.** This is what the question actually asks, and the global list doesn't answer it: a user following 214 small-caps may have none of them in the global top 50.

- **On load:** for a user with S subscriptions, select the top `min(50, S)` with a **size-50 min-heap**: O(S log 50). Fewer than 50 subscriptions falls out naturally: you just return all S, sorted.
- **Live, incrementally**, per connected user the gateway keeps their subscribed companies **in an ordered structure by volume** (S is usually ~200, so this is a few KB). On a tick, for each changed company the user follows: remove old entry, insert new, O(log S). Then read the first 50. Diff against what was sent last time; send only changed rows.
- **Why not just a min-heap of the top 50?** Because volumes go **down** in a sliding window. If the 5th company decays below the 50th, a heap of only the top 50 doesn't know who the 51st is and must rescan all S. Keeping the whole subscribed set ordered avoids that, and it's cheap because S is small.
- **Alternative for users following nearly everything:** walk the **global** ordered list from the top and filter by the user's set until 50 hits: fast when their set is large (early hits), slow when small. So: small sets use their own ordered set, huge sets use the filtered global walk. I'd only mention this if pushed.

**Cost check.** Per second, ~2K companies change (most trading is concentrated). Each gateway handles ~10K connections. With ~200 subscriptions each, a given change touches about 10K × 200 / 10K ≈ 200 local users, so ~400K O(log S) updates per gateway per second: comfortable. And per-user work is bounded by one diff per second.

### 6.3 Fan-out: broadcast the ticks, compute at the edge

**Problem.** A volume change for AAPL affects every user who follows AAPL: maybe 300K of 1M users. Deciding who to notify centrally would mean a huge fan-out service.

**Solution.** **Broadcast** the whole (small) tick to every gateway and let each gateway figure out its own affected users from a local inverted index. The tick is at most 10K numbers per second, so broadcasting it to 20–50 gateways is nothing.

**Why it fits.** The data shared by everyone (company volumes) is small; the per-user part (the ranking) is local to the connection. So compute moves to where the connection lives, and adding users means adding gateways, with no central bottleneck.

**Trade-off / alternative.** If the shared data were big (e.g. millions of instruments), broadcasting everything to every gateway stops working; then gateways would subscribe only to the companies their connected users follow (Redis pub/sub channel per company, as in Q2).

### 6.4 Correctness: duplicates, late trades, and crashes

- **Duplicate trades** (re-polled page, ingestor retry): `trades` PK dedupes at ingest; the aggregator also tracks recent `(source, trade_id)`s. Exactly-once **effect** on the volume.
- **Aggregator crash:** its partitions move to another aggregator, which loads `company_volume_minute` for its companies (last 24h) and `aggregator_offsets`, then resumes Kafka from `next_offset`. Because buckets and offset were committed in **one transaction**, the replayed trades were never counted, so nothing is double-added. Anything after the last flush (a few seconds) is re-read from Kafka.
- **Late or out-of-order trades:** bucket by **event time** (`traded_at`), not arrival time, so a trade that arrives 3 minutes late still lands in the right minute and expires on time. Trades older than the window are dropped and counted in a metric.
- **Corrections / cancelled trades:** if the source sends a cancel, it's a negative trade in the same bucket. (Worth asking the interviewer if trades can be busted.)

### 6.5 Bottlenecks when traffic grows

- **10× trades (500K/s):** add Kafka partitions and aggregators (company-keyed, so they scale linearly). The hot-company problem (AAPL on one partition) is handled by **pre-aggregating in the ingestor**: sums are associative, so the ingestor can send "AAPL, minute 14:03, +1.2M USD, 40 trades" every 100 ms instead of 40 messages. Nothing downstream changes.
- **10× users:** more gateways. The tick stream is the same size regardless of user count.
- **Aggregator falls behind:** ticks carry `as_of`; the dashboard shows "as of 14:03:07" and turns amber if it lags > 5 s. Kafka buffers the backlog; catch-up is (backlog ÷ spare capacity).
- **Database:** writes are ~10K bucket upserts per flush, reads are subscription lookups on load. Not the bottleneck. `trades` is the biggest table: daily partitions, drop after the retention period.

## 7. Interviewer Follow-ups

**1. "Why not shard companies by first letter like you'd split a phone book?"**
*Testing:* awareness of skew and hot partitions.
*Answer:* Letter distribution is uneven and the busiest tickers cluster (AAPL, AMZN, AMD under "A"). Hashing `company_id` spreads companies evenly. Even with hashing, one company can be hot, which I handle by pre-aggregating trades per company per 100 ms in the ingestors, since sums combine. Letter ranges only make sense if you need range scans by name, which ranking doesn't.

**2. "Walk me through the merge step. Why is merging local top-50s enough for a global top 50?"**
*Testing:* the algorithm the reporter was grilled on.
*Answer:* Each shard publishes its companies sorted by volume, top 50 only. Put the head of each list in a max-heap (S entries). Pop the max, push the next element from that list, repeat 50 times: O(50 log S). Correctness: a company outside its shard's top 50 has 50 companies above it in that shard alone, so it can't be in the global top 50. With 10K companies I'd actually skip sharding and use one sorted set; sharding pays off at millions of items.

**3. "Volumes go down as trades expire. Does that break your incremental top 50?"**
*Testing:* noticing that sliding windows aren't monotonic.
*Answer:* It breaks a "keep only a top-50 min-heap" approach: when a member drops, you don't know the 51st without a rescan. That's why each user's full subscribed set is kept ordered (S ≈ 200, cheap). The global ranking uses a sorted set that supports decreases in O(log N). And expiry runs every minute for all companies, so decays arrive as normal ticks.

**4. "The interviewer wants the exact last 24 hours, to the second."**
*Testing:* precision vs. cost.
*Answer:* Keep smaller buckets (1-second buckets = 86,400 per company, fine for active companies) or a per-company FIFO of individual trades, popping any trade whose `traded_at < now − 24h` on a timer. Memory scales with trade count (~860M trades/day ≈ tens of GB), so I'd store compact tuples (timestamp, amount) and still keep minute rollups for recovery. I'd first ask whether a minute of fuzz at the edge actually matters to a dashboard user.

**5. "Actually, every user sees the same global top 50, filtered to show only their subscribed ones if fewer than 50."**
*Testing:* adapting to a changed requirement.
*Answer:* Simpler. One **Ranker** consumes `volume-ticks`, maintains the global sorted set, and publishes the top 50 list once per second when it changes. Gateways broadcast that same list to all users with ≥ 50 subscriptions; for the rest they show their subscribed companies sorted (small, local). The per-user ordered sets go away.

**6. "What happens if a WebSocket gateway dies?"**
*Testing:* connection-state recovery.
*Answer:* Gateways hold no durable state: only connections, a copy of volumes (rebuilt from Redis on start) and per-user views (rebuilt from subscriptions). Clients reconnect with backoff through the load balancer to another gateway, which sends a fresh `snapshot`. Users see a second or two of "reconnecting", nothing is lost because the truth lives in the aggregators and DB.

**7. "Can you show the volume for 7 days or 1 month too?"**
*Testing:* reusing aggregates (same idea as Q3).
*Answer:* Don't sum minute buckets over a month. Roll minutes up into hourly and daily tables (`company_volume_hour`, `company_volume_day`) with a background job. Longer windows = sum of whole days + partial hours at the edges, a few hundred rows per company. Keep one ranking per supported window if they need to be live; otherwise compute on request and cache for a minute.

**8. "A trade API goes down for 10 minutes, then sends everything at once."**
*Testing:* backpressure and event time.
*Answer:* The ingestor resumes from its saved cursor, so nothing is skipped. Kafka absorbs the burst; aggregators bucket each trade by its **event time**, so the backlog lands in the right minutes. Dashboards show volumes that are slightly low for 10 minutes and then catch up. I'd display "data delayed from source X" when an ingestor's lag exceeds a threshold, so users don't misread the ranking.

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** **Ingestors** poll the trade APIs with a cursor, dedupe on the trade id and publish to Kafka keyed by company. **Volume Aggregators** keep a 24h rolling sum per company with **1,440 one-minute buckets**, persist buckets + Kafka offset in one DB transaction, and publish changed volumes **once per second**. **WebSocket Gateways** get every tick, hold all company volumes in memory, and maintain each connected user's **top 50 of their subscribed companies**, pushing one diff per second at most.
- **Storage decisions:** PostgreSQL for `trades` (dedupe PK, daily partitions), `company_volume_minute` (the durable window), `company_volume` (current value per company, as the question asks) and `subscriptions`; Redis for the live volume hash and sorted set; Kafka as the replayable buffer.
- **Critical data flow:** poll → insert trade (dedupe) → Kafka by company → bucket += units × price, expire old minute → tick every second → gateway re-ranks affected users → WebSocket diff.
- **Main trade-offs:**
  1. **Minute buckets vs. an exact window:** constant memory and cheap recovery, at the cost of up to one minute of fuzz on expiry.
  2. **Conflating to 1-second ticks:** bounded work and no flicker, at the cost of up to a second of delay.
  3. **Broadcast ticks, rank at the edge:** no central fan-out bottleneck because the shared data is small; wouldn't work if the universe were millions of instruments.
- **Biggest bottleneck:** the per-user ranking under fan-out. Addressed by per-gateway inverted indexes (only affected users are touched), per-user ordered sets that handle decreasing volumes in O(log S), and conflation. Hot companies on the ingest side are handled by pre-aggregating trades before Kafka.

---

## Learning Notes (concepts worth being able to explain)

- **Tumbling vs. sliding windows:** "volume per calendar day" is a tumbling window (resets at midnight). "Past 24 hours" is a sliding window: it moves continuously, so values go **down** as well as up. Say which one you're building in the first five minutes.
- **Bucketed sliding window:** approximating a sliding window with fixed small buckets (here 1 minute) is the standard trick: constant memory, O(1) add and expire, precision = bucket size. The same idea powers rate limiters (Q29).
- **Top-K with a heap:** to pick the top K of N, keep a **min-heap of size K**: O(N log K). To merge S sorted lists and take K, use a heap of size S: O(K log S). Know both, and know that heaps don't support "an element's value decreased" well, which is why a sorted set (skip list / balanced tree) is used when scores change.
- **Local top-K is sufficient for global top-K** when shards partition the items (each company lives in exactly one shard). It would **not** be sufficient if the same item's score were split across shards (e.g. AAPL trades counted partly on shard 1 and partly on shard 2); then you'd need to sum first. That's why the trades topic is keyed by company.
- **Conflation:** for dashboards, only the latest value matters, so collapse many updates into one per interval. It turns "work proportional to trades" into "work proportional to companies × ticks". Q2 used the same idea per symbol.
- **Event time vs. processing time:** bucket by when the trade happened, not when you received it, so late data counts correctly and expires on schedule.
- **Offset + state in one transaction:** `volume += n` is not idempotent, so the offset must be stored atomically with the state (as in Q3), unlike Q6's idempotent insert where the offset could live in Kafka.
- **How to present it:** state the per-user interpretation, write the SQL definition first (it proves you understand the requirement), then show why it can't be the real-time path, then introduce buckets, ticks and the gateway ranking. Spend the deep dive on 6.2, since that's where this interviewer is known to push.
- **Compared with earlier questions:** Q3 ranked news by reads over fixed windows with SQL rollups; Q7 ranks companies by a money sum over a **sliding** window, with a live per-user view. Q2 pushed raw quotes; Q7 pushes a derived, personalised ranking.
