# Q2. London Stock Exchange Feed for the Bloomberg Terminal

# https://claude.ai/code/project/chan_01Lpa4WSvxiqSsfFtfhm4Afh?thread=cmsg_01Lpa4WSvxiqSsfFtfhm4Afh3pCLvUvDBaTgEqXQTs4iUQ

> **The question (from the PDF):** Design a subsystem for the Bloomberg Terminal that gets data from the London Stock Exchange (LSE) and displays it to users. Functional requirements: (1) users can subscribe to any company's stock and see real-time updates, (2) users can access historical data for a stock over a time range, (3) statistics and analytics are required as well.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min · deep dive 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"Let me restate what the system has to do, then confirm a few assumptions."*

1. **Ingest the LSE market data feed** continuously during trading hours: trades (price, size) and top-of-book quotes (best bid / best ask) for every listed instrument.
2. **Subscribe to stocks and see live updates**: a user picks any set of LSE stocks (a watchlist), and their Terminal screen updates in real time while it is open.
3. **Historical data by time range**: for one stock and a `from`/`to` range, return price history at a sensible resolution (ticks for the last few minutes, 1-minute bars for a day, daily bars for years).
4. **Statistics and analytics** for a stock over a period: open / high / low / close, % change, volume, VWAP, and a few standard indicators (moving averages, 52-week high/low, average daily volume, volatility).

**Assumptions I'd state out loud:**

- **Scale.** The LSE has a few thousand instruments; I'll plan for **~5K symbols**. Message rate averages **~20K msgs/s** with bursts of **~200K msgs/s** at the open (08:00) and the closing auction (16:30). That's roughly **500M messages/day**.
- **Users.** Bloomberg has ~300K Terminal users; I'll plan for **~100K concurrent** sessions, each watching **~50 symbols** on average.
- **"Real-time"** means a human-visible screen: an update should appear within **~100–200 ms** of LSE publishing it. It does **not** mean every single tick must be rendered; a screen repainting 10 times a second per symbol is plenty.
- **Out of scope:** placing orders, full order-book depth (level 2), other exchanges (but the design should let us add them), and the details of licensing. I'll just note that users must be **entitled** to LSE data, so we check that when they subscribe.

## 2. Non-Functional Requirements

| Requirement | Why it matters here |
|---|---|
| **Low latency (live path)** | Traders act on what the screen shows. p99 of ~200 ms from exchange to screen. |
| **Correctness / no gaps** | Missing or out-of-order ticks mean wrong prices, wrong highs/lows, wrong volume. Every message from the LSE must be accounted for, in order, per symbol. |
| **High availability during market hours** | 08:00–16:30 London time is when it matters. A crashed component must fail over in seconds, not minutes. |
| **Fan-out scalability** | One tick on a popular stock (e.g. Vodafone `VOD.L`) may go to tens of thousands of screens. |
| **Durability of history** | Historical data is permanent and is what analytics are built on. Never lose a stored tick. |
| **Isolation of slow clients** | One user on a bad network must not slow the stream for everyone else. |

**Key trade-off:** the system has **two paths with opposite priorities**.
- The **live path** favours latency and freshness. For display, the *latest* price matters most, so we can **conflate** (skip intermediate updates) for slow clients.
- The **history/analytics path** favours completeness and accuracy. It must store **every** tick and can be a few seconds behind.

Splitting them is the main design decision, and I'll come back to it.

## 3. Core Entities and Data Model (≈3–4 min)

Two kinds of storage: a **relational DB** (Postgres) for reference data and user subscriptions, and a **time-series DB** for market data. Plus an in-memory store (Redis) for the latest quote of each symbol.

**`instruments`** (Postgres): reference data for each tradable stock.
```sql
instruments (
  symbol_id    INT PRIMARY KEY,          -- internal id, used everywhere else
  ticker       VARCHAR(16) NOT NULL,     -- e.g. VOD.L
  isin         CHAR(12) NOT NULL UNIQUE, -- global security identifier
  name         TEXT NOT NULL,            -- Vodafone Group PLC
  exchange     VARCHAR(8) NOT NULL,      -- LSE (room for more exchanges later)
  currency     CHAR(3) NOT NULL,         -- GBX / GBP
  is_active    BOOLEAN NOT NULL DEFAULT TRUE,
  UNIQUE (exchange, ticker)
)
```

**`user_subscriptions`** (Postgres): the user's watchlist, so it survives logouts and reconnects.
```sql
user_subscriptions (
  user_id     UUID NOT NULL,
  symbol_id   INT  NOT NULL REFERENCES instruments(symbol_id),
  created_at  TIMESTAMP NOT NULL,
  PRIMARY KEY (user_id, symbol_id)
)
```
This table is **not** used for routing live ticks. Routing happens in memory on the gateways (section 5). The table is only read when a user connects, to restore their watchlist.

**`ticks`** (time-series DB, e.g. TimescaleDB): every trade and quote update, append-only.
```sql
ticks (
  symbol_id    INT          NOT NULL,
  exchange_ts  TIMESTAMPTZ  NOT NULL,   -- time LSE stamped the event
  seq          BIGINT       NOT NULL,   -- LSE sequence number: ordering + dedupe
  event_type   CHAR(1)      NOT NULL,   -- T = trade, Q = quote, X = trade cancel
  price        NUMERIC(18,6),
  size         BIGINT,
  bid          NUMERIC(18,6),
  ask          NUMERIC(18,6),
  PRIMARY KEY (symbol_id, exchange_ts, seq)
)
-- hypertable: partitioned into 1-day chunks by exchange_ts; old chunks compressed
```
The primary key starts with `symbol_id` because every query is "one symbol, one time range". `seq` makes re-inserting the same message a no-op (idempotent writes).

**`bars_1m` and `bars_1d`** (time-series DB): precomputed OHLCV bars, one row per symbol per bucket.
```sql
bars_1m (
  symbol_id     INT NOT NULL,
  bucket_start  TIMESTAMPTZ NOT NULL,   -- e.g. 2026-09-28 09:31:00
  open  NUMERIC(18,6), high NUMERIC(18,6), low NUMERIC(18,6), close NUMERIC(18,6),
  volume        BIGINT,
  vwap          NUMERIC(18,6),          -- sum(price*size) / sum(size)
  trade_count   INT,
  PRIMARY KEY (symbol_id, bucket_start)
)
-- bars_1d has the same shape with trade_date DATE instead of bucket_start
```
Bars are **derived** from `ticks` (only trades count towards OHLCV). They exist so a 1-year chart reads ~250 rows instead of hundreds of millions of ticks.

**`daily_stats`** (time-series DB or Postgres): end-of-day analytics, one row per symbol per day.
```sql
daily_stats (
  symbol_id        INT  NOT NULL,
  trade_date       DATE NOT NULL,
  close            NUMERIC(18,6),
  change_pct       NUMERIC(9,4),
  sma_50           NUMERIC(18,6),
  sma_200          NUMERIC(18,6),
  high_52w         NUMERIC(18,6),
  low_52w          NUMERIC(18,6),
  avg_volume_30d   BIGINT,
  volatility_30d   NUMERIC(9,6),        -- stdev of daily returns, annualised
  PRIMARY KEY (symbol_id, trade_date)
)
```

**`quote:{symbol_id}`** (Redis hash): the latest state of each symbol for today.
```
last, bid, ask, open, day_high, day_low, volume, vwap, prev_close, change_pct, seq, updated_at
```
Every new subscriber gets this as their **initial snapshot**, then streams updates on top of it.

**Relationships:** `instruments 1—N user_subscriptions`, `instruments 1—N ticks`, `ticks → bars_1m → bars_1d → daily_stats` (each derived from the previous one).

## 4. API Design (≈3 min)

**1) Live stream: WebSocket** `wss://…/v1/stream`

Why WebSocket: updates are server-initiated, frequent, and the client also sends subscribe/unsubscribe messages on the same connection. SSE would work for one-way data, but we'd need separate HTTP calls to change subscriptions; polling would be far too slow and wasteful.

```jsonc
// client → server
{ "action": "subscribe",   "symbols": ["VOD.L", "BARC.L"] }
{ "action": "unsubscribe", "symbols": ["BARC.L"] }

// server → client: snapshot first, one per symbol
{ "type": "snapshot", "symbol": "VOD.L", "seq": 88412001,
  "last": 71.42, "bid": 71.40, "ask": 71.44, "open": 70.90,
  "day_high": 71.60, "day_low": 70.85, "volume": 18234011, "change_pct": 0.73 }

// then updates
{ "type": "update", "symbol": "VOD.L", "seq": 88412007,
  "last": 71.44, "bid": 71.42, "ask": 71.46, "volume": 18236511, "ts": "2026-09-28T09:31:02.114Z" }

// errors per symbol
{ "type": "error", "symbol": "XYZ.L", "code": "NOT_ENTITLED" }
```
- Auth happens on the WebSocket handshake (token); HTTP `401` if invalid.
- `seq` lets the client drop anything older than what it already shows.
- Heartbeats (ping/pong every ~15 s) detect dead connections.

**2) Watchlist (persisted subscriptions)**

`GET /v1/me/subscriptions` → `200 { "symbols": ["VOD.L", "BARC.L"] }`
`PUT /v1/me/subscriptions/{symbol}` → `201` (added), `200` (already there), `403` not entitled, `404` unknown symbol
`DELETE /v1/me/subscriptions/{symbol}` → `204`

Needed so the watchlist is restored when the Terminal reconnects. On connect, the gateway auto-subscribes the socket to these symbols.

**3) Historical data**

`GET /v1/instruments/{symbol}/history?from=2026-09-01T08:00Z&to=2026-09-28T16:30Z&interval=1h`
```json
{ "symbol": "VOD.L", "interval": "1h",
  "bars": [ { "t": "2026-09-01T08:00Z", "o": 70.10, "h": 70.55, "l": 69.98, "c": 70.40, "v": 4120033 }, ... ] }
```
- `interval`: `tick | 1m | 5m | 1h | 1d`. If omitted, the server picks one so the response has at most ~2,000 points (a chart can't show more).
- `tick` is limited to short ranges and paginated with `cursor`.
- `200`, `400` (range too big for this interval, or `from > to`), `404` unknown symbol.

**4) Statistics**

`GET /v1/instruments/{symbol}/stats?period=1Y` (or `from`/`to`)
```json
{ "symbol": "VOD.L", "period": "1Y",
  "open": 64.20, "high": 74.10, "low": 61.35, "close": 71.44, "change_pct": 11.28,
  "volume": 5230000000, "vwap": 68.02, "high_52w": 74.10, "low_52w": 61.35,
  "sma_50": 70.12, "sma_200": 67.80, "avg_volume_30d": 21000000, "volatility_30d": 0.214 }
```
- `200`, `400` bad period, `404` unknown symbol.

## 5. High-Level Design (≈13 min)

```mermaid
flowchart LR
    LSE["London Stock Exchange<br/>market data feed<br/>(A and B lines)"] --> FH["Feed Handlers<br/>primary + hot standby<br/>decode · gap check · normalise"]
    FH -->|key = symbol_id| K[["Kafka: ticks topic<br/>partitioned by symbol"]]

    K --> QU["Quote Updater"]
    QU -->|latest state| R[("Redis<br/>quote:{symbol}")]
    QU -->|publish| PS[["Pub/Sub<br/>channel per symbol"]]
    PS --> GW["WebSocket Gateways x N<br/>per-connection conflation"]
    GW <-->|WebSocket| T["Terminal clients"]
    GW -->|initial snapshot| R

    K --> TW["Tick Writer<br/>batch inserts"]
    TW --> TS[("Time-series DB<br/>ticks · bars_1m · bars_1d · daily_stats")]
    TS -->|continuous aggregates| TS
    EOD["End-of-day Stats Job"] --> TS

    T -->|REST| API["History & Stats API"]
    API --> C[("Redis cache<br/>immutable past ranges")]
    API --> TS
    API -->|today's live bar / intraday stats| R
    T -->|watchlist| SUB["Subscription API"]
    SUB --> PG[("Postgres<br/>instruments, user_subscriptions")]
    GW -->|restore watchlist, entitlements| PG
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Feed Handlers** | Connect to the LSE feed. Decode the binary protocol, check sequence numbers for gaps, recover missing messages, normalise into one internal tick format. A hot standby runs in parallel for failover. | Writes to Kafka |
| **Kafka `ticks` topic** | The durable, ordered log of everything the LSE sent. Partitioned by `symbol_id`, so all ticks for one symbol stay in order. Lets the live path and history path consume independently and replay after a crash. | — |
| **Quote Updater** | Folds each tick into the symbol's current state (last, bid, ask, day high/low, volume, VWAP) and publishes the change. | Writes Redis `quote:*`, publishes to Pub/Sub |
| **Pub/Sub** (Redis Pub/Sub or NATS) | Interest-based routing: a gateway only receives symbols its connected users care about. | — |
| **WebSocket Gateways** | Hold user connections (~10–20K each). Keep an in-memory map `symbol → connections`. Push updates, conflate for slow clients, send snapshots on subscribe. | Read Redis snapshot, Postgres watchlist |
| **Tick Writer** | Consumes Kafka in batches and inserts ticks into the time-series DB. | Writes `ticks` |
| **Time-series DB** (TimescaleDB) | Stores ticks and rolls them up into `bars_1m` → `bars_1d` automatically (continuous aggregates). Time-partitioned and compressed. | — |
| **End-of-day Stats Job** | After the close, computes `daily_stats` (SMA, 52-week high/low, averages, volatility) for every symbol. | Reads `bars_1d`, writes `daily_stats` |
| **History & Stats API** | Serves charts and statistics. Picks the right resolution, merges in today's live data, caches past ranges. | Reads TSDB, Redis |
| **Subscription API** | Manages watchlists and checks entitlements. | `user_subscriptions` |

### Workflow A: Ingesting a tick from the LSE

1. The LSE publishes a message, e.g. *trade VOD.L 71.44 × 2,500, seq 88412007*. The feed usually comes over two redundant lines (A and B) carrying identical messages.
2. The Feed Handler reads both lines and keeps whichever copy of each `seq` arrives first (**A/B arbitration**).
3. It checks `seq == last_seq + 1`.
   - If yes, continue.
   - If there's a **gap**, it requests the missing range from the exchange's retransmission service (or, for a big gap, re-syncs from the exchange's snapshot/recovery channel) before publishing anything later.
4. It normalises the message to `{symbol_id, seq, exchange_ts, event_type, price, size, bid, ask}`, maps the ticker to `symbol_id`, and produces it to Kafka with **key = `symbol_id`** and `acks=all`. It only advances `last_seq` once Kafka acknowledges.

### Workflow B: Delivering a live update to screens

1. The Quote Updater consumes the tick from Kafka.
2. It updates `quote:{symbol_id}` in Redis with a small Lua script: **only if `seq` > stored `seq`**. It sets `last`, `bid`, `ask`, adds to `volume`, updates `day_high`/`day_low`/`vwap`/`change_pct`.
3. It publishes the changed fields (with `seq`) to channel `px:{symbol_id}`.
4. Every gateway that has at least one user watching that symbol is subscribed to `px:{symbol_id}` and receives it.
5. The gateway looks up `symbol → connections` in memory and writes the update into each connection's **outbound buffer**. The buffer holds at most **one pending update per symbol**: a newer update replaces an older unsent one (**conflation**).
6. Each connection's buffer is flushed when the socket is writable, at most every ~100 ms. Fast clients see nearly every tick; slow clients see the latest price, never a growing backlog.

### Workflow C: A user subscribes

1. The Terminal opens a WebSocket to a gateway (via the load balancer). The gateway validates the token and loads the user's watchlist and entitlements from Postgres (cached).
2. The client sends `subscribe ["VOD.L"]` (or the watchlist is restored automatically).
3. The gateway checks entitlement. It adds the connection to `symbol → connections`. If this is the **first** local watcher of `VOD.L`, the gateway subscribes to `px:VOD.L` (reference counting; it unsubscribes when the last watcher leaves).
4. It reads `HGETALL quote:VOD.L` and sends a `snapshot` with its `seq`.
5. Then it streams updates. Anything with `seq ≤ snapshot seq` is dropped, which avoids the race between "read snapshot" and "start receiving updates".
6. If the user clicked "add to watchlist", the Subscription API also writes `user_subscriptions`.

### Workflow D: Historical query

1. `GET /history?symbol=VOD.L&from=…&to=…&interval=…`
2. The API picks the source table from the range (or from the requested interval):

   | Range | Source | Rows returned |
   |---|---|---|
   | ≤ 1 hour | `ticks` (or 1-second bars) | thousands, paginated |
   | ≤ ~5 days | `bars_1m` (or 5m) | ≤ ~2,000 |
   | ≤ ~3 months | `bars_1m` rolled to 1h | ≤ ~2,000 |
   | longer | `bars_1d` | ~250/year |

3. It runs one index range scan: `SELECT … FROM bars_1m WHERE symbol_id = :s AND bucket_start BETWEEN :from AND :to ORDER BY bucket_start`.
4. **Past data never changes**, so a fully-closed range is cached in Redis with a long TTL (key = symbol + interval + range).
5. If the range includes **today**, the still-open current bar is taken from live data (Redis) and appended, so the chart's last point matches the live price.

### Workflow E: Statistics

- **Intraday stats** (today's open, high, low, volume, VWAP, % change) are already maintained in `quote:{symbol}` by the Quote Updater, so they cost one Redis read.
- **Range stats** (e.g. "1Y") are computed from `bars_1d`: first `open`, `max(high)`, `min(low)`, last `close`, `sum(volume)`, `sum(vwap × volume) / sum(volume)`. That's ~250 rows per year, fast enough on demand, and cacheable.
- **Indicators** that are expensive or reused (SMA 50/200, 52-week high/low, 30-day average volume, volatility) are precomputed once per day by the **End-of-day Stats Job** into `daily_stats`. The stats API reads the latest row and combines it with the live price.

### Flow diagrams

**End-to-end sequence (one trade on VOD.L → a user's screen, plus the history path):**

```mermaid
sequenceDiagram
    autonumber
    participant L as LSE feed
    participant F as Feed Handler
    participant K as Kafka (ticks)
    participant Q as Quote Updater
    participant R as Redis (quote VOD.L)
    participant P as Pub/Sub (px VOD.L)
    participant G as WS Gateway
    participant T as Terminal
    participant W as Tick Writer
    participant DB as Time-series DB

    L->>F: trade VOD.L 71.44 x 2500, seq 88412007
    F->>F: seq = last+1? yes
    F->>K: produce key=VOD.L (acks=all)
    K->>Q: tick
    Q->>R: update if seq > stored seq
    Q->>P: publish {last 71.44, seq}
    P->>G: update
    G->>G: put in conflation buffer
    G->>T: push update (next flush, within 100 ms)
    K->>W: same tick (independent consumer)
    W->>DB: batch INSERT ticks ON CONFLICT DO NOTHING
    DB->>DB: continuous aggregate refreshes bars_1m
```

**Feed handler gap handling (Workflow A):**

```mermaid
flowchart TD
    A["Message from line A or B"] --> B{"seq already seen?"}
    B -- yes --> B1["Drop (other line was faster)"]
    B -- no --> C{"seq = last_seq + 1?"}
    C -- yes --> D["Normalise, produce to Kafka key=symbol_id"]
    D --> E["Kafka ack → last_seq = seq"]
    C -- "no, gap" --> G["Buffer later messages"]
    G --> H["Request missing range from<br/>retransmission service"]
    H --> I{"Recovered?"}
    I -- yes --> D
    I -- "no / gap too large" --> J["Re-sync from exchange snapshot,<br/>alert, mark symbols stale"]
```

**Subscribe + snapshot (Workflow C):**

```mermaid
sequenceDiagram
    participant T as Terminal
    participant G as WS Gateway
    participant PG as Postgres
    participant R as Redis
    participant P as Pub/Sub
    T->>G: connect (token)
    G->>PG: load watchlist + entitlements
    T->>G: subscribe [VOD.L]
    G->>G: entitled? add conn to VOD.L set
    alt first watcher of VOD.L on this gateway
      G->>P: SUBSCRIBE px:VOD.L
    end
    G->>R: HGETALL quote:VOD.L
    G->>T: snapshot (seq 88412001)
    P->>G: update seq 88412000
    G->>G: drop (seq ≤ snapshot)
    P->>G: update seq 88412007
    G->>T: update
```

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

The three places this system actually breaks are **fan-out to screens**, **feed correctness and failover**, and **storing and querying a huge time series**.

### 6.1 Fan-out and slow consumers

**Problem.** A popular stock like `VOD.L` might be on 50K screens and tick hundreds of times a second at the open. Sending every tick to every screen is 50K × hundreds of writes per second for one symbol. Some Terminals are on slow networks; if we buffer everything for them, gateway memory grows until it falls over, and a slow client could delay others on the same gateway.

**Solution.** Three layers:
1. **Interest-based routing.** Gateways subscribe only to symbols their users watch (refcounted). The Pub/Sub fan-out is to **gateways** (tens), not to users (100K). Each gateway then fans out in memory to its own connections.
2. **Per-connection conflation.** Each connection keeps a map `symbol → latest pending update`. A new update overwrites an unsent one. Memory per connection is bounded by the number of symbols watched, not by the tick rate. Flush at most every ~100 ms.
3. **Backpressure limits.** If a connection's socket stays unwritable for, say, 30 s, the gateway disconnects it. The client reconnects and gets a fresh snapshot.

**Why it fits.** For a screen, the latest price is what matters; an intermediate price that was replaced 20 ms later has no value to a human. Conflation turns an unbounded problem (tick rate × users) into a bounded one (symbols × users × 10/s).

**Trade-offs.** Conflated clients don't see every tick, so a client can't compute its own volume from the stream. That's why cumulative fields (`volume`, `day_high`, `day_low`) are computed **server-side** and sent as absolute values, not deltas. A conflated update is then still fully correct.

**Alternative.** Users who need every tick (algorithmic users, tick charts) would get a separate **non-conflated** stream tier with larger buffers, or read directly from the history API. Also, at LSE scale (~5K symbols, ~200K msgs/s peak) gateways could simply consume all of Kafka and filter locally; I'd use Pub/Sub because it scales better as we add exchanges and gateways.

### 6.2 Feed correctness and failover

**Problem.** If a Feed Handler misses a packet, the price is wrong and the day's high/low/volume are wrong too, silently. If it crashes during trading, the whole LSE feed stops for every user.

**Solution.**
- **Sequence numbers everywhere.** The LSE numbers every message. The Feed Handler detects gaps and recovers them before moving on (Workflow A). The `seq` travels with every tick into Kafka, Redis, the client and the DB. Each stage uses it to **drop duplicates and out-of-order messages**: Redis updates only if `seq` is newer; DB inserts `ON CONFLICT DO NOTHING`; clients ignore older `seq`.
- **A/B line arbitration** removes most gaps before they happen, because a packet lost on one line usually arrives on the other.
- **Hot standby Feed Handler.** Both instances read the feed; only the **leader** (holding a lease in ZooKeeper/etcd) produces to Kafka. If the leader dies, the standby takes the lease within a few seconds. It knows where to resume by reading the last `seq` written to Kafka for each partition, and recovers anything in between from the retransmission service.
- **Per-symbol ordering.** Kafka key = `symbol_id` keeps each symbol's ticks in one partition, in order. Different symbols can be processed in parallel.

**Why it fits.** Market data is only useful if it's right. Sequence numbers make every stage idempotent and let us replay safely, which is what makes failover cheap.

**Trade-offs.** During recovery of a gap, later messages for that feed wait, adding latency. We accept a short delay over showing wrong data. If recovery fails, we **mark affected symbols as stale** on screen rather than pretend they're live.

**Alternative.** Running two fully active feed handlers and letting Kafka dedupe (idempotent producer + `seq` dedupe downstream) avoids the failover pause, at the cost of double writes. Worth it if seconds of downtime are unacceptable.

### 6.3 Storing and querying history

**Problem.** ~500M ticks/day, ~125B/year. A query for "VOD.L over 5 years" must not scan ticks, and the table must not grow into something unmanageable.

**Solution.**
- **Time partitioning.** The `ticks` hypertable is split into daily chunks by `exchange_ts`. Queries touch only the chunks in range; old chunks are compressed (columnar, ~10×) and can be dropped or moved to cheap storage without expensive deletes.
- **Rollups / downsampling.** Ticks → `bars_1m` → `bars_1d` as continuous aggregates. Range decides resolution (Workflow D), so every chart query returns ≤ ~2,000 rows from a small table.
- **Retention tiers.** Raw ticks hot for ~90 days, then exported to object storage as Parquet (queryable for rare research needs). 1-minute bars kept for years; daily bars forever. Storage: ~500M × ~40 bytes compressed ≈ **20 GB/day** of ticks; bars are tiny in comparison.
- **Caching.** Past ranges are immutable, so they cache perfectly. Only the current bar is live.
- **Separate write path.** The Tick Writer consumes Kafka independently. If the DB is slow, it just builds up consumer lag; the live path doesn't notice.

**Why it fits.** Access is always "one symbol, one time range", which is exactly what a time-series DB with `(symbol_id, time)` keys and time partitioning is built for.

**Trade-offs.** Rollups are precomputed, so a **trade cancel/correction** from the LSE must also refresh the affected 1-minute and daily bars (TimescaleDB continuous aggregates refresh a time window, so this is a targeted re-computation). Bars are also a small amount of duplicate storage.

**Alternative.** At much larger scale (many exchanges, analytics across all symbols at once) I'd consider a columnar analytics store like ClickHouse or kdb+, which is what many finance firms use for tick data.

### 6.4 Availability and reconnect storms (short)

Gateways are stateless apart from connections: routing state (`symbol → connections`) is rebuilt from what clients send. If a gateway dies, its ~15K clients reconnect **with random jitter** through the load balancer, re-subscribe (watchlist from Postgres), and get fresh snapshots from Redis. Redis runs as a primary with a replica per shard; if Redis loses state, the Quote Updater rebuilds today's quotes by replaying today's Kafka offsets.

## 7. Interviewer Follow-ups

**1. "The primary Feed Handler crashes at 09:15. Walk me through what users see."**
- *Testing:* failover and data correctness.
- *Answer:* The standby is already connected to the feed. Its leader lease expires within a few seconds and it takes over. It reads the last `seq` in Kafka, requests anything missing from the LSE retransmission service, and resumes. Downstream stages dedupe on `seq`, so any message both instances produced is harmless. Users see a pause of a few seconds, then the price catches up; nothing is lost.
- *Trade-off:* Active-active would remove the pause at the cost of double traffic.

**2. "A WebSocket gateway with 15K connections dies. What happens?"**
- *Testing:* stateful connection tier, recovery.
- *Answer:* Clients detect the closed socket (or missed heartbeats) and reconnect with exponential backoff plus jitter to another gateway. Their watchlist is restored from `user_subscriptions`; each symbol gets a fresh snapshot from Redis, so the screen is correct immediately. Updates missed during the gap don't matter because the snapshot is the current state.
- *Watch out for:* a **reconnect storm** hitting Postgres. Cache watchlists/entitlements in Redis and rate-limit reconnects per gateway.

**3. "Market open: the message rate jumps 10× for two minutes. What breaks first?"**
- *Testing:* burst handling and backpressure.
- *Answer:* Kafka absorbs the burst (it's just an append log); partitions let Quote Updaters scale out. Gateways are protected by conflation: they send at most ~10 updates/s per symbol per client regardless of tick rate. The Tick Writer may lag by some seconds, which only delays history, not the live screen. Autoscaling is too slow for a 2-minute spike, so we **provision for the known peak**: the open and close happen at the same time every day.

**4. "A user wants a 10-year chart. Another wants today's chart at 1-minute resolution. How do you serve both efficiently?"**
- *Testing:* downsampling, query design.
- *Answer:* Resolution is chosen by range: 10 years comes from `bars_1d` (~2,500 rows) and is cached because it never changes. Today's chart comes from `bars_1m` plus the current open bar from Redis. Neither touches the raw `ticks` table.

**5. "The LSE cancels a trade that you already showed and stored. What do you do?"**
- *Testing:* corrections in a streaming system.
- *Answer:* The cancel arrives as its own message (`event_type = X`, referencing the trade). The Tick Writer stores it; the affected 1-minute and daily bars are re-computed for that window. The Quote Updater recomputes today's volume/VWAP (and high/low if the cancelled trade set them) and pushes a corrected update. Because we send absolute values, clients just display the new numbers.

**6. "Now add the New York Stock Exchange. What changes?"**
- *Testing:* extensibility.
- *Answer:* A new Feed Handler that speaks NYSE's protocol and normalises into the **same** internal tick format. `instruments.exchange` and a global `symbol_id` already allow it. Everything downstream is exchange-agnostic. Things to handle: different trading hours and time zones (store UTC, compute "trading day" per exchange), a separate Kafka topic or partitions per exchange for isolation, and per-exchange entitlements.

**7. "Why Kafka between the feed handler and everything else? Isn't it extra latency?"**
- *Testing:* justifying components.
- *Answer:* It adds a few milliseconds, well within the budget. In return: the feed handler does one thing and isn't slowed by any consumer; the live and history paths are independent; a crashed consumer can replay from its offset without asking the exchange; and it gives us a durable record of exactly what the exchange sent. For ultra-low-latency (microseconds) trading systems you'd use multicast directly, but a Terminal screen doesn't need that.

**8. "How do you make sure users only see data they're licensed for?"**
- *Testing:* a real-world constraint in market data.
- *Answer:* Entitlements are checked on subscribe (per user, per exchange/data type) and on every history/stats request. The gateway won't add a connection to a symbol's set without entitlement. It's cached per session and re-checked periodically so a revoked licence takes effect without a reconnect.

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** LSE feed → redundant Feed Handlers (gap detection, failover) → Kafka partitioned by symbol → two independent consumers: (1) Quote Updater → Redis latest state + Pub/Sub → WebSocket Gateways → Terminals; (2) Tick Writer → time-series DB with rollups. A History & Stats API and a Subscription API serve the rest.
- **Storage:** Postgres for `instruments` and `user_subscriptions`; TimescaleDB for `ticks` (partitioned by day, keyed by `symbol_id, time, seq`) with `bars_1m`, `bars_1d` and `daily_stats` precomputed; Redis for the latest quote per symbol and cached history.
- **Critical flow:** tick with `seq` → gap check → Kafka → update Redis only if `seq` is newer → publish to the symbol's channel → gateways that watch it → conflated push to each screen. In parallel, the same tick is stored and rolled up into bars.
- **Key trade-offs:**
  1. **Split live and history paths:** latest-value, conflated delivery for screens vs. complete, every-tick storage for history.
  2. **Precomputed bars and daily stats** vs. computing on demand: fast, small queries at the cost of re-computation when trades are corrected.
  3. **Hot-standby feed handler with sequence-number recovery** vs. active-active: simpler, with a few seconds of pause on failover.
- **Biggest bottleneck:** fan-out of hot symbols to many screens at the market open. Handled by interest-based routing to gateways, per-connection conflation that bounds work per client, and provisioning for the predictable daily peaks.

---

## Learning Notes (concepts worth being able to explain)

- **Sequence numbers:** the exchange numbers every message. That one field gives you gap detection, ordering, deduplication and safe replay at every stage. When the interviewer asks "what if this message is duplicated/lost/out of order?", the answer almost always starts with `seq`.
- **Conflation:** keeping only the latest pending update per symbol per client. It's the standard market-data answer to "a consumer falls behind." It only works because we send **absolute** values (total volume, day high), not deltas.
- **Snapshot + stream:** a new subscriber first gets the current state, then updates with a higher `seq`. This is how you avoid missing or double-applying updates that arrive while the snapshot is being read.
- **Interest-based routing:** send each gateway only the symbols its users watch. The fan-out becomes "symbols → gateways" (small) and then "gateway → its own connections" (in memory, cheap).
- **Downsampling / rollups:** raw ticks for short ranges, 1-minute bars for days, daily bars for years. Pick the resolution so a chart never gets more than ~2,000 points.
- **A/B feeds:** exchanges send the same data on two lines so a lost packet on one is usually present on the other. Mentioning it shows you know how real market data works.
- **How to present it:** draw the pipeline left to right (LSE → Feed Handler → Kafka), then split it into the two paths. Say out loud "the live path optimises for freshness, the history path for completeness." Then volunteer 6.1 (conflation) and 6.2 (sequence numbers) as the two things you'd worry about most.
- **Compared with Q1:** Q1 was a once-a-day batch fan-out where every delivery must arrive (so: queues, retries, idempotency keys). Q2 is a continuous stream where only the *latest* value matters for display (so: conflation, snapshots, sequence numbers). Contrasting them is a good way to remember both.
