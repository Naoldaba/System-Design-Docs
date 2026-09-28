# Q14. Stock Alert Notification System

# https://claude.ai/code/project/chan_01Lpa4WSvxiqSsfFtfhm4Afh?thread=cmsg_01Lpa4WSvxiqSsfFtfhm4AfhCE2LS581dcDp48pWs6Zbwp

> **The question (from the PDF):** "Stock alert notification system", with two LeetCode discuss links: *Bloomberg | System Design | New Grad 2022* and *Bloomberg | Onsite | Stock Change Notification System*. The question is only a title, so the first minutes go to pinning down scope. The common Bloomberg version is: **users set alerts on stocks ("tell me when AAPL goes above $200", "tell me when TSLA moves more than 5% today") and the system notifies them when the condition is met, in near real time, from a live price feed.**

**Duplicates of this question in the PDF:** none. Two later questions overlap in parts, but both stay on the list:
- **Q19/Q20 (custom indexes + pub/sub):** also "notify me when a value changes", but the core there is managing and evaluating arithmetic expressions over several securities. Q14's core is matching millions of thresholds against one price per symbol.
- **Q30 (notification service):** a generic delivery platform. Q14 only needs the delivery layer as one component (section 5, Workflow D), so Q30 can go deeper on templates, preferences and providers.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min · deep dive (matching + delivery guarantees) 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"The question is just a title, so I'll propose a scope and confirm it. There are two halves: deciding when an alert fires, and getting the notification to the user exactly once."*

1. **Create, list, edit and delete alerts.** An alert is `(user, symbol, condition, threshold, channels)`. Conditions:
   - `PRICE_ABOVE` / `PRICE_BELOW` a fixed price ("AAPL ≥ 200.00").
   - `PCT_CHANGE_UP` / `PCT_CHANGE_DOWN` versus the **previous close** ("TSLA down 5% today"), which is how "stock change" is usually meant on a terminal.
2. **Consume the live price feed** for all listed symbols.
3. **Fire an alert when its condition becomes true**, within a few seconds of the price that triggered it.
4. **Notify the user** on their chosen channels: in-app / terminal (live), mobile push, email, SMS.
5. **Don't spam:** by default an alert is **one-shot** (fires once, then goes inactive). A **recurring** alert re-arms only after the price moves back past the threshold, with a cooldown.
6. **Show alert history:** what fired, at what price, when, and whether it was delivered.

**Assumptions I'd state out loud:**

- **Scale.** ~10,000 symbols. **~10M users, ~50M active alerts** (5 per user, a cap of ~200 per user). Raw feed up to ~500K ticks/s at market open, which we conflate to at most 10 updates/s per symbol, so **≤ 100K price updates/s** into the matcher.
- **Firing rate.** Normally tens to hundreds per second, but **bursty**: a market-wide drop can fire **millions of alerts within a minute**. That burst is the design's hardest moment.
- A market-data service (like Q2's feed handler) already gives us a normalized, sequenced price stream per symbol, and the previous close for each symbol.
- **Out of scope:** alerts on news, volume or technical indicators, and complex expressions over several stocks (that's Q18–Q20).

## 2. Non-Functional Requirements

| Requirement | Why it matters here |
|---|---|
| **No missed alerts** | A user who set "TSLA below 180" and wasn't told when it hit 175 has lost money and trust. Missing is worse than being a bit late. |
| **No duplicate notifications** | Three SMS for one alert is visible, annoying and costs money. Aim for **effectively once per trigger**. |
| **Low latency (≈1–5 s tick to notification)** | Prices move; a 10-minute-late alert is useless. SMS and email carry their own provider delay, which we don't control. |
| **Scalability under bursts** | Load is spiky: a crash fires millions of alerts at once. The system must absorb the burst, not fall over. |
| **Availability** | Creating alerts and matching should survive a single server failure. |
| **Correct semantics** | "Above 200" should fire on a spike to 201 even if the price is back to 199 by the next update we look at. |

**Key trade-off: latency vs. reliability.** I could notify directly from the matcher (lowest latency), but a crash between "matched" and "sent" loses the alert. Instead the matcher writes a **durable trigger event** first and a separate delivery pipeline sends it, with retries. That costs tens of milliseconds and buys "never lost, never doubled".

**Second trade-off: at-least-once pipeline vs. exactly-once delivery.** True exactly-once to an external SMS/push provider isn't possible. I make every internal step **at-least-once + idempotent** (unique keys on `(alert_id, generation)`), and pass an idempotency key to providers that support one. The only remaining gap is a crash after the provider accepted but before we recorded it, which can cause a rare duplicate. I'd say that's the right side to err on.

## 3. Core Entities and Data Model (≈4 min)

*"Alerts are the main table. A trigger becomes a notification record, and each channel gets a delivery row so retries are tracked per channel."*

**Storage choices:**

- **PostgreSQL** for users, devices, alerts, notifications and deliveries. It's relational, needs conditional updates (`status = 'ACTIVE'`) and unique constraints for dedupe, and 50M alerts fit comfortably (shard by `user_id` later if needed).
- **Kafka** for the price stream, alert changes, and trigger events: durable, replayable, partitioned by symbol so one matcher owns each symbol.
- **In-memory alert index** inside each matcher: the hot path never queries the DB per tick.
- **Redis** for last price per symbol (API reads, creation checks) and user → WebSocket gateway routing.

```sql
CREATE TABLE users (
  user_id      BIGINT PRIMARY KEY,
  email        VARCHAR(255),
  phone        VARCHAR(32),
  timezone     VARCHAR(64)
);

CREATE TABLE user_devices (                       -- mobile push targets
  device_id    UUID PRIMARY KEY,
  user_id      BIGINT NOT NULL REFERENCES users(user_id),
  platform     VARCHAR(8) NOT NULL,               -- 'IOS' | 'ANDROID'
  push_token   TEXT NOT NULL UNIQUE,
  updated_at   TIMESTAMPTZ NOT NULL
);
CREATE INDEX ON user_devices (user_id);

CREATE TABLE alerts (
  alert_id       BIGINT PRIMARY KEY,              -- Snowflake-style id
  user_id        BIGINT NOT NULL REFERENCES users(user_id),
  symbol         VARCHAR(16) NOT NULL,
  condition_type VARCHAR(16) NOT NULL,            -- PRICE_ABOVE | PRICE_BELOW | PCT_CHANGE_UP | PCT_CHANGE_DOWN
  threshold      NUMERIC(18,6) NOT NULL,          -- a price, or a percent (5.0 = 5%)
  mode           VARCHAR(10) NOT NULL DEFAULT 'ONE_SHOT',   -- or RECURRING
  cooldown_sec   INT NOT NULL DEFAULT 3600,
  channels       VARCHAR(8)[] NOT NULL,           -- {'IN_APP','PUSH','EMAIL','SMS'}
  status         VARCHAR(10) NOT NULL,            -- ACTIVE | TRIGGERED | CANCELLED
  generation     INT NOT NULL DEFAULT 1,          -- bumps on every edit and re-arm
  last_triggered_at TIMESTAMPTZ,
  created_at     TIMESTAMPTZ NOT NULL,
  updated_at     TIMESTAMPTZ NOT NULL
);
CREATE INDEX ON alerts (symbol) WHERE status = 'ACTIVE';     -- matcher loads its symbols
CREATE INDEX ON alerts (user_id, status);                    -- "my alerts" page

CREATE TABLE notifications (                      -- one row per firing of an alert
  notification_id BIGINT PRIMARY KEY,
  alert_id        BIGINT NOT NULL REFERENCES alerts(alert_id),
  generation      INT NOT NULL,
  user_id         BIGINT NOT NULL,
  symbol          VARCHAR(16) NOT NULL,
  trigger_price   NUMERIC(18,6) NOT NULL,
  price_time      TIMESTAMPTZ NOT NULL,           -- exchange time of the triggering price
  created_at      TIMESTAMPTZ NOT NULL,
  UNIQUE (alert_id, generation)                   -- the dedupe key: one firing per generation
);
CREATE INDEX ON notifications (user_id, created_at DESC);    -- history page

CREATE TABLE notification_deliveries (            -- one row per channel per notification
  notification_id BIGINT NOT NULL REFERENCES notifications(notification_id),
  channel         VARCHAR(8) NOT NULL,
  status          VARCHAR(10) NOT NULL,           -- PENDING | SENT | FAILED | SKIPPED
  attempts        INT NOT NULL DEFAULT 0,
  provider_msg_id VARCHAR(128),
  last_error      TEXT,
  updated_at      TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (notification_id, channel)
);
```

**Relationships:** a user has many alerts and devices; an alert has many notifications over its life (one per generation); a notification has one delivery row per channel.

**Why `generation` matters:** it's the version of the alert. Editing the threshold or re-arming a recurring alert bumps it. The matcher tags every trigger with the generation it saw, and the DB accepts a trigger only if the generation still matches and the alert is still `ACTIVE`. That one column handles duplicate triggers, stale triggers from an edited alert, and re-arming.

## 4. API Design (≈3 min)

*"Standard CRUD for alerts, a history endpoint, device registration for push, and a WebSocket for live in-app alerts."*

**Create an alert**

```
POST /v1/alerts
Idempotency-Key: 7b1c...                  // client retry won't create two alerts
{
  "symbol": "AAPL",
  "condition": "PRICE_ABOVE",
  "threshold": "200.00",
  "mode": "ONE_SHOT",
  "channels": ["IN_APP", "PUSH"]
}

201 Created
{
  "alert_id": "1839204455",
  "status": "ACTIVE",
  "generation": 1,
  "current_price": "196.42",
  "created_at": "2026-09-28T14:03:07Z"
}
```
Status codes: 201, 400 (bad threshold, unknown condition), 404 (unknown symbol), 409 (condition already true, see below), 422 (user over their alert cap), 401.

**Condition already true at creation** ("above 200" when AAPL is at 205): I'd return **409** with the current price and let the client resend with `"fire_if_already_met": true` if the user really wants an immediate alert. It's a product choice; the key is that it's explicit, not an accident.

**List, edit, delete**

```
GET    /v1/alerts?status=ACTIVE&cursor=...     → 200 {"alerts":[...], "next_cursor": "..."}
PATCH  /v1/alerts/{alert_id}                   → 200 (threshold/channels/mode; bumps generation)
DELETE /v1/alerts/{alert_id}                   → 204 (sets status = CANCELLED)
```

**History**

```
GET /v1/notifications?cursor=...&limit=50
200 OK
{
  "items": [
    {"notification_id": "99120031", "alert_id": "1839204455", "symbol": "AAPL",
     "condition": "PRICE_ABOVE", "threshold": "200.00",
     "trigger_price": "200.07", "price_time": "2026-09-28T15:12:44.120Z",
     "deliveries": {"IN_APP": "SENT", "PUSH": "SENT"}}
  ],
  "next_cursor": "..."
}
```

**Push device registration**

```
PUT /v1/devices/{device_id}   {"platform":"IOS","push_token":"..."}   → 204
```

**Live in-app alerts: WebSocket**

```
GET /v1/stream  (Upgrade: websocket)
server → client: {"type":"alert","notification_id":"99120031","symbol":"AAPL",
                  "text":"AAPL crossed above 200.00 (now 200.07)","price_time":"..."}
client → server: {"type":"ack","notification_id":"99120031"}
```
**Why a WebSocket:** alerts are server-initiated and the terminal is open all day. The client acks each alert so an alert sent during a reconnect isn't lost: unacked in-app alerts are re-sent on reconnect (the client dedupes by `notification_id`). SSE would also work; mobile users who aren't connected get push instead.

## 5. High-Level Design (≈13 min)

*"Prices come in keyed by symbol. A matcher per symbol-partition holds every active alert for its symbols in sorted order, so a price update finds exactly the alerts it crosses without scanning. Matches become durable trigger events, a trigger writer claims them in the DB exactly once, and channel workers deliver them."*

```mermaid
flowchart LR
    MD["Market Data Service<br/>(normalized feed)"] --> CF["Conflator<br/>100 ms: last, high, low"]
    CF --> KP[["Kafka: prices<br/>key = symbol"]]
    U["Users: terminal / mobile / web"] -- "REST" --> AS["Alert Service"]
    AS --> DB[("PostgreSQL<br/>alerts, notifications,<br/>deliveries, devices")]
    AS -- "outbox" --> KA[["Kafka: alert-changes<br/>key = symbol"]]
    KP --> M["Alert Matchers<br/>in-memory sorted index per symbol"]
    KA --> M
    M -- "load ACTIVE alerts on start" --> DB
    M --> KT[["Kafka: alert-triggers<br/>key = alert_id"]]
    KT --> TW["Trigger Writer<br/>claim + create notification"]
    TW --> DB
    TW --> KD[["Kafka: deliveries<br/>per channel topic"]]
    KD --> W1["In-app worker"] --> GW["WebSocket Gateways"] --> U
    KD --> W2["Push worker"] --> APNS["APNs / FCM"]
    KD --> W3["Email / SMS workers"] --> PROV["Email / SMS providers"]
    W1 & W2 & W3 -- "delivery status" --> DB
    CF --> R[("Redis<br/>last price, user to gateway")]
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Conflator** | Collapses raw ticks to one update per symbol per 100 ms, carrying **last, high and low** of the interval so no crossing is lost. | writes Kafka `prices`, Redis last price |
| **Alert Service** | CRUD for alerts, history, devices. Validates, writes the DB and an outbox row in one transaction. | writes `alerts`, `outbox`; reads `notifications` |
| **Outbox relay** | Publishes `alert-changes` (add / update / remove) to Kafka keyed by symbol. | reads `outbox` |
| **Alert Matchers** | Own a set of Kafka partitions (so a set of symbols). Hold all ACTIVE alerts for those symbols in sorted structures. On each price, pop the alerts it crosses and emit triggers. | reads `prices`, `alert-changes`; writes `alert-triggers` |
| **Trigger Writer** | Claims each trigger in the DB with a conditional update, creates the notification and delivery rows, publishes delivery jobs. The dedupe point. | writes `alerts`, `notifications`, `notification_deliveries` |
| **Channel workers** | One pool per channel. Rate-limit, send, retry with backoff, record status. | writes `notification_deliveries` |
| **WebSocket Gateways** | Hold terminal/app connections; deliver in-app alerts; resend unacked on reconnect. | reads Redis user → gateway |

### Workflow A: Creating an alert

1. Client `POST /v1/alerts`. Alert Service validates the symbol and threshold, and checks the current price in Redis (409 if already met, unless asked to fire).
2. **One DB transaction:** `INSERT alerts (status='ACTIVE', generation=1)` and `INSERT outbox (type='ADD', alert_id, symbol, generation)`.
3. Outbox relay publishes the change to `alert-changes`, key = `symbol`, so it lands on the same partition number as that symbol's prices and the same matcher.
4. Matcher inserts the alert into the symbol's index and **immediately checks it against the latest price** it holds (closes the race where the price crossed between the API check and the insert).

Edits (`PATCH`) are an `UPDATE ... generation = generation + 1` plus an `UPDATE` change event; the matcher replaces the old entry. Delete sets `CANCELLED` and sends `REMOVE`. The index is always a function of the DB; Kafka just delivers the changes in order.

### Workflow B: Matching prices to alerts (the core)

Per symbol, each matcher keeps two sorted structures:

- **`above`**: alerts that fire when price ≥ threshold, sorted by threshold **ascending**.
- **`below`**: alerts that fire when price ≤ threshold, sorted by threshold **descending**.

**Percent alerts become price alerts.** "TSLA up 5% today" with previous close 180.00 is just `PRICE_ABOVE 189.00`. The matcher converts `PCT_CHANGE_*` alerts to absolute trigger prices when it loads them each trading day (`prev_close × (1 ± x%)`), so there's one algorithm for all four condition types.

On an update `(symbol, last, high, low, seq)`:

1. **Above side:** while `above.min.trigger_price ≤ high`: pop it, emit a trigger. Stop at the first one above `high`.
2. **Below side:** while `below.max.trigger_price ≥ low`: pop it, emit a trigger.
3. Cost: **O(log n) to find the boundary + O(k) for the k alerts that fire.** No scan of alerts that don't fire. AAPL could have 5M alerts, and a normal tick touches none of them.
4. Emit to `alert-triggers`: `{alert_id, generation, user_id, symbol, trigger_price, price_time}`.
5. Commit the Kafka offset for `prices` **after** the triggers are acknowledged by Kafka (at-least-once).

Using `high`/`low` instead of only `last` is what keeps conflation safe: a spike to 201 and back to 199 inside one 100 ms interval still fires "above 200".

**Data structure choice:** a sorted array + binary search works for loading, but inserts and deletes are O(n). I'd use a **balanced tree / skip list keyed by (trigger_price, alert_id)** (a Java `TreeMap`, a C++ `std::multimap`), plus a hash map `alert_id → entry` for O(log n) removals on edit or delete. Two heaps would also work for firing, but deleting an arbitrary alert from a heap is awkward.

**Memory:** 50M alerts × ~64 bytes ≈ 3.2 GB across all matchers, a few hundred MB each. Fits in RAM easily.

### Workflow C: Claiming a trigger (exactly-once in the DB)

The Trigger Writer consumes `alert-triggers` in batches:

```sql
BEGIN;
-- 1. Claim: only one trigger per generation can win
UPDATE alerts
   SET status = 'TRIGGERED', last_triggered_at = now(), updated_at = now()
 WHERE alert_id = :alert_id
   AND generation = :generation
   AND status = 'ACTIVE';
-- 0 rows updated → duplicate, stale (edited) or cancelled alert: skip, done.

-- 2. Record the firing (unique key is a second safety net)
INSERT INTO notifications (notification_id, alert_id, generation, user_id, symbol,
                           trigger_price, price_time, created_at)
VALUES (...)
ON CONFLICT (alert_id, generation) DO NOTHING;

-- 3. One delivery row per channel
INSERT INTO notification_deliveries (notification_id, channel, status, updated_at)
SELECT :nid, unnest(:channels), 'PENDING', now();

-- 4. Outbox rows for the delivery jobs
INSERT INTO outbox (...);
COMMIT;
```

Then the relay publishes one job per channel. If the writer crashes after commit but before the Kafka offset commit, it re-reads the trigger, the `UPDATE` matches 0 rows, and it skips. **The conditional update is the dedupe.**

A trigger for an alert the user just cancelled or edited has an old `generation` or a non-ACTIVE status, so it's dropped. That's the correct result: the user changed their mind before we claimed it.

### Workflow D: Delivering on each channel

1. Each channel worker pool consumes its own topic (`deliveries.in_app`, `.push`, `.email`, `.sms`), so a slow SMS provider never delays push or in-app.
2. **In-app:** look up the user's gateway in Redis, send over the WebSocket, mark `SENT` on client ack. Offline → stays `PENDING`, shown on next connect from `GET /v1/notifications`.
3. **Push:** fetch the user's device tokens, send via APNs/FCM with `notification_id` as the collapse/idempotency id. Invalid token → delete the device row.
4. **Email / SMS:** send via provider with `notification_id` as the idempotency key where supported.
5. On failure: retry with exponential backoff (e.g. 1 s, 5 s, 30 s, 2 min), up to N attempts, then `FAILED` + dead-letter topic + metric. Before sending, the worker checks the row isn't already `SENT` (a redelivered job).
6. **Staleness guard:** if `now − price_time` > 15 minutes (a big backlog), still send, but say so in the text ("AAPL crossed 200.00 at 15:12, now 198.40"), and skip SMS by policy since it's the costly channel.

### Workflow E: Re-arming recurring alerts

For `mode = RECURRING`, a small scheduler (or the Trigger Writer itself) re-arms an alert when **both** are true:
- the cooldown since `last_triggered_at` has passed, and
- the price has moved back past the threshold by a margin (hysteresis, e.g. 0.5%), so a price bouncing 199.9 / 200.1 doesn't fire every second.

Re-arm = `UPDATE alerts SET status='ACTIVE', generation = generation + 1` + an `ADD` change event. The new generation is what lets the next firing through the unique key.

Percent-of-previous-close alerts re-arm at the start of the next trading day, because their trigger price changes with the new close.

### Flow diagrams

Rendered diagrams (architecture, data model, end-to-end sequence, per-workflow flowcharts, alert state machine, failure paths): see the published diagram page linked in the thread.

End-to-end, one alert:

```mermaid
sequenceDiagram
    autonumber
    participant U as User app
    participant AS as Alert Service
    participant DB as Postgres
    participant M as Matcher (AAPL partition)
    participant TW as Trigger Writer
    participant W as Push worker
    participant P as APNs
    U->>AS: POST /v1/alerts AAPL above 200
    AS->>DB: INSERT alert gen 1 + outbox ADD (one txn)
    AS-->>U: 201 ACTIVE
    DB-->>M: alert-changes ADD (via outbox relay)
    M->>M: insert into AAPL.above at 200.00
    Note over M: price update: last 200.07, high 200.07
    M->>M: pop all above-alerts with trigger <= 200.07
    M->>TW: alert-triggers {alert, gen 1, 200.07}
    TW->>DB: UPDATE alerts ... WHERE gen=1 AND ACTIVE → 1 row, INSERT notification
    TW->>W: deliveries.push job
    W->>P: send, id = notification_id
    P-->>W: accepted
    W->>DB: delivery SENT
```

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

*"Three things decide whether this works: matching without scanning, not losing or doubling alerts across crashes, and surviving the burst when the whole market moves at once."*

### 6.1 Matching: why sorted thresholds per symbol

**Problem.** 100K price updates/s against 50M alerts. The naive approach, "on each price, `SELECT * FROM alerts WHERE symbol = ? AND threshold <= ?`", puts the database in the hot path at 100K queries/s, and most of those queries return nothing.

**Solution.** Flip it around: alerts are the data that changes slowly, prices are the stream. Keep alerts **in memory, partitioned by symbol, sorted by trigger price**. A price update is a boundary search: O(log n + k).

**Why it fits.** Every condition type reduces to "price crosses a number", so one structure covers them all. Partitioning by symbol means no coordination between matchers: each owns its symbols completely.

**Trade-offs.** The index lives in memory, so a matcher restart must rebuild it (6.2). A hot symbol puts all its alerts on one matcher (6.4).

**When an alternative is better.** If conditions were arbitrary expressions ("AAPL/MSFT > 1.5 and volume > 1M"), a sorted threshold no longer works; you'd evaluate expressions per update, indexed by which symbols they depend on. That's Q18–Q20's custom index problem.

### 6.2 Not losing or doubling alerts across crashes

Walk every hop:

| Hop | Risk | Fix |
|---|---|---|
| Alert created → matcher | DB commits but change never reaches the matcher | **Transactional outbox**: change event committed with the alert, relayed at-least-once. Plus the matcher loads ACTIVE alerts from the DB on start. |
| Price → matcher | Matcher crashes mid-batch | Offsets committed only after triggers are acked; on restart, **rebuild the index from the DB, then replay prices from the committed offset**. Re-emitted triggers are deduped later. |
| Matcher → trigger claimed | Duplicate triggers from replay | `UPDATE ... WHERE generation = ? AND status = 'ACTIVE'` + `UNIQUE (alert_id, generation)`. |
| Claimed → delivery job | Writer crashes after DB commit | Delivery jobs go through the outbox in the same transaction. |
| Delivery job → provider | Worker crashes after sending | Idempotency key = `notification_id`; check `SENT` before sending. Rare duplicate accepted. |

**The rebuild ordering subtlety.** On restart, a matcher loads `ACTIVE` alerts from the DB, but an alert that fired just before the crash may still be `ACTIVE` in the DB if its trigger wasn't claimed yet. It gets reloaded and fires again on replay, and the Trigger Writer drops the duplicate. So the rule is simple: **matchers may over-fire, the DB decides.**

**Replay window.** If a matcher is down for 30 seconds, it replays those 30 seconds of prices (with high/low), so a spike during the outage still fires, just late. If it had only looked at the current price after restarting, the spike would be missed.

**Trade-off.** At-least-once everywhere plus idempotent consumers is simpler and more robust than distributed exactly-once transactions. The cost is that every consumer needs a dedupe key, which is why `generation` exists.

### 6.3 The burst: the whole market drops 7%

**Problem.** A crash crosses millions of `PRICE_BELOW` and `PCT_CHANGE_DOWN` thresholds within a minute. Matchers are fine (popping sorted entries is cheap), but the Trigger Writer, the DB and especially external providers (APNs, SMS) get millions of jobs at once.

**Solutions, in order:**

1. **Kafka absorbs it.** Every stage is decoupled by a durable topic, so a spike becomes backlog, not failure. Consumer lag is the metric to watch and to autoscale on.
2. **Batch the claims.** The Trigger Writer claims triggers in batches of hundreds per transaction (`UPDATE ... WHERE (alert_id, generation) IN (...)`), and the DB is sharded by `user_id` if one primary isn't enough.
3. **Separate channel pools and priorities.** In-app and push are fast and cheap; SMS and email are slow and rate-limited. Separate topics mean SMS backlog never delays push.
4. **Coalesce per user.** If one user has 12 alerts fire within a few seconds, send **one** push ("12 of your alerts triggered: TSLA, NVDA, ...") instead of 12. The in-app list still shows each alert.
5. **Respect provider limits.** Token-bucket rate limiting per provider (the Q29 idea), with backpressure: the worker slows its consumption rather than getting throttled and retrying in a storm.
6. **Honesty over silence.** Late notifications carry the trigger time and current price (Workflow D, step 6).

**Trade-off.** Coalescing and rate limiting add a few seconds of delay in the worst minute. That's the right call: 10M notifications delivered over two minutes beats a provider ban.

### 6.4 Hot symbols and scaling matchers

- **Partitioning.** `prices` and `alert-changes` both have, say, 64 partitions keyed by symbol with the same partitioner, so symbol X's prices and alert changes land on the same partition number. A consumer group assigns partition pairs to matchers. Adding matchers = rebalancing partitions; each new owner rebuilds its symbols from the DB.
- **Hot symbol (AAPL with 5M alerts).** Sorted structures don't care how many alerts don't fire, so 5M is ~300 MB and still fast per tick. If one symbol ever outgrows a node, split its alerts across several matchers **by alert_id hash** and have each of them consume that symbol's price stream (prices are small and easy to broadcast; alerts are the big part).
- **Feed rate.** The conflator caps updates at 10/s per symbol, so matcher load depends on the number of symbols, not raw tick volume, while high/low keeps correctness.

### 6.5 Consistency when a user edits an alert while the price moves

User changes "above 200" to "above 210" just as AAPL hits 201.

- If the matcher processed the price first, it emitted a trigger with `generation = 1`. The edit committed `generation = 2`. The Trigger Writer's claim `WHERE generation = 1` matches 0 rows: dropped. The user doesn't get an alert for a condition they no longer have. Correct.
- If the edit reached the matcher first, the entry moved to 210 and 201 doesn't fire. Also correct.
- The one ambiguous case is when the claim wins before the edit commits: the alert fires at 200 and the edit then updates a `TRIGGERED` alert. I'd let the edit re-arm it as `ACTIVE` with generation 2 at 210, which is what the user asked for.

## 7. Interviewer Follow-ups

**1. "Why not just query the database on each price update?"**
*Testing:* whether you see which side is the stream and which is the index.
*Answer:* 100K updates/s × a query each is a lot of load for results that are almost always empty. Alerts change rarely and fit in memory (~3 GB total), so I keep them indexed by symbol and trigger price, and each update is a boundary search in memory. The DB is the source of truth for rebuilding, not the hot path.

**2. "How do you support 'notify me if TSLA moves 5% within 10 minutes'?"**
*Testing:* sliding windows, changing requirements.
*Answer:* That's no longer a fixed price. Per symbol, the matcher keeps a **10-minute min and max** with monotonic deques (O(1) amortized per update). Group alerts by `(window, percent)`: there are only a handful of distinct combos (1%, 2%, 5%, 10% × a few windows). On each update, for each group check `price ≥ window_min × (1 + x)` or `≤ window_max × (1 − x)`; if true, all alerts in that group fire. Users choose from fixed options rather than any value, which keeps the number of groups small.

**3. "A matcher dies. What happens to alerts for its symbols?"**
*Testing:* recovery of in-memory state.
*Answer:* Kafka rebalances its partitions to another matcher, which loads ACTIVE alerts for those symbols from Postgres (index on `symbol WHERE status = 'ACTIVE'`), applies alert-changes from its committed offset, then replays prices from the committed offset. Alerts crossed during the gap fire late (a few seconds to a minute), none are missed, and duplicates are dropped by the conditional claim. To shorten rebuilds I could snapshot each partition's index periodically along with the offsets.

**4. "The price hits 200.01 and falls back to 199.99 a millisecond later. Does 'above 200' fire?"**
*Testing:* correctness under conflation.
*Answer:* Yes, if the exchange printed a trade at 200.01. The conflator forwards **high and low** per 100 ms interval, and the matcher uses high for above-alerts and low for below-alerts, so a spike inside an interval is never averaged away. If the product wants to avoid firing on a single odd print, that's a different rule ("sustained for 5 s") and I'd add it explicitly.

**5. "How do you avoid spamming a user when the price oscillates around their threshold?"**
*Testing:* hysteresis, product sense.
*Answer:* One-shot alerts are the default, so it fires once and stops. Recurring alerts re-arm only after a cooldown **and** after the price has moved back past the threshold by a margin (e.g. 0.5%). Plus per-user coalescing: several alerts within a few seconds become one push.

**6. "Market opens and 2M alerts fire at once. What breaks first?"**
*Testing:* bursts, bottleneck identification.
*Answer:* Not the matchers. The first pressure points are the Trigger Writer's DB writes and the external providers. Kafka absorbs the backlog; the writer claims in batches; the DB can be sharded by `user_id`; channel workers autoscale on lag but are capped by provider rate limits, so push and in-app (cheap) are separated from SMS/email (slow, expensive), and multiple alerts per user are coalesced. Notifications that end up late carry the trigger time and current price.

**7. "How do you guarantee a user is never notified twice?"**
*Testing:* delivery semantics, honesty about limits.
*Answer:* Inside the system, every stage is at-least-once with a dedupe key: `(alert_id, generation)` for the claim, `(notification_id, channel)` for delivery. Exactly-once to an external provider isn't possible in general: if we crash after APNs accepted but before we recorded `SENT`, a retry sends again. Idempotency keys and push collapse ids make that rare and mostly invisible, and I'd rather risk a rare duplicate than a missed alert.

**8. "What if users also want alerts on custom expressions like AAPL/MSFT?"**
*Testing:* extending the design; links to Q18–Q20.
*Answer:* Add a **derived price stream**: an evaluator subscribes to the input symbols, computes the expression on each update, and publishes it to `prices` under a synthetic symbol (`IDX:1234`). Matchers treat it like any other symbol, so the whole alerting pipeline is reused. The new work is expression parsing, dependency tracking and fan-in from several partitions, which is exactly what the custom index questions ask about.

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** a **conflator** turns the feed into ≤ 10 updates/s per symbol with last/high/low → Kafka keyed by symbol → **Alert Matchers** that hold every ACTIVE alert for their symbols in memory, sorted by trigger price (above ascending, below descending) → `alert-triggers` → **Trigger Writer** claims each trigger in Postgres → per-channel **delivery workers** (in-app via WebSocket, push, email, SMS) with retries.
- **Storage decisions:** PostgreSQL for `alerts` (with `generation` and `status`), `notifications` (unique on `alert_id, generation`) and `notification_deliveries` (per channel); Kafka for prices, alert changes, triggers and delivery jobs; in-memory sorted indexes for matching; Redis for last prices and gateway routing.
- **Critical data flow:** create alert → DB + outbox → matcher index → price update pops crossed thresholds → trigger event → conditional `UPDATE ... WHERE generation AND ACTIVE` → notification + delivery rows → channel workers → user.
- **Main trade-offs:**
  1. **In-memory matching vs. DB queries:** O(log n + k) per update and no DB in the hot path, at the cost of rebuilding state after a crash.
  2. **At-least-once + idempotent claims vs. exactly-once:** simple and never loses an alert; a rare external duplicate remains possible.
  3. **Conflation with high/low:** bounded matcher load without missing spikes, at the cost of up to 100 ms delay.
- **Biggest bottleneck:** the market-wide burst. Kafka buffers it, claims are batched, channels are isolated and rate-limited, and per-user coalescing cuts the number of messages.

---

## Learning Notes (concepts worth being able to explain)

- **Invert the query.** When a small, slowly changing set of rules is checked against a fast stream, index the rules and stream the data through them. That's how alerting, pub/sub filters and stream processors work. Saying this sentence early signals you see the shape of the problem.
- **Threshold crossing as an ordered-set operation.** Sorted by trigger price, "which alerts does price p fire?" becomes "everything up to p", a prefix of the ordered set. O(log n) to find the edge, O(k) to pop k results. Same idea as an order book matching bids and asks.
- **Normalize conditions.** Converting percent-change alerts to absolute prices each day means one data structure and one code path. In an interview, reducing a new requirement to an existing mechanism is often the best move.
- **Transactional outbox.** Writing the business row and the "event to publish" in one DB transaction, and relaying events afterwards, avoids the dual-write problem (DB committed but Kafka publish lost, or the reverse). Used here twice: alert changes and delivery jobs.
- **Idempotent consumers + at-least-once.** Accept that messages repeat, and make each consumer safe to repeat with a key (`alert_id, generation`) and a conditional update. It's the practical form of "exactly-once".
- **Generation / version numbers** fix a whole family of races (stale triggers, edits during matching, re-arming) with one integer. Worth reaching for any time an entity can change while an event about it is in flight.
- **Conflation that keeps extremes.** Q2 and Q7 conflated to "latest value" because a dashboard only needs the latest. Alerts need to know if a threshold was **crossed**, so conflation here must keep high and low. Be ready to explain why the same technique needs a different summary.
- **Hysteresis and cooldown.** Standard alerting ideas: don't re-fire until the signal has clearly moved back, and never more than once per cooldown.
- **Compared with earlier questions:** Q1 fanned out a daily batch by user preference; Q2 streamed raw quotes; Q7 ranked companies over a sliding window. Q14 is the "rules against a stream" pattern with strict delivery guarantees. The delivery half is a preview of Q30 (notification service), and the extension in follow-up 8 is a bridge to Q18–Q20.
