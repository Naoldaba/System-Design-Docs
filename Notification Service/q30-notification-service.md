# Q30. Notification Service

> **The question (from the PDF):** "Notification service." That's the whole prompt, so the first five minutes are about pinning down who sends notifications, through which channels, and what "delivered" has to mean.

**Duplicates later in the PDF:** none, this is the last question. **Q14 (stock alerts)** and **Q15 (news notifications)** overlap, but they were about *deciding who to notify* (price-crossing matching, story fan-out). Q30 is the shared platform underneath: it takes "send this to this user" and gets it delivered over push, email, SMS and in-app, reliably and without spamming anyone. There's a comparison table at the end of section 6.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min (accept, process, deliver, track) · deep dive 15 min (priority isolation, duplicates, provider limits and retries, campaigns, preferences) · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"I'll assume this is a company-wide notification platform: many internal services (orders, payments, security, marketing) call it instead of each integrating with Apple, Google, email and SMS providers themselves. I'd confirm that with the interviewer, because a notification feature inside one app is a much smaller problem."*

1. **Send a notification to a user** on one or more channels: **mobile push** (APNs / FCM), **email**, **SMS**, and **in-app** (an inbox the app shows, updated live when the app is open).
2. **Templates**: callers send a `template_id` and variables (`{order_id: 123}`), and we render the right channel and language. Callers don't build HTML emails.
3. **Respect user preferences**: users can opt out per category and channel ("no marketing email"), and we honour quiet hours and a per-user frequency cap for non-urgent messages. Security messages (OTP, password reset) can't be opted out of.
4. **Priorities**: an OTP must arrive in seconds even while a 10M-user marketing campaign is being sent.
5. **Track status**: callers and support can see whether a notification was sent, delivered, failed or suppressed (and why).
6. **Bulk sends**: a campaign to a segment of users ("everyone in the UK on the premium plan"), throttled.

**Assumptions I'd state and confirm:**
- **200M users**, ~**500M notifications/day** → ~6K/s average; peaks of **~50K/s** when campaigns run. Each notification averages ~1.5 channel deliveries.
- Critical messages (OTP, security): **p99 < 5 s** to hand-off to the provider. Normal: seconds to a minute. Bulk: minutes to hours is fine.
- Delivery is **at-least-once with deduplication**: never silently drop an accepted notification; duplicates should be rare. Exactly-once to a phone isn't possible (explained in 6.2).
- One region first; keep 90 days of history.

*Out of scope:* deciding *when* to notify (that's the caller's logic, e.g. Q14's price matching), building the segments themselves (a user-data team owns that; we consume a segment export), and marketing analytics beyond delivered/opened counts.

## 2. Non-Functional Requirements

| Requirement | Why it matters here |
|---|---|
| **Reliability / no silent loss** | An accepted password-reset email that never goes out is a support ticket and a security problem. Every accepted request ends in a terminal state: delivered, failed, suppressed or expired. |
| **Low latency for critical traffic** | OTP codes expire; a code arriving after 2 minutes is useless. |
| **Isolation between priorities and channels** | A campaign or a slow SMS provider must not delay OTP push. This is the most important design pressure. |
| **Scalability** | 50K/s bursts, fan-out of one campaign to 10M users. |
| **Deduplication** | Users hate getting the same push three times; callers retry on timeouts. |
| **Availability of the accept API** | Callers should be able to hand off even if providers are down; we queue and retry. |

**Key trade-off:** availability over strict consistency. We accept a request as soon as it's durably queued (Kafka) rather than after it's sent, so the API stays up when providers are down. The cost is that "accepted" isn't "delivered", so we need status tracking and retries. Second trade-off: **latency vs. politeness**: quiet hours and frequency caps delay normal messages on purpose; critical messages bypass them.

## 3. Core Entities and Data Model (≈4 min)

Two kinds of data with different shapes:
- **Small, read-heavy config** (templates, preferences, devices): Postgres, cached in Redis. Needs uniqueness and easy updates.
- **High-volume, write-heavy records** (notifications, deliveries, inbox): ~750M rows/day, always accessed by key, kept 90 days. **Cassandra** (or DynamoDB): scales writes horizontally, TTL expires old rows for free.

### Templates (Postgres)
```sql
CREATE TABLE templates (
  template_id   TEXT,            -- 'order_shipped'
  version       INT,
  channel       TEXT,            -- PUSH | EMAIL | SMS | IN_APP
  locale        TEXT,            -- 'en-GB'
  category      TEXT NOT NULL,   -- TRANSACTIONAL | SECURITY | MARKETING | SOCIAL
  subject       TEXT,            -- email only
  body          TEXT NOT NULL,   -- 'Your order {{order_id}} has shipped'
  is_active     BOOLEAN NOT NULL,
  PRIMARY KEY (template_id, version, channel, locale)
);
```
*Category lives on the template, not the request, so a caller can't label marketing as "security" to skip opt-outs.*

### Users' contact info and preferences (Postgres, cached in Redis)
```sql
CREATE TABLE user_contacts (
  user_id          BIGINT PRIMARY KEY,
  email            TEXT, email_status TEXT,   -- VALID | BOUNCED | COMPLAINED
  phone            TEXT, phone_status TEXT,
  locale           TEXT, timezone TEXT,
  quiet_start      TIME, quiet_end TIME       -- in the user's timezone
);

CREATE TABLE user_preferences (
  user_id   BIGINT,
  category  TEXT,                  -- MARKETING, SOCIAL, ...
  channel   TEXT,
  enabled   BOOLEAN NOT NULL,
  PRIMARY KEY (user_id, category, channel)
);
-- missing row = the category's default (e.g. marketing email default ON where consent exists)

CREATE TABLE devices (
  device_id    UUID PRIMARY KEY,
  user_id      BIGINT NOT NULL,
  platform     TEXT NOT NULL,      -- IOS | ANDROID | WEB
  push_token   TEXT NOT NULL UNIQUE,
  active       BOOLEAN NOT NULL,
  last_seen_at TIMESTAMPTZ
);
CREATE INDEX ON devices (user_id) WHERE active;
```

### Notifications and deliveries (Cassandra)
```sql
-- one row per accepted request
CREATE TABLE notifications (
  notification_id  UUID PRIMARY KEY,   -- deterministic: hash(client_id, idempotency_key)
  client_id        TEXT,               -- calling service
  user_id          BIGINT,
  template_id      TEXT, template_version INT,
  priority         TEXT,               -- CRITICAL | NORMAL | BULK
  channels         SET<TEXT>,          -- requested, or empty = template default
  variables        TEXT,               -- JSON
  campaign_id      UUID,               -- null unless bulk
  status           TEXT,               -- ACCEPTED | PROCESSING | ROUTED | SUPPRESSED | EXPIRED
  expires_at       TIMESTAMP,          -- OTP: now + 5 min; don't deliver after this
  created_at       TIMESTAMP
) WITH default_time_to_live = 7776000;   -- 90 days

-- one row per (notification, channel, target), what actually goes to a provider
CREATE TABLE deliveries (
  notification_id  UUID,
  delivery_id      UUID,               -- deterministic: hash(notification_id, channel, target)
  channel          TEXT,
  target           TEXT,               -- device_id, email address, phone
  status           TEXT,               -- QUEUED | SENDING | SENT | DELIVERED | FAILED | EXPIRED
  attempts         INT,
  deliver_after    TIMESTAMP,          -- quiet hours / send_at deferral
  provider         TEXT, provider_msg_id TEXT,
  last_error       TEXT,
  updated_at       TIMESTAMP,
  PRIMARY KEY (notification_id, delivery_id)
);

-- lookup table for provider callbacks: provider_msg_id -> delivery
CREATE TABLE deliveries_by_provider_id (
  provider TEXT, provider_msg_id TEXT,
  notification_id UUID, delivery_id UUID,
  PRIMARY KEY ((provider, provider_msg_id))
);

-- per-user history for support and "my notifications"
CREATE TABLE notifications_by_user (
  user_id BIGINT, created_at TIMESTAMP, notification_id UUID, status TEXT,
  PRIMARY KEY (user_id, created_at, notification_id)
) WITH CLUSTERING ORDER BY (created_at DESC, notification_id DESC);

-- in-app inbox, read by the app
CREATE TABLE inbox (
  user_id BIGINT, notification_id TIMEUUID, title TEXT, body TEXT, deep_link TEXT, read_at TIMESTAMP,
  PRIMARY KEY (user_id, notification_id)
) WITH CLUSTERING ORDER BY (notification_id DESC);
```

**Relationships:** a notification belongs to one user and one template; it fans out into 0..N deliveries (one per channel × target, e.g. two phones + one email). Deliveries point back to devices or contacts. Campaigns (below) produce many notifications.

```sql
CREATE TABLE campaigns (          -- Postgres
  campaign_id  UUID PRIMARY KEY, client_id TEXT, template_id TEXT,
  segment_id   TEXT, send_at TIMESTAMPTZ, rate_per_sec INT,
  status       TEXT,              -- SCHEDULED | RUNNING | PAUSED | DONE | CANCELLED
  cursor       TEXT,              -- last user_id emitted, for resume
  total INT, emitted INT
);
```

## 4. API Design (≈3 min)

### 4.1 Send (internal services)
```
POST /v1/notifications
Headers: Authorization (service identity), Idempotency-Key: order-123-shipped
{
  "user_id": 42,
  "template_id": "order_shipped",
  "variables": { "order_id": "123", "eta": "Tue" },
  "channels": ["PUSH", "EMAIL"],        // optional; default from template
  "priority": "NORMAL",                 // CRITICAL requires a SECURITY template
  "send_at": null,                      // optional, schedule for later
  "ttl_seconds": 86400                  // optional, don't deliver after this
}
→ 202 Accepted  { "notification_id": "9f2c…", "status": "ACCEPTED" }
```
- `202` not `200`: accepted and durably queued, not delivered yet.
- Same `Idempotency-Key` again → `202` with the **same** `notification_id` (no second send).
- `400` unknown template / missing variables · `403` caller not allowed to use that template or priority · `429` caller over its quota (the Q29 limiter protects us from a runaway caller) · `503` queue unavailable (caller retries with the same key).

### 4.2 Status
```
GET /v1/notifications/{notification_id}
→ 200 { "status": "ROUTED",
        "deliveries": [ {"channel":"PUSH","target":"device 7a1","status":"DELIVERED"},
                        {"channel":"EMAIL","status":"SUPPRESSED","reason":"USER_OPTED_OUT"} ] }
```

### 4.3 Campaigns (bulk)
```
POST /v1/campaigns  { "template_id": "spring_sale", "segment_id": "uk_premium",
                      "send_at": "2026-10-01T09:00:00Z", "rate_per_sec": 5000 }
→ 201 { "campaign_id": "c81…" }
POST /v1/campaigns/{id}/pause | /resume | /cancel
```

### 4.4 User-facing (called by the apps)
```
PUT  /v1/me/devices          { "platform": "IOS", "push_token": "…" }  → 204 (upsert on push_token)
GET  /v1/me/preferences                                               → 200 [...]
PUT  /v1/me/preferences      { "category": "MARKETING", "channel": "EMAIL", "enabled": false } → 204
GET  /v1/me/inbox?cursor=…&limit=20                                   → 200 { items, next_cursor }
POST /v1/me/inbox/{id}/read                                           → 204
WebSocket /v1/me/stream      server → client: { "type": "inbox.new", "item": {...} }
```
The WebSocket only matters while the app is open; when it's closed, mobile push is the wake-up and the inbox API is the source of truth.

### 4.5 Provider callbacks (webhooks from APNs/FCM responses, SES, Twilio)
```
POST /v1/callbacks/{provider}   (signature verified)  → 200
```

## 5. High-Level Design (≈13 min)

*"The core idea: split the work into stages connected by Kafka, so each stage scales and fails on its own. Accept fast and durably, then process (who, what, which channel, is it allowed), then deliver per channel, then track what the provider tells us. Separate topics for priority and for channel keep one slow thing from blocking everything else."*

```mermaid
flowchart LR
  S[Internal services<br/>orders, payments, security] -- "POST /v1/notifications" --> API[Notification API<br/>auth, validate, idempotency]
  M[Marketing tools] -- "POST /v1/campaigns" --> API
  API -- "acks=all" --> KR[["Kafka requests.critical / .normal / .bulk<br/>key = user_id"]]
  API --> PG[(Postgres<br/>templates, prefs, devices, campaigns)]
  CS[Campaign Scheduler] -- "pages segment, throttled" --> KR
  KR --> P[Processor workers<br/>dedupe, prefs, render, route]
  P <--> RC[(Redis<br/>prefs/device cache,<br/>per-user caps)]
  P --> CA[(Cassandra<br/>notifications, deliveries,<br/>inbox)]
  P -- "quiet hours / send_at" --> SCH[Scheduler<br/>delayed queue]
  SCH --> KR
  P --> KP[["push.critical / push.normal"]] & KE[["email.*"]] & KS[["sms.*"]] & KI[["inapp"]]
  KP --> PS[Push senders] --> APNS[APNs / FCM]
  KE --> ES[Email senders] --> SES[SES / SendGrid]
  KS --> SS[SMS senders] --> TW[Twilio]
  KI --> IS[In-app writer] --> CA
  IS --> WS[WebSocket gateways] --> APP[Open apps]
  PS & ES & SS -- "retry.1m / 10m / 1h, DLQ" --> KR2[[retry topics]] --> PS & ES & SS
  APNS & SES & TW -- "webhooks / responses" --> CB[Callback service] --> CA
  CB -- "token invalid, bounce" --> PG
```

### Components
- **Notification API** (stateless): authenticates the caller, validates template and variables, computes `notification_id = hash(client_id, idempotency_key)`, and writes the request to the right `requests.*` topic with `acks=all`. It returns `202` only after Kafka confirms. It does no provider work, so it stays fast and up even when every provider is down.
- **Kafka `requests.{critical,normal,bulk}`**: the durable buffer and the priority split. Keyed by `user_id` so one user's messages go to one partition, which keeps per-user caps and ordering simple.
- **Processor workers**: one consumer group per priority, sized separately. For each request: dedupe, check expiry, load preferences/contacts/devices (Redis cache over Postgres), apply opt-outs, quiet hours and frequency caps, render templates per channel and locale, write `notifications` and `deliveries` rows, and publish one message per delivery to the channel topic.
- **Channel topics and senders**: `push.*`, `email.*`, `sms.*`, `inapp`, each with its own sender pool. Senders are the only components that talk to providers; they hold provider connections (APNs HTTP/2), respect provider rate limits, retry with backoff and record results.
- **Scheduler**: holds deferred work (quiet hours, `send_at`, retries with long delays) and re-publishes it when due.
- **Campaign Scheduler**: turns one campaign into millions of per-user requests on the `bulk` topic at a controlled rate, with a resumable cursor.
- **Callback service**: receives delivery receipts, bounces, complaints and invalid-token responses; updates delivery status and cleans up bad tokens and addresses.
- **In-app writer + WebSocket gateways**: write to the inbox table and push a live event if the user has the app open.

### Workflow A: a critical OTP is sent (happy path)
1. Auth service calls `POST /v1/notifications` with `template_id=login_otp`, `priority=CRITICAL`, `Idempotency-Key=otp-8812`, `ttl_seconds=300`.
2. API checks that `login_otp` is a SECURITY template (allowed to be CRITICAL), computes `notification_id`, sets `expires_at = now + 5 min`, and produces to `requests.critical` (key `user_id`). Kafka acks → `202`.
3. A critical processor consumes it and does `INSERT INTO notifications … IF NOT EXISTS` (status `PROCESSING`). New row → continue.
4. It loads `user_contacts` and active `devices` for user 42 from Redis (miss → Postgres, cache 10 min). SECURITY category skips opt-outs and quiet hours.
5. Renders the push and SMS bodies, writes two `deliveries` rows (`QUEUED`) with deterministic `delivery_id`s, and produces them to `push.critical` and `sms.critical`. Then sets `notifications.status = ROUTED` and commits the Kafka offset.
6. A push sender consumes, marks the delivery `SENDING`, calls APNs with `apns-collapse-id = notification_id`, gets `200` with an `apns-id`, writes `status = SENT`, `provider_msg_id`, and the `deliveries_by_provider_id` row, then commits its offset.
7. The phone shows the code. (For SMS, Twilio later calls our webhook with `delivered`, and the callback service sets `DELIVERED`.)

### Workflow B: a normal notification is suppressed or deferred
1. Orders service sends `order_shipped` for user 42 at 23:30 the user's local time.
2. Processor sees category TRANSACTIONAL, email enabled, push enabled, but it's within quiet hours (22:00–07:00). Transactional push is deferred: the delivery is written as `QUEUED` with `deliver_after = 07:00 local` and handed to the Scheduler. Email isn't intrusive, so it goes now.
3. A marketing push for the same user an hour later: `user_preferences(42, MARKETING, PUSH).enabled = false` → delivery row `status = SUPPRESSED, last_error = USER_OPTED_OUT`. No provider call; status API shows why.
4. Frequency cap: the processor does `INCR cap:{42}:marketing:2026-09-28` in Redis (TTL 2 days); over 3/day → `SUPPRESSED, reason = FREQUENCY_CAP`.

### Workflow C: provider failure and retry
1. Email sender calls SES and gets a `503` or a timeout.
2. It increments `attempts`, writes `last_error`, and produces the message to `email.retry.1m` (then `10m`, `1h` on later failures) with jittered backoff. The retry consumer waits until the message's due time before sending.
3. Before each attempt it checks `expires_at`: if passed → `status = EXPIRED`, stop. (No OTP at 20 minutes old.)
4. After the last attempt, or on a permanent error (`400` bad address) → `FAILED`, message to `email.dlq` for inspection. Permanent errors don't retry.
5. If a whole provider keeps failing, a **circuit breaker** opens and senders fail over to the secondary provider (e.g. SendGrid, a second SMS vendor).

### Workflow D: tracking and cleanup from callbacks
1. APNs responds `410 Unregistered` for a device token → the push sender marks the delivery `FAILED (TOKEN_INVALID)` and sets `devices.active = false` so we stop sending to it.
2. SES posts a bounce webhook → callback service looks up `deliveries_by_provider_id`, sets `FAILED (BOUNCED)`, and sets `user_contacts.email_status = BOUNCED` (a suppression list; sending to bounced addresses hurts our sender reputation).
3. A spam complaint → `email_status = COMPLAINED` and marketing email disabled for that user.

### Workflow E: a campaign to 10M users
1. Marketing creates a campaign with `segment_id`, `send_at`, `rate_per_sec = 5000`.
2. At `send_at`, the Campaign Scheduler reads the segment export (sorted list of user_ids in S3 or a table) page by page, and for each user produces a request to `requests.bulk` with `idempotency_key = campaign_id:user_id`. It saves `cursor` after each page, so a crash resumes where it left off and deterministic keys dedupe any overlap.
3. A token bucket at 5K/s paces it: 10M users ≈ 33 minutes. Pause/cancel just stops the loop (cancel also marks remaining as never emitted).
4. Bulk processors and bulk channel topics handle them on their own pools, so critical traffic is untouched.

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

### 6.1 Priority and channel isolation (the most important decision)
**Problem:** one shared queue means a 10M campaign puts 10M messages ahead of an OTP; one slow provider (SMS at 100/s) blocks push and email behind it (head-of-line blocking).

**Solution:** separate Kafka topics per **priority** (`requests.critical/normal/bulk`) and per **channel × priority** (`push.critical`, `push.normal`, `email.bulk`, …), each with its **own consumer pool** and autoscaling on lag. Critical pools are over-provisioned and never share workers with bulk. Senders also reserve provider capacity: e.g. of our 1,000/s SMS contract, bulk may use at most 600/s.

**Why it fits:** the biggest real-world failure of notification systems is "the important message was stuck behind the unimportant ones". Separate queues make that structurally impossible, and lag per topic is an honest health signal ("email.bulk is 20 minutes behind" is fine; "push.critical is 3 s behind" pages someone).

**Trade-offs:** more topics and pools to operate, and idle capacity in the critical pool. **Alternative:** one queue with priority-aware consumers (RabbitMQ priority queues, or SQS per priority). Fine at small scale; Kafka isn't a priority queue, so we get priority by separation instead.

### 6.2 Duplicates and "exactly once"
**Problem:** duplicates come from four places: the caller retries after a timeout; Kafka redelivers after a consumer crash; a sender crashes after the provider accepted but before recording `SENT`; and campaign resume overlap.

**Solution, stage by stage:**
- **API:** `notification_id = hash(client_id, idempotency_key)`, deterministic, so a retried request produces the same id. The API can still publish it twice; that's fine.
- **Processor:** `INSERT … IF NOT EXISTS` on `notifications` (a Cassandra lightweight transaction, or a DynamoDB conditional put). If the row exists with status `ROUTED`/`SUPPRESSED`, skip. If it exists with `PROCESSING` (we crashed mid-way), **redo the routing**: the `delivery_id`s are deterministic and rows are upserts, so redoing produces the same rows, and senders dedupe on delivery status.
- **Sender:** before calling the provider, check the delivery row; if `SENT` or later, skip. Otherwise mark `SENDING` and send.
- **Remaining window:** crash after the provider accepted but before we wrote `SENT`. On redelivery we send again. We **reduce the damage** where providers help: APNs `apns-collapse-id` and FCM `collapse_key` = `notification_id` replace the earlier notification on the device rather than showing two. Email and SMS have no such key, so a rare duplicate is possible.

**Why it fits:** true exactly-once to an external provider would need the provider to take part in a transaction, which they don't. At-least-once plus idempotency at every stage we control is the standard answer, and I'd say so plainly.

**Trade-off:** the LWT on every notification costs a Paxos round (~a few ms). At 50K/s it's acceptable on a sized cluster; the **alternative** is a Redis `SET NX notif:{id}` with a 24 h TTL as the fast dedupe and Cassandra as a plain write. Cheaper, but a Redis failover can lose recent keys and let a duplicate through.

### 6.3 Provider limits, retries and back-pressure
**Problem:** providers have rate limits (SMS vendors: hundreds/s per sender number; APNs pushes back on burst), transient errors, and outages. Blind retries make it worse.

**Solution:**
- **Token bucket per provider account** (shared in Redis, like Q29) that senders take from before calling. When empty, senders stop pulling from Kafka; the backlog waits safely in Kafka instead of in memory.
- **Classify errors:** retryable (timeouts, `429`, `5xx`) vs permanent (invalid token, bad number, `400`). Only retryable goes to retry topics.
- **Retry topics with increasing delay** (`retry.1m`, `retry.10m`, `retry.1h`) + jitter, max attempts per priority, then **DLQ**. Separate retry topics mean retries don't block fresh messages on the main topic.
- **Expiry** (`expires_at`) checked before every attempt: a stale OTP or a "your ride is here" push is worse than none.
- **Circuit breaker + secondary provider** per channel for outages.

**Trade-off:** failover to a second SMS provider costs money and needs both configured with the same sender ids; worth it for SMS OTP, often not for marketing email. **Alternative:** a delay queue per message (SQS delay, or a Redis sorted set by due time) instead of fixed retry tiers; more precise, but the tiers are simpler and good enough.

### 6.4 Preferences and user lookups at 50K/s
**Problem:** every notification needs prefs, contacts, devices, timezone. That's 3-4 Postgres reads per message at 50K/s.

**Solution:** a **Redis cache per user** (`user:{id}:notify` hash: prefs, email/phone + status, active device tokens, tz, quiet hours), read in one round trip, TTL 10 min, **invalidated on write** by the preferences and device APIs (delete key after the Postgres commit). Postgres is sharded or read-replicated by `user_id` as it grows.

For campaigns, the Campaign Scheduler can **pre-filter** opted-out users in bulk (join the segment with `user_preferences` once) so we don't generate 10M requests only to suppress 3M of them.

**Trade-off:** a user who opts out could still get one message within the invalidation race window (read old cache just before delete). For marketing that's acceptable; legally we must honour opt-out "promptly", not atomically. For stronger guarantees, re-check the preference from Postgres just before sending marketing email.

### 6.5 Partitioning and storage growth
- **Kafka** keyed by `user_id`: spreads load evenly (200M users), keeps a user's messages in order, and lets the per-user frequency cap live mostly on one worker. Partition counts sized for peak (e.g. 96 for `requests.normal`).
- **Cassandra**: `notifications` and `deliveries` partitioned by `notification_id` (even spread, point lookups); `notifications_by_user` and `inbox` by `user_id` (bounded by TTL and a cap of e.g. 500 inbox items). ~750M rows/day × ~1 KB ≈ 0.75 TB/day, ~70 TB for 90 days with RF3 on the order of 200 TB. TTL handles deletion; no cleanup job.
- **Hot users:** a user with thousands of notifications a day (a bot account) only affects their own partition; frequency caps bound it.

### 6.6 What happens when things fail or fall behind
- **Processor crashes:** Kafka rebalances its partitions; the uncommitted messages are redelivered and dedupe (6.2) makes that safe.
- **Consumers fall behind (campaign + peak):** lag alarms per topic; autoscale bulk pools; critical pools are separate so unaffected. If bulk lag grows past hours, the Campaign Scheduler slows its emit rate (back-pressure) rather than piling on.
- **Cassandra slow/unavailable:** processors can't record, so they stop committing offsets and messages wait in Kafka (retention 7 days). We choose "late" over "sent but untracked" for normal traffic. For critical traffic we could allow send-then-record, accepting weaker tracking.
- **Redis down:** fall back to Postgres (read replicas) with lower throughput; frequency caps fail open for transactional, fail closed (skip) for marketing.
- **Provider outage:** circuit breaker, secondary provider, messages wait in retry topics until expiry.
- **Stuck work sweeper:** a periodic job finds notifications stuck in `PROCESSING` or deliveries in `SENDING` for > 10 min and re-queues them, so nothing stays non-terminal forever.

### 6.7 How Q30 differs from Q14 and Q15 (if the interviewer compares)

| | Q14 stock alerts | Q15 news notifications | Q30 notification service |
|---|---|---|---|
| Hard part | **Matching**: which of millions of thresholds did this price cross? | **Fan-out**: one story → millions of followers | **Delivery**: many callers, many channels, get each message out reliably, once, politely |
| Trigger | price ticks | a published story | any service's API call |
| Who decides recipients | alert matcher | follow graph | the caller (or a campaign segment) |
| Unique pieces | sorted thresholds, cooldown/hysteresis | per-shard fan-out jobs, coalescing | templates, preferences, priority lanes, provider failover, callbacks, campaigns |
| Relationship | *client* of Q30 | *client* of Q30 | the shared platform |

*"In Q14 and Q15 I sketched the delivery part briefly. If the company already has Q30, those systems just call `POST /v1/notifications` and inherit retries, preferences and status tracking."*

## 7. Interviewer Follow-ups

**1. "The caller times out and retries. Does the user get two notifications?"**
*Testing:* end-to-end idempotency.
*Answer:* No. The caller sends the same `Idempotency-Key`; we derive `notification_id` from it, and the processor's conditional insert drops the second copy. The API may publish twice to Kafka, which is harmless. If the caller forgets the key, we can't tell two genuine "order shipped" events from one retry, so the key is required for non-bulk sends.
*Trade-off:* for callers that can't supply a key, a content hash within a short window (user + template + variables, 10 min) catches most duplicates but may suppress a legitimate repeat.

**2. "A marketing campaign to 20M users starts. What happens to OTPs?"**
*Testing:* isolation and head-of-line blocking.
*Answer:* Nothing. Campaigns enter `requests.bulk`, are processed by bulk pools, and go out on `*.bulk` channel topics with a capped share of each provider's rate. OTPs travel `requests.critical` → `push.critical`/`sms.critical` on separate, over-provisioned pools. The campaign emit rate is itself throttled, so it can't create a 20M backlog in one go.

**3. "APNs is down for 30 minutes. Walk me through it."**
*Testing:* failure handling and expiry.
*Answer:* Push senders get errors, the circuit breaker opens, and push deliveries go to retry topics. Messages wait in Kafka, not memory. On each retry we check `expires_at`: OTP pushes expire (their SMS copy was sent in parallel if the template had SMS). Normal pushes are sent when APNs recovers, rate-limited so we don't stampede it. Nothing is lost; the status API shows `QUEUED` with attempts.
*Alternative:* for critical messages, a channel fallback rule (push not sent in 30 s → send SMS).

**4. "How do you know a notification was actually delivered?"**
*Testing:* understanding what providers can and can't tell you.
*Answer:* We know when a provider **accepted** it (`SENT`). SMS vendors and email providers send delivery receipts or bounces by webhook, so we get `DELIVERED`/`FAILED`. APNs doesn't confirm device delivery, so for push we either accept `SENT` as final or have the app call back when the notification is received or opened, which also gives open rates. The status API shows the strongest state we know.

**5. "A user opts out and then gets a marketing email 2 minutes later. Why?"**
*Testing:* cache consistency and timing.
*Answer:* It was likely already past the preference check: rendered and queued in `email.bulk`. Or a stale cache read. Fixes: invalidate the cache on write (we do), and have the email sender re-check the preference just before sending **marketing** messages (a cheap cache read). There will always be a small in-flight window; regulations allow processing unsubscribes within days, but we aim for minutes.

**6. "Send at 9 am in each user's local time."**
*Testing:* scheduling at scale; a requirement change.
*Answer:* The Campaign Scheduler groups the segment by timezone (there are ~40 distinct offsets) and runs one emit per timezone at its local 9:00, each throttled. For per-notification `send_at`, the Scheduler stores deferred items in time buckets (`scheduled(bucket_minute, notification_id)`) and a job scans the current bucket every minute, producing to Kafka. It's idempotent because the processor dedupes on `notification_id`.

**7. "Traffic grows 10×. What breaks first?"**
*Testing:* bottleneck awareness.
*Answer:* Providers first: our SMS/APNs throughput is contractual, not ours to scale, so we'd negotiate higher limits, add sender numbers/accounts, and lean on cheaper channels. On our side: processors and senders are stateless and scale with Kafka partitions (add partitions ahead of time); Cassandra scales by adding nodes; the preference cache scales by sharding Redis. The one hot component is the conditional insert for dedupe; if it becomes costly, switch the fast path to Redis `SET NX` with Cassandra as backup.

**8. "Why Kafka and not a simple database table as the queue?"**
*Testing:* justification of infrastructure.
*Answer:* At 50K/s with retention for replay, Kafka's append-only log, consumer groups, and per-partition ordering fit well, and lag is a built-in health metric. A DB-backed queue (`SELECT … FOR UPDATE SKIP LOCKED`) is great up to a few thousand per second and simpler to operate; at a smaller company I'd start there. SQS would also work; we'd lose per-user ordering unless we use FIFO queues with message groups.

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** a staged pipeline over Kafka. **Notification API** validates and durably enqueues (202 after `acks=all`) → **Processor workers** dedupe, apply preferences, quiet hours and frequency caps, render templates, and create per-channel deliveries → **channel senders** (push, email, SMS, in-app) call providers with rate limits, retries, expiry and failover → **Callback service** records delivery, bounces and invalid tokens. **Campaign Scheduler** feeds bulk sends at a controlled rate.
- **Storage decisions:** **Postgres + Redis cache** for templates, preferences, contacts and devices (small, relational, read-heavy); **Cassandra** for notifications, deliveries, per-user history and inbox (write-heavy, key-accessed, 90-day TTL); **Kafka** as the durable buffer with separate topics per priority and per channel.
- **Critical data flow:** `POST` → deterministic `notification_id` → `requests.<priority>` → conditional insert → prefs/render → `deliveries` rows → `<channel>.<priority>` → sender → provider → `SENT` → webhook → `DELIVERED`/`FAILED`.
- **Main trade-offs:**
  1. **Accept on enqueue, not on send:** high availability for callers, at the cost of needing status tracking and retries.
  2. **At-least-once + idempotency** at every stage instead of impossible exactly-once; collapse ids reduce visible push duplicates.
  3. **Isolation over efficiency:** separate topics and pools per priority and channel waste some capacity but guarantee OTPs never wait behind a campaign or a slow provider.
- **Biggest bottleneck:** external provider throughput and outages. Addressed with per-provider token buckets and reserved shares per priority, back-pressure into Kafka instead of memory, retry tiers with expiry, circuit breakers and secondary providers.

---

## Learning Notes (concepts worth being able to explain)

- **Why 202 Accepted.** The work isn't done when we respond, only safely queued. `202` tells the caller "it's ours now; check status later". It's what lets the API stay up when providers are down.
- **Head-of-line blocking.** In a single FIFO queue, one slow or huge item delays everything behind it. Separate queues per priority and per channel are the simple cure; that's why the diagram has many topics.
- **Idempotency key vs deduplication.** The idempotency key is the caller's promise "these two requests are the same thing". We turn it into a deterministic id so every later stage can dedupe with a conditional write instead of a lock.
- **Why exactly-once delivery to a phone is impossible.** Between "the provider accepted it" and "we wrote that down", a crash leaves us unsure. Either we resend (maybe a duplicate) or don't (maybe a loss). We choose resend, and use collapse ids to hide duplicate pushes.
- **Retry tiers and DLQ.** Retrying immediately hammers a struggling provider. Delayed retry topics (1 m, 10 m, 1 h) spread attempts out without blocking new messages; the dead-letter queue keeps what finally failed for inspection instead of dropping it.
- **Expiry (TTL) on messages.** Some notifications lose all value with time. Checking `expires_at` before each attempt stops "your code is 481223" arriving 30 minutes late.
- **Push tokens go stale.** Reinstalls and new phones invalidate tokens; APNs `410` / FCM `UNREGISTERED` tell us to deactivate them. Without cleanup, a growing share of sends go nowhere and providers may throttle us.
- **Email reputation.** Sending to bounced addresses or users who complain lowers deliverability for everyone. That's why bounces and complaints feed a suppression list.
- **Compared with earlier questions:** Q14 (matching price thresholds) and Q15 (fanning out a story to followers) decide *who* gets notified. Q30 is the delivery platform they would call. Q29's token bucket reappears here twice: protecting us from noisy callers, and keeping us under providers' limits.
