# Q15. News Notification System

> **The question (from the PDF):** "Design a News Notification System." Only a title, so the first minutes go to pinning down scope. The Bloomberg-style version is: **a newsroom publishes stories tagged with tickers, topics and an urgency level; users follow tickers and topics; when a story is published, every user who follows one of its tags gets notified (in the terminal, by push, or in an email digest), quickly, once, and without being spammed.**

**Duplicates of this question in the PDF:** none. Two later questions overlap in parts, and both stay on the list:
- **Q16 (news feed):** a *pull* read path (build and rank a feed when the user opens it). Q15 is a *push* path (the system decides when to interrupt the user). They share the "follow a topic" data, nothing else.
- **Q30 (notification service):** a generic delivery platform used by many teams (templates, send API, provider management). Q15 uses a delivery layer as one component (Workflow D) and spends its time on matching and fan-out instead.

**How Q15 differs from Q14 (stock alerts), if an interviewer compares them:**

| | Q14 stock alerts | Q15 news notifications |
|---|---|---|
| What triggers | A continuous price stream (100K updates/s) | Discrete editorial events (a few thousand stories/day) |
| Per-user rule | A private threshold ("AAPL above 200") | A shared tag ("follow AAPL") |
| Hard part | **Matching**: which of 50M thresholds did this tick cross? | **Fan-out**: one story → up to millions of users, fast |
| Dedupe key | `(alert_id, generation)` | `(user_id, story_id)` |
| Burst | Market crash fires millions of *different* alerts | One breaking story targets millions of users *at once* |

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min · deep dive (fan-out + dedupe + priority) 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"The question is just a title, so I'll propose a scope and confirm it. I'm assuming the stories come from an existing news service; my system decides who to notify and delivers it."*

1. **Follow and unfollow topics.** A topic is a ticker (`AAPL`), a category (`Tech`, `Energy`), a region (`Europe`) or the special `Top News / Breaking` topic. Per follow, the user picks channels and a minimum urgency ("only breaking news about Tesla").
2. **Receive story-published events** from the news service. Each story has `story_id`, headline, a list of tags, an urgency (`FLASH`, `HIGH`, `NORMAL`) and a version (stories are updated).
3. **Notify every matching user** on their chosen channels: **in-app / terminal** (live), **mobile push**, **email digest** (hourly or daily).
4. **One notification per user per story**, even if the story matches several of their follows or is updated five times.
5. **Respect user preferences:** quiet hours, a per-user cap ("at most 10 pushes an hour"), muting a topic.
6. **Notification inbox:** list recent notifications, mark as read.

**Assumptions I'd state out loud:**

- **Scale.** ~5M users, ~15M devices, ~20 follows per user → **~100M follow rows**. ~5,000 stories/day (one every ~17 s on average, bursts of dozens a minute around market events).
- **Audience sizes are very uneven.** Most tickers have thousands of followers; `AAPL` has ~500K; `Top News / Breaking` has **~5M** (nearly everyone). That skew drives the design.
- **Latency target:** in-app within **~5 s** of publish; a `FLASH` story pushed to 5M phones within **~1–2 min**; digests on schedule.
- **Out of scope:** writing and tagging stories (the newsroom does that), ranking/personalization by ML, free-text keyword alerts (a follow-up).

## 2. Non-Functional Requirements

| Requirement | Why it matters here |
|---|---|
| **Low latency for breaking news** | A flash headline is worth money for minutes. Delivery time is part of the product. |
| **Scalability of fan-out** | One event can mean 5M notifications. The system must parallelize one story, not just many stories. |
| **No duplicates** | Two pushes for the same story (because the user follows AAPL *and* Tech, or because the story was updated) looks broken and trains users to turn notifications off. |
| **No lost notifications** (at-least-once internally) | A crash mid-fan-out must not silently skip half the audience. Being a few seconds late is acceptable; skipping is not. |
| **Isolation / priority** | A big normal fan-out must never delay a flash story. A slow email provider must never delay push. |
| **Availability** | Publishing news must never block on us; we consume events asynchronously. |

**Key trade-off: fan-out on write vs. fan-out on read.** Writing one row per recipient (on write) gives us a per-user dedupe point, per-user preferences and a delivery record, at the cost of 5M writes for one breaking story. Computing the inbox on read is cheap for writes but can't send a push (push is inherently per-device). I fan out on write for anything that interrupts the user (push, live in-app), and mention a hybrid for the inbox of mega-topics in the deep dive.

**Second trade-off: latency vs. politeness.** Sending instantly is fastest; coalescing, quiet hours and per-user caps make it slower for some users but keep them from muting us. Priority decides: `FLASH` bypasses coalescing (not quiet hours), `NORMAL` can wait a few minutes or go to the digest.

## 3. Core Entities and Data Model (≈4 min)

*"Follows are the index from topic to users. A notification row per (user, story) is both the inbox and the dedupe key. Everything user-owned is sharded by user_id, so a fan-out worker for one shard reads and writes only its own database."*

**Storage choices:**

- **PostgreSQL, sharded by `user_id`** (e.g. 16 physical shards holding 256 logical shards): users, devices, follows, notifications, deliveries. Co-locating follows and notifications on the same shard is the key choice: a fan-out worker can do "who on this shard follows these tags → insert their notification rows" in one local database.
- **Kafka** for story events, fan-out jobs (with priority lanes) and per-channel delivery jobs: durable, replayable, lets each stage scale and fail independently.
- **Redis** for per-user rate-limit counters and user → WebSocket gateway routing.
- **A small unsharded coordination DB** holding `stories` (what we've seen, its status and whether fan-out finished). Per-shard checkpoints live on the shards themselves so they commit in the same transaction as the notifications.

```sql
-- Owned by the news service; we keep only what we need, keyed by story_id.
CREATE TABLE stories (
  story_id        BIGINT PRIMARY KEY,
  version         INT          NOT NULL,          -- latest version we've seen
  headline        TEXT         NOT NULL,
  urgency         VARCHAR(8)   NOT NULL,          -- FLASH | HIGH | NORMAL
  topic_ids       BIGINT[]     NOT NULL,          -- tags: tickers, categories, regions
  status          VARCHAR(12)  NOT NULL,          -- PUBLISHED | RETRACTED
  published_at    TIMESTAMPTZ  NOT NULL,
  fanout_status   VARCHAR(12)  NOT NULL,          -- PENDING | RUNNING | DONE
  shards_done     SMALLINT     NOT NULL DEFAULT 0  -- out of 256
);

CREATE TABLE topics (
  topic_id        BIGINT PRIMARY KEY,
  type            VARCHAR(12)  NOT NULL,          -- TICKER | CATEGORY | REGION | TOP_NEWS
  name            VARCHAR(100) NOT NULL,
  UNIQUE (type, name)
);

-- ===== Sharded by user_id =====
CREATE TABLE fanout_progress (                    -- lives on each shard DB: checkpoint for resume
  story_id        BIGINT       NOT NULL,
  shard_id        SMALLINT     NOT NULL,          -- logical shard 0..255
  last_user_id    BIGINT       NOT NULL DEFAULT 0,
  done            BOOLEAN      NOT NULL DEFAULT false,
  PRIMARY KEY (story_id, shard_id)
);

CREATE TABLE users (
  user_id           BIGINT PRIMARY KEY,
  timezone          VARCHAR(40) NOT NULL,
  quiet_start       TIME,                         -- e.g. 22:00 local
  quiet_end         TIME,                         -- e.g. 07:00 local
  max_push_per_hour INT NOT NULL DEFAULT 10,
  digest_mode       VARCHAR(8) NOT NULL DEFAULT 'DAILY' -- OFF | HOURLY | DAILY
);

CREATE TABLE user_devices (
  device_id       UUID PRIMARY KEY,
  user_id         BIGINT NOT NULL REFERENCES users,
  platform        VARCHAR(8) NOT NULL,            -- IOS | ANDROID
  push_token      TEXT NOT NULL UNIQUE,
  last_seen_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE follows (
  user_id         BIGINT NOT NULL REFERENCES users,
  topic_id        BIGINT NOT NULL,
  channels        VARCHAR(8)[] NOT NULL,          -- {IN_APP, PUSH, DIGEST}
  min_urgency     VARCHAR(8) NOT NULL DEFAULT 'NORMAL',
  muted_until     TIMESTAMPTZ,
  PRIMARY KEY (user_id, topic_id)
);
CREATE INDEX follows_by_topic ON follows (topic_id, user_id);  -- the fan-out index

CREATE TABLE notifications (                       -- the inbox AND the dedupe point
  user_id         BIGINT NOT NULL,
  story_id        BIGINT NOT NULL,
  matched_topic   BIGINT NOT NULL,                -- why they got it ("because you follow AAPL")
  urgency         VARCHAR(8) NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL,
  read_at         TIMESTAMPTZ,
  PRIMARY KEY (user_id, story_id)                 -- one per user per story, ever
) PARTITION BY RANGE (created_at);                -- daily partitions, drop after 30 days
CREATE INDEX notif_inbox ON notifications (user_id, created_at DESC);

CREATE TABLE notification_deliveries (
  user_id         BIGINT NOT NULL,
  story_id        BIGINT NOT NULL,
  channel         VARCHAR(8) NOT NULL,            -- IN_APP | PUSH | DIGEST
  status          VARCHAR(10) NOT NULL,           -- PENDING | SENT | SUPPRESSED | FAILED
  attempts        INT NOT NULL DEFAULT 0,
  updated_at      TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (user_id, story_id, channel)
);
```

**Relationships:** a user has many devices and many follows; a follow points to a topic; a story carries many topic ids; a notification links one user to one story (and records which follow matched); each notification has one delivery row per channel.

**Why `PRIMARY KEY (user_id, story_id)` matters so much:** it's the single mechanism that collapses three kinds of duplicates: a story tagged AAPL and Tech for a user who follows both, a re-published story version, and a fan-out worker that crashed and re-ran a batch. All three hit `ON CONFLICT DO NOTHING`.

**Volume check:** a normal story reaches ~10K users; a few `FLASH` stories/day reach ~5M. Roughly **20–40M notification rows/day** spread over 16 shards → ~2M rows/shard/day, easy for Postgres with daily partitions dropped after 30 days.

## 4. API Design (≈3 min)

*"Follow management, preferences, device registration, the inbox, and a WebSocket for live in-app notifications. The newsroom talks to us through an event, not an API call."*

**Follow a topic**

```
PUT /v1/follows/{topic_id}
{ "channels": ["IN_APP", "PUSH"], "min_urgency": "HIGH" }

200 OK
{ "topic_id": 88, "topic": "TICKER:TSLA", "channels": ["IN_APP","PUSH"], "min_urgency": "HIGH" }
```
Status codes: 200 (created or updated; `PUT` is naturally idempotent), 400, 404 (unknown topic), 422 (over the follow cap, e.g. 500), 401.

```
DELETE /v1/follows/{topic_id}                  → 204
GET    /v1/follows                             → 200 {"follows":[...]}
GET    /v1/topics?q=tes&type=TICKER            → 200 {"topics":[{"topic_id":88,"name":"TSLA"}]}
```

**Preferences and devices**

```
PUT /v1/preferences
{ "timezone": "Europe/London", "quiet_start": "22:00", "quiet_end": "07:00",
  "max_push_per_hour": 10, "digest_mode": "DAILY" }                 → 200

PUT /v1/devices/{device_id}   {"platform":"IOS","push_token":"..."}  → 204
```

**Inbox**

```
GET /v1/notifications?cursor=...&limit=50
200 OK
{
  "items": [
    { "story_id": 55120931, "headline": "Tesla recalls 1.2M vehicles over ...",
      "urgency": "FLASH", "because": "TICKER:TSLA",
      "created_at": "2026-09-28T14:03:07Z", "read": false }
  ],
  "unread_count": 7,
  "next_cursor": "..."
}

POST /v1/notifications/{story_id}/read          → 204
```

**Live in-app: WebSocket**

```
GET /v1/stream  (Upgrade: websocket)
server → client: {"type":"news","story_id":55120931,"headline":"...","urgency":"FLASH"}
client → server: {"type":"ack","story_id":55120931}
```
**Why a WebSocket:** the server initiates and the terminal is open all day. Acks let us re-send anything missed during a reconnect; the client dedupes by `story_id`. SSE would work equally well since traffic is one-way apart from acks.

**Inbound event from the news service** (Kafka topic `story-events`, keyed by `story_id`):

```json
{ "story_id": 55120931, "version": 1, "event": "PUBLISHED",
  "headline": "Tesla recalls 1.2M vehicles over ...", "urgency": "FLASH",
  "topic_ids": [88, 12, 1], "published_at": "2026-09-28T14:03:05Z" }
```
`event` can also be `UPDATED` or `RETRACTED`. Consuming an event (instead of the newsroom calling us synchronously) means publishing never waits on notification fan-out.

## 5. High-Level Design (≈13 min)

*"Three stages: decide what a story is worth (router), find everyone who should hear about it (fan-out, split by user shard), and get it to them (per-channel delivery). Each stage talks through Kafka so it can scale and fail independently."*

```mermaid
flowchart LR
    NS["News Service<br/>(newsroom)"] --> KS[["Kafka: story-events<br/>key = story_id"]]
    KS --> SR["Story Router<br/>dedupe, priority, plan"]
    SR --> CDB[("Coordination DB<br/>stories")]
    SR --> KF[["Kafka: fanout-jobs<br/>flash lane / normal lane<br/>one job per shard"]]
    KF --> FW["Fan-out Workers<br/>one per user shard"]
    FW <--> SH[("Postgres shards by user_id<br/>follows, users, notifications,<br/>deliveries, fanout_progress")]
    FW --> RL[("Redis<br/>rate counters,<br/>user to gateway")]
    FW --> KD[["Kafka: delivery jobs<br/>per channel + priority"]]
    KD --> IA["In-app worker"] --> GW["WebSocket Gateways"] --> T["Terminal / web"]
    KD --> PW["Push worker"] --> APNS["APNs / FCM"] --> M["Phones"]
    SH --> DG["Digest job<br/>hourly / daily"] --> EM["Email provider"]
    U["Clients"] -- "REST: follows, prefs,<br/>inbox" --> API["Subscription & Inbox API"] --> SH
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Story Router** | Consumes `story-events`. Decides if an event should notify (new story, or an update that raised urgency), sets priority lane, creates one fan-out job per logical shard. | writes `stories`; publishes `fanout-jobs` |
| **Fan-out Workers** | Each job = (story, shard). Finds the shard's followers of the story's tags, applies preferences, inserts notification rows, emits delivery jobs. Checkpoints progress. | reads `follows`, `users`; writes `notifications`, `notification_deliveries`, `fanout_progress` |
| **Delivery workers** | Separate pools per channel and priority. Send, record status, retry with backoff, dead-letter. | writes `notification_deliveries` |
| **WebSocket Gateways** | Hold terminal/app connections, push live notifications, collect acks. | Redis user → gateway |
| **Digest job** | Per user, on schedule: unread notifications with a `DIGEST` delivery since the last digest → one email. | reads `notifications`, writes deliveries |
| **Subscription & Inbox API** | Follows, preferences, devices, inbox, mark-read. Routes each request to the user's shard. | reads/writes the user's shard |

### Workflow A: Following a topic

1. Client calls `PUT /v1/follows/88`. The API hashes `user_id` → logical shard → physical DB.
2. `INSERT ... ON CONFLICT (user_id, topic_id) DO UPDATE SET channels, min_urgency`.
3. That's it: no cache or index to update, because fan-out reads `follows_by_topic` directly on each shard. A follow is effective for the next story published.

### Workflow B: A story is published (Story Router)

1. The router consumes `{story_id: 55120931, version: 1, PUBLISHED, urgency: FLASH, topic_ids: [88, 12, 1]}`.
2. **Should we notify?** `INSERT INTO stories ... ON CONFLICT (story_id) DO UPDATE ... RETURNING` tells us if this is new.
   - New story → notify.
   - `UPDATED` with same or lower urgency → **don't** notify again (just update the headline for the inbox).
   - `UPDATED` with raised urgency (`NORMAL` → `FLASH`) → notify, but still only users who haven't been notified (the `(user_id, story_id)` key handles that).
   - `RETRACTED` → set `status = RETRACTED`; delivery workers check it (Workflow D).
3. **Pick the lane:** `FLASH`/`HIGH` → `fanout-jobs.flash`; `NORMAL` → `fanout-jobs.normal`.
4. **Plan:** publish 256 jobs `(story_id, shard_id, topic_ids, urgency)`, one per logical shard, keyed by shard. Set `fanout_status = RUNNING`. Then commit the Kafka offset.

   If the router crashes between these steps, the event is re-read; the `stories` upsert makes it idempotent, and republishing a job is harmless (see C).

### Workflow C: Fan-out on one shard (the core)

For job `(story 55120931, shard 17, topics [88,12,1])` the worker runs, on shard 17's database, pages of 5,000 users with keyset pagination:

```sql
-- One row per user, however many of the story's topics they follow.
SELECT f.user_id,
       min(f.topic_id)                               AS matched_topic,
       array_agg(DISTINCT c)                         AS channels
  FROM follows f, unnest(f.channels) c
 WHERE f.topic_id = ANY(:topic_ids)                 -- uses follows_by_topic
   AND f.user_id % 256 = :shard_id
   AND f.user_id > :last_user_id                    -- resume point
   AND urgency_rank(:urgency) >= urgency_rank(f.min_urgency)
   AND (f.muted_until IS NULL OR f.muted_until < now())
 GROUP BY f.user_id
 ORDER BY f.user_id
 LIMIT 5000;
```

For each page:

1. **Apply preferences** (users row, same shard): in quiet hours → drop `PUSH`, keep `IN_APP` + `DIGEST`. Push cap: `INCR push:{user}:{hour}` in Redis; over the cap → mark push `SUPPRESSED` and leave the story in the inbox/digest. (`FLASH` can have its own higher cap.)
2. **Insert, deduped:**
   ```sql
   INSERT INTO notifications (user_id, story_id, matched_topic, urgency, created_at)
   VALUES ... -- 5,000 rows
   ON CONFLICT (user_id, story_id) DO NOTHING
   RETURNING user_id;
   ```
   Only the **returned** users are new. Users already notified (earlier version, or a re-run of this batch) are skipped from here on.
3. Insert `notification_deliveries` rows (`PENDING`) for the new users, and in the **same transaction** upsert `fanout_progress.last_user_id` to the page's last user (same shard DB). Commit.
4. Publish delivery jobs for the new users to `delivery.in_app.<lane>` and `delivery.push.<lane>` (batched, e.g. 500 users per message). `DIGEST` needs no job; the digest job reads the rows later.

   **Gap to close:** if the worker crashes after the commit but before publishing, a re-run returns no rows for those users (they're already inserted), so their jobs would never be sent. A small **sweeper** re-publishes `PENDING` in-app/push delivery rows older than ~1 minute (index on `status, updated_at`). The alternative is a transactional outbox row per page in the same commit; either way, the delivery rows in the DB, not the Kafka message, are the source of truth.
5. Last page → `done = true` on the shard, and `shards_done = shards_done + 1` in the coordination DB (guarded so a re-run can't count twice). At 256, `stories.fanout_status = DONE`.

**Why this shape:** every user lives on exactly one shard, so dedupe across a story's tags is local (`GROUP BY user_id` + primary key), and 256 jobs let 256 workers attack a 5M-user story in parallel (~20K users each).

### Workflow D: Delivering on each channel

1. A push worker takes a job `(story_id, [user_ids])`, loads each user's devices, and checks `stories.status`: if `RETRACTED`, mark `SUPPRESSED` and stop.
2. Skip any delivery row already `SENT` (the job was redelivered).
3. Send to APNs/FCM with **`collapse-id = story_id`**, so if a duplicate slips through, the phone replaces the first notification instead of showing two. Respect provider rate limits with a token bucket.
4. On success → `SENT`; on a transient error → retry 1 s, 5 s, 30 s, 2 min; then `FAILED` + dead-letter. An "invalid token" response deletes that device.
5. **In-app:** look up the user's gateway in Redis; send over WebSocket; `SENT` on client ack. Offline → stay `PENDING`; the client pulls the inbox on reconnect.
6. **Staleness guard:** a `NORMAL` push that is more than ~30 min late is dropped to inbox-only; news that old isn't worth interrupting someone.

### Workflow E: Digest

1. Hourly, a scheduler emits one job per logical shard. For users whose digest is due (by timezone), select `notifications` joined with `DIGEST` deliveries still `PENDING` and `read_at IS NULL`.
2. Render one email (top N by urgency, then time), send with an idempotency key `digest:{user}:{period}`, mark rows `SENT`. Already-read stories are left out, so reading in the terminal naturally shrinks the email.

### Flow diagrams

End-to-end, one FLASH story:

```mermaid
sequenceDiagram
    autonumber
    participant N as News Service
    participant R as Story Router
    participant F as Fan-out Worker (shard 17)
    participant DB as Shard 17 DB
    participant P as Push worker
    participant A as APNs
    N->>R: story-events PUBLISHED 55120931, FLASH, [88,12,1]
    R->>R: upsert stories: new, lane = flash
    R->>F: 256 fan-out jobs (one per shard)
    F->>DB: SELECT followers of [88,12,1] GROUP BY user_id, page 1
    F->>DB: INSERT notifications ON CONFLICT DO NOTHING RETURNING
    F->>DB: INSERT deliveries + checkpoint, one txn
    F->>P: delivery.push.flash (500 users per job)
    P->>A: send, collapse-id = 55120931
    A-->>P: accepted
    P->>DB: delivery SENT
```

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

*"The matching is simple here; a story's tags are a lookup. The interesting parts are fanning one story out to millions quickly, never notifying twice, and keeping breaking news fast when everything else is busy."*

### 6.1 Fanning out one story to 5M users

**Problem.** A `FLASH` story tagged `Top News` targets ~5M users. A single worker doing 5M lookups and inserts would take tens of minutes; the target is 1–2 minutes for push.

**Solution.** Split the audience, not the stories: **one job per user shard**. 256 logical shards × ~20K users each. Each worker reads followers with the `(topic_id, user_id)` index, inserts in batches of 5,000 and publishes delivery jobs in batches of 500 users. Rough math: a shard worker handles ~20K users in a few seconds of DB time; 256 in parallel means the whole audience has notification rows in **~10–20 s**. The remaining time is push delivery: 5M pushes at ~50K/s across push workers ≈ **100 s**, which is inside the target and bounded by provider throughput, not by us.

**Why it fits.** User-sharding gives per-user dedupe and preferences for free (all local), and parallelism scales with the number of shards, not the number of stories.

**Trade-offs.** 5M rows written for one story, most of which are never opened. That's the price of per-user state (dedupe, read status, delivery record). Small stories still create 256 jobs, most of which find nobody; that's cheap (an index probe each) but I'd skip it with a per-topic follower count: under ~50K followers → one job for all shards.

**Alternative.** For the **inbox** of mega-topics, fan-out on read: don't write 5M `notifications` rows for `Top News`; when a user opens the inbox, merge their own rows with the recent `Top News` stories (a small shared list). That's the Twitter-celebrity hybrid, and it's what I'd do if write volume became a cost problem. Push and live in-app still need per-user work, because a phone doesn't pull. For live in-app specifically, the gateways could also subscribe to a broadcast channel per mega-topic and filter locally, turning 5M messages into one per gateway.

### 6.2 Never notifying twice

**Problem.** Four sources of duplicates: (a) a story matches several of a user's follows, (b) a story is republished/updated, (c) a fan-out worker crashes and a batch re-runs, (d) a delivery job is redelivered or a provider call is retried.

**Solution.** One key per layer:
- (a) `GROUP BY user_id` in the fan-out query, backed by (b)+(c) `PRIMARY KEY (user_id, story_id)` with `ON CONFLICT DO NOTHING RETURNING`: only users *newly* inserted get delivery jobs.
- (d) `PRIMARY KEY (user_id, story_id, channel)` on deliveries, skip if `SENT`, and `collapse-id = story_id` at APNs/FCM so a leaked duplicate replaces rather than stacks.

**Why it fits.** Every stage is at-least-once (easy, survives crashes) and idempotent (the key absorbs repeats). No distributed transactions.

**Limit.** A worker that crashes after APNs accepted but before writing `SENT` will send again on retry. Collapse ids make that invisible on most devices. Exactly-once to an external provider isn't possible in general.

### 6.3 Priority: breaking news must never wait

**Problem.** At 14:30 a big `NORMAL` earnings story fans out to 500K users. At 14:30:05 a `FLASH` story arrives. In a single queue it waits behind the earnings backlog.

**Solution.** **Separate lanes end to end**: `fanout-jobs.flash` vs `.normal`, `delivery.push.flash` vs `.normal`, each with its own consumer pool; flash pools are over-provisioned and never shared. Within the normal lane, jobs are small (per shard, per 500 users), so a big story doesn't monopolize a worker. Provider rate limits reserve a share for flash.

**Trade-off.** Idle capacity sits in the flash pool most of the day. That's the cost of a latency guarantee; autoscaling on lag reduces it but reacts in minutes, too slow for a flash.

**Alternative.** A single priority queue (e.g. RabbitMQ priorities) is simpler but gives weaker isolation: a stuck consumer still blocks both, and Kafka has no per-message priority.

### 6.4 Not spamming users

**Problem.** A user following 40 tickers during earnings season could get 60 pushes an hour, and will turn notifications off entirely.

**Solution.** In order of cost: per-follow `min_urgency` (the biggest lever, set by the user); quiet hours (push suppressed, in-app and digest kept); per-user hourly push cap with a Redis counter; **coalescing**: normal-lane pushes for one user within a 2-minute window become one push ("3 new stories on AAPL, TSLA"), done by delaying normal push jobs and grouping by user; the digest as the safety net for everything suppressed.

**Trade-off.** Coalescing adds up to 2 minutes to `NORMAL` pushes, and a cap means some stories are only in the inbox. Both are product decisions; `FLASH` skips coalescing.

### 6.5 Failures and consistency

- **Fan-out worker dies mid-shard.** The job isn't acked; another worker picks it up, reads `last_user_id` from `fanout_progress`, and resumes. The page that was in flight is re-inserted with `ON CONFLICT DO NOTHING`, so no one is doubled; if it had committed but its delivery jobs weren't published, the sweeper picks up the `PENDING` rows. Checkpoint and inserts are in one transaction on the same shard DB, so they can't disagree.
- **Shard DB down.** That shard's jobs wait in Kafka and retry; the other 255 shards proceed. 1/16 of users get the story late, nobody is lost.
- **Router publishes jobs then crashes before committing its offset.** It re-reads the event and republishes: duplicate jobs, absorbed by the primary key.
- **Story retracted after sending.** Pending deliveries are suppressed (workers check `stories.status`); already-delivered in-app notifications are removed by a `retract` message over WebSocket and hidden from the inbox. A push already on a phone can't be recalled; with collapse-id we can replace it with a correction.
- **User unfollows during fan-out.** If their page was already read, they get this one story. Acceptable; the next story respects the change.
- **Push provider outage.** Push jobs back up with retries; in-app and digest are unaffected (separate pools). Staleness guard stops very late normal pushes.

## 7. Interviewer Follow-ups

**1. "A breaking story goes to 5M users. Walk me through the timing. What's the bottleneck?"**
*Testing:* whether you can do the numbers and find the limiting step.
*Answer:* Router: milliseconds. Fan-out: 256 parallel shard jobs × ~20K users, batched inserts, ~10–20 s until every notification row exists; in-app messages go out as each page commits, so the first terminals see it in about a second. Push: 5M sends at ~50K/s is ~100 s, so the **push provider throughput** is the bottleneck, not our DB. To go faster: more push connections (HTTP/2 multiplexing to APNs), and topic-based push for `Top News` (FCM topics / APNs broadcast) where per-user preferences don't need to be applied.

**2. "Why not fan out on read, like a news feed?"**
*Testing:* push vs pull, knowing when each applies.
*Answer:* The inbox could be pull-based, and I'd do that for mega-topics if storage cost mattered. But notifications are about **interrupting** the user: a push must be sent per device, and preferences (quiet hours, caps, min urgency) must be applied per user at send time. That's inherently per-user work at publish time. So the hybrid: fan out on write for push and live delivery; merge mega-topic stories on read for the inbox if needed.

**3. "A user follows AAPL, Tech and Top News. A story is tagged with all three. How many notifications?"**
*Testing:* dedupe design.
*Answer:* One. The fan-out query groups by `user_id` (all three follows live on the user's shard), and even if it didn't, `PRIMARY KEY (user_id, story_id)` rejects the second insert. `matched_topic` records the most specific reason so the UI can say "because you follow AAPL". Channels are the union across matched follows, and `min_urgency` passes if any matched follow allows it.

**4. "The story is updated three times after publishing. What does the user see?"**
*Testing:* versioning, product sense.
*Answer:* One notification. The router only fans out again if urgency *increased*, and then only to users who haven't got it (primary key). The inbox shows the latest headline because it joins to `stories`. If the newsroom really wants to re-alert ("CORRECTION"), that's an explicit flag, and I'd send it with the same `collapse-id` so it replaces the old push.

**5. "A fan-out worker crashes after processing half its shard. What happens?"**
*Testing:* recovery and idempotency.
*Answer:* The Kafka job isn't committed, so another worker takes it, reads the checkpoint `last_user_id` and continues from the next page. Pages are committed atomically with the checkpoint; the in-flight page is re-run and absorbed by `ON CONFLICT DO NOTHING RETURNING`, which returns no rows for already-inserted users, so they don't get a second delivery job. Result: a few seconds late for that shard's remaining users, nobody missed, nobody doubled.

**6. "Users now want alerts on keywords, like any story mentioning 'lithium'."**
*Testing:* changing requirements; inverted matching.
*Answer:* That breaks the "tag lookup" assumption: a story has to be matched against millions of stored queries. That's **reverse search / percolation**: index the saved queries (Elasticsearch percolator, or my own inverted index from keyword → query ids), run each new story's text through it, and get matching query ids → users. At ~5K stories/day that's cheap. The output feeds the same fan-out and delivery pipeline, so only the matching step changes.

**7. "A user was offline for two days. What happens when they come back?"**
*Testing:* offline behavior, not replaying a firehose.
*Answer:* Push was delivered to their phone (or held by APNs for a while); in-app deliveries stayed `PENDING`. On reconnect I don't replay 200 WebSocket messages; the client fetches `GET /v1/notifications` with the unread count and shows the inbox. Pending in-app rows older than a threshold are simply marked `SUPPRESSED`. If digests were on, they got the email.

**8. "How would you add personalization, only notifying users who are likely to care?"**
*Testing:* extensibility without redesign.
*Answer:* Add a scoring step in the fan-out worker between "find followers" and "insert": a model scores `(user, story)` from features like read history on that ticker, and low scores get `DIGEST` only instead of `PUSH`. It must be fast (batch scoring per page, features cached per user), and `FLASH` bypasses it. The data model doesn't change, only the channel decision.

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** news events → Kafka → **Story Router** (dedupe by story, priority lane, plan one job per user shard) → **Fan-out Workers** per shard (find followers of the story's tags, apply preferences, insert notifications idempotently, checkpoint) → per-channel, per-priority **delivery workers** (WebSocket in-app, APNs/FCM push, scheduled email digest).
- **Storage decisions:** Postgres **sharded by `user_id`** with follows, preferences, notifications and deliveries co-located, `follows(topic_id, user_id)` index for fan-out, `notifications PRIMARY KEY (user_id, story_id)` as inbox and dedupe point, daily partitions with 30-day retention; Kafka between stages; Redis for rate counters and gateway routing.
- **Critical data flow:** story published → router decides "notify?" and lane → 256 shard jobs → followers `GROUP BY user_id` → `INSERT ... ON CONFLICT DO NOTHING RETURNING` → deliveries for new rows only → channel workers with collapse-id and retries.
- **Main trade-offs:**
  1. **Fan-out on write vs. read:** per-user rows give dedupe, preferences and delivery tracking at the cost of millions of writes for a mega-topic; hybrid on-read inbox if that cost bites.
  2. **Separate priority lanes:** guaranteed breaking-news latency at the cost of reserved, mostly idle capacity.
  3. **Latency vs. politeness:** coalescing, caps and quiet hours delay or downgrade some notifications so users don't mute us.
- **Biggest bottleneck:** a `FLASH` story to ~5M users. Sharded parallel fan-out writes all rows in seconds; the real limit is push-provider throughput, handled with more connections, rate-limit reservations for the flash lane, and topic-based push for audiences that need no per-user filtering.

---

## Learning Notes (concepts worth being able to explain)

- **Fan-out on write vs. on read.** Precompute each recipient's copy at write time (fast reads, expensive writes for large audiences) or compute at read time (cheap writes, per-read work). Notifications lean to write because push is per-device; feeds (Q16) lean to read for celebrity accounts. The hybrid is the standard answer and interviewers expect you to name it.
- **Shard by the recipient, parallelize by shard.** Choosing `user_id` as the shard key for both follows and notifications turns "who follows these tags, and have they seen this story?" into a local query on each shard, and gives natural parallelism for one big story. When one event fans out to many, partition the *audience*.
- **Dedupe with a natural key.** `(user_id, story_id)` is the identity of "this user was told about this story". Putting it in the primary key makes retries, updates and multi-tag matches all collapse without extra logic. `INSERT ... ON CONFLICT DO NOTHING RETURNING` tells you exactly which rows are new, which is what decides who gets a delivery job.
- **Checkpointed batch jobs.** Keyset pagination (`user_id > last`) plus a checkpoint committed with the batch makes a long job resumable at page granularity. Same idea as Q6 committing the Kafka offset with the DB write.
- **Priority lanes as isolation.** Separate queues and pools per priority is the simplest way to guarantee latency for the important class. "Bulkheads" is the general name: a failure or backlog in one compartment can't sink the others.
- **Collapse ids / idempotency at the edge.** APNs `apns-collapse-id` and FCM `collapse_key` let a repeated or corrected notification replace the earlier one. It's the last line of defense against duplicates you can't prevent internally.
- **Reverse search (percolation).** When the stored things are queries and the incoming things are documents, index the queries. Same pattern as Q14 ("index the alerts, stream the prices"), here for text.
- **Compared with earlier questions:** Q1 was a daily batch fanned out by user preference; Q14 was "rules against a stream" with a hard matching problem. Q15 has trivial matching but hard fan-out, and it previews both Q16 (the pull side of news) and Q30 (the delivery platform in general).
