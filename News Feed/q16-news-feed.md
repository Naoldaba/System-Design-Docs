# Q16. News Feed

> **The question (from the PDF):** "Design News Feed." Only a title, so the first minutes go to pinning down scope. The Bloomberg-style version is: **a newsroom (and wire sources) publish stories tagged with tickers, topics and regions; users follow tickers and topics; when a user opens the feed they see the latest stories from everything they follow, newest first, can scroll back through history, and see new stories appear live while the feed is open.**

**Duplicates of this question in the PDF:** none. Later questions overlap only in parts:
- **Q17 (top-K news)** is a duplicate of Q3 (already done). It ranks stories by read count; Q16 lists stories by what the user follows. A "Top" tab on the feed would reuse Q3's precomputed tables, nothing more.
- **Q30 (notification service)** is the generic delivery platform. Q16 has no delivery channels beyond the open feed.

**How Q16 differs from Q15 (news notifications), if an interviewer compares them.** Same stories, same `follows` table, opposite direction:

| | Q15 notifications (push) | Q16 news feed (pull) |
|---|---|---|
| Who decides the moment | The system interrupts the user | The user opens the feed |
| Fan-out | **On write**: one row per recipient (push is per device, dedupe per user) | **On read**: merge a few per-topic timelines at request time |
| Write cost per story | Up to ~5M rows (Top News) | ~4 index entries (one per tag) |
| Read cost | Read your inbox rows | Merge ~20 sorted lists + look up ~30 story cards |
| Filtering | Preferences, quiet hours, caps: users see a subset | Everything from what you follow |
| Follow a new topic | Only future stories | Its history shows immediately (free with pull) |
| Story edited | Usually no second notification | Card always shows the latest text (hydrated at read) |
| Failure users notice | Missed or duplicate notification | A few seconds stale; a refresh fixes it |

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min · deep dive (push vs pull, merge + pagination, hot topics, live updates) 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"The question is just a title, so I'll propose a scope and confirm it. I'm assuming stories come from an existing news service that owns writing, tagging and the story body; my system builds each user's feed."*

1. **Follow and unfollow topics.** A topic is a ticker (`AAPL`), a category (`Tech`, `Energy`), a region (`Europe`) or a source (`Bloomberg News`, `Reuters`).
2. **Get my feed:** stories tagged with any topic I follow, **newest first**, each story **once** even if it matches several of my follows, with a "because you follow AAPL" reason.
3. **Scroll back (pagination)** through older stories without gaps or duplicates, even while new stories keep arriving.
4. **Live updates** while the feed is open: new stories appear at the top within a few seconds; edited stories update in place; retracted stories disappear.
5. **Filter the feed to one topic** (the "AAPL news" tab), which is the same query with one topic.

**Assumptions I'd state out loud:**

- **Scale.** ~5M users, ~2M daily active, ~20 follows per user on average, but some users follow **thousands** of tickers (a portfolio). ~50K topics.
- **Story volume is small:** ~5,000 stories/day, ~4 tags each → **~20K (topic, story) entries/day**. Bursts of dozens per minute around market events.
- **Reads dominate:** 2M DAU × ~30 feed loads/day ≈ 60M/day ≈ **700 req/s average, ~10K req/s at market open**.
- **Latency:** first page **< 200 ms p99**; a new story visible in open feeds within **~5 s** of publish.
- **Ordering:** reverse chronological. For news that is the product (traders want "what just happened", not an engagement-ranked feed). Ranking is a follow-up.
- **Out of scope:** writing stories, story body pages, ML personalization, notifications (that's Q15).

## 2. Non-Functional Requirements

| Requirement | Why it matters here |
|---|---|
| **Low read latency** | The feed is the landing page of the news function; it's opened constantly, especially at market open. |
| **Freshness** | News is worth most in the first minutes. A new story must be in feeds within seconds. |
| **Read scalability** | Reads outnumber story writes by roughly 10,000 to 1, and they spike together at market open. |
| **Correct pagination** | Scrolling must not skip or repeat stories while new ones arrive at the top. |
| **Availability over strict consistency** | A feed that is 5 s stale is fine; a feed that fails to load is not. Every piece of derived data (timelines, caches) must be rebuildable from the source of truth. |

**Key trade-off: fan-out on write vs. fan-out on read.** Precomputing a per-user feed makes reads a single lookup but costs one write per follower per story. Here every topic is a "celebrity": Top News has ~5M followers, AAPL ~500K. Computing on read costs a small merge per request but the write side is ~4 index entries per story. With few stories and many followers per topic, **pull wins**; I'd push only for the case pull handles badly (users with thousands of follows), and even there a cheaper trick exists (deep dive 6.1).

**Second trade-off: freshness vs. cost of live updates.** Holding a connection per open feed gives seconds-fresh feeds; polling is simpler but either stale or expensive. I use a lightweight live stream as a *hint* and keep the pull API as the source of truth, so a dropped connection only costs a refresh.

## 3. Core Entities and Data Model (≈4 min)

*"The source of truth is small and relational: stories, their tags, and follows. The per-topic timelines in Redis are an index derived from those tables, and I can rebuild them at any time."*

**Storage choices:**

- **Postgres** for `stories`, `story_topics`, `topics`, `follows`. Tiny volumes (20K tag rows/day ≈ 7M/year), relational, and the `follows` table is the same one Q15 uses.
- **Redis** (cluster with replicas) for the hot read path: one sorted set per topic (the timeline index), a story card cache, and a follow-set cache.
- **Kafka** `story-events` from the News Service, so indexing is asynchronous and replayable.

```sql
-- Our copy of what a feed card needs. The body stays in the News Service.
CREATE TABLE stories (
  story_id      BIGINT PRIMARY KEY,           -- assigned by the News Service
  version       INT          NOT NULL,        -- increases on every edit
  headline      TEXT         NOT NULL,
  summary       TEXT,
  source        VARCHAR(64)  NOT NULL,        -- 'Bloomberg News', 'Reuters'
  urgency       VARCHAR(8)   NOT NULL,        -- FLASH | HIGH | NORMAL
  status        VARCHAR(12)  NOT NULL,        -- PUBLISHED | RETRACTED
  published_at  TIMESTAMPTZ  NOT NULL,        -- FIRST publish: fixes feed position
  updated_at    TIMESTAMPTZ  NOT NULL
);

CREATE TABLE topics (
  topic_id  BIGINT PRIMARY KEY,
  type      VARCHAR(16)  NOT NULL,            -- TICKER | CATEGORY | REGION | SOURCE
  name      VARCHAR(128) NOT NULL,            -- 'AAPL', 'Tech'
  UNIQUE (type, name)
);

-- The per-topic timeline, durable form. One row per (story, tag).
CREATE TABLE story_topics (
  topic_id      BIGINT      NOT NULL REFERENCES topics,
  published_at  TIMESTAMPTZ NOT NULL,         -- copied from stories for the index
  story_id      BIGINT      NOT NULL REFERENCES stories,
  PRIMARY KEY (topic_id, published_at, story_id)   -- "newest stories for topic X"
);
CREATE UNIQUE INDEX story_topics_by_story ON story_topics (story_id, topic_id); -- retag / retract

-- Shared with Q15.
CREATE TABLE follows (
  user_id     BIGINT      NOT NULL,
  topic_id    BIGINT      NOT NULL REFERENCES topics,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, topic_id)             -- "what does this user follow"
);
```

**Redis keys (derived, rebuildable):**

| Key | Type | Content | Written by | Read by |
|---|---|---|---|---|
| `tl:{topic_id}` | Sorted set | member `story_id`, score `published_at` (ms); last 90 days | Feed Indexer | Feed Service |
| `tl:ALL` | Sorted set | every story; last 7 days | Feed Indexer | Feed Service (heavy followers) |
| `story:{story_id}` | Hash | headline, summary, source, urgency, status, version, topic_ids | Feed Indexer | Feed Service (hydration) |
| `follows:{user_id}` | Set | topic_ids; deleted on every follow change | Feed Service (on miss) | Feed Service, Live Gateway |

**Relationships:** a story has many topics (`story_topics`), a topic has many stories; a user follows many topics (`follows`). The feed is the join `follows ⋈ story_topics ⋈ stories`, ordered by `published_at DESC`. Everything in the design is about computing that join fast.

**Why `published_at` is the first publish time:** if an edit moved a story to the top, the feed would reshuffle under the user's finger and the pagination cursor would break. Edits change the card's content, never its position.

## 4. API Design (≈3 min)

All endpoints are authenticated; `user_id` comes from the token.

**1. Get the feed (first page, older pages, or one topic)**

`GET /v1/feed?limit=30&cursor=<opaque>&topic_id=<optional>`

```json
200 OK
{
  "items": [
    {
      "story_id": 55120931,
      "headline": "Apple to Buy AI Startup for $2 Billion",
      "summary": "Apple agreed to acquire ...",
      "source": "Bloomberg News",
      "urgency": "HIGH",
      "published_at": "2026-09-28T13:30:02Z",
      "updated_at": "2026-09-28T13:41:10Z",
      "version": 3,
      "matched_topics": ["AAPL", "Tech"]
    }
  ],
  "next_cursor": "eyJ0IjoxNzkwNjAwMjAyMDAwLCJpZCI6NTUxMjA5MzF9",
  "top_cursor":  "eyJ0IjoxNzkwNjAxNDAwMDAwLCJpZCI6NTUxMjExMDJ9"
}
```

- `cursor` is an opaque, encoded `(published_at, story_id)` of the last item returned. Not an offset (see 6.2).
- `topic_id` restricts the feed to one followed or unfollowed topic.
- `matched_topics` is the intersection of the story's tags and the user's follows: the "why am I seeing this".
- `400` malformed cursor, `401` not signed in, `404` unknown topic.

**2. Get stories newer than what I have (catch-up after a reconnect or "pull to refresh")**

`GET /v1/feed?after=<top_cursor>&limit=100`

```json
200 OK
{ "items": [ ... ], "top_cursor": "...", "has_gap": false }
```

If more than `limit` stories are newer, `has_gap: true` tells the client to drop its list and reload the first page instead of stitching.

**3. Follow / unfollow / list follows**

`PUT /v1/follows/{topic_id}` → `204` (idempotent) · `DELETE /v1/follows/{topic_id}` → `204` · `GET /v1/follows` → `200 { "topics": [ {"topic_id": 88, "type": "TICKER", "name": "AAPL"} ] }`

**4. Live stream (server-sent events)**

`GET /v1/feed/stream` with `Accept: text/event-stream`

```
event: story_added
data: {"story_id":55121102,"published_at":"2026-09-28T14:10:00Z","headline":"...","urgency":"FLASH","matched_topics":["AAPL"],"version":1}

event: story_updated
data: {"story_id":55120931,"version":4,"headline":"Apple to Buy AI Startup for $2.1 Billion"}

event: story_removed
data: {"story_id":55120777}
```

**Why SSE and not WebSocket:** traffic is one-way (server → client), SSE runs over plain HTTP, reconnects automatically and sends `Last-Event-ID`. WebSocket would be my choice if the terminal already holds one socket for everything (then this is one more message type on it).

## 5. High-Level Design (≈13 min)

*"Two paths. The write path turns each story event into a few index entries, one per tag. The read path merges the timelines of the topics a user follows at request time. A thin live path pushes new stories to open feeds as a hint."*

```mermaid
flowchart LR
    NS["News Service<br/>(existing)"] --> K[["Kafka: story-events<br/>key = story_id"]]
    K --> IX["Feed Indexer"]
    IX --> PG[("Postgres<br/>stories, story_topics,<br/>topics, follows")]
    IX --> R[("Redis cluster<br/>tl:{topic} sorted sets<br/>story:{id} cards<br/>follows:{user} sets")]
    IX --> KF[["Kafka: feed-events<br/>(small, broadcast)"]]
    C["Terminal / web / mobile"] -- "REST: feed, follows" --> LB["Load balancer"]
    LB --> FS["Feed Service<br/>(stateless)"]
    FS --> R
    FS -. "cache miss /<br/>older than 90 days" .-> PG
    C -- "SSE stream" --> LG["Live Gateways"]
    KF --> LG
    LG --> R
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Feed Indexer** | Consumes `story-events`. Upserts the story and its tags in Postgres, updates the per-topic sorted sets and the story card in Redis, then emits a small `feed-events` message. Idempotent. | writes `stories`, `story_topics`, `tl:*`, `story:*`; publishes `feed-events` |
| **Feed Service** | Stateless. Loads the user's follows, reads the top of each topic's timeline, k-way merges, dedupes, hydrates cards, builds cursors. Also handles follow/unfollow. | reads `follows:*`, `tl:*`, `story:*`; reads/writes `follows` |
| **Live Gateways** | Hold SSE connections. Each gateway consumes the whole `feed-events` topic (a few thousand events a day) and forwards each event to its connections that follow one of the story's tags. | reads `follows:*` on connect; in-memory topic → connections map |
| **Redis** | The read-optimized index: timelines, cards, follow sets. Replicated; rebuildable from Postgres. | |
| **Postgres** | Source of truth; also serves deep history (> 90 days) and is the fallback when Redis is unavailable. | |

### Workflow A: Following a topic

1. Client calls `PUT /v1/follows/88` (AAPL).
2. Feed Service runs `INSERT INTO follows (user_id, topic_id) VALUES (:u, 88) ON CONFLICT DO NOTHING`.
3. After commit, `DEL follows:{user_id}` so the next read reloads the set (read-your-writes for the same user). It also tells the user's Live Gateway connection to add topic 88 (via a small `follow-changed` message, or simply by the client reconnecting the stream).
4. The client refetches the first page. AAPL's history is there immediately, because the feed is computed on read. No backfill job.

### Workflow B: A story is published or edited (Feed Indexer)

Event: `{story_id: 55120931, version: 1, status: PUBLISHED, urgency: HIGH, published_at: 13:30:02, topic_ids: [88, 12, 1]}`

1. **Upsert with a version guard** (ignore stale or replayed events):
   ```sql
   INSERT INTO stories (story_id, version, headline, summary, source, urgency, status, published_at, updated_at)
   VALUES (...)
   ON CONFLICT (story_id) DO UPDATE SET
       version = EXCLUDED.version, headline = EXCLUDED.headline, summary = EXCLUDED.summary,
       urgency = EXCLUDED.urgency, status = EXCLUDED.status, updated_at = EXCLUDED.updated_at
     WHERE stories.version < EXCLUDED.version       -- replays and out-of-order events do nothing
   RETURNING xmax = 0 AS inserted;                  -- true = brand-new story
   ```
   If no row comes back, this event is old news (a replay), so skip to committing the offset.
2. **Sync tags** in the same transaction: insert `story_topics` rows for new tags, delete rows for removed tags (edits can retag a story).
3. **Update Redis** (after the commit):
   - `ZADD tl:88 1790600202000 55120931`, same for `tl:12`, `tl:1`, `tl:ALL`. Same member + same score = no-op on replay.
   - `ZREM` from timelines of removed tags.
   - `HSET story:55120931 headline ... version 1 status PUBLISHED topic_ids 88,12,1`.
4. **Emit** `feed-events`: `story_added` if new, `story_updated` if edited, `story_removed` if retracted.
5. **Commit** the Kafka offset last. A crash anywhere before that replays the event, and every step above is idempotent.

**Retraction:** `status = RETRACTED`, `ZREM` from every timeline, card status updated, `story_removed` emitted. The Feed Service also filters `RETRACTED` cards at hydration, which covers a page read racing with the `ZREM`.

### Workflow C: Opening the feed (first page)

User follows 20 topics; `limit = 30`.

1. **Follows:** `SMEMBERS follows:{user_id}` → `[88, 12, 1, ...]`. On miss, `SELECT topic_id FROM follows WHERE user_id = :u` and cache it (TTL 1 day).
2. **Candidates:** pipelined, one round trip per Redis node:
   `ZREVRANGEBYSCORE tl:{topic} +inf -inf WITHSCORES LIMIT 0 30` for each of the 20 topics → at most 600 `(score, story_id)` pairs.
3. **Merge:** k-way merge by `(published_at DESC, story_id DESC)` with a min-heap of size 20 (the "merge k sorted lists" problem). A story tagged with two followed topics has the same key in both lists, so the duplicates come out **adjacent**; skip a story_id equal to the previous one. Record which topics produced it → `matched_topics`. Stop at 30.
4. **Hydrate:** one `MGET`/pipelined `HGETALL story:{id}` for the 30 ids. Drop `RETRACTED`. Misses go to Postgres (`SELECT ... FROM stories WHERE story_id = ANY(:ids)`) and are written back.
5. **Respond** with `next_cursor` = `(published_at, story_id)` of item 30 and `top_cursor` = item 1.

Cost: ~2 Redis round trips + a 600-element merge. Well under 20 ms server time.

### Workflow D: Scrolling (older pages)

Same as C, with the cursor as an upper bound: for each topic `ZREVRANGEBYSCORE tl:{topic} (cursor_ts -inf LIMIT 0 30`, plus the entries exactly at `cursor_ts` with `story_id < cursor_id` (ties). Stories published after the first page was loaded have larger scores, so they can't shift what "older than the cursor" means: no duplicates, no gaps.

Past 90 days (beyond the Redis timelines) the Feed Service answers from Postgres:

```sql
SELECT DISTINCT ON (st.published_at, st.story_id) st.story_id, st.published_at
  FROM story_topics st
 WHERE st.topic_id = ANY(:followed_topics)
   AND (st.published_at, st.story_id) < (:cursor_ts, :cursor_id)
 ORDER BY st.published_at DESC, st.story_id DESC
 LIMIT 30;
```

The primary key `(topic_id, published_at, story_id)` makes each topic's part of this an index range scan; this path is rare (deep history) so it's allowed to be slower.

### Workflow E: Live updates

1. The client opens `GET /v1/feed/stream`. The gateway loads `follows:{user_id}` and registers the connection under each topic in its in-memory map `topic_id → connections`.
2. Every gateway consumes **all** of `feed-events` (~5K stories/day, plus edits: a trivially small stream), each gateway in its own consumer group.
3. For `story_added` with `topic_ids [88, 12, 1]`, the gateway looks up those three topics, unions the connections (so a user following two of them gets one event), and writes the SSE event. `story_updated` and `story_removed` go to the same set.
4. The client inserts the story at the top (or shows "3 new stories" if the user has scrolled down), updates a card in place, or removes it. It dedupes by `story_id`, and ignores an update whose `version` is not newer than the one it holds.
5. **Gaps:** if the stream drops, the client reconnects to any gateway and calls `GET /v1/feed?after=<top_cursor>`. The stream is a hint; the pull API is the truth.

### Flow diagrams

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant FS as Feed Service
    participant R as Redis
    participant PG as Postgres
    C->>FS: GET /v1/feed?limit=30
    FS->>R: SMEMBERS follows:{user}
    R-->>FS: 20 topic_ids
    FS->>R: pipeline ZREVRANGEBYSCORE tl:{t} x20 (LIMIT 30)
    R-->>FS: ≤600 (score, story_id)
    FS->>FS: k-way merge, dedupe adjacent, take 30
    FS->>R: pipeline HGETALL story:{id} x30
    R-->>FS: cards (2 misses)
    FS->>PG: SELECT stories WHERE story_id IN (misses)
    FS-->>C: 200 items + next_cursor + top_cursor
```

```mermaid
sequenceDiagram
    autonumber
    participant NS as News Service
    participant K as story-events
    participant IX as Feed Indexer
    participant PG as Postgres
    participant R as Redis
    participant KF as feed-events
    participant LG as Live Gateway
    participant C as Client (feed open)
    NS->>K: story 55121102 v1 [AAPL, Tech]
    K->>IX: consume
    IX->>PG: upsert stories (version guard) + story_topics
    IX->>R: ZADD tl:AAPL, tl:Tech, tl:ALL; HSET story card
    IX->>KF: story_added
    IX->>K: commit offset
    KF->>LG: story_added (every gateway)
    LG->>C: SSE story_added (followers of AAPL or Tech)
```

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

### 6.1 Fan-out on read vs. fan-out on write (the central decision)

**Problem.** The feed is the join of follows and story tags. Either precompute it per user when a story arrives, or compute it when the user asks.

**Numbers.** Fan-out on write: each story goes to the followers of its tags. With Top News at ~5M followers and AAPL at ~500K, an average story reaches a few hundred thousand users → 5,000 stories × ~300K = **~1.5B feed rows/day** (~17K writes/s on average, with bursts of millions in seconds). Most of those users won't open the feed that day. Fan-out on read: **~20K index writes/day**, and each of ~60M reads/day costs ~20 sorted-set range reads and a small merge.

**Solution: fan out on read**, with per-topic timelines as the index. It fits because:
- Every topic has a big audience (the "celebrity problem" is the normal case, not the exception).
- Story volume is tiny, so the timelines are tiny (90 days ≈ 1.8M entries, well under 100 MB in Redis).
- Follow and unfollow take effect instantly, including history. With fan-out on write, a new follow shows nothing until a backfill job runs, and an unfollow leaves rows to clean up.

**Where pull struggles: users who follow thousands of topics.** A portfolio of 3,000 tickers means 3,000 range reads per page. Two options:
- **Scan and filter (my choice).** Use the global timeline `tl:ALL`. The Feed Service reads it newest-first in chunks of ~500 and keeps stories whose `topic_ids` intersect the user's follow set (a hash set in memory). A heavy follower's feed is dense, so the first page usually needs one or two chunks. Cost is bounded by *story volume*, not follow count. The service switches strategy per request: ≤ 200 follows → merge per-topic timelines; otherwise → scan-and-filter.
- **Fan out on write only for heavy followers** (the reverse of Twitter's hybrid, where celebrities are pulled). Works, but adds a per-user feed store, backfill on follow, and write amplification for exactly the users who follow everything.

**When the alternative wins:** a social feed (users follow people, most accounts have a few hundred followers, many posts per second) makes fan-out on write the default with pull for celebrities. The deciding ratio is followers per author versus reads per user, and here the numbers point the other way.

### 6.2 Merging and paginating correctly

**Problem.** Stories arrive at the top while the user scrolls. Offset pagination (`page=3`) shifts: 5 new stories push 5 already-seen stories onto page 3, so the user sees duplicates (or gaps if one is retracted).

**Solution.** A **keyset cursor** on the ordering key `(published_at, story_id)`:
- `story_id` breaks ties (two wires can publish in the same millisecond), so the order is total and stable.
- "Older page" = strictly less than the cursor; "newer" = strictly greater than `top_cursor`. Inserts at the top can't affect either range.
- Positions never move because `published_at` is the *first* publish time.
- The cursor is opaque (base64 JSON), so I can change what's inside it, like adding a strategy flag for heavy followers.

**Merge details.** Each timeline is already sorted, so a heap merge of k lists costs O(n log k). Dedupe is trivial because a multi-tagged story has the same key everywhere and comes out adjacent. Over-fetching 30 per topic guarantees the page can be filled even if all 30 come from one topic. If many candidates are dropped (retractions), the service fetches the next chunk rather than returning a short page.

**Trade-off.** Keyset cursors can't jump to "page 50". That's fine for a feed; nobody asks for it.

### 6.3 Hot topics and read spikes

**Problem.** At market open, ~10K feed loads/s, and nearly all of them read `tl:TopNews`, `tl:AAPL` and a few others. One Redis key lives on one shard, so one node takes most of the load (hot key).

**Solution, in order of cost:**
1. **Redis read replicas** for timelines and cards; reads go to replicas (a few ms of replication lag is invisible for news).
2. **In-process cache in each Feed Service instance** for the top ~200 entries of the ~1,000 hottest topics and the most recent ~5,000 story cards. Invalidation is event-driven: each Feed Service instance also consumes `feed-events` and patches its local copy, with a short TTL (a few seconds) as a backstop. Hot-topic reads then never leave the process.
3. **No per-user feed cache by default.** A first page is cheap to compute, and caching it would need invalidation on every story in 20 topics. If profiling says otherwise, a 10–30 s TTL cache for the first page is the easy win, with live updates covering the gap.

**Why it fits:** the whole index is small enough that every instance can hold the hot part, and the data changes a few times a minute, not thousands of times a second.

**Alternative:** at this story volume, each Feed Service could hold the *entire* 90-day index in memory, rebuilt from Kafka on start, and drop Redis from the read path. I'd keep Redis because it gives one shared, easily inspected copy and fast restarts; mention it as the path if Redis becomes the bottleneck.

### 6.4 Live updates and connection management

**Problem.** Maybe 500K feeds are open at market open. Each new story must reach the right ones within seconds, and connections drop all the time (laptops sleep, deploys restart gateways).

**Solution.**
- **Broadcast then filter.** Every gateway reads the whole `feed-events` stream and filters locally with its `topic → connections` map. With ~5K stories a day this is far simpler than per-topic pub/sub routing (no subscription management across 50K topics), and a new gateway just starts consuming.
- **One gateway holds ~50K connections**; ~10–20 gateways cover peak. The load balancer spreads connections; nothing needs sticky routing because any gateway can serve any user.
- **Push is a hint, pull is the truth.** Missed events are recovered with `GET /v1/feed?after=top_cursor`. So gateways keep no durable state, and a gateway crash costs clients one reconnect plus one small query.
- **Reconnect storms:** a gateway deploy drops 50K clients at once. Clients reconnect with jittered backoff, and the `after` catch-up is cheap (usually zero or a few stories). Drain gateways gradually during deploys.

**Trade-off / alternative:** plain polling every 10–30 s would work at 2M DAU (~100K req/s of mostly empty responses is the cost). For a trading terminal "seconds" matters, so the stream earns its place; for a casual mobile app I'd poll and add push notifications (Q15) for breaking news.

### 6.5 Failures and consistency

| Failure | What happens | Why it's safe |
|---|---|---|
| Feed Indexer crashes mid-event | Kafka redelivers the event | Version-guarded upsert, `ZADD` of the same member/score, and `story_topics` PK make every step idempotent |
| Events arrive out of order (v3 before v2) | v2's upsert matches `WHERE version < 3` → no rows → skipped | The version guard; Redis card write uses the same check (Lua: only write if newer) |
| Redis node fails | Replica promoted; a few seconds of errors retried by the Feed Service | Replication |
| Redis index lost entirely | Feed Service falls back to Postgres (Workflow D query) with a concurrency limit; a rebuild job reloads 90 days of `story_topics` (~1.8M rows) in minutes | Redis is derived data |
| Indexer lag (Kafka backlog) | Feeds are stale, not wrong | Alert on lag in seconds; the freshness SLO (5 s) is the metric |
| Live Gateway crashes | Clients reconnect elsewhere, call `?after` | Gateways are stateless |
| Follow write succeeds, cache delete fails | User briefly sees the old follow set | Cache TTL (1 day) bounds it; delete is retried; the client refetches after a follow anyway |

**Consistency model:** stories appear in the feed eventually (seconds), follow changes are read-your-writes for the same user, and every derived store converges from Postgres + Kafka replay.

## 7. Interviewer Follow-ups

**1. "Why not precompute each user's feed like Twitter does?"**
*Testing:* whether you pick push vs pull from the numbers, not from habit.
*Answer:* Twitter's default is push because most authors have few followers and users read more than authors post. Here every topic has hundreds of thousands to millions of followers and there are only ~5K stories a day, so push would write ~1.5B rows a day for ~60M reads. Pull writes ~4 index entries per story and makes follows take effect instantly with history. The one weak spot of pull (users following thousands of topics) I handle by scanning the global timeline and filtering, which costs proportional to story volume.

**2. "A user follows 5,000 tickers. Walk me through their first page."**
*Testing:* the hybrid edge case.
*Answer:* Follow count is over the 200 threshold, so the Feed Service loads the follow set into a hash set, reads `tl:ALL` newest-first 500 at a time, keeps stories whose tags intersect, and stops at 30. A 5,000-ticker portfolio matches a large fraction of stories, so that's usually one chunk: one Redis read plus 500 × ~4 set lookups. The cursor records the position in `tl:ALL`. If their follows were sparse and the scan went past, say, 20 chunks, I'd fall back to the Postgres query.

**3. "Now the product wants a ranked feed, not chronological."**
*Testing:* extending without rewriting.
*Answer:* Keep candidate generation exactly as is (merge gives the newest ~200 candidates), then add a **ranking step** in the Feed Service: score = recency decay × urgency × source weight × a user-affinity feature (how often this user reads this ticker) × popularity from Q3's read counts. Two things change: the cursor can't be a timestamp any more (ranked lists aren't stable), so I'd snapshot the ranked candidate list per session for ~10 minutes and paginate over it by index; and new live stories go into a "new" banner instead of being auto-inserted. For a trading terminal I'd keep chronological as the default and offer "Top" as a tab.

**4. "Market open: traffic goes 10x in one minute. What breaks first?"**
*Testing:* bottleneck thinking.
*Answer:* The hot keys: `tl:TopNews` and the top tickers on single Redis shards, then the card cache. Replicas and the in-process hot-topic cache absorb that, so Feed Service CPU (merging) becomes the limit, and it's stateless and autoscaled, with pre-scaling before the open since the spike is predictable. Live Gateways see a connection surge, handled by jittered reconnects and pre-scaled capacity. Postgres isn't in the hot path at all, which is the point of the design.

**5. "Redis is gone. What do users see?"**
*Testing:* derived data and degradation.
*Answer:* The Feed Service switches to the Postgres query per request (index range scans on `story_topics`), guarded by a concurrency limit and a short per-user response cache, so users get a slightly slower feed rather than an error; if the limit is hit, older pages fail first and first pages are served. Meanwhile a rebuild job replays 90 days of `story_topics` into Redis in minutes. Nothing is lost, because Redis never held anything that isn't in Postgres.

**6. "A story is edited five times and retagged from Tech to Energy. What happens in the feed?"**
*Testing:* updates, idempotency, ordering.
*Answer:* The position stays at the first publish time. Each edit bumps `version`; the indexer applies only newer versions, updates the card, `ZREM`s from `tl:Tech` and `ZADD`s to `tl:Energy` with the same score, and emits `story_updated`. Open feeds update the card in place; Tech-only followers see it disappear via `story_removed` for them (the gateway sends removal to connections that matched the old tags but not the new ones). If the newsroom wants a big correction to jump to the top, that's an explicit "republish" with a new position, rarely used.

**7. "How is this different from the notification system you designed (Q15)?"**
*Testing:* push vs pull as a general principle.
*Answer:* Same stories and the same `follows` table, opposite direction. Notifications interrupt a user on a device, so they need per-recipient work at publish time: fan-out on write, dedupe on `(user_id, story_id)`, preferences and caps. The feed is read when the user chooses to look, so the work moves to read time and the write is a few index entries. In a real terminal both run off the same `story-events` stream: the Q15 router for alerts, this indexer for the feed.

**8. "Can users follow authors or custom keyword searches too?"**
*Testing:* how new follow types fit.
*Answer:* Authors are just another topic type: the indexer adds `tl:author:{id}`, nothing else changes. Keyword follows are different, because a story doesn't carry "lithium" as a tag. I'd match at write time: the indexer runs each story through a percolator (index the saved queries, match the document), turns each matching query into a tag `query:{id}`, and adds it to that timeline. Then the read path is unchanged.

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** News Service → Kafka `story-events` → **Feed Indexer** (idempotent, version-guarded) writes Postgres and per-topic Redis sorted sets → stateless **Feed Service** merges the timelines of the user's followed topics at read time → **Live Gateways** broadcast small `feed-events` over SSE to open feeds, with the pull API as the gap-filler.
- **Storage decisions:** Postgres is the source of truth (`stories`, `story_topics` with PK `(topic_id, published_at, story_id)`, `follows` shared with Q15); Redis holds rebuildable derived data (`tl:{topic}` 90-day timelines, `tl:ALL`, story cards, follow sets); deep history comes from Postgres.
- **Critical data flow:** story event → upsert + tags → `ZADD` per tag → feed read = follows → ~20 range reads → k-way merge, adjacent dedupe → hydrate 30 cards → keyset cursor.
- **Main trade-offs:**
  1. **Fan-out on read over write:** ~4 writes per story instead of hundreds of thousands, instant follow/unfollow with history; costs a small merge per read, and needs scan-and-filter for users with thousands of follows.
  2. **Keyset cursor on first-publish time:** stable pagination under constant inserts; no page jumping, and edits never move a story.
  3. **Live stream as a hint, pull as the truth:** stateless gateways and simple recovery, at the cost of a catch-up call after every reconnect.
- **Biggest bottleneck:** market-open read spikes on a handful of hot topic keys. Handled with Redis replicas, event-invalidated in-process caches of hot timelines and cards, and pre-scaled stateless Feed Services; Postgres stays off the hot path.

---

## Learning Notes (concepts worth being able to explain)

- **Fan-out on read vs. write, decided by numbers.** Compare (stories/day × followers per story) against (feed reads/day × follows per user). Social networks with small audiences favor write; topic feeds where every topic is huge favor read. Say the numbers out loud; that's what the interviewer wants to hear.
- **Inverted index / per-topic timeline.** `tl:{topic}` is an inverted index from topic to stories, sorted by time. The feed is a union of a few posting lists, which is what search engines do for an OR query.
- **K-way merge.** Merging k sorted lists with a heap is O(n log k). Same algorithm as in Q7 (merging per-shard top-K) and LeetCode "Merge k Sorted Lists". Mention it by name; Bloomberg interviewers like it.
- **Keyset (cursor) pagination.** Paginate by "strictly less than the last key I saw" on a unique, immutable sort key. Offsets break when rows are inserted above you; keysets don't.
- **Derived data must be rebuildable.** Redis timelines, card caches and gateway maps can all be regenerated from Postgres and Kafka. That turns cache failure into a latency problem instead of a data-loss problem.
- **Version guards for idempotent, ordered updates.** `UPDATE ... WHERE version < :new` makes replays and out-of-order events harmless without a lock or a separate dedupe table.
- **Push as a hint, pull as the truth.** The live stream carries small events; the client can always resync through the API. This is why the gateways stay stateless and why a dropped connection never loses a story.
- **Compared with earlier questions:** Q3 ranks stories by reads (analytics); Q15 pushes stories to users (fan-out on write); Q16 lets users pull stories by what they follow (fan-out on read). Knowing why each picks its direction is the transferable skill.
