# Q29. Rate Limiting Service

> **The question (from the PDF):** "Rate limiting service." That's the whole prompt, so the first five minutes are about pinning down what is being limited, by whom, where the check runs, and what happens when the limiter itself fails.

**Duplicates later in the PDF:** none. **Q30 (notification service)** is a different system, so nothing is skipped. (Q14 and Q15 already used token buckets to protect push providers; here the limiter *is* the product.)

**Suggested 45-minute pacing:** requirements 5 min · rules model + API 7 min · high-level design 13 min (where the check runs, the counter store, the check path, rule rollout) · deep dive 15 min (algorithm choice, atomicity, latency, limiter failure, hot keys, multi-region) · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"I'll assume this is a shared rate limiting service for a company's APIs: public customers call us with API keys, requests go through an API gateway, and several internal services also want to protect themselves. The service answers one question per request: allow or reject, based on configurable rules. I'd confirm that with the interviewer, because a limiter inside one app looks very different."*

1. **Decide allow or reject** for each request, based on who is calling (API key, user id, or IP) and what they're calling (endpoint, method), against a configured limit such as "100 requests per minute".
2. **Configurable rules** without a deploy: per customer tier (free / pro / enterprise), per endpoint, per identity overrides, and several rules can apply to one request (e.g. 1,000/min per key overall **and** 10/min on `POST /login` per IP).
3. **Tell the caller what happened**: rejected requests get `429 Too Many Requests` with `Retry-After`, and every response carries `X-RateLimit-Limit`, `-Remaining` and `-Reset` so well-behaved clients can pace themselves.
4. **Usable by many services**: the API gateway for external traffic, and internal services via the same check API.
5. **Visibility**: count allowed and throttled requests per rule and key, so we can see who is being limited, and roll out new rules in **shadow mode** (log what would be rejected, reject nothing).

**Assumptions I'd state and confirm:**
- **~1M active API keys**, peak **500K requests/s** across the gateways, **~2 rules per request** on average → **~1M bucket updates/s**.
- Limits are **per minute to per day**, not microsecond-precise. A limit being briefly off by a few percent is acceptable; being off by 2× or being unavailable is not.
- The limiter sits on the hot path of every request, so its added latency must be **~1 ms p99**.
- One region first; multi-region is a follow-up (section 6.6).

*Out of scope:* billing and quotas measured over months (a metering system, not a limiter), DDoS protection at the network edge (that's the CDN / L4 layer; we handle application-level fairness), and the business logic of what to limit.

## 2. Non-Functional Requirements

| Requirement | Target | Why it matters here |
|---|---|---|
| **Low latency** | < 1 ms p99 added per request | It runs in front of every API call. A slow limiter slows the whole company. |
| **High availability** | The API keeps serving if the limiter or its store fails | A limiter outage must never become an API outage (fail open, section 6.4). |
| **Accuracy** | Within a few % of the configured limit across all gateway instances | Limits are promises to customers and protection for backends. Per-server counting would let a key use N× its limit. |
| **Scalability** | 1M bucket updates/s, grows with traffic; add shards, not redesign | Counters are the write-heavy part. |
| **Consistency of rules** | A rule change reaches every checker within ~10 s | Operators raising a limit for a customer during an incident need it to take effect quickly. |

**Key trade-offs I'd say out loud:**
- **Accuracy vs latency.** A perfectly accurate global counter needs one shared, atomic store on every request. A purely local counter is free but wrong by the number of gateways. I choose a **shared Redis counter per bucket**, updated atomically, and add **local token leases** only for the few hottest keys where a round trip per request is too much.
- **Fail open vs fail closed.** If the counter store is unreachable, rejecting everything protects backends but takes the API down. I **fail open by default** with a coarse local limit as a safety net, and **fail closed only for abuse-sensitive rules** (login, OTP, password reset) where letting traffic through is the bigger risk.

## 3. Core Entities and Data Model (≈4 min)

Two kinds of state, stored in two different places for good reasons:
- **Rules** are small, read constantly, changed rarely and need to be correct and audited → **Postgres**, cached in memory in every checker.
- **Counters (buckets)** are tiny, written on every request, short-lived and can be rebuilt from nothing (an empty bucket just means "full") → **Redis Cluster**, in memory, with TTLs.

Entities:
- **Rule**: what to match, the limit, the algorithm, and what to do on failure.
- **Client / API key**: who the caller is and which tier they're on (the tier decides the default rules).
- **Bucket**: the live counter for one (rule, identity) pair, e.g. (`rule 12`, `key_abc`).
- **Throttle event**: an aggregated record of rejections, for dashboards and customer support.

### Rules (Postgres)
```sql
rate_limit_rules (
  rule_id         BIGINT       PRIMARY KEY,
  domain          VARCHAR(64)  NOT NULL,        -- 'public-api', 'payments-internal', ...
  name            VARCHAR(128) NOT NULL,
  match_tier      VARCHAR(32),                  -- 'free' | 'pro' | 'enterprise' | NULL = any
  match_route     VARCHAR(256),                 -- 'POST /v1/login' | NULL = any route
  match_api_key   VARCHAR(64),                  -- per-customer override, else NULL
  identity_field  VARCHAR(32)  NOT NULL,        -- which request attribute is counted: 'api_key' | 'user_id' | 'ip'
  limit_count     INT          NOT NULL,        -- 100
  window_seconds  INT          NOT NULL,        -- 60  (refill rate = limit_count / window_seconds)
  burst           INT          NOT NULL,        -- bucket capacity, >= 1; often = limit_count
  algorithm       VARCHAR(16)  NOT NULL DEFAULT 'TOKEN_BUCKET',  -- or 'SLIDING_WINDOW'
  mode            VARCHAR(8)   NOT NULL DEFAULT 'SHADOW',        -- 'SHADOW' | 'ENFORCE' | 'OFF'
  fail_mode       VARCHAR(8)   NOT NULL DEFAULT 'OPEN',          -- 'OPEN' | 'CLOSED'
  priority        INT          NOT NULL DEFAULT 100,  -- more specific rules (per-key overrides) win over tier defaults
  version         INT          NOT NULL,        -- bumped on every change, used for optimistic locking
  updated_by      VARCHAR(64)  NOT NULL,
  updated_at      TIMESTAMPTZ  NOT NULL
);
CREATE INDEX ON rate_limit_rules (domain);
-- Whole table is small (thousands of rows). Checkers load all rules for their domain into memory.

rules_version (                                  -- one row per domain, bumped in the same txn as any rule change
  domain          VARCHAR(64)  PRIMARY KEY,
  version         BIGINT       NOT NULL,
  updated_at      TIMESTAMPTZ  NOT NULL
);
```

### Clients / API keys (Postgres, owned by the auth service; we only read)
```sql
api_keys (
  api_key_hash    CHAR(64)     PRIMARY KEY,     -- never store raw keys
  account_id      BIGINT       NOT NULL,
  tier            VARCHAR(32)  NOT NULL,        -- 'free' | 'pro' | 'enterprise'
  status          VARCHAR(16)  NOT NULL         -- 'ACTIVE' | 'REVOKED'
);
```
The gateway already authenticates the key and knows the tier, so it passes `tier` to the limiter. The limiter never reads this table on the hot path.

### Buckets (Redis Cluster, one hash per (rule, identity))
```
key:   rl:{key_abc}:12            -- hash tag {identity} puts all of one caller's buckets in one slot
value: HASH { tokens: 87.4, ts_ms: 1790000123456 }   -- tokens left, last refill time (Redis clock)
TTL:   2 × window_seconds, refreshed on each write    -- idle callers cost no memory
```
Size: ~120 bytes per bucket × (1M keys × ~5 rules) ≈ **600 MB**, which fits comfortably in a small cluster; a missing key simply means a full bucket.

### Throttle events (Kafka → analytics store)
```sql
throttle_stats (                                 -- 1-minute rollups, written by a stats consumer
  minute          TIMESTAMPTZ,
  rule_id         BIGINT,
  identity        VARCHAR(128),
  allowed         BIGINT,
  rejected        BIGINT,
  shadow_rejected BIGINT,                          -- "would have rejected" while the rule is in SHADOW
  PRIMARY KEY (minute, rule_id, identity)
);
```
Checkers pre-aggregate in memory and flush every 10 s, so this is thousands of messages per second, not 500K.

**Relationships:** a rule applies to many buckets (one per identity it has seen); a request matches one or more rules; each matched rule maps to exactly one bucket for that request's identity.

## 4. API Design (≈3 min)

### 4.1 Check (the hot path): gRPC `RateLimitService.Check`, also exposed as HTTP
Used by the gateway filter and by internal services. gRPC because it's called ~500K times/s over long-lived connections, so I want binary framing and connection reuse.

```
POST /v1/ratelimit/check
{
  "domain": "public-api",
  "descriptors": { "api_key": "key_abc", "tier": "free", "route": "POST /v1/orders", "ip": "203.0.113.9" },
  "cost": 1                          // weight; a bulk endpoint may cost 10
}

200 OK
{
  "decision": "ALLOW",               // or "DENY"
  "limit": 100,
  "remaining": 86,
  "reset_after_ms": 8400,            // until the bucket is full again
  "retry_after_ms": 0,               // > 0 only on DENY
  "matched_rules": [12, 40],
  "shadow_denied_rules": []          // rules in SHADOW mode that would have denied
}
```
- **Always `200`** with a decision. `DENY` is a normal answer, not an error.
- `400` bad descriptors, `503` limiter overloaded (the gateway treats it like a timeout and applies the rule's `fail_mode`).
- The gateway waits at most **5 ms**; on timeout it fails open or closed per rule.

### 4.2 What the API's own customers see (set by the gateway)
```
HTTP/1.1 429 Too Many Requests
Retry-After: 9
X-RateLimit-Limit: 100
X-RateLimit-Remaining: 0
X-RateLimit-Reset: 9
{ "error": "rate_limited", "rule": "orders-per-minute-free", "retry_after_seconds": 9 }
```
Allowed responses carry the same three `X-RateLimit-*` headers. With several matched rules, the headers describe the **most restrictive** one (lowest remaining).

### 4.3 Admin API (rules)
```
POST   /v1/rules                 create (defaults to mode=SHADOW)           → 201 { rule_id, version }
PUT    /v1/rules/{rule_id}       update, header If-Match: <version>          → 200 | 409 version conflict
GET    /v1/rules?domain=public-api                                          → 200 [ ...rules ]
DELETE /v1/rules/{rule_id}       (soft: mode=OFF, keeps history)            → 204
GET    /v1/usage?api_key=key_abc&rule_id=12   current bucket state for support → 200 { remaining, reset_after_ms }
```
Admin calls are rare and go straight to Postgres. `If-Match` stops two operators overwriting each other's change.

## 5. High-Level Design (≈13 min)

*"First question: where does the check run? Inside each app server's memory is fastest but each server only sees its own traffic, so with 50 gateways a customer gets 50× their limit. So the counters must be shared. I'll put the decision logic in a small stateless Rate Limit Service next to the gateways, with the counters in Redis, and the rules in Postgres cached in memory."*

```mermaid
flowchart LR
  C[API clients] --> LB[Load balancer]
  LB --> GW[API gateway fleet<br/>auth + rate-limit filter]
  GW -- "Check(descriptors) gRPC, 5 ms timeout" --> RLS[Rate Limit Service<br/>stateless, rules in memory]
  IS[Internal services] -- Check --> RLS
  RLS -- "EVALSHA token_bucket.lua" --> R[(Redis Cluster<br/>buckets rl:{id}:rule)]
  GW -- allowed --> BE[Backend services]
  GW -- "429 + Retry-After" --> C
  ADM[Admin API / UI] --> PG[(Postgres<br/>rate_limit_rules)]
  PG -- "poll rules_version every 5 s" --> RLS
  RLS -- "10 s aggregated counts" --> K[[Kafka throttle-events]]
  K --> ST[Stats consumer] --> AN[(throttle_stats<br/>dashboards, alerts)]
```

### Components
- **API gateway rate-limit filter**: extracts descriptors (API key, tier, route, IP) after authentication, calls `Check`, sets headers, and returns `429` or forwards the request. Holds a **coarse local fallback limiter** used only when the service is unreachable.
- **Rate Limit Service** (stateless, ~20 pods): matches rules from its in-memory copy, groups matched buckets by identity, runs **one Lua script per identity** in Redis, returns the most restrictive result, and aggregates stats. Stateless means we scale it by adding pods.
- **Redis Cluster** (e.g. 10 primaries + 1 replica each): holds buckets. Each bucket update is one atomic Lua script, so concurrent requests can't race.
- **Postgres**: rules and their versions, the source of truth; tiny and rarely written.
- **Kafka + stats consumer**: aggregated allowed/rejected/shadow counts for dashboards, customer support, and alerting when a big customer is being throttled.

*(Alternative I'd mention: the same logic as a library inside the gateway talking to Redis directly saves one hop (~0.3 ms). I keep a service because internal services in other languages need it too, and rule matching lives in one place. If there were only one gateway codebase, the library is a fine choice.)*

### Workflow A: a request is checked (allowed)
1. Client sends `POST /v1/orders` with API key `key_abc`. The gateway authenticates it and learns `tier = free`.
2. Gateway calls `Check({api_key, tier, route, ip}, cost=1)`.
3. Rate Limit Service matches rules in memory: rule 12 (free tier, 100/min per `api_key`) and rule 40 (10/s per `api_key` burst guard). Per-key overrides with higher `priority` would replace tier defaults.
4. Both rules count by `api_key`, so both buckets are `rl:{key_abc}:12` and `rl:{key_abc}:40`: same hash slot. The service runs **one** `EVALSHA` with both keys.
5. The script reads Redis's own clock (`TIME`), refills each bucket (`tokens = min(burst, tokens + elapsed × rate)`), checks that **every** bucket has ≥ `cost` tokens, and only then subtracts from all of them. It writes `tokens` and `ts_ms` back and refreshes the TTL.
6. It returns per-bucket `remaining` and `reset_after`. The service returns `ALLOW` with the lowest `remaining`.
7. The gateway forwards the request and adds `X-RateLimit-*` headers. The service increments its in-memory stats counter.

### Workflow B: a request is rejected
Same as A up to step 5. Bucket 12 has 0.4 tokens left, so the script **subtracts nothing from any bucket** (all-or-nothing, so a rejected request doesn't eat the other rule's tokens) and returns `retry_after = (1 − 0.4) / rate` = 0.6 / (100/60) ≈ 0.36 s. The gateway returns `429` with `Retry-After: 1` (rounded up) and never touches the backend.

If rule 12 were in `SHADOW` mode, the service would return `ALLOW` with `shadow_denied_rules: [12]`, and the stats show how many requests the new rule would have rejected before anyone turns it on.

### Workflow C: an operator changes a rule
1. Operator raises `key_abc`'s limit: `PUT /v1/rules/77` with `If-Match: 3`.
2. Admin API updates the row and bumps `rules_version` for the domain **in one transaction**, and writes an audit row.
3. Every Rate Limit Service pod polls `rules_version` every 5 s (one tiny query). On a change it reloads all rules for the domain, builds a new matcher, and **atomically swaps** the pointer. In-flight checks finish on the old matcher.
4. Existing buckets are kept. A higher limit just means the bucket refills to a larger capacity from now on.

Polling 20 pods × one query / 5 s is nothing, works even if a push channel is down, and bounds propagation at ~5 s. (A push via Redis pub/sub could make it instant, but still needs polling as a backstop, so I start with polling.)

### Workflow D: Redis (or the service) is unavailable
1. The gateway's `Check` call times out after 5 ms, or the service gets a Redis error.
2. For rules with `fail_mode = OPEN` (the default): allow the request, but apply the gateway's **local fallback limiter** (in-memory token bucket per key at `limit / number_of_gateways × 2`), so a broken limiter can't turn into unlimited traffic.
3. For rules with `fail_mode = CLOSED` (login, OTP): reject with `503` / `429`.
4. A circuit breaker in the gateway stops calling the service for 1 s after repeated timeouts, so we don't add 5 ms to every request while it's down. Alert fires; Redis replica promotion typically takes seconds, and buckets restarting "full" is harmless.

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

### 6.1 Which algorithm?

**Problem:** "100 requests per minute" can be counted several ways, with different accuracy, memory and burst behaviour.

| Algorithm | How it works | Memory per bucket | Weakness |
|---|---|---|---|
| **Fixed window** | counter per calendar minute, `INCR` + `EXPIRE` | 1 int | 2× burst at the boundary: 100 at 12:00:59 and 100 at 12:01:00 |
| **Sliding log** | sorted set of every request timestamp; count those in the last 60 s | 1 entry per request (100s of bytes per caller) | expensive at high limits (10K/min = 10K entries per key) |
| **Sliding window counter** | current + previous fixed windows, weighted: `prev × (1 − elapsed/60) + curr` | 2 ints | approximate (assumes the previous window was even), within a few % |
| **Token bucket** | bucket of `burst` tokens refills at `limit/window` per second; each request takes `cost` | 2 numbers | a full bucket allows a burst of `burst` at once (usually what you want) |
| **Leaky bucket** | queue drained at a fixed rate | queue | smooths output but adds latency; it's for shaping, not rejecting |

**Proposed:** **token bucket** as the default.
**Why it fits:** two numbers per bucket (tiny, one hash), O(1) per request, no boundary spike, and two knobs customers understand: **sustained rate** and **burst**. API clients naturally send bursts (page loads, retries), and a bucket lets them without raising the average. It also supports `cost` weights directly.
**Trade-offs:** it's harder to explain as "N per calendar minute", and a full bucket allows `burst` requests at once, so backends must tolerate that burst.
**When the alternative is better:** if the contract says "at most 100 per rolling minute" literally (e.g. a partner SLA or an exchange's order limit), use the **sliding window counter**, still two numbers. Use a **sliding log** only for small, strict limits (like 5 login attempts per 15 min) where exactness matters and entries are few.

### 6.2 Atomicity: two gateways check the same key at the same time

**Problem:** the naive code is "GET tokens → if > 0 then SET tokens − 1". Two concurrent requests both read 1, both allow, both write 0. Under load this lets a key exceed its limit by the concurrency level.

**Proposed:** do the read-modify-write **inside Redis in one Lua script**. Redis runs a script atomically on the shard, so there's no interleaving.

```lua
-- KEYS = bucket keys (same hash slot); ARGV = cost, then per key: rate_per_ms, burst, ttl_ms
local t = redis.call('TIME')                         -- Redis's clock, not the caller's
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local cost = tonumber(ARGV[1])
local state, ok = {}, true
for i, key in ipairs(KEYS) do
  local rate  = tonumber(ARGV[2 + (i-1)*3])
  local burst = tonumber(ARGV[3 + (i-1)*3])
  local h = redis.call('HMGET', key, 'tokens', 'ts_ms')
  local tokens = tonumber(h[1]) or burst                -- missing key = full bucket
  local ts     = tonumber(h[2]) or now
  tokens = math.min(burst, tokens + (now - ts) * rate)  -- refill
  state[i] = tokens
  if tokens < cost then ok = false end
end
local out = { ok and 1 or 0 }
for i, key in ipairs(KEYS) do
  local rate  = tonumber(ARGV[2 + (i-1)*3])
  local ttl   = tonumber(ARGV[4 + (i-1)*3])
  local tokens = state[i]
  if ok then tokens = tokens - cost end                -- all-or-nothing
  redis.call('HSET', key, 'tokens', tokens, 'ts_ms', now)
  redis.call('PEXPIRE', key, ttl)
  table.insert(out, tostring(tokens))
  table.insert(out, math.ceil(math.max(0, cost - tokens) / rate))   -- retry_after_ms for this bucket
end
return out
```

**Why it fits:** one round trip, no locks, no retries. Using Redis `TIME` means gateway clock skew doesn't matter. The `{identity}` hash tag keeps a caller's buckets in one slot so a single script can check them all atomically.
**Trade-offs:** all of one identity's traffic hits one Redis shard (fine for normal keys; the hot key case is 6.5). Lua blocks the shard while running, so scripts must stay tiny (they do: a few hash ops).
**Alternative:** rules that count by different identities (per-key and per-IP) land in different slots, so they're **two** scripts. Then atomicity across them is lost: one may subtract while the other rejects. That over-counts slightly for the rejected request, which I accept. Where it matters, check the strict rule first and only then the other.

### 6.3 Latency: a network hop on every request

**Problem:** the budget is ~1 ms p99. Gateway → service → Redis is two hops.

**Proposed:**
- Service pods and Redis in the **same availability zone** as the gateways; persistent gRPC and Redis connections with pipelining. Typical: ~0.2 ms each hop, ~0.5 ms total.
- **Script loaded once** (`EVALSHA`), so each call sends a hash, not the script.
- **One Redis call per identity** per request (all rules batched in one script), not one per rule.
- **Short-circuit locally for obviously blocked keys:** when a key is rejected with `retry_after = 9 s`, the service remembers "blocked until T" in a small in-memory cache. Further requests from that key during the window are rejected without touching Redis. An abusive client hammering us costs Redis nothing.

**Trade-off:** the local blocked-cache is per pod, so a key might get a few extra requests through other pods. That's in the safe direction, since the bucket still decides.
**When the alternative is better:** if even 0.5 ms is too much (a trading gateway), move to **local token leases** (6.5) for everyone, trading some accuracy for zero network hops on most requests.

### 6.4 What if the limiter or Redis fails?

**Problem:** the limiter is in front of everything. If it hard-fails, every API call fails.

**Proposed:** decide per rule, with a safe default:
- **Fail open** (default): allow on timeout / error, but with the gateway's **local fallback bucket** at roughly `limit × 2 / gateway_count` per key, so an outage doesn't mean unlimited traffic to backends.
- **Fail closed** for security rules (login, OTP, password reset, signup): a brute-force attack during a limiter outage is worse than a short login outage.
- **Timeouts + circuit breaker** so a slow limiter costs ≤ 5 ms, and a dead one costs ~0 after the breaker opens.
- **Redis replicas** with automatic failover. Replication is async, so a failover can lose the last few ms of bucket updates: a few callers get a few extra requests. For rate limiting that's fine; I wouldn't pay for synchronous replication.
- **No persistence** needed (AOF off or every second): after a full Redis loss, every bucket starts full, which is a brief over-allowance, not an outage.

**Why it fits:** rate limiting protects availability. A limiter that reduces availability defeats its purpose, so it degrades to "approximately limited" rather than "down".

### 6.5 Hot keys: one huge customer

**Problem:** an enterprise key doing **50K requests/s** means 50K script calls/s on **one** Redis key and one shard, near a shard's ceiling, and a noisy neighbour for other keys on that shard.

**Proposed: local token leases for high-limit rules.** The service fetches tokens from the Redis bucket **in batches** (e.g. 5% of the per-second rate, or 500 tokens) and hands them out from memory:

1. Pod receives a request for `key_big` and has no local tokens → one Lua call that takes `min(500, available)` tokens from the bucket.
2. Next 499 requests on this pod use local tokens; no Redis call.
3. When local tokens run out, fetch another batch. Unused tokens expire after 1 s (so tokens don't sit idle on a pod that stopped getting traffic).

Redis load for that key drops by ~500×. It's only enabled for rules whose limit is ≥ ~1,000/s, where the error is bounded by the tokens sitting in pods at any moment (20 pods × 500 = 10K tokens, about 0.2 s of that customer's traffic), which is within tolerance.

**Trade-offs:** accuracy degrades by up to one lease per pod, and tokens leased to an idle pod are wasted until they expire. For small limits (10/min) leases would be meaningless, so small limits always go to Redis.
**Alternative:** **split the bucket** into N sub-buckets (`rl:{key_big#0..7}:12`), each with `limit/N`, and pick one at random. Simple, spreads load across shards, but a caller can be rejected by an empty sub-bucket while others have tokens.

**Scaling the whole thing:** 1M bucket updates/s ÷ ~100–150K Lua calls/s per Redis primary ≈ **8–10 primaries**. Buckets are spread by hash slot, so growth = add shards and reshard. The Rate Limit Service is stateless, so it scales by pod count behind the gateway's client-side load balancing.

### 6.6 Multiple regions

**Problem:** the gateway is in US-East and EU-West. A single global Redis would add ~80 ms to every EU request.

**Options:**
1. **Per-region limits (what I'd start with):** each region has its own Redis and enforces the full limit locally. Most customers are served from one region, so it's effectively exact for them; a customer spread across both regions could get up to 2× their limit.
2. **Split the limit:** each region gets `limit × share`, with share from recent traffic (e.g. 70/30). Accurate total, but a customer that moves regions is squeezed until shares update.
3. **Local enforce + async sync:** each region counts locally and every second publishes its per-key usage to the others; a region subtracts the others' recent usage from its bucket. Close to global accuracy with local latency, but more moving parts.

**Why start with 1:** it's simple, keeps latency local, and the error only affects multi-region callers. I'd move to 3 if a contract required a strict global limit.

### 6.7 Rolling out rules safely

**Problem:** a wrong rule (a limit of 10 instead of 10,000) could reject most of our traffic within 5 seconds.

**Proposed:** new rules default to **`SHADOW`**: evaluated, counted in `shadow_rejected`, never enforced. The operator looks at the dashboard ("this rule would have rejected 0.3% of requests, all from 4 keys"), then flips it to `ENFORCE`. Rule changes are audited and versioned, so rollback is "set the previous version". A global **kill switch** (domain mode = OFF) lets on-call disable limiting entirely in one change.

## 7. Interviewer Follow-ups

**1. "Why not just count in each gateway's memory?"**
*Testing:* whether you understand distributed counting.
*Answer:* Each gateway only sees its share of traffic. With 50 gateways and round-robin load balancing, a customer could send 50× their limit. Local counting works if you divide the limit by the number of instances **and** traffic is evenly spread, but autoscaling changes the instance count and sticky traffic makes it uneven. I use local counting only as the fallback during a Redis outage and for leases on hot keys.

**2. "Fixed window vs token bucket: what goes wrong with a fixed window?"**
*Testing:* algorithm trade-offs.
*Answer:* The boundary burst: 100 requests at 12:00:59 and 100 more at 12:01:00 means 200 in two seconds while the limit says 100/min. Token bucket avoids it because tokens refill continuously; sliding window counter avoids it by weighting the previous window. The fixed window is still fine for long, coarse limits like "10,000 per day".

**3. "Redis goes down. What happens to the API?"**
*Testing:* failure mode thinking; the limiter must not become the outage.
*Answer:* Checks time out after 5 ms, the circuit breaker opens, and each rule follows its `fail_mode`. Most rules fail open with a local fallback bucket per key, so backends stay roughly protected. Login and OTP rules fail closed. Replica promotion restores service in seconds; buckets restart full, which is a brief over-allowance.

**4. "A client gets 429 and immediately retries in a tight loop. How do you protect yourself?"**
*Testing:* retry storms and cost of rejected traffic.
*Answer:* `Retry-After` tells well-behaved clients when to come back, and our SDKs use exponential backoff with jitter. For badly behaved ones, the service's local "blocked until T" cache rejects them without touching Redis, so a retry loop costs one in-memory lookup. If they keep hammering, an IP-level rule at the edge (CDN / WAF) drops them before the gateway.

**5. "Different endpoints have very different costs. A search is 50× more expensive than a GET."**
*Testing:* weighted limiting.
*Answer:* Each route gets a `cost`, and the check subtracts `cost` tokens instead of 1. The bucket then limits "compute units per minute", not request count. Costs can come from a static table per route, or be charged after the request based on actual work (debit the bucket with the measured cost, possibly going negative so the next requests wait).

**6. "How do you rate limit across two regions accurately?"**
*Testing:* consistency vs latency.
*Answer:* I start with per-region buckets, which is exact for single-region customers and up to 2× for customers in both. If that's not acceptable, each region enforces locally and exchanges per-key usage every second, subtracting the other region's usage. A single global store is accurate but puts a cross-region round trip on every request, which I wouldn't do.

**7. "How would you change this for limiting concurrent requests instead of rate?"**
*Testing:* adapting the requirement.
*Answer:* It becomes a counter that goes up at request start and down at request end, plus a lease so a crashed gateway doesn't leak slots: a sorted set per key of `request_id → expiry`, add on start if `ZCARD < limit`, remove on finish, and remove expired entries on each check. Same Lua-in-Redis approach, but the gateway now makes two calls per request.

**8. "One enterprise customer has a limit of 100K/s. Doesn't that melt one Redis shard?"**
*Testing:* hot keys.
*Answer:* Yes, if every request is a Redis call. For high-limit rules, service pods lease tokens in batches (a few hundred at a time) and serve from memory, so Redis sees a few hundred calls/s for that key instead of 100K. The error is bounded by one lease per pod, which is ~1–2% at that limit. Small limits always go to Redis, where accuracy matters and load is low.

---

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** API gateways call a stateless **Rate Limit Service** (gRPC, 5 ms timeout) with request descriptors. It matches rules from an in-memory copy, runs **one atomic Lua token-bucket script per identity** in **Redis Cluster**, and returns allow/deny with limit, remaining and retry-after. The gateway returns **429 + Retry-After** or forwards the request.
- **Storage decisions:** **rules in Postgres** (small, audited, versioned, polled every 5 s by every pod and swapped atomically); **buckets in Redis** as a hash `{tokens, ts_ms}` per (rule, identity), keyed with an `{identity}` hash tag, with TTL, no durability needed because an empty bucket means full; aggregated **throttle stats via Kafka** for dashboards and shadow mode.
- **Critical data flow:** request → gateway auth → `Check(descriptors, cost)` → match rules → `EVALSHA` on `rl:{id}:rule` keys → refill by Redis `TIME`, all-or-nothing subtract → decision + headers → forward or 429.
- **Main trade-offs:**
  1. **Shared counters vs latency:** Redis per request (~0.5 ms) for accuracy across all gateways; local token leases only for very high limits.
  2. **Fail open by default,** with a local fallback bucket, and **fail closed** for security-sensitive rules.
  3. **Token bucket** (burst + sustained rate, 2 numbers) over exact sliding logs; sliding window counter where a contract says "per rolling minute".
- **Biggest bottleneck:** Redis write throughput on hot keys and at peak, since every request is a write. Addressed with one script per identity, a local blocked-cache for rejected callers, token leases for big keys, and sharding across ~10 primaries that grows by adding shards.

---

## Learning Notes (concepts worth being able to explain)

- **Token bucket in one sentence.** A bucket holds up to `burst` tokens and refills at `rate` per second; each request takes one (or `cost`) token, and no tokens means reject. You never need a timer: store `tokens` and the last update time, and compute the refill lazily on the next request.
- **Why lazy refill works.** `tokens_now = min(burst, tokens_then + (now − then) × rate)`. That's why each bucket is two numbers and idle buckets cost nothing but can expire.
- **Why Lua in Redis.** Redis executes a script as one atomic step on its shard. That turns a read-modify-write (which races between gateways) into a single operation without locks or retries. Keys used by one script must live in the same hash slot, hence the `{identity}` hash tag.
- **Hash tags.** In Redis Cluster, only the part inside `{...}` is hashed to pick a slot. `rl:{key_abc}:12` and `rl:{key_abc}:40` share a slot, so one script can touch both.
- **Fail open vs fail closed.** Decide by asking "what's worse during a limiter outage: letting too much through, or rejecting everyone?" For general API traffic it's rejecting everyone; for login brute-force it's letting too much through.
- **Shadow mode.** Evaluate a rule and record what it would do, without enforcing. It's the safe way to launch a limit and see who it would hit.
- **429 vs 503.** `429` means *you* (this caller) sent too much; `503` means *we* are overloaded. Clients should back off on both, using `Retry-After` when present.
- **Rate limiting vs load shedding.** Rate limiting is per-caller fairness based on configured limits. Load shedding drops work when the server itself is overloaded, regardless of caller. A good system has both; this design is the first.
- **Compared with earlier questions:** Q14 and Q15 used token buckets to stay under push providers' limits (we were the caller being limited). Q29 is the other side: we're the provider enforcing limits on callers, across many servers, which is why the counter must be shared and atomic.
