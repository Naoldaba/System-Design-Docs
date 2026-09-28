# Q8. Twitter Company Sentiment Graph

# https://claude.ai/code/project/chan_01Lpa4WSvxiqSsfFtfhm4Afh?thread=cmsg_01Lpa4WSvxiqSsfFtfhm4AfhEbybuUMsYyc5Ncs1VQzzvk

> **The question (from the PDF):** Fetch data from Twitter at some periodic interval (5 days), separate the tweets by company, classify each tweet as positive or negative, and display that information as a graph.

**Duplicates of this question in the PDF (covered here, will be skipped):**
- **Q22** is word-for-word the same as Q8.
- **Q21** is the same system with two extra points: *"display it for the user using a graph **on a given period of time**"* and *"**prioritize accuracy** of the system"*. Both are built into this answer: the graph API takes any `from`/`to` range (section 4), and the deep dive (section 6.1 to 6.3) is mostly about accuracy.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min · deep dive (accuracy) 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"This is a batch analytics pipeline, not a real-time system. Every 5 days we pull tweets, attribute them to companies, label them, and store daily counts that a chart can read cheaply."*

1. **Fetch tweets from the Twitter (X) API every 5 days** for a configured list of tracked companies, covering the tweets posted since the last run.
2. **Attribute each tweet to the company (or companies) it is about.** A tweet can mention more than one company.
3. **Classify the sentiment** of each tweet toward that company as **positive or negative** (plus **neutral**, see below).
4. **Store the results** and aggregate them per company per day.
5. **Show a graph** of positive vs. negative sentiment for a chosen company over a **chosen time range** (Q21).

**Assumptions I'd state out loud:**

- **"Period interval (5 days)" means the fetch schedule:** a job runs every 5 days and fetches everything since the previous run. I'd confirm this; the other reading ("show the last 5 days") is also served, because the graph takes any date range.
- **I add a neutral class.** Most tweets that mention a company ("$AAPL earnings at 4pm") are neither positive nor negative. Forcing them into one of two buckets would make the graph wrong, and Q21 says accuracy is the priority. The graph shows positive and negative; neutral is stored and shown as a count.
- **Scale.** ~500 tracked companies (think S&P 500). ~1M matching tweets per day, so **~5M tweets per run**. The API quota is the real limit, not our servers.
- **English only** for the first version. Other languages would need a multilingual model.
- **Freshness:** data can be up to 5 days old, which the question accepts.
- **Out of scope:** real-time alerts, per-user dashboards, trading signals.

## 2. Non-Functional Requirements

| Requirement | Why it matters here |
|---|---|
| **Accuracy** (the top priority, per Q21) | The graph is only useful if (a) the tweet is really about that company and (b) the label is right. Wrong attribution ("Apple pie") and wrong labels both corrupt the chart. |
| **Completeness / no data loss** | A run that fails halfway must resume, not skip tweets. The API only lets us search back about 7 days, so a missed run can lose data for good. |
| **Idempotency** | Re-running a job, or a worker retrying a batch, must not count a tweet twice. |
| **Fast graph reads** | The chart should load in well under a second for any range. So we read precomputed daily rows, never raw tweets. |
| **Reprocessability** | When we improve the model, we must be able to re-label old tweets and rebuild the graph. So we keep the raw tweets. |
| **Throughput is modest** | 5M tweets per 5 days is ~12 tweets/s on average. Latency of the pipeline doesn't matter; finishing a run in a few hours is fine. |

**Key trade-off: accuracy vs. cost and speed.** A keyword lexicon (VADER) is fast and free but misreads finance language ("short", "bearish", sarcasm). A fine-tuned transformer (FinBERT-style) is much more accurate but needs GPUs. Because the job is batch and the volume is small (5M tweets in a few hours on 1-2 GPUs), the accurate model is affordable. I'd pick it.

**Second trade-off: batch vs. streaming.** The question says every 5 days, so batch is simpler, cheaper on API quota, and easier to make correct. The cost is staleness. If the interviewer later asks for hourly or live data, the same stages work with Twitter's filtered stream (follow-up 1).

## 3. Core Entities and Data Model (≈4 min)

*"Companies and their search terms, the fetch runs, the tweets, which company each tweet is about, the label per model version, and a daily rollup for the graph."*

**Storage choices:**

- **Object storage (S3)** for the raw API responses, exactly as received. Cheap, and it lets us re-parse or re-label everything later.
- **PostgreSQL** for everything else. The data is relational and modest (~365M tweet rows a year), partitioned by month. The graph reads only `daily_sentiment`, which is tiny (500 companies × 365 days × model versions).
- **A work queue** (SQS or RabbitMQ) between stages, so fetching and classifying can run on many workers with retries.

```sql
-- What we track and how we find it on Twitter
CREATE TABLE companies (
  company_id   INT PRIMARY KEY,
  ticker       VARCHAR(10)  NOT NULL UNIQUE,     -- 'AAPL'
  name         VARCHAR(200) NOT NULL,            -- 'Apple Inc.'
  search_query TEXT NOT NULL,                    -- '($AAPL OR "Apple Inc" OR #Apple) lang:en -is:retweet'
  is_active    BOOLEAN NOT NULL DEFAULT TRUE
);

-- One row per scheduled (or manual backfill) run
CREATE TABLE fetch_runs (
  run_id        BIGSERIAL PRIMARY KEY,
  window_start  TIMESTAMPTZ NOT NULL,
  window_end    TIMESTAMPTZ NOT NULL,
  status        VARCHAR(16) NOT NULL,            -- FETCHING, CLASSIFYING, AGGREGATING, DONE, FAILED
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (window_start, window_end)              -- scheduler can't create the same run twice
);

-- One task per company per run: the resumable checkpoint
CREATE TABLE fetch_tasks (
  run_id          BIGINT REFERENCES fetch_runs(run_id),
  company_id      INT    REFERENCES companies(company_id),
  status          VARCHAR(16) NOT NULL,          -- PENDING, RUNNING, DONE, FAILED
  next_token      TEXT,                          -- Twitter pagination cursor; resume point
  tweets_fetched  INT NOT NULL DEFAULT 0,
  PRIMARY KEY (run_id, company_id)
);

-- Each tweet stored once, whatever company or run found it
CREATE TABLE tweets (
  tweet_id     BIGINT PRIMARY KEY,               -- Twitter's id: our dedupe key
  author_id    BIGINT NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL,             -- when it was posted (event time)
  lang         VARCHAR(8),
  text         TEXT NOT NULL,
  raw_s3_key   TEXT NOT NULL,                    -- the page of raw JSON it came from
  is_spam      BOOLEAN NOT NULL DEFAULT FALSE
);                                               -- partitioned by created_at, monthly

-- Which companies a tweet is about (many-to-many)
CREATE TABLE tweet_companies (
  tweet_id     BIGINT REFERENCES tweets(tweet_id),
  company_id   INT    REFERENCES companies(company_id),
  created_at   TIMESTAMPTZ NOT NULL,             -- copied from tweets for the index below
  match_type   VARCHAR(12) NOT NULL,             -- CASHTAG, NAME, HASHTAG
  relevance    REAL NOT NULL,                    -- 0..1 from the relevance filter
  PRIMARY KEY (tweet_id, company_id)
);
CREATE INDEX ON tweet_companies (company_id, created_at);  -- aggregation + drill-down

-- The label, per company (target-dependent) and per model version
CREATE TABLE tweet_sentiment (
  tweet_id       BIGINT,
  company_id     INT,
  model_version  VARCHAR(32),
  label          VARCHAR(8) NOT NULL,            -- POSITIVE, NEGATIVE, NEUTRAL
  confidence     REAL NOT NULL,                  -- max softmax probability
  PRIMARY KEY (tweet_id, company_id, model_version),
  FOREIGN KEY (tweet_id, company_id) REFERENCES tweet_companies
);

-- What the graph reads: one row per company per day per model
CREATE TABLE daily_sentiment (
  company_id     INT,
  day            DATE,
  model_version  VARCHAR(32),
  positive       INT NOT NULL,
  negative       INT NOT NULL,
  neutral        INT NOT NULL,
  computed_at    TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (company_id, model_version, day)   -- range scan: one company, from..to
);

CREATE TABLE models (
  model_version  VARCHAR(32) PRIMARY KEY,        -- 'finbert-tw-2026-09'
  eval_f1        REAL,                           -- on the labeled golden set
  is_active      BOOLEAN NOT NULL DEFAULT FALSE  -- exactly one active, the graph uses it
);
```

**Relationships:** a company has many `tweet_companies`; a tweet can belong to several companies; each (tweet, company) pair gets one `tweet_sentiment` row per model version; `daily_sentiment` is derived from `tweet_sentiment` and can always be rebuilt.

**Why sentiment is per (tweet, company) and not per tweet:** *"Dumping $TSLA, loading up on $F"* is negative for Tesla and positive for Ford. A single label per tweet would put the wrong point on one of the two graphs.

**Why `model_version` is in the keys:** when a better model ships, we re-label into new rows, compare, then flip `is_active`. The graph never mixes two models, and rollback is a flag change.

## 4. API Design (≈3 min)

*"The pipeline has no public write API; it's driven by a scheduler. Users only read: find a company, get its series, and optionally see example tweets behind a point."*

**Search tracked companies** (to fill the company picker)

```
GET /v1/companies?q=app
200 OK
{"companies": [{"ticker": "AAPL", "name": "Apple Inc."},
               {"ticker": "APP",  "name": "AppLovin Corp."}]}
```

**Sentiment series for the graph** (the main endpoint; Q21's "given period of time")

```
GET /v1/companies/AAPL/sentiment?from=2026-09-01&to=2026-09-28&granularity=day
200 OK
{
  "ticker": "AAPL",
  "model_version": "finbert-tw-2026-09",
  "data_through": "2026-09-26T00:00:00Z",      // end of the last completed run
  "points": [
    {"date": "2026-09-01", "positive": 4120, "negative": 1893, "neutral": 9310,
     "net_score": 0.37},                        // (pos - neg) / (pos + neg)
    {"date": "2026-09-02", "positive": 3877, "negative": 2544, "neutral": 8702,
     "net_score": 0.21},
    ...
  ]
}
```
- `granularity` = `day` (default), `week` or `month`. Week and month are summed from daily rows on the fly (at most a few hundred rows).
- Status codes: 200; 400 if `from > to` or the range exceeds the retention period; 404 unknown ticker; 401 not logged in.
- `data_through` tells the chart where data ends, so the last 5 days show as "not yet fetched" instead of a misleading drop to zero.

**Example tweets behind a point** (drill-down; lets a user check the labels, which builds trust in accuracy)

```
GET /v1/companies/AAPL/tweets?date=2026-09-02&label=NEGATIVE&limit=20
200 OK
{"tweets": [{"tweet_id": "1839...", "text": "iPhone battery is a joke this year",
             "label": "NEGATIVE", "confidence": 0.94}, ...],
 "next_cursor": "..."}
```

**Internal / admin only:** `POST /v1/admin/runs {"window_start": ..., "window_end": ...}` starts a backfill or a manual run (201, or 409 if that window already exists). `PUT /v1/admin/companies/{ticker}` edits the search query.

**Why no WebSockets:** data changes once every 5 days. Plain REST with HTTP caching (`Cache-Control` until the next run) is the right tool.

## 5. High-Level Design (≈13 min)

*"Five stages, each writing a durable result before the next starts: fetch, attribute, classify, aggregate, serve. Every stage can be retried because every write is keyed on the tweet id."*

**The naive version:** a cron script calls the search API for each company, runs a sentiment library on each tweet, and increments counters in a table. It works on day one, but a crash halfway loses the page cursor, a rerun double-counts, "Apple pie" counts for Apple, and you can't re-label when the model improves. Each fix below addresses one of those.

```mermaid
flowchart LR
    SCH["Scheduler<br/>every 5 days"] --> RUN[("fetch_runs +<br/>fetch_tasks")]
    RUN --> Q1[["fetch queue<br/>1 task per company"]]
    Q1 --> F["Fetcher workers<br/>paginate, respect rate limits"]
    TW["Twitter API<br/>recent search"] <--> F
    F -- "raw pages" --> S3[("S3 raw JSON")]
    F -- "tweets, tweet_companies" --> PG[("PostgreSQL")]
    F --> Q2[["classify queue<br/>batches of tweet ids"]]
    Q2 --> C["Classifier workers<br/>relevance filter + sentiment model (GPU)"]
    C -- "tweet_sentiment" --> PG
    C --> AGG["Aggregator<br/>GROUP BY company, day"]
    AGG -- "daily_sentiment" --> PG
    U["Browser chart"] --> API["Sentiment API"]
    API --> CACHE[("Redis cache")]
    API --> PG
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Scheduler** | Every 5 days, creates a `fetch_runs` row for `[last window_end, now)` and one `fetch_tasks` row per active company; enqueues the tasks. The UNIQUE window stops a double start. | writes `fetch_runs`, `fetch_tasks` |
| **Fetcher workers** | Take a task, call recent search with the company's `search_query` and time window, page through results, write each raw page to S3, upsert tweets, save `next_token` after each page. Enqueue new tweet ids for classification. | reads `companies`; writes S3, `tweets`, `tweet_companies`, `fetch_tasks` |
| **Classifier workers** | Take a batch of (tweet, company) pairs; drop spam and irrelevant matches; run the sentiment model on GPU in batches of ~256; write labels. | reads `tweets`, `tweet_companies`; writes `tweet_sentiment` |
| **Aggregator** | When the run's queue drains, recompute `daily_sentiment` for the days the run touched. | reads `tweet_sentiment`; writes `daily_sentiment` |
| **Sentiment API** | Serves the series and drill-down; caches responses until the next run. | reads `daily_sentiment`, `tweet_sentiment` |

### Workflow A: Scheduling and fetching

1. The scheduler wakes (cron, every 5 days). It reads the last successful run's `window_end` and inserts `fetch_runs(window_start = that, window_end = now, status = FETCHING)`. Because the window is contiguous with the last one, no time gap is ever skipped.
2. It inserts one `fetch_tasks` row per active company (`status = PENDING`) and puts `(run_id, company_id)` on the fetch queue.
3. A fetcher takes a task, sets `RUNNING`, and calls `GET /2/tweets/search/recent?query=<search_query>&start_time=...&end_time=...&max_results=100&next_token=<saved token>`.
4. For each page: write the raw JSON to `s3://raw/run=42/AAPL/page-0017.json`; `INSERT INTO tweets ... ON CONFLICT (tweet_id) DO NOTHING`; `INSERT INTO tweet_companies ... ON CONFLICT DO NOTHING`; then **in the same transaction** update `fetch_tasks.next_token` and `tweets_fetched`. Only after commit does it enqueue the page's (tweet_id, company_id) pairs for classification.
5. On `429 Too Many Requests` the fetcher sleeps until the `x-rate-limit-reset` time and continues from `next_token`. A global token bucket in Redis keeps all fetchers together under the app's quota.
6. When there's no `next_token`, the task becomes `DONE`.

### Workflow B: Attributing tweets to companies (accuracy step 1)

The search query already finds candidates, but a match isn't proof of relevance:

1. **Cashtag match** (`$AAPL`): high precision, `relevance = 1.0`.
2. **Name or hashtag match** ("Apple", `#amazon`): ambiguous. A small relevance classifier (or rules with context words like "iPhone", "stock", "earnings" vs. "pie", "rainforest") scores it. Below 0.6 the pair is marked irrelevant and not classified.
3. **Spam and bots:** drop tweets from accounts flagged by simple signals (account age, posting rate, identical text posted by many accounts). Near-duplicate texts are counted once per author per day.
4. **Retweets:** excluded in the query (`-is:retweet`), so each opinion is counted once, not amplified. Quote tweets are kept, since they add new text.

### Workflow C: Classifying sentiment (accuracy step 2)

1. A classifier worker pulls a batch of (tweet_id, company_id) pairs and loads their texts.
2. Preprocess: normalize URLs and @mentions to placeholders, keep emojis (they carry sentiment), and **mark the target company** in the text (e.g. replace `$TSLA` with `<target>`) so the model judges sentiment toward that company.
3. Run the active model (a transformer fine-tuned on labeled financial tweets) on the GPU; output probabilities for POSITIVE / NEGATIVE / NEUTRAL.
4. If the top probability is below a threshold (say 0.6), store it as NEUTRAL. A low-confidence guess would add noise to the graph.
5. `INSERT INTO tweet_sentiment ... ON CONFLICT (tweet_id, company_id, model_version) DO NOTHING`, then ack the queue message. A crash before the ack means the batch is redelivered, and the insert ignores what's already there.

### Workflow D: Aggregating for the graph

1. When every fetch task is `DONE` and the classify queue for the run is empty, the run moves to `AGGREGATING`.
2. The aggregator **recomputes** (not increments) each affected day. Tweets are bucketed by `created_at`, the day they were posted, not the day we fetched them:

```sql
INSERT INTO daily_sentiment (company_id, day, model_version, positive, negative, neutral, computed_at)
SELECT tc.company_id,
       date_trunc('day', tc.created_at)::date,
       s.model_version,
       COUNT(*) FILTER (WHERE s.label = 'POSITIVE'),
       COUNT(*) FILTER (WHERE s.label = 'NEGATIVE'),
       COUNT(*) FILTER (WHERE s.label = 'NEUTRAL'),
       now()
FROM tweet_companies tc
JOIN tweet_sentiment s USING (tweet_id, company_id)
WHERE tc.created_at >= :window_start AND tc.created_at < :window_end
  AND tc.relevance >= 0.6
  AND s.model_version = :active_model
GROUP BY 1, 2, 3
ON CONFLICT (company_id, model_version, day)
DO UPDATE SET positive = EXCLUDED.positive, negative = EXCLUDED.negative,
              neutral = EXCLUDED.neutral, computed_at = EXCLUDED.computed_at;
```
3. Because it's a full recompute of the window, running it twice gives the same answer. Then the run is `DONE` and the API cache for those companies is cleared.

### Workflow E: Showing the graph

1. The user picks AAPL and a range; the browser calls `GET /v1/companies/AAPL/sentiment?from&to`.
2. The API checks Redis (key = ticker + range + active model). On a miss it runs `SELECT day, positive, negative, neutral FROM daily_sentiment WHERE company_id = 1 AND model_version = :active AND day BETWEEN :from AND :to ORDER BY day` (a primary-key range scan, at most a few hundred rows), computes `net_score`, and caches until the next run.
3. The chart draws positive and negative per day (stacked bars or two lines) and the net score as a line. Clicking a bar calls the drill-down endpoint for example tweets.

### Flow diagram (end to end)

```mermaid
sequenceDiagram
    autonumber
    participant S as Scheduler
    participant F as Fetcher
    participant T as Twitter API
    participant DB as Postgres
    participant C as Classifier (GPU)
    participant A as Aggregator
    participant U as Chart
    S->>DB: INSERT fetch_run [Sep 21, Sep 26) + 500 tasks
    S->>F: task (run 42, AAPL)
    F->>T: search recent $AAPL, start..end
    T-->>F: 100 tweets + next_token
    F->>DB: upsert tweets, tweet_companies, save next_token (one txn)
    F->>C: enqueue 100 (tweet, AAPL) pairs
    C->>C: relevance filter, spam filter, model
    C->>DB: INSERT tweet_sentiment ON CONFLICT DO NOTHING
    Note over A: all tasks DONE, queue empty
    A->>DB: recompute daily_sentiment for Sep 21..25
    U->>DB: GET sentiment AAPL Sep 1..28 (via API + cache)
```

## 6. Deep Dive: Accuracy, Reliability, Bottlenecks (≈15 min)

*"Throughput is easy here. The hard parts are getting the right number on the graph and never losing a window of tweets. I'll spend most of the time on those."*

### 6.1 Is the tweet really about the company? (relevance)

- **Problem:** company names are ordinary words: Apple, Amazon, Target, Oracle, Shell, Meta. Name matches without a filter would flood the Target graph with tweets about "my target weight".
- **Solution:** prefer cashtags; use names only with a relevance classifier (or context rules for a v1) and store the score in `tweet_companies.relevance`. The threshold is applied at aggregation time, so tuning it is a re-aggregation, not a re-fetch.
- **Why it fits:** attribution errors are the biggest source of wrong graphs for ambiguous names, bigger than label errors.
- **Trade-off:** cashtag-only is very precise but misses casual customer opinions ("my new iPhone is great") that don't use `$AAPL`. The relevance filter recovers them at the cost of some errors. I'd let the interviewer choose: investor sentiment → cashtags; consumer sentiment → names too.

### 6.2 Getting the label right (the model)

- **Problem:** generic sentiment tools misread finance and Twitter language. "Short $TSLA" is negative; "this stock is sick 🚀" is positive; sarcasm ("great, another recall 🙃") flips polarity.
- **Solution:** a transformer fine-tuned on **labeled financial tweets**, with three classes, target-marked input (per company), and a confidence threshold that turns uncertain guesses into NEUTRAL.
- **Why it fits:** accuracy is the stated priority, and batch inference makes the GPU cost small: at ~1,000 tweets/s per GPU, 5M tweets take under 2 hours on one GPU.
- **Trade-off:** a lexicon like VADER needs no GPU and no training data and is explainable, but is maybe 60-70% accurate on finance tweets vs. ~85%+ for a fine-tuned model. An LLM with a prompt is another option: very good on sarcasm, but ~10-100× the cost per tweet. A reasonable middle: the fine-tuned model for everything, and an LLM only for the low-confidence slice.

### 6.3 Knowing (and keeping) the accuracy

You can't claim "prioritize accuracy" without measuring it:

1. **Golden set:** a few thousand tweets labeled by humans (two labelers each, disagreements resolved). Every model version is scored on it (per-class precision and recall, macro F1) and stored in `models.eval_f1`. A new model ships only if it beats the active one.
2. **Ongoing sampling:** each run, a random ~200 labels are sent for human review. If agreement drops, language has drifted (a new meme, a product name) and it's time to retrain; the reviewed tweets become new training data.
3. **Versioned re-labeling:** because raw tweets are kept, a new model re-labels history into new `tweet_sentiment` rows (a backfill job on the same classify queue). We compare both graphs, then flip `is_active`. The graph never mixes models, so a jump in the line is never an artifact of a model change.
4. **Honest display:** the chart shows the tweet count per day. A day with 12 tweets and "80% negative" is noise; the UI greys out days below a minimum sample size.

### 6.4 Never losing a window of tweets

- **Problem:** Twitter's recent search only reaches back about **7 days**. With a 5-day schedule, a run that fails and isn't retried within ~2 days loses those tweets permanently.
- **Solution:** resumable tasks (`next_token` saved per page in the same transaction as the tweets), automatic retries with backoff, contiguous windows (each run starts where the last one ended), and an **alert** if a run isn't `DONE` within 24 hours. Raw pages go to S3 before anything else, so a parsing or model bug never requires re-fetching.
- **Alternative:** run the fetch **daily** (or continuously) even though the question says 5 days, and publish the graph every 5 days. Same quota, much bigger safety margin. I'd suggest this to the interviewer as an improvement. With paid full-archive search access, missed windows could be backfilled any time.

### 6.5 Duplicates and idempotency

- The same tweet can be found by two company queries, by two overlapping runs, or redelivered by the queue. Every write is keyed: `tweets.tweet_id`, `tweet_companies (tweet_id, company_id)`, `tweet_sentiment (tweet_id, company_id, model_version)`, all with `ON CONFLICT DO NOTHING`.
- Aggregation **recomputes** days from the source rows rather than incrementing counters, so it's safe to run any number of times. Incrementing would be faster but not idempotent; at 500 companies × 5 days it's a cheap query, so recomputing wins.
- A tweet posted at 23:59 on Sep 25 and fetched in the next run still lands on Sep 25, because buckets use `created_at`.

### 6.6 Bottlenecks when things grow

- **API quota** is the first bottleneck, before any of our servers. More companies means more requests per run. Mitigations: combine several companies into one query with `OR` (fewer calls, then split locally), fetch daily to spread the load, or buy a higher tier / the filtered stream.
- **Classifier:** scales linearly with GPU workers on the queue; autoscale on queue depth during a run and scale to zero between runs.
- **Postgres:** `tweets` grows ~365M rows a year. Monthly partitions keep indexes small and let old raw text be dropped (the S3 copy and the aggregates remain). If analysts want ad-hoc slicing across all companies, move `tweet_sentiment` to a columnar store (ClickHouse, BigQuery); the graph keeps reading `daily_sentiment`.
- **Graph reads** are trivial: a few hundred rows by primary key, cached for 5 days.

## 7. Interviewer Follow-ups

**1. "Product wants the graph updated hourly, not every 5 days."**
*Testing:* batch vs. streaming, and whether the design adapts.
*Answer:* Switch fetching to the **filtered stream** (rules = each company's query), or run recent search hourly. The fetcher then pushes tweets continuously onto the classify queue; classification is unchanged. Aggregation becomes a recompute of the current hour/day every few minutes (still idempotent), and I'd add an `hourly_sentiment` table. The graph API gains `granularity=hour`. The stages and keys don't change, which is the point of making each stage idempotent.

**2. "A run crashes halfway through, or Twitter rate-limits you for hours. What happens?"**
*Testing:* failure recovery and data loss.
*Answer:* Each company task saved its `next_token` with every committed page, so a restarted worker continues from the last page. Rate limits just pause workers until the reset time. The danger is the ~7-day search limit, so a run not finished within 24h pages the on-call. Tweets already committed are never re-fetched or double-counted (PK on `tweet_id`). The graph keeps showing the last completed run, with `data_through` saying so.

**3. "One tweet mentions two companies with opposite sentiment."**
*Testing:* noticing the per-tweet vs. per-entity problem.
*Answer:* That's why sentiment is keyed by `(tweet_id, company_id)`. The model gets the text with the target company marked, once per company, so "dumping $TSLA, buying $F" yields NEGATIVE for Tesla and POSITIVE for Ford. It costs one extra inference per extra mention, which is small since most tweets mention one company.

**4. "How do you know your graph is accurate? Prove it."**
*Testing:* the Q21 requirement, measured rather than asserted.
*Answer:* A human-labeled golden set scores every model (precision/recall per class). Each run, a random sample is human-reviewed to catch drift. Relevance is measured the same way ("is this tweet about Apple Inc.?"). I'd also sanity-check against events: earnings misses and recalls should show negative spikes. And the UI shows sample sizes so users don't over-read small days.

**5. "You trained a better model. How do you roll it out without breaking the history?"**
*Testing:* reprocessing and versioning.
*Answer:* Raw tweets are in S3 and Postgres, so a backfill job enqueues all historical (tweet, company) pairs for the new model version; labels go into new rows, then `daily_sentiment` is rebuilt for that version. Compare the two series (and the golden-set scores), then flip `models.is_active`. The API always reads one version, so users never see a graph that's half old model, half new. Rollback is flipping the flag back.

**6. "Someone runs a bot campaign to make a company look bad."**
*Testing:* data quality against manipulation.
*Answer:* Spam filtering (account age, posting rate, identical text across many accounts), counting near-duplicate texts once, and capping how many tweets one author contributes per company per day. Beyond that, show the count of unique authors next to the tweet count, and flag days where volume jumps 10× with a small author set. Perfect bot detection is out of scope; limiting their weight is the practical defence.

**7. "Users want to compare 5 companies over the last 2 years."**
*Testing:* read-path scaling and aggregation.
*Answer:* 5 companies × 730 days = 3,650 rows of `daily_sentiment`, a primary-key range scan each. With `granularity=week` or `month` the API sums daily rows (or reads a monthly rollup table if we add one). Cache per (ticker, range, granularity). No change to the pipeline.

**8. "What if a tweet is deleted after we stored it?"**
*Testing:* awareness of platform rules and derived data.
*Answer:* The platform's terms require removing deleted content. A periodic compliance job checks stored tweet ids against the compliance endpoint and deletes the text (and S3 object). Whether the aggregate count changes is a product choice; I'd keep counts for past days (they're aggregates, not content) and note it. If counts must change, re-running aggregation for those days handles it because aggregation is a recompute.

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** a **scheduler** starts a run every 5 days with contiguous time windows and one resumable task per company. **Fetchers** page through Twitter's recent search, store raw pages in S3 and tweets in Postgres (deduped on `tweet_id`), and enqueue (tweet, company) pairs. **Classifier workers** filter irrelevant and spam matches, then run a fine-tuned, target-aware sentiment model on GPUs. An **aggregator** recomputes `daily_sentiment`, and a small **REST API** serves any date range to the chart.
- **Storage decisions:** S3 for raw JSON (replay and re-labeling); PostgreSQL for `tweets` (monthly partitions), `tweet_companies`, `tweet_sentiment` (keyed by tweet, company and model version) and the tiny `daily_sentiment` table the graph reads; a work queue between stages; Redis for response caching.
- **Critical data flow:** schedule → search (save `next_token` per page) → upsert tweets and company matches → relevance + spam filter → sentiment model → recompute daily counts → API → graph.
- **Main trade-offs:**
  1. **Batch every 5 days vs. streaming:** simpler, cheaper on quota, easy to make correct; data is up to 5 days old and the 7-day search limit makes failed runs risky (fetch daily to widen the margin).
  2. **Fine-tuned model vs. lexicon or LLM:** much better accuracy than a lexicon at an affordable batch GPU cost, far cheaper than an LLM for every tweet.
  3. **Recompute vs. increment aggregates:** slightly more work, but idempotent and correct under retries and re-labeling.
- **Biggest bottleneck / risk:** not throughput but **accuracy** (wrong attribution and wrong labels) and the **API quota and 7-day window**. Addressed by cashtag-first matching with a relevance filter, per-company labels, a measured golden set with versioned re-labeling, resumable fetch tasks and missed-run alerts.

---

## Learning Notes (concepts worth being able to explain)

- **Batch pipeline with idempotent stages:** each stage reads durable input and writes keyed output, so any stage can be retried or re-run. This is the batch cousin of Q6's "insert with a natural key" pattern.
- **Recompute vs. increment:** Q3 and Q7 increment counters because they're real time and store the Kafka offset with the state to stay exactly-once. Here data arrives in big batches, so recomputing a few days with `GROUP BY` is cheap and naturally idempotent. Say why you picked one or the other.
- **Event time:** bucket by `created_at` (when the tweet was posted), not when we fetched it; otherwise every run would create a fake spike on the fetch day.
- **Entity-level (target-dependent) sentiment:** sentiment toward a specific company, not of the whole tweet. It's the difference between a plausible and a correct design for multi-company tweets.
- **Precision vs. recall in attribution:** cashtags are high precision, low recall; names are high recall, low precision. The relevance threshold is the dial.
- **Confidence thresholds:** a classifier always outputs *some* label. Turning low-confidence outputs into NEUTRAL trades a little recall for a cleaner positive/negative signal, which is what "prioritize accuracy" asks for.
- **Model versioning and backfill:** keep raw inputs, key outputs by model version, switch versions atomically. The same idea as a blue/green deployment, applied to data.
- **Evaluation vocabulary:** golden set, precision/recall per class, macro F1, inter-annotator agreement, drift. You don't need ML depth in a system design interview, but you need to say how you'd measure accuracy.
- **Pagination tokens as checkpoints:** saving `next_token` in the same transaction as the page's data is the same "offset with state" trick as Q3/Q7, applied to an external API.
- **How to present it:** state the 5-day batch interpretation and the neutral class in the first minutes, draw the five stages, then spend the deep dive on accuracy (relevance, model, measurement) and on the 7-day window risk. Those are where this question differs from the earlier ones.
