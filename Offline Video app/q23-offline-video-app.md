# Q23. Mobile Video App with Offline Viewing

> **The question (from the PDF):** "Design a mobile application where users could watch videos with or without an internet connection, download videos, save videos to watch later and save the timestamp of videos they previously didn't finish watching so they can continue from where they left off at another time."

**Duplicates later in the PDF:** none. Q5 (shared notes, offline) is the closest relative: both are offline-first mobile apps that sync later. The difference is that here the heavy data (video) is read-only and the user data (progress, watch-later list) has a single natural owner, so simple last-writer-wins replaces Q5's CRDT merge. The comparison table is at the end of section 6.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min (streaming, downloads, user-state sync) · deep dive (offline-first client, resumable downloads, DRM licences and limits, progress sync at scale) 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"The question lists four things, so I'll design exactly those, and I'll treat 'with or without an internet connection' as the requirement that shapes everything else."*

1. **Watch videos online**: browse the catalog and stream a video with adaptive quality.
2. **Download videos** to the device (choose a quality) and **play them with no connection**.
3. **Watch later**: add or remove a video from a personal list; the list is visible offline too.
4. **Resume where I left off**: the app saves the playback position of unfinished videos and resumes from it later, **on the same or another device**, including positions saved while offline.

**Assumptions I'd state and confirm:**
- The catalog is **licensed content** published by the company (Netflix / Prime style), not user uploads. So there is a content ingest and transcoding pipeline, but I'll only sketch it. It also means downloads must be **protected (DRM) and time-limited**; the studios require it. If the interviewer says it's a YouTube-style app with user uploads, the upload pipeline grows and DRM may drop, but the offline design is unchanged.
- A user is signed in on a few devices (phone, tablet). Positions and the watch-later list are **per user**, shared across devices. **Downloads are per device.**
- Offline means "anything already on the device keeps working": downloaded videos, the watch-later list, resume positions. Streaming new videos obviously needs a connection.

*Out of scope:* search and recommendations, comments, user uploads, casting, parental controls.

## 2. Non-Functional Requirements

| Requirement | Target | Why it matters here |
|---|---|---|
| **Offline-first** | Every action on local data (play a download, save position, edit watch later) works with no network and never blocks on the server | That is the headline requirement. The server is a sync partner, not a dependency. |
| **Playback quality** | Start < 2 s online, rebuffering < 1% of watch time | Users judge a video app by this. It is a CDN and adaptive bitrate problem. |
| **Download reliability** | Downloads survive network drops, app kills and reboots, and resume without restarting | Mobile networks are flaky; a 1.5 GB download restarted from zero is a failed feature. |
| **Durability of user state** | A saved position or watch-later change is never lost, even if made offline | Losing your place is the main complaint this feature exists to prevent. |
| **Consistency** | Eventual across devices (seconds when online); the newest action wins | Two devices watching the same show is rare; "resume at the newer position" is the only rule that matters. |
| **Scalability** | Video bytes scale via CDN; state writes scale horizontally | Bandwidth is 99% of the cost; progress updates are the highest write rate. |
| **Content protection** | Downloaded files are encrypted, bound to the device, and expire | Licensing requirement; also caps per-account download counts. |

**Scale assumptions (to size things, confirm with the interviewer):**
- 50M users, **10M daily active**, ~1 hour watched per day; peak **~2M concurrent viewers**.
- Catalog ~100K titles; each in 5 renditions (240p to 1080p). A 1-hour episode is ~0.3 GB at 480p and ~1.5 GB at 1080p.
- Streaming peak 2M × 5 Mbps ≈ **10 Tbps**: only a CDN can serve that.
- Downloads: ~10% of viewing, ~3M downloads/day.
- Progress: if every viewer reported every 10 s that is 200K writes/s. With the client-side batching in section 6.4 it is **~40K writes/s at peak**, still the highest write rate in the system.

**Key trade-off:** I choose **availability over consistency** for user state. A device that is offline for a week must keep working and merge its changes afterwards; the price is that two devices can briefly disagree, which I resolve with last-writer-wins on the time the user actually acted.

---

## 3. Core Entities and Data Model (≈4 min)

*"There are two databases worth talking about: the one on the server and the one on the phone. The phone's is the source of truth for the UI; the server's is the source of truth across devices."*

### Server side

**Catalog (Postgres, read-heavy, cached).** Written only by the ingest pipeline.

```sql
CREATE TABLE videos (
  video_id      BIGINT PRIMARY KEY,
  title         TEXT NOT NULL,
  duration_sec  INT  NOT NULL,
  status        TEXT NOT NULL,          -- PROCESSING | PUBLISHED | WITHDRAWN
  downloadable  BOOLEAN NOT NULL,       -- licence allows offline?
  offline_window_days INT,              -- e.g. 30: how long a download may be kept
  published_at  TIMESTAMPTZ
);

CREATE TABLE video_renditions (
  video_id      BIGINT REFERENCES videos,
  rendition     TEXT,                   -- '1080p' | '720p' | '480p' | '360p' | '240p'
  bitrate_kbps  INT NOT NULL,
  size_bytes    BIGINT NOT NULL,        -- shown before download ("1.4 GB")
  manifest_path TEXT NOT NULL,          -- videos/{id}/{rendition}/index.m3u8
  segment_count INT NOT NULL,
  key_id        UUID NOT NULL,          -- DRM content key id (the key lives in the licence server)
  PRIMARY KEY (video_id, rendition)
);
```
The video bytes themselves are **4-second CMAF segments in object storage** (`videos/{id}/{rendition}/seg_00001.m4s`), encrypted once at ingest, and served through the CDN. The **same segments serve streaming and downloads**.

**User state (a wide-column store such as Cassandra or DynamoDB, partitioned by `user_id`).** High write rate, always accessed per user, no joins: a partitioned key-value store fits.

```sql
-- One row per (user, video) the user has started.
CREATE TABLE watch_progress (
  user_id       BIGINT,
  video_id      BIGINT,
  position_sec  INT NOT NULL,
  completed     BOOLEAN NOT NULL,       -- position > 95% of duration
  event_at      TIMESTAMP NOT NULL,     -- when the user was at this position (skew-corrected client time)
  device_id     UUID NOT NULL,
  server_updated_at TIMESTAMP NOT NULL, -- when the server stored it; used by the sync cursor
  PRIMARY KEY ((user_id), video_id)
);

-- Watch-later is a set with tombstones so an offline removal can win over an older add.
CREATE TABLE watch_later (
  user_id       BIGINT,
  video_id      BIGINT,
  in_list       BOOLEAN NOT NULL,       -- false = tombstone (removed)
  event_at      TIMESTAMP NOT NULL,
  server_updated_at TIMESTAMP NOT NULL,
  PRIMARY KEY ((user_id), video_id)
);
```

**Downloads and devices (Postgres, sharded by `user_id`).** Low volume, but needs transactions because it enforces limits.

```sql
CREATE TABLE devices (
  device_id     UUID PRIMARY KEY,
  user_id       BIGINT NOT NULL,
  platform      TEXT NOT NULL,          -- ios | android
  last_sync_at  TIMESTAMPTZ,
  UNIQUE (user_id, device_id)
);

CREATE TABLE downloads (
  download_id   UUID PRIMARY KEY,
  user_id       BIGINT NOT NULL,
  device_id     UUID   NOT NULL REFERENCES devices,
  video_id      BIGINT NOT NULL,
  rendition     TEXT   NOT NULL,
  status        TEXT   NOT NULL,        -- ACTIVE | DELETED | REVOKED
  licence_expires_at TIMESTAMPTZ NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL,
  UNIQUE (device_id, video_id)                       -- one copy per device
);
CREATE INDEX ON downloads (user_id) WHERE status = 'ACTIVE';  -- count for the per-account limit
CREATE INDEX ON downloads (video_id) WHERE status = 'ACTIVE'; -- find copies when a title is withdrawn
```

### Device side (SQLite in the app)

```sql
local_videos      (video_id PK, title, duration_sec, thumbnail_path, metadata_json)   -- cached metadata for offline UI
local_downloads   (video_id PK, rendition, status, segments_done, segment_count,
                   bytes_done, total_bytes, dir_path, licence_blob, licence_expires_at, first_played_at)
local_progress    (video_id PK, position_sec, completed, event_at, synced BOOLEAN)
local_watch_later (video_id PK, in_list, event_at, synced BOOLEAN)
outbox            (op_id PK, op_type, payload_json, created_at)    -- changes not yet acknowledged by the server
sync_state        (key PK, value)                                  -- last server cursor, clock offset
```

**Relationships:** a user has many devices; a device has many downloads; each download points at one rendition of one video. Progress and watch-later rows are keyed by (user, video) and are independent of devices. Downloads are device-scoped because a licence is bound to one device.

---

## 4. API Design (≈3 min)

All endpoints are authenticated with a user token plus an `X-Device-Id` header. Every write carries an `event_at` so the server can order writes that arrive late.

### Start playback (online)
`GET /v1/videos/{video_id}/playback`
*Why: one call gives the player everything it needs, including the resume position.*
```json
200 OK
{
  "manifest_url": "https://cdn.example.com/videos/42/master.m3u8?token=eyJ...&exp=1727540000",
  "licence_url": "https://drm.example.com/licence",
  "resume": { "position_sec": 1312, "event_at": "2026-09-27T21:04:10Z", "completed": false },
  "renditions": ["1080p", "720p", "480p", "360p", "240p"]
}
```
The manifest URL is a **signed CDN URL** (short expiry). Status codes: `200`, `403` (region or entitlement), `404`, `410` (withdrawn).

### Request a download
`POST /v1/downloads`
*Why: the server must check the licence rules and download limits and issue an offline licence before any bytes move.*
```json
{ "video_id": 42, "rendition": "720p" }

201 Created
{
  "download_id": "5b0c...",
  "manifest_url": "https://cdn.example.com/videos/42/720p/index.m3u8?token=...",
  "segment_count": 900,
  "total_bytes": 812000000,
  "licence": "<base64 persistent licence bound to this device>",
  "licence_expires_at": "2026-10-28T00:00:00Z",
  "playback_window_hours": 48
}
```
Status codes: `201`, `200` (already downloaded on this device: returns the same record, so retries are idempotent), `403 DOWNLOAD_NOT_ALLOWED` (licence forbids offline), `409 DOWNLOAD_LIMIT` (account already has 25 active downloads; body lists them so the user can delete one).

`DELETE /v1/downloads/{download_id}` frees a slot (called on delete, queued in the outbox if offline). `POST /v1/downloads/{download_id}/renew` extends an expiring licence while online.

### Save progress (batched)
`PUT /v1/me/progress`
*Why: batched because the client saves locally every few seconds and flushes in bulk.*
```json
{
  "client_now": "2026-09-28T09:15:02Z",
  "items": [
    { "video_id": 42, "position_sec": 1320, "completed": false, "event_at": "2026-09-28T09:14:58Z" },
    { "video_id": 77, "position_sec": 5400, "completed": true,  "event_at": "2026-09-27T18:02:11Z" }
  ]
}

200 OK
{ "results": [ { "video_id": 42, "applied": true }, { "video_id": 77, "applied": false, "current": { "position_sec": 610, "event_at": "2026-09-28T07:00:00Z" } } ] }
```
`applied: false` means the server already has a newer position, and returns it so the client can adopt it.

### Watch later
`PUT /v1/me/watch-later/{video_id}` with `{ "event_at": "..." }` to add; `DELETE /v1/me/watch-later/{video_id}?event_at=...` to remove. Both idempotent, `204`.

### Sync (pull everything that changed)
`GET /v1/me/sync?since=2026-09-28T08:00:00.123Z`
*Why: one call on app open and on reconnect brings the device up to date with changes made on other devices.*
```json
200 OK
{
  "progress":    [ { "video_id": 42, "position_sec": 1320, "completed": false, "event_at": "..." } ],
  "watch_later": [ { "video_id": 91, "in_list": true, "event_at": "..." } ],
  "downloads":   [ { "download_id": "5b0c...", "status": "REVOKED" } ],
  "cursor": "2026-09-28T09:15:03.004Z"
}
```

No WebSockets: nothing here needs server push. Cross-device resume only matters when you open a video, and the playback call returns the latest position at that moment. A silent push notification can trigger a sync for a revoked download, but it's optional.

---

## 5. High-Level Design (≈13 min)

*"There are three independent paths: video bytes (CDN), download licensing (small, transactional) and user state (high write rate, offline sync). I'll draw them separately on one picture and keep the phone in the middle, because the phone is where offline lives."*

```mermaid
flowchart LR
  subgraph Device["Mobile app"]
    UI[UI] --> LDB[(SQLite: progress, watch later, downloads, outbox)]
    Player[Player] --> LDB
    Player --> Files[(Encrypted segments on disk)]
    DM[Download Manager<br/>background task] --> Files
    DM --> LDB
    Sync[Sync Agent] --> LDB
  end

  Player -- stream segments --> CDN[CDN edge]
  DM -- download segments --> CDN
  CDN -- cache miss --> Shield[Origin shield] --> OS[(Object storage<br/>encrypted CMAF segments)]

  Player & Sync & DM --> GW[API Gateway<br/>auth, rate limit]
  GW --> PB[Playback Service]
  GW --> DL[Download Service]
  GW --> US[User State Service]
  PB --> Cat[(Catalog Postgres<br/>+ Redis cache)]
  PB --> US
  DL --> DDB[(Downloads Postgres<br/>sharded by user)]
  DL --> DRM[DRM Licence Server]
  Player -- online licence --> DRM
  US --> KV[(Cassandra: watch_progress,<br/>watch_later by user_id)]

  subgraph Ingest["Content ingest (offline pipeline)"]
    Src[Studio master] --> TC[Transcode + package<br/>+ encrypt workers] --> OS
    TC --> Cat
  end
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Mobile app: local DB** | Source of truth for the UI. Every user action writes here first. | SQLite tables in section 3 |
| **Mobile app: Player** | Plays from CDN (online) or local files (offline); saves position locally every 5 s. | writes `local_progress`, reads `local_downloads` |
| **Mobile app: Download Manager** | Background, resumable, segment-by-segment downloads; checks free space; Wi-Fi-only setting. | writes `local_downloads`, files on disk |
| **Mobile app: Sync Agent** | Pushes the outbox and pulls changes when online; corrects for clock skew. | reads/writes `outbox`, `sync_state` |
| **CDN + origin shield** | Serves all video bytes. The shield collapses many edge misses into one origin read. | reads object storage |
| **Playback Service** | Entitlement check, signs CDN URLs, adds the resume position. | reads catalog, `watch_progress` |
| **Download Service** | Enforces download rules and limits, gets an offline licence, tracks active downloads, revokes on withdrawal. | writes `downloads` |
| **DRM Licence Server** | Holds content keys; issues streaming licences and persistent, device-bound, expiring offline licences. | key store |
| **User State Service** | Stateless; applies progress and watch-later writes with last-writer-wins; serves `/sync`. | `watch_progress`, `watch_later` |
| **Ingest pipeline** | Transcodes each title into renditions, cuts 4 s CMAF segments, encrypts once, writes manifests and catalog rows. | object storage, catalog |

### Workflow A: stream a video online
1. User taps a video. App calls `GET /playback`. The Playback Service checks the catalog (`videos.status = PUBLISHED`, region), reads `watch_progress(user_id, video_id)`, and returns a signed manifest URL plus the resume position.
2. **The app compares the server's resume position with `local_progress`** and uses whichever has the newer `event_at` (the local one may not have synced yet).
3. The player fetches the master manifest, gets a streaming licence from the DRM server, then fetches 4 s segments from the CDN, **switching rendition by measured bandwidth (ABR)**. Popular titles are served entirely from edge caches.
4. While playing it writes `local_progress` every 5 s (see Workflow D).

### Workflow B: download a video
1. User picks a quality. The app shows the size from `video_renditions.size_bytes` and checks free disk space first (needs size + 10% margin).
2. `POST /downloads`. The Download Service, in one transaction: checks `videos.downloadable`, counts the user's `ACTIVE` downloads against the limit (say 25), inserts the `downloads` row (`UNIQUE(device_id, video_id)` makes a retry return the same row), asks the DRM server for a **persistent licence bound to this device** that expires at `now + offline_window_days`, and returns it with the rendition's manifest URL.
3. The app stores the licence in secure storage (Keychain / Keystore), inserts `local_downloads(status = QUEUED, segment_count, total_bytes)`, and also caches the title's metadata and thumbnail into `local_videos` so the offline screen can show it.
4. The **Download Manager** runs as an OS background task (iOS `AVAssetDownloadTask` / background `URLSession`, Android `WorkManager` with a foreground service). It downloads **segment by segment**, writes each file, checks its size and checksum from the manifest, and then does `segments_done = segments_done + 1` in SQLite. The segments stay encrypted on disk.
5. On network loss or app kill it stops; on restart it continues from `segments_done + 1`. Nothing already on disk is fetched again.
6. When `segments_done = segment_count`, it rewrites the manifest to point at local file paths and sets `status = COMPLETED`.

### Workflow C: watch offline
1. The downloads screen reads only SQLite (`local_downloads JOIN local_videos`): no network needed.
2. The player loads the local manifest. The DRM module on the device checks the stored licence: not expired, and if already started, still inside the playback window (48 h from `first_played_at`). It decrypts segments in the secure media pipeline, so the key never reaches app code.
3. Position is saved to `local_progress` every 5 s with `synced = false`, and an `outbox` row is added on pause, background or finish.
4. If the licence has expired, the app says "connect to renew". While online, the Sync Agent renews licences that expire within 3 days, so this rarely happens.

### Workflow D: save progress and sync (online or after being offline)
1. Player → `local_progress` every 5 s. This is the durable local save; it works with or without a network.
2. Sync Agent, when online, sends the unsynced rows in one `PUT /me/progress` **every 30 s while playing, and immediately on pause, app background, and finishing a video**. After a week offline it sends everything in one batch.
3. The client includes `client_now`. The server computes `offset = server_now - client_now` and adds it to each `event_at`, so a phone with a wrong clock doesn't win or lose every conflict.
4. User State Service does a **conditional write**: store the row only if the incoming `event_at` is newer than the stored one (a DynamoDB condition expression or a Cassandra lightweight transaction; section 6.4 shows a cheaper variant). It sets `server_updated_at = now`.
5. Response per item: `applied: true`, or `applied: false` with the newer server value, which the client adopts. The client marks rows `synced = true` and deletes the outbox entries.
6. Pull: `GET /me/sync?since=cursor` returns everything with `server_updated_at > cursor`. It is **one partition read** because every row is under the user's partition key, and a user has at most a few hundred rows (completed rows older than a year expire with a TTL). The client applies each change with the same rule: newer `event_at` wins.

### Workflow E: resume on another device
1. User paused episode 3 at 21:44 on the phone; the phone synced on pause.
2. Next day they open episode 3 on the tablet. `GET /playback` returns `position_sec = 2640`; the tablet's local row is older, so it resumes at 44:00 ("Resume from 44:00 / Start over").
3. If the phone had been offline, its position arrives when it next reconnects. It only overwrites the server if it is newer than anything the tablet saved since.

### Workflow F: watch later
1. Tap "Watch later": write `local_watch_later(video_id, in_list = true, event_at = now, synced = false)` and cache the title's metadata. The UI updates instantly.
2. Sync Agent sends `PUT /me/watch-later/{id}`; removal sends `DELETE` and becomes a **tombstone** (`in_list = false`), not a row delete, so an older "add" from another device that arrives later cannot bring it back.
3. The list screen reads from SQLite; on app open `/sync` merges changes from other devices.

---

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

### 6.1 Offline-first client: local database first, outbox for everything else
**Problem.** If the UI waits for the server, the app breaks in a tunnel, on a plane or on bad hotel Wi-Fi, which is exactly when people watch downloaded videos.

**Solution.** Every user action is a local SQLite transaction: update the table and insert an `outbox` row, **in the same transaction**. The UI reads only SQLite. The Sync Agent is the only component that talks to the user-state APIs; it drains the outbox in order with retries and exponential backoff, triggered by connectivity changes, app open, and a periodic background task. Each outbox op carries an `op_id`, so a retry after a timeout is harmless: the server writes are idempotent anyway (same `event_at` = no change).

**Why it fits.** Users see instant responses, offline and online behave the same, and there is one code path to test instead of two.

**Trade-offs.** The server is briefly behind, and the client needs a merge rule for when pulled data disagrees with local data. Here that rule is trivial (next section).

**When I'd change it.** If users edited shared, rich data offline (Q5 notes), last-writer-wins would lose edits and I'd need CRDTs or operational transforms.

### 6.2 Conflict resolution: last-writer-wins on event time
**Problem.** The phone (offline) watched episode 3 to 20:00 yesterday evening. The tablet (online) watched it to 44:00 this morning. The phone reconnects. Which position is right?

**Solution.** Per (user, video), the value with the **latest `event_at`** wins: the time the user was actually at that position, not the time the server received it. The tablet's 44:00 is newer, so the phone's late upload is rejected and the phone adopts 44:00.

Details that matter:
- **Not "max position".** Rewatching from the start or rewinding is legitimate; max position would jump you to the end.
- **Clock skew.** Client clocks can be wrong by minutes or hours. The server corrects each batch by `server_now - client_now` measured at upload time. It is not perfect (the clock could change while offline), but it is enough for "which of two sessions was more recent", which are usually hours apart.
- **Completed titles.** `completed = true` when position > 95%. The next open offers "Start over" rather than resuming at the credits.
- **Watch later uses the same rule** with tombstones for removals.

**Why it fits.** The data is a single value per key, and the user is almost never on two devices at once. LWW is simple, stateless and commutative: applying writes in any order gives the same result.

**Limitation.** Two truly simultaneous sessions (kids watching the same show on two tablets on one account) leave one of them with the other's position. Netflix solves this with profiles, not merging: I'd add a `profile_id` to the keys.

### 6.3 Downloads: resumable, background, space-aware
**Problem.** A 1 GB download over mobile data will be interrupted. The OS kills apps in the background. Storage fills up.

**Solution.**
- **Download the same encrypted segments used for streaming.** No second asset pipeline, and segments are already in CDN caches. Each 4 s segment (~0.5–2 MB) is the **unit of resumption**: progress is `segments_done`, so an interruption costs at most one segment. (The alternative, one large MP4 per rendition with HTTP range requests, also resumes by byte offset; I prefer segments because they are already packaged and cached.)
- **Parallelism of 3–4 segments** at a time to fill the pipe, in order so partial downloads can start playing.
- **OS-managed background transfer** so the download continues after the app is backgrounded or killed, and on Android survives a reboot.
- **Pre-flight checks**: free space, Wi-Fi-only preference, battery saver. If space runs out mid-download, the manager pauses with a clear state instead of failing silently.
- **Integrity**: size and checksum per segment; a corrupt file is re-fetched.
- **Download URLs expire.** Signed URLs last a few hours; on `403` the manager asks the Download Service for fresh ones for the same `download_id` and continues.

**Why it fits.** Downloads become boring: interruptions only delay them. The state machine is small: `QUEUED → DOWNLOADING ⇄ PAUSED → COMPLETED`, plus `FAILED` (retries exhausted) and `EXPIRED` / `REVOKED`.

**Load.** 3M downloads/day at ~0.8 GB is ~2.4 PB/day. That is about a quarter of streaming volume, served by the same CDN. I'd suggest "download overnight on Wi-Fi" defaults and let downloads use lower CDN priority than live playback.

### 6.4 Progress writes at scale
**Problem.** 2M concurrent viewers. Sending a position every 5 s would be 400K writes/s for data that is overwritten seconds later.

**Solution.**
- **Write locally every 5 s, upload every 30 s while playing plus on pause, background and finish.** Nobody minds losing 30 s of position on a crash, and the pause/background event covers the normal case. Peak: 2M / 30 s ≈ **70K/s**, and many sessions are paused or buffering, so ~40K/s in practice.
- **Partition by `user_id`** in Cassandra/DynamoDB. Writes are spread across all nodes; there is no hot key because each user writes only their own rows, and one user writes at most once every 30 s.
- **Avoid a read-before-write on every update.** Cassandra lightweight transactions (Paxos) are expensive at 40K/s. Instead I use the write timestamp: Cassandra resolves concurrent writes by the cell's write timestamp, so I write with `USING TIMESTAMP <event_at in microseconds>`. The newest `event_at` wins automatically on every replica, with no read. DynamoDB would use a condition expression `event_at < :new`, which is a single conditional write.
- **Premieres.** A big release can double concurrency. The store scales by adding nodes; the API is stateless. If the store is overloaded, the client keeps its local copy and backs off (the outbox), so the worst case is delayed sync, never lost progress.

**Trade-off.** A 30 s window means cross-device resume can be up to 30 s behind if the first device crashes instead of pausing. That is acceptable. If the interviewer wants tighter, lower the interval for the active session only.

### 6.5 DRM, offline licences and download limits
**Problem.** The studio licence says: downloads must be encrypted, usable only on the device that downloaded them, deleted after 30 days (48 h after first play), and at most 25 per account. The app is offline, so the server can't check at play time.

**Solution.**
- **Encrypt once at ingest** (CENC, AES-128 per title key). The key lives only in the licence server.
- **Offline licence** = content key encrypted to the device's hardware DRM module (FairPlay on iOS, Widevine L1 on Android), plus expiry and playback window. The device's DRM module enforces the dates using a secure clock, so changing the phone's time doesn't extend it. A copied file on another device is useless.
- **Limit check is a transaction** in the Download Service: `SELECT count(*) ... WHERE user_id = ? AND status = 'ACTIVE' FOR UPDATE` on the user's row (or a `download_count` column with a check), then insert. Without it, two devices requesting at the same second could both pass at 24 and end at 26. Sharding downloads by `user_id` keeps the whole check in one shard.
- **Slots are freed** when the app deletes a download (outbox → `DELETE /downloads`), or when the licence expires (a daily job marks `ACTIVE` rows past `licence_expires_at` as `DELETED`).
- **Withdrawn titles.** When a title leaves the catalog, the Download Service marks its active downloads `REVOKED` (using the `video_id` index). Devices learn it on their next `/sync` and delete the files; a silent push speeds this up. An offline device keeps playing until it reconnects or the licence expires. That is the accepted gap, and the licence expiry bounds it.

**Trade-off.** Hardware DRM excludes some older Android devices (Widevine L3 only): they get lower quality or no downloads. That is a business rule, but worth naming.

### 6.6 Streaming delivery
**Problem.** 10 Tbps at peak, and start-up under 2 s globally.

**Solution.** CDN edges serve everything; an **origin shield** tier in front of object storage turns thousands of edge misses for a new release into one origin read. Segments are immutable and named by content, so they cache forever; manifests have short TTLs. The player starts on a low rendition for fast first frame and moves up via ABR. For very large catalogs the long tail is fetched from origin on demand; for premieres I **pre-warm** edges with the first minutes of every rendition.

**Trade-off.** Signing URLs per session prevents hotlinking but must not break cache hits: the token goes in a query parameter that the CDN validates and excludes from the cache key.

### 6.7 How this compares with Q5 (offline notes)

| | Q5 shared notes | Q23 offline video |
|---|---|---|
| What is offline | User-edited documents | Read-only video + tiny user state |
| Who writes | Many users edit the same note | One user, occasionally two devices |
| Merge rule | CRDT: keep both edits | Last-writer-wins on event time |
| Heavy data | Small text | GBs of video, CDN-delivered, DRM-protected |
| Shared pattern | Local DB as source of truth, outbox, `/sync?since=` pull | Same |

---

## 7. Interviewer Follow-ups

**1. "The network drops at 60% of a 1.5 GB download and the user swipes the app away."**
*Testing:* resumability and OS constraints.
*Answer:* The download runs as an OS background transfer, so swiping the app away doesn't stop it on iOS; on Android WorkManager reschedules it. Either way progress is `segments_done` in SQLite, written after each verified segment, so on restart the manager lists the missing segments and fetches only those. At most one partial segment (~1 MB) is re-downloaded. If the signed URLs expired meanwhile, it gets fresh ones for the same `download_id`; no new licence and no new limit check.

**2. "Phone offline for a week watched episode 3 to 20:00. Tablet watched it to 44:00 yesterday. The phone comes online. What happens?"**
*Testing:* conflict resolution.
*Answer:* The phone's upload carries `event_at` from a week ago. The server's row has yesterday's `event_at`, so the phone's write is not applied (Cassandra's timestamp resolution drops it). The response or the next `/sync` returns 44:00 and the phone adopts it. If instead the phone's session were the more recent one, it would win. I'd mention that "max position" is the wrong rule because it breaks rewatching.

**3. "The phone's clock is set two days ahead."**
*Testing:* whether LWW on client time was thought through.
*Answer:* Each batch includes `client_now`; the server adds `server_now - client_now` to every `event_at` in the batch, so a phone two days fast is corrected on upload. The residual risk is a clock changed while offline, between the event and the upload; I accept it because sessions that compete are usually hours apart. For licences the phone clock doesn't matter at all: the DRM module uses a secure clock.

**4. "A studio pulls a title tomorrow. 200K users have it downloaded."**
*Testing:* revocation against offline devices.
*Answer:* The catalog marks it `WITHDRAWN`; the Download Service marks the 200K `downloads` rows `REVOKED` in batches using the `video_id` index and sends silent pushes. Each device on its next sync deletes the files and licence. Devices that stay offline keep playing until the licence expires, at most `offline_window_days`. The licence expiry is the guarantee; revocation is the fast path. If the contract demanded faster removal, I'd shorten the offline window for that studio's titles, trading user convenience.

**5. "A huge premiere: 5M people press play at 8 pm."**
*Testing:* where the bottleneck is.
*Answer:* Video bytes: pre-warm edge caches with the first segments of every rendition, and the origin shield means object storage sees each segment once per shield region. `GET /playback` is a cached catalog read plus one progress row, stateless and horizontally scaled. The licence server gets 5M requests in minutes, so it's scaled out and the keys cached in memory. Progress writes come 30 s later at 5M/30 ≈ 170K/s, which means adding Cassandra nodes ahead of time; if they lag, clients keep progress locally and retry, so nothing is lost.

**6. "Users complain downloads eat their storage and data plan."**
*Testing:* product-level trade-offs on the client.
*Answer:* Offer quality choice with sizes shown, default to 480p on phones (~0.3 GB/hour), Wi-Fi-only default, and auto-delete completed downloads after they are watched (user setting). Show total space used on the downloads screen. Server side nothing changes: renditions already exist. A per-device storage cap setting is enforced by the Download Manager before starting.

**7. "Product wants 'smart downloads': automatically download the next episode and the watch-later list."**
*Testing:* a requirement change on top of the design.
*Answer:* It's a client-side policy on top of the existing Download Manager: when an episode finishes and the device is on Wi-Fi and charging, request the next episode; when a title is added to watch later, queue it with low priority. It goes through the same `POST /downloads`, so the licence limits still apply; auto-downloads get evicted first when a user-requested download needs the slot. The only server addition is maybe a "next episode" field in the catalog.

**8. "Why Cassandra for progress but Postgres for downloads?"**
*Testing:* justification of storage choices.
*Answer:* Progress is ~40K writes/s of last-value-wins data, always read by user, and needs no transactions: a partitioned wide-column store with timestamp-based conflict resolution fits exactly. Downloads are ~35 writes/s but must enforce "at most 25 per account" under concurrent requests, which needs a transaction and a count; Postgres sharded by `user_id` does that in one shard. Using one store for both would mean either paying Paxos on every progress write or losing the limit guarantee.

---

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** an **offline-first mobile app** (SQLite as the UI's source of truth, an outbox, a Sync Agent, a background Download Manager, a DRM-aware player) talking to three backend paths: a **CDN with origin shield** for all video bytes, a **Download Service + DRM Licence Server** that enforces download rules and issues device-bound offline licences, and a stateless **User State Service** for resume positions and watch later.
- **Storage decisions:** encrypted 4 s CMAF segments in **object storage**, used for both streaming and downloads; **Postgres** catalog (cached); **Cassandra/DynamoDB** partitioned by `user_id` for `watch_progress` and `watch_later`; **Postgres sharded by user** for `downloads` because limits need transactions; on the device, SQLite plus encrypted segment files.
- **Critical data flows:** play → `/playback` (signed URL + resume position) → CDN segments. Download → licence + limit check → segment-by-segment resumable fetch → local manifest. Position → SQLite every 5 s → batched upload (30 s, on pause) → LWW write by `event_at` → other devices get it on `/playback` or `/sync`.
- **Main trade-offs:**
  1. **Availability over consistency for user state**, resolved by last-writer-wins on event time (with clock-skew correction), not max position and not CRDTs.
  2. **Reuse streaming segments for downloads:** one pipeline and warm caches, at the cost of many small files per download instead of one.
  3. **Offline licences with expiry** instead of online checks: works offline, but revocation only lands when the device reconnects or the licence expires.
- **Biggest bottleneck:** bandwidth (10 Tbps), solved by the CDN, origin shield and pre-warming. The second is the progress write rate, solved by client-side batching and a partitioned store with read-free timestamp resolution.

---

## Learning Notes (concepts worth being able to explain)

- **Offline-first / local-first.** The app's own database is what the UI reads and writes; the network is used to sync, never to wait on. The outbox (write the change and the "to send" record in one local transaction) is the client-side twin of the server-side transactional outbox from Q9 and Q18.
- **HLS / DASH and CMAF segments.** A video is cut into small segments per quality level, listed in a manifest. The player picks the quality per segment (adaptive bitrate). Because segments are small immutable files, they cache perfectly in a CDN and make downloads resumable.
- **Origin shield.** A middle cache layer between edges and origin, so a cache miss at 200 edges becomes one origin fetch.
- **DRM in one sentence.** Content is encrypted with a key; a licence server gives the key only to a trusted hardware module on the device, wrapped with rules (expiry, device binding). Offline playback works because the licence is stored and enforced on the device.
- **Last-writer-wins and clock skew.** LWW is only as good as its clock. Use the time the user acted, correct device clocks with the server's time at upload, and accept the small residual risk for low-stakes data like a resume position.
- **Cassandra write timestamps.** Every cell carries a write timestamp and the highest wins on read and repair. Supplying `USING TIMESTAMP` from the event time turns that built-in rule into your conflict resolution, with no read-before-write.
- **Tombstones.** Delete by writing "removed at time T" rather than removing the row, so an older "add" arriving later cannot resurrect it.
- **Compared with earlier questions:** Q5 syncs user-edited documents and needs CRDTs; Q9 syncs large user files with content-addressed blocks and conflict copies; Q23 syncs read-only media plus tiny per-user state, so the interesting parts are the download manager, licences and write volume, not merging.
