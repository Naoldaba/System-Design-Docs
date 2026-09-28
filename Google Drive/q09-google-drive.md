# Q9. Design Google Drive

# https://claude.ai/code/project/chan_01Lpa4WSvxiqSsfFtfhm4Afh?thread=cmsg_01Lpa4WSvxiqSsfFtfhm4AfhGMqK98ieorgEpzfWdSJCT9

> **The question (from the PDF):** Design Google Drive.

**Duplicates of this question in the PDF:** none. The note apps (Q5, Q10 to Q13) and the offline video app (Q23) touch similar ideas (sharing, offline), but they are different systems. See "How this differs from Q5" at the end of section 8 in case an interviewer compares them.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min · deep dive 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"The question is one line, so I'll scope it first. Google Drive is a file store: upload, download, organize in folders, share, and keep every device in sync. Docs-style live editing is a separate product that sits on top of it, so I'll leave it out."*

1. **Upload a file** of any type and size (up to, say, 50 GB), into a folder.
2. **Download a file** (the latest version, or an older version).
3. **Organize files in folders:** create, list, rename, move, delete (to trash).
4. **Share a file or folder** with other users as **viewer** or **editor**; a folder share applies to everything inside it. Users see a "Shared with me" list.
5. **Sync across devices:** when a file changes on one device (or is changed by a collaborator), every other device of every user with access sees it, including after being offline.

**Assumptions I'd state out loud:**

- **Scale:** ~100M users, ~20M daily active. Average user stores ~2 GB (15 GB quota), so ~200 PB of logical data. Roughly 10 file writes per active user per day → **~200M uploads/day ≈ 2,500/s average, ~8,000/s peak**. Metadata reads (list folder, check changes) are 10 to 50× more than writes.
- **Files are opaque blobs.** We never merge the contents of two versions. That is the key difference from Q5.
- **Versioning:** keep old versions for 30 days (or the last 100), so a user can restore.
- **Out of scope:** full-text search, previews/thumbnails, comments, real-time co-editing, virus scanning (each is mentioned once in follow-ups).

## 2. Non-Functional Requirements

| Requirement | Why it matters here |
|---|---|
| **Durability** (the top priority) | Losing a user's file is the one unforgivable failure. Blobs need ~11 nines: replicated or erasure-coded storage, plus a second region. |
| **Reliable large transfers** | A 10 GB upload on hotel Wi-Fi must survive disconnects without restarting from zero. |
| **Consistency of metadata** | After an upload commits, every device must see the same folder tree and the same current version. Metadata needs **strong consistency** (ACID transactions); blob storage can be simpler because blobs are immutable. |
| **Availability** | Reads (download, list) should keep working even if parts of the write path are degraded. |
| **Sync latency** | A change should reach other online devices within a few seconds. Not millisecond real time. |
| **Scalability** | Petabytes of blobs and hundreds of billions of metadata rows; the two scale very differently, so they are stored separately. |
| **Bandwidth efficiency** | Editing 1 MB inside a 2 GB file shouldn't re-upload 2 GB. |

**Key trade-off: consistency vs. availability for metadata.** I choose strong consistency for the file tree and versions (a user must never see two "current" versions or a file in two folders), and accept that a metadata shard failover causes a few seconds of write unavailability. Blob storage is immutable, so it's trivially consistent and can be highly available.

**Second trade-off: sync freshness vs. load.** Devices get a lightweight "something changed" push and then pull the details. That gives seconds-level freshness without the server having to push full data to millions of connections.

## 3. Core Entities and Data Model (≈4 min)

*"Two worlds: small, strongly consistent metadata in a database, and huge, immutable blobs in object storage. The metadata points to the blobs."*

**The main idea: files are split into content-addressed blocks.** A file version is an ordered list of ~4 MB blocks, each named by its SHA-256 hash. That one choice gives resumable uploads (each block is retried on its own), parallel transfer, delta sync (only changed blocks move), and deduplication (the same block is stored once).

**Storage choices:**

- **Object storage** (S3 / GCS, erasure-coded, cross-region replicated) for blocks. Key = the block hash. Immutable, so no update races.
- **Relational database** (PostgreSQL, sharded; or Spanner/CockroachDB at Google scale) for metadata: files, versions, permissions, change journals. We need transactions across these tables ("new version + update current pointer + journal entry" must be atomic).
- **Redis** for hot caches (folder ancestors for permission checks, session data).
- **Kafka** to carry file-change events to the fan-out worker.

```sql
CREATE TABLE users (
  user_id      BIGINT PRIMARY KEY,
  email        VARCHAR(320) UNIQUE NOT NULL,
  quota_bytes  BIGINT NOT NULL,
  used_bytes   BIGINT NOT NULL DEFAULT 0,
  change_seq   BIGINT NOT NULL DEFAULT 0      -- last seq in this user's change journal
);

-- One row per file or folder (a folder is a file with is_folder = true)
CREATE TABLE files (
  file_id          UUID PRIMARY KEY,           -- first bits encode the shard
  owner_id         BIGINT NOT NULL REFERENCES users,
  parent_id        UUID REFERENCES files,      -- NULL = user's root
  name             VARCHAR(255) NOT NULL,
  is_folder        BOOLEAN NOT NULL,
  mime_type        VARCHAR(127),
  size_bytes       BIGINT,
  current_version  INT,                        -- NULL for folders
  status           VARCHAR(10) NOT NULL,       -- ACTIVE | TRASHED | DELETED
  modified_at      TIMESTAMPTZ NOT NULL,
  trashed_at       TIMESTAMPTZ
);
CREATE INDEX idx_files_children ON files (parent_id, status, name);   -- list a folder

-- Immutable: a new upload creates a new row, never edits an old one
CREATE TABLE file_versions (
  file_id       UUID REFERENCES files,
  version       INT,
  size_bytes    BIGINT NOT NULL,
  content_hash  CHAR(64) NOT NULL,            -- hash of the whole file (integrity)
  created_by    BIGINT NOT NULL,
  device_id     VARCHAR(64),
  created_at    TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (file_id, version)
);

-- Which blocks, in which order, make up a version
CREATE TABLE version_blocks (
  file_id      UUID,
  version      INT,
  block_index  INT,
  block_hash   CHAR(64) NOT NULL REFERENCES blocks,
  PRIMARY KEY (file_id, version, block_index)
);

-- Content-addressed blocks (the blob itself lives in object storage at key = block_hash)
CREATE TABLE blocks (
  block_hash   CHAR(64) PRIMARY KEY,
  size_bytes   INT NOT NULL,
  ref_count    INT NOT NULL,                  -- how many version_blocks rows point here
  zero_since   TIMESTAMPTZ                    -- set when ref_count hits 0 (for safe GC)
);

-- Explicit grants; inherited access comes from ancestors
CREATE TABLE permissions (
  file_id     UUID REFERENCES files,
  grantee_id  BIGINT REFERENCES users,
  role        VARCHAR(10) NOT NULL,           -- OWNER | EDITOR | VIEWER
  granted_by  BIGINT NOT NULL,
  granted_at  TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (file_id, grantee_id)
);
CREATE INDEX idx_perm_grantee ON permissions (grantee_id, granted_at DESC); -- "Shared with me"

-- In-progress uploads (resumable)
CREATE TABLE upload_sessions (
  upload_id     UUID PRIMARY KEY,
  user_id       BIGINT NOT NULL,
  file_id       UUID,                          -- NULL for a new file
  parent_id     UUID,
  name          VARCHAR(255),
  base_version  INT,                           -- version the client edited (conflict check)
  block_hashes  TEXT[] NOT NULL,               -- the full ordered list the client declared
  status        VARCHAR(10) NOT NULL,          -- OPEN | COMMITTED | EXPIRED
  expires_at    TIMESTAMPTZ NOT NULL
);

-- Per-user change journal: what sync clients read
CREATE TABLE changes (
  user_id      BIGINT,
  change_seq   BIGINT,                         -- gap-free, increasing per user
  file_id      UUID NOT NULL,
  change_type  VARCHAR(12) NOT NULL,           -- CREATED | UPDATED | MOVED | RENAMED | TRASHED | ACCESS_ADDED | ACCESS_REMOVED
  version      INT,
  created_at   TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (user_id, change_seq)
);
```

**Relationships:** a user owns many files; a folder (file) has many children through `parent_id`; a file has many versions; a version has many ordered blocks; a block is shared by many versions (and many files, through dedup); a file has many permission rows; a user has one change journal.

**Why these keys:**
- `file_versions` and `version_blocks` are **append-only**. Restoring an old version just points `current_version` at it (or copies it forward as a new version).
- `blocks.block_hash` as the primary key means "do you already have this block?" is a primary-key lookup. That drives dedup and resume.
- `changes (user_id, change_seq)` lets a device say "give me everything after 1,042" with a range scan.

## 4. API Design (≈3 min)

*"The API server never touches file bytes. Clients upload and download blocks directly to object storage using short-lived signed URLs; the API only handles metadata. That keeps the API tier small and cheap."*

**1. Start an upload** (new file or new version)

```
POST /v1/uploads
{
  "parent_id": "f_9a1…",            // for a new file
  "file_id": null,                    // or an existing file_id for a new version
  "base_version": null,               // the version the client edited (for conflicts)
  "name": "Q3 report.pdf",
  "size_bytes": 12582912,
  "content_hash": "e3b0…",
  "blocks": ["a1f3…", "77c0…", "d9e2…"]   // SHA-256 of each 4 MB block, in order
}
201 Created
{
  "upload_id": "u_51c…",
  "missing_blocks": [
    {"index": 1, "hash": "77c0…", "put_url": "https://blocks.s3…/77c0…?X-Amz-Signature=…"},
    {"index": 2, "hash": "d9e2…", "put_url": "https://…"}
  ],                                  // block 0 already exists: dedup, not re-sent
  "expires_at": "2026-09-29T10:00:00Z"
}
```
- Status codes: 201; 403 no edit permission on the folder or file; 404 folder not found; 413 over the per-file size limit; 507 quota exceeded.

**2. Upload each missing block directly to object storage**

```
PUT {put_url}          (body: 4 MB of bytes; header x-amz-checksum-sha256 = the block hash)
200 OK                 (storage rejects the PUT if the bytes don't match the hash)
```

**3. Commit the upload** (makes the new version visible, atomically)

```
POST /v1/uploads/u_51c…/commit
201 Created
{"file_id": "f_2b7…", "version": 4, "name": "Q3 report.pdf", "size_bytes": 12582912,
 "modified_at": "2026-09-28T10:52:03Z"}
```
- 400 `{"missing_blocks": [...]}` if some blocks never arrived (client uploads them and retries); 409 `{"current_version": 5}` if someone else committed after `base_version` (conflict, see 6.3); 200 with the same body if this upload was already committed (idempotent retry).

**4. Resume an upload** after a disconnect: `GET /v1/uploads/{upload_id}` → the blocks still missing, with fresh signed URLs.

**5. Get file metadata / download**

```
GET /v1/files/f_2b7…/content?version=4
200 OK
{"version": 4, "size_bytes": 12582912,
 "blocks": [{"index": 0, "hash": "a1f3…", "get_url": "https://cdn…/a1f3…?sig=…"}, …]}
```
- Sync clients fetch only the blocks they don't already have. Browsers use `GET /v1/files/{id}/download`, which returns `302` to a download service that streams the blocks as one file.
- 403 no access; 404 not found or trashed; 410 version expired.

**6. Folders and files**

```
GET    /v1/folders/{folder_id}/children?page_token=…&order_by=name   → items + next_page_token
POST   /v1/folders           {"parent_id": "...", "name": "Taxes"}          → 201
PATCH  /v1/files/{file_id}   {"name": "...", "parent_id": "..."}            → 200 (rename / move)
       If-Match: <modified_at etag>                                          → 412 if changed meanwhile
DELETE /v1/files/{file_id}                                                   → 204 (moves to trash)
POST   /v1/files/{file_id}/restore                                           → 200
GET    /v1/files/{file_id}/versions                                          → version list
```

**7. Sharing**

```
POST /v1/files/{file_id}/permissions   {"email": "sam@x.com", "role": "EDITOR"}
201 Created  {"grantee_id": 812, "role": "EDITOR"}
DELETE /v1/files/{file_id}/permissions/{grantee_id}      → 204
GET  /v1/shared-with-me?page_token=…                    → files shared with the caller
```
- 403 if the caller isn't an owner/editor allowed to share; 404 unknown email.

**8. Sync: the change feed plus a push nudge**

```
GET /v1/changes?cursor=1042&limit=500
200 OK
{"changes": [
   {"seq": 1043, "file_id": "f_2b7…", "type": "UPDATED", "version": 4,
    "file": {"name": "Q3 report.pdf", "parent_id": "f_9a1…", "size_bytes": 12582912}},
   {"seq": 1044, "file_id": "f_77d…", "type": "ACCESS_ADDED", "file": {…}}
 ],
 "next_cursor": 1044, "has_more": false}
```
- 410 Gone if the cursor is older than the journal's retention; the client then does a full resync (list everything and compare).

```
WebSocket  wss://notify.drive…/v1/stream     (or long-poll GET /v1/changes/wait?cursor=1044)
server → client: {"type": "changes_available", "latest_seq": 1051}
```
- The push carries **no file data**, only "you're behind, latest is 1051". The client then calls `GET /v1/changes`. If a push is lost, the next one or a periodic poll catches up, so the push channel can be best-effort.

**Why this set:** uploads, downloads and folder calls cover requirements 1 to 3; permissions cover 4; the change feed plus nudge covers 5. Nothing else is needed for the core product.

## 5. High-Level Design (≈13 min)

*"Bytes and metadata take different paths. Bytes go client ↔ object storage directly. Metadata goes through a stateless Metadata Service backed by a sharded SQL database. Every committed change writes an event, which a fan-out worker turns into per-user journal entries and a push nudge."*

**The naive version:** the client POSTs the whole file to an app server, which writes it to disk and a row to MySQL. It fails quickly: a 10 GB upload that drops at 90% restarts from zero, app servers become a bandwidth bottleneck, one disk isn't durable, and other devices only find out by polling the whole folder tree. Each component below fixes one of those.

```mermaid
flowchart LR
    C["Clients<br/>desktop sync, mobile, web"] --> LB["Load balancer / API gateway<br/>auth, rate limit"]
    LB --> MS["Metadata Service<br/>stateless"]
    MS --> DB[("Metadata DB<br/>sharded SQL")]
    MS --> RC[("Redis<br/>ancestor + ACL cache")]
    MS -- "signed URLs" --> C
    C -- "PUT / GET blocks" --> BS[("Block storage<br/>S3 / GCS, cross-region")]
    CDN["CDN"] --> BS
    C -- "GET popular blocks" --> CDN
    DB -- "outbox" --> K[["Kafka<br/>file-events"]]
    K --> FO["Fan-out worker"]
    FO -- "changes rows" --> DB
    FO --> NS["Notification Service<br/>WebSocket / long-poll"]
    NS -- "changes_available" --> C
    GC["Trash + block GC jobs"] --> DB
    GC --> BS
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **API gateway** | TLS, auth token check, per-user rate limits, routing. | nothing persistent |
| **Metadata Service** (stateless) | Upload sessions, commits, folder operations, sharing, permission checks, change feed reads. Issues signed URLs. Never handles file bytes. | reads/writes `files`, `file_versions`, `version_blocks`, `blocks`, `permissions`, `upload_sessions`, `changes`, `users` |
| **Metadata DB** | Source of truth. Sharded SQL; each shard is a primary with synchronous replicas. | |
| **Block storage** | Immutable 4 MB blocks keyed by hash. Erasure-coded, replicated to a second region. | written by clients (signed PUT), read by clients and CDN |
| **CDN** | Caches blocks of popular shared files (a public PDF downloaded by thousands). Blocks never change, so caching is safe forever. | reads block storage |
| **Kafka `file-events`** | Carries committed changes out of the DB (via an outbox table in the same transaction). Keyed by `file_id`. | |
| **Fan-out worker** | For each event, finds every user who can see the file (owner + grants on the file or any ancestor), appends a `changes` row per user, then nudges their devices. | reads `permissions`, `files`; writes `changes`, `users.change_seq` |
| **Notification Service** | Holds WebSocket / long-poll connections per device; sends `changes_available`. Stateless apart from connections; a Redis map says which node holds which user. | |
| **Trash + GC jobs** | Purge trash after 30 days, expire old versions, delete unreferenced blocks. | |

### Workflow A: Upload a new file (or a new version)

1. The client splits the file into 4 MB blocks and hashes each one (SHA-256), plus the whole file.
2. `POST /v1/uploads` → Metadata Service checks **edit permission** on the parent folder (or file), checks **quota** (`users.used_bytes + size <= quota_bytes`), and inserts an `upload_sessions` row with the block list and `base_version`.
3. It looks up the hashes in `blocks`. Hashes already present are **not re-uploaded** (dedup). For the rest it returns signed PUT URLs (valid ~1 hour).
4. The client PUTs the missing blocks **in parallel** straight to block storage. Storage verifies each block's SHA-256 header, so a corrupted block is rejected at the door. A failed block is simply retried; nothing else restarts.
5. `POST /uploads/{id}/commit` → the service confirms every block exists (HEAD on storage for the new ones), then in **one transaction** on the file's shard:
   - `SELECT current_version FROM files WHERE file_id = ? FOR UPDATE` and compare with `base_version` (409 on mismatch, see 6.3);
   - `INSERT file_versions (file_id, version = current + 1, …)` and one `version_blocks` row per block;
   - `INSERT blocks … ON CONFLICT (block_hash) DO UPDATE SET ref_count = ref_count + 1, zero_since = NULL`;
   - `UPDATE files SET current_version = …, size_bytes = …, modified_at = now()`;
   - `UPDATE users SET used_bytes = used_bytes + delta`;
   - `UPDATE upload_sessions SET status = 'COMMITTED'`;
   - `INSERT outbox (event: file UPDATED, file_id, version)`.
6. Nothing is visible to anyone until step 5 commits. A crash before commit leaves only orphan blocks, which GC removes later.

### Workflow B: Download

1. `GET /v1/files/{id}/content` → permission check (see Workflow D), then read `version_blocks` for the current version.
2. Return signed GET URLs (via the CDN) for each block.
3. A sync client that already has an older version compares block hashes and **fetches only the changed blocks**, then reassembles the file locally and verifies `content_hash`.
4. A browser gets a single stream from the download service, which reads the blocks in order.

### Workflow C: Sync other devices

1. After the commit, the outbox relay publishes `{file_id, UPDATED, version}` to Kafka.
2. The **fan-out worker** computes who can see the file: the owner, plus grantees on the file and on every ancestor folder (ancestor list cached in Redis).
3. For each such user, in a small transaction: `UPDATE users SET change_seq = change_seq + 1 RETURNING change_seq` and `INSERT changes (user_id, change_seq, file_id, 'UPDATED', version)`. Per-user writes are rare, so the per-user counter isn't a hotspot, and the sequence is gap-free.
4. It tells the Notification Service "user 812 is now at 1051". Each connected device of that user gets `changes_available`.
5. The device calls `GET /v1/changes?cursor=<its last seq>`, applies each change (download new blocks, move or rename locally, delete), and stores the new cursor only after applying. If it crashes midway, it re-reads from the old cursor; applying a change twice is harmless because each change names an exact version.
6. A device that was offline for a week does the same thing on reconnect: one call to `/changes` from its saved cursor.

### Workflow D: Share and check access

1. `POST /v1/files/{id}/permissions` → the caller must be owner (or editor, if the owner allows editors to share). Insert `permissions (file_id, grantee_id, role)` and an outbox event `ACCESS_ADDED`.
2. The fan-out worker writes `ACCESS_ADDED` into the grantee's journal. For a folder, the grantee's client then lists the folder to pull the subtree.
3. **Access check** on any request: role = the strongest grant for this user on the file **or any ancestor**. Folder depth is small (usually under 20), the ancestor chain is cached in Redis, and the result per (user, file) is cached for a short time. Revoking access deletes the row, invalidates the cache and writes `ACCESS_REMOVED`.

### Workflow E: Move, rename, delete

- **Move a folder** = one `UPDATE files SET parent_id = … WHERE file_id = folder`. Children follow automatically because they point at the folder, not at a path. Permission inheritance changes with it; the fan-out worker sends `MOVED` to users of the old and new parent (and `ACCESS_ADDED/REMOVED` to users who gained or lost access).
- A move must not create a cycle (moving a folder into its own subfolder): check that the target isn't a descendant by walking the target's ancestors, inside the same transaction.
- **Delete** = `status = 'TRASHED'`, restorable for 30 days. The purge job later marks rows `DELETED`, decrements block `ref_count`s and frees quota.

### Flow diagram (end to end)

```mermaid
sequenceDiagram
    autonumber
    participant L as Laptop
    participant MS as Metadata Service
    participant DB as Metadata DB
    participant BS as Block storage
    participant FO as Fan-out worker
    participant NS as Notification Service
    participant P as Phone
    L->>MS: POST /uploads (block hashes, base_version 3)
    MS->>DB: check ACL + quota, insert upload_session, look up hashes
    MS-->>L: 2 of 3 blocks missing + signed PUT URLs
    L->>BS: PUT block 1, PUT block 2 (parallel, hash-checked)
    L->>MS: POST /uploads/{id}/commit
    MS->>DB: one txn: version 4, version_blocks, ref_counts, current_version, outbox
    MS-->>L: 201 version 4
    DB-->>FO: outbox → Kafka: file UPDATED v4
    FO->>DB: changes row per user with access (seq 1051)
    FO->>NS: user 812 at seq 1051
    NS-->>P: changes_available 1051
    P->>MS: GET /changes?cursor=1050
    MS-->>P: file UPDATED v4 + block list
    P->>BS: GET only the changed blocks
```

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

*"The four things that make Drive hard: moving big files reliably, keeping metadata consistent at huge scale, syncing many devices including conflicts, and never losing bytes."*

### 6.1 Large, unreliable uploads: blocks + signed URLs

- **Problem:** multi-GB files over bad networks, and app servers that would drown if they proxied every byte.
- **Solution:** content-addressed 4 MB blocks uploaded directly to object storage with signed URLs; the metadata commit is a separate small call.
- **Why it fits:** each block is an independent, retryable unit (resume = "which blocks are missing?"); blocks upload in parallel; the API tier only sees KB of metadata; editing part of a file re-sends only changed blocks; identical blocks are stored once.
- **Trade-offs:** hashing costs client CPU; many small files create many block rows (a 5 KB file is still one block row + one version row). Fixed-size blocks mean inserting one byte at the start shifts every block, so delta sync saves nothing for that edit.
- **Alternatives:** for mostly small files or a simpler first version, store each version as one object using the storage service's own **multipart upload** (still resumable, no block table), and lose delta sync and dedup. For files edited by inserting data in the middle, **content-defined chunking** (rolling hash, like rsync) keeps most block boundaries stable.

### 6.2 Metadata at scale: sharding and hot spots

- **Problem:** ~hundreds of billions of `files` rows, and every request touches metadata.
- **Solution:** shard the metadata DB by **owner** (a user's whole tree lives on one shard). `file_id` embeds the shard number, so a request for a shared file goes straight to the right shard. Tables for one file (`files`, `file_versions`, `version_blocks`, `permissions`) live together, so the commit transaction is single-shard. "Shared with me" needs the grantee's view, so the fan-out worker also keeps a small `shared_with_me (grantee_id, file_id)` index on the grantee's shard.
- **Why it fits:** almost all operations are within one user's tree (list folder, move, upload), so they stay single-shard and ACID.
- **Trade-offs:** a huge user or organization makes a big shard (split by top-level folder, or move them to a dedicated shard); moving a file between two owners' trees is a cross-shard operation (rare; do it as copy + delete with a saga, or treat ownership transfer as a background job).
- **Alternative:** a globally distributed SQL database (Spanner, CockroachDB) removes manual sharding and gives cross-shard transactions, at higher write latency and cost. At Google's actual scale that's what I'd use; for an interview I'd start with sharded Postgres and name this as the evolution.
- **Hot reads:** a popular public file is read-heavy: cache its metadata and ACL in Redis and serve blocks from the CDN. Blocks are immutable, so there's no invalidation problem for bytes; only the small "current version" pointer changes.

### 6.3 Sync and conflicts

- **Problem:** two devices edit the same file offline, or two people save at the same time. Files are opaque (a PSD, a ZIP), so we can't merge them.
- **Solution: optimistic concurrency on `current_version`.** Every upload carries the `base_version` the client started from. Commit succeeds only if `current_version == base_version` (checked under `SELECT … FOR UPDATE`). The loser gets 409, and its client **keeps both**: it uploads its copy as a new file named "Q3 report (conflicted copy, Sam's laptop, 2026-09-28).pdf" and shows a notice. No data is lost; a human decides.
- **Why it fits:** conflicts on binary files are rare and can't be resolved automatically, so detecting them and never overwriting is the right bar.
- **Trade-offs:** users occasionally see duplicate files and must clean up. Last-writer-wins would be simpler but silently loses work, which breaks the durability promise.
- **Alternative:** for structured documents, merge instead of conflict copies. That's Q5's CRDT approach, used by Docs, which is a separate service.

### 6.4 The change feed: fan-out per user vs. per shared folder

- **Problem:** one change in a folder shared with 50,000 people (a company-wide folder) means 50,000 journal writes and 50,000 nudges.
- **Solution (default):** per-user journals, written by the fan-out worker from Kafka. Most files are private or shared with a handful of people, so fan-out is small; the client needs just one cursor.
- **Trade-offs:** write amplification for big shared folders, and a big fan-out can lag. Kafka absorbs bursts, and the worker processes large fan-outs in batches.
- **Alternative (Dropbox's approach):** give each shared folder its **own journal** ("namespace"). A change writes once, to that folder's journal; each client keeps one cursor per namespace it can see. Writes stay O(1) regardless of audience; the client does a bit more work. I'd switch to this if big shared folders become common.
- **Journal retention:** keep ~30 days. A device whose cursor is older gets 410 and does a full resync (compare the server tree with its local tree by file_id and version).

### 6.5 Durability, deletion and garbage collection

- **Blocks:** object storage with erasure coding (~11 nines) plus asynchronous replication to a second region. Hash checks on upload (server-side checksum header) and download (client verifies `content_hash`) catch corruption end to end. A periodic scrubber re-reads blocks and repairs from the replica.
- **Metadata:** synchronous replicas in the same region (no acknowledged commit is lost), point-in-time backups, and a cross-region replica for disaster recovery.
- **Safe GC:** a block may only be deleted when nothing references it. `ref_count` is maintained in the same transactions that add or drop `version_blocks`. The race: an upload session sees a block exists (skips it), then GC deletes it before the commit. Fix: GC deletes only blocks with `ref_count = 0` **and** `zero_since` older than 24 hours (longer than any upload session lives), and commit re-checks block existence. Orphan blocks from abandoned uploads (never committed) are found by listing storage keys older than a day that have no `blocks` row.
- **Trade-off:** deletes free space a day or more late; that's the cost of never deleting a block someone is about to use.

### 6.6 What happens when things grow or fail

- **Upload traffic 10×:** bytes go to object storage, which scales on its own; the Metadata Service is stateless (add instances); the metadata DB takes one short commit per upload; add shards.
- **A Metadata Service node dies:** stateless, the load balancer drops it, clients retry. Commit is idempotent (upload_session status), so a retried commit returns the same version.
- **A DB shard primary dies:** a synchronous replica is promoted in seconds. Writes for that shard's users pause briefly; reads can use replicas.
- **The fan-out worker falls behind:** Kafka buffers; devices sync late but nothing is lost. The outbox guarantees every committed change produces an event (at least once); the fan-out worker dedupes on (user_id, file_id, version) before appending.
- **A Notification node dies:** its devices reconnect to another node and immediately call `/changes` with their cursor, so nothing is missed. Pushes are hints, the journal is the truth.

## 7. Interviewer Follow-ups

**1. "A user uploads a 20 GB video and the connection drops at 80%."**
*Testing:* resumable transfer.
*Answer:* The upload session and its block list are stored server-side. On reconnect, the client calls `GET /v1/uploads/{id}`, gets the blocks still missing with fresh signed URLs, and sends only those. Blocks that arrived are already in storage and verified by hash. The session expires after, say, 7 days; its uncommitted blocks are GC'd. *Trade-off:* the client must keep the file unchanged until commit; if the local file changed meanwhile, it re-hashes and starts a new session (unchanged blocks still dedupe).

**2. "Two users save the same spreadsheet at the same moment."**
*Testing:* concurrency and data loss.
*Answer:* Both uploads carry `base_version = 7`. Their commits serialize on the `files` row lock; the first becomes version 8, the second sees `current_version = 8 ≠ 7` and gets 409. Its client saves a conflicted copy and shows both users a notice. Nobody's work is lost. *Alternative:* file locking ("checked out by Sam"), which avoids conflicts but blocks people and leaves stale locks; I'd offer it only as an optional feature.

**3. "A company shares one folder with 100,000 employees. What breaks?"**
*Testing:* fan-out and hot spots.
*Answer:* Per-user fan-out means 100,000 journal writes per change. Kafka absorbs it and the fan-out worker batches, but it's wasteful. I'd move shared folders to their own journal (namespace) so a change is written once, and clients hold one cursor per namespace. Permission checks on that folder are cached, and its popular files come from the CDN.

**4. "How do you guarantee we never lose a file?"**
*Testing:* durability end to end.
*Answer:* The client gets 201 only after the metadata commit, which happens only after every block is confirmed in storage with a matching hash. Blocks are erasure-coded and replicated cross-region; metadata commits go to a synchronous replica before acknowledging. Old versions and trash are kept 30 days, which protects against user mistakes and ransomware. GC waits a day after a block's last reference drops. A scrubber verifies stored blocks against their hashes.

**5. "Dedup across users saves storage. Any downsides?"**
*Testing:* security thinking.
*Answer:* Two. (1) It leaks information: if my upload of a specific file finishes instantly, I learn someone else has it. Fix: dedup only within one user (or organization), or always require the client to upload the bytes and dedupe server-side afterwards. (2) Quota: each user is still charged the full logical size, otherwise deleting a shared block would be confusing. I'd dedupe per user by default; cross-user savings are modest for private data anyway.

**6. "A phone has been offline for two months."**
*Testing:* journal retention and full resync.
*Answer:* Its cursor is older than the 30-day journal, so `/changes` returns 410. The client does a full resync: it lists the server tree (file_id, version, parent, name) page by page and compares with its local database. Files with matching versions are skipped; changed ones download only different blocks; local changes made offline are uploaded with their `base_version`, so conflicts are still detected.

**7. "Add search by file name and content."**
*Testing:* extending without breaking the core.
*Answer:* A search indexer consumes the same Kafka `file-events`, extracts text (for supported types) and indexes into Elasticsearch with an ACL field (owner + grantee ids, or namespace ids). Queries filter by the caller's access. It's eventually consistent by a few seconds, which is fine for search. The core metadata path doesn't change.

**8. "Now make documents editable by many people live, like Google Docs."**
*Testing:* knowing where this design stops.
*Answer:* That's a different problem: merging fine-grained concurrent edits in real time. I'd build it as the collaborative editing service from Q5 (CRDT updates over WebSockets, snapshots), and Drive stores a Doc as a file entry whose content lives in that service. Drive keeps handling folders, sharing and sync; it doesn't need to understand the document's contents.

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** clients split files into 4 MB content-addressed blocks and upload them **directly to object storage** with signed URLs; a stateless **Metadata Service** handles upload sessions, commits, folders, sharing and permission checks on a **sharded SQL database**. Each commit writes an outbox event; a **fan-out worker** appends to per-user **change journals** and nudges devices through a **Notification Service**; devices pull `/changes` from their cursor.
- **Storage decisions:** object storage (erasure-coded, cross-region, CDN in front) for immutable blocks keyed by hash; SQL for `files` (tree via `parent_id`), append-only `file_versions` + `version_blocks`, `blocks` with ref counts, `permissions` inherited from ancestors, and `changes (user_id, change_seq)`. Shard by owner so most operations are single-shard transactions.
- **Critical data flow:** hash blocks → create upload session (skip existing blocks) → PUT missing blocks → commit in one transaction (version check, new version, pointers, quota, outbox) → fan-out to journals → push nudge → other devices pull changes and fetch only changed blocks.
- **Main trade-offs:**
  1. **Blocks vs. whole objects:** resumable, parallel, delta sync and dedup, at the cost of a block table and GC.
  2. **Strong metadata consistency vs. availability:** ACID commits and a single current version per file, accepting brief write pauses on shard failover.
  3. **Conflict copies vs. merging or last-writer-wins:** never lose work on opaque files; users occasionally resolve duplicates themselves.
- **Biggest bottleneck:** the **metadata tier** (every request touches it) and **fan-out for widely shared folders**. Addressed by keeping bytes off the API path, sharding by owner with caches for ACLs and ancestors, and moving big shared folders to their own journal.

### How this differs from Q5 (if the interviewer compares them)

| | Q5 Shared notes (Docs-like) | Q9 Google Drive |
|---|---|---|
| **Unit of change** | Tiny edits (characters) many times per second | Whole file versions, a few times a day |
| **Concurrent edits** | Merged automatically (CRDT) | Detected with `base_version`; loser saved as a conflicted copy |
| **Content** | Structured text the server understands | Opaque bytes, any size up to GBs |
| **Hard part** | Real-time merge and offline edit replay | Reliable large transfer, blob durability, metadata scale, sync fan-out |
| **Transport** | WebSocket per open note, updates pushed in full | Bytes via signed URLs to object storage; push is only a "changes available" hint |
| **Storage** | Update log + snapshots per note | Content-addressed blocks + version tables |

Shared ideas: both use a per-user change cursor for offline sync, the same view/edit permission model, and "never lose a user's work" as the top rule.

---

## Learning Notes (concepts worth being able to explain)

- **Separating the data plane from the control plane:** bytes (data plane) go straight between clients and object storage; metadata (control plane) goes through your service. This is why Drive's API servers can be small. Signed URLs are what make it safe: the server decides who may write which key, for how long, and storage enforces it.
- **Content addressing:** naming a block by its hash makes it immutable and self-verifying. The same hash always means the same bytes, so caching is safe forever, dedup is a key lookup, and corruption is detectable.
- **Commit as the visibility point:** uploading blocks changes nothing a user can see. The single metadata transaction is the moment the new version exists. This is what makes partial uploads harmless.
- **Optimistic concurrency (compare-and-set on a version):** read the version, do the slow work, then commit only if the version hasn't moved. Same idea as an HTTP `If-Match` ETag.
- **Transactional outbox:** write the event row in the same transaction as the data change, and a relay publishes it to Kafka. No change is ever committed without its event, and no event is published for a change that rolled back. Same reliability idea as storing the offset with the state in Q3 and Q7.
- **Nudge then pull:** the push channel only says "you're behind"; the durable journal is the truth. Lost pushes, crashed notification nodes and offline devices all recover the same way: read from the saved cursor.
- **Reference counting and safe GC:** a shared resource can only be deleted when nothing points at it, and "nothing points at it" must hold for a grace period to cover in-flight uploads.
- **Adjacency list for the tree:** storing `parent_id` (not full paths) makes a folder move O(1). The cost is walking ancestors for permissions and paths, which is short and cacheable.
- **How to present it:** scope it in the first two minutes (file storage and sync, not Docs editing), draw the two paths (bytes vs. metadata), walk the upload commit and the sync flow, then spend the deep dive on blocks, metadata sharding, conflicts and fan-out.
