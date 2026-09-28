# Q5. Shared Notes App (OneNote / RemNote / Google Docs style)

# https://claude.ai/code/project/chan_01Lpa4WSvxiqSsfFtfhm4Afh?thread=cmsg_01Lpa4WSvxiqSsfFtfhm4AfhHCa1yTRws1d35LgEhvTiPY

> **The question (from the PDF):** "Shared text/note sharing system design, much like OneNote/RemNote or Google Docs."

**Duplicates of this question in the PDF:** **Q10, Q11, Q12 and Q13** are the same system, each stressing one extra point. All of them are covered below, so they can be skipped.

| Question | Extra point it adds | Where it's answered |
|---|---|---|
| **Q10** | Must be a **mobile app** and notes must be readable **offline** | Req 5, Workflow E, section 6.2 |
| **Q11** | Create, view own + shared notes, share to collaborate, edit, and work on a **bad or missing network** | Reqs 1-5, Workflows A-E, section 6.2 |
| **Q12** | Bloomberg "Memo" on the Terminal, shared with **edit, view and share** permissions | Req 3, `note_access`, Workflow C, section 6.3 |
| **Q13** | Share with view or edit, and a note just shared with me shows up as **most recent** in my list | Req 4, Workflow D, section 6.3 |

**Not a duplicate:** Q9 (Google Drive) is file storage and sync of arbitrary binary files (chunking, dedupe, large uploads). It overlaps on sharing and offline sync but the core problem is different, so it gets its own answer.

**Suggested 45-minute pacing:** requirements 5 min · entities + API 7 min · high-level design 13 min · deep dive 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"Google Docs in the prompt tells me the interesting part is several people editing the same note. Let me confirm the core list."*

1. **Create and edit notes.** A note is rich text (title plus a body of paragraphs, lists, headings). Edits are saved automatically.
2. **Collaborate in real time.** Several users can edit the same note at once and see each other's changes within about a second.
3. **Share with permissions.** The owner shares a note with other users as **viewer** (read), **editor** (read and write), and optionally lets them **re-share** (Q12's "share" permission).
4. **List my notes.** One list with notes I own and notes shared with me, **most recent first**. A note someone just shared with me appears at the top (Q13).
5. **Work offline** (Q10/Q11). On mobile or desktop, the user can open and edit notes with no network; edits sync when the connection returns, without losing anyone's work.

**Assumptions I'd state out loud:**

- **Scale.** Think Bloomberg Terminal scale, not Google scale: ~1M users, ~500K daily active, ~50 notes per user → **~50M notes**. Most notes have 1-3 collaborators; a few "desk memos" have up to ~100.
- **Note size.** Mostly under 100 KB of text. Images and attachments go to object storage and are referenced by URL; they're out of the core design.
- **Edit rate.** A typing user produces an update batch every ~500 ms. ~20K users editing at peak → **~40K small updates/s**, reads (opening notes, listing) about 10× more requests but mostly cached on the device.
- **Out of scope:** full-text search, comments, version history UI, templates, handwriting. I'd mention search and history only if asked.

## 2. Non-Functional Requirements

| Requirement | Why it matters here |
|---|---|
| **No lost edits (durability)** | The worst bug a notes app can have. An acknowledged edit must survive server crashes, and offline edits must survive until synced. |
| **Convergence** | After everyone syncs, every copy of a note must be **identical**, even if people edited the same sentence concurrently or offline. |
| **Low latency for local edits** | Typing must never wait for the network. Remote edits should appear in < 1 s. |
| **Availability, including offline** | The app must be usable with no server at all (Q10/Q11). |
| **Correct access control** | A viewer must never write; a revoked user must stop receiving the note. Permission checks are strongly consistent. |

**Key trade-off:** **availability vs. strong consistency of the note text.** Because offline editing is a hard requirement, two people *will* edit the same text without talking to each other. I can't lock the note or reject one side. So I choose **eventual consistency with automatic, deterministic merging** (every copy converges to the same result), not "one writer at a time". Permissions are the opposite: they stay strongly consistent in one database, because a leaked note is worse than a slow one.

## 3. Core Entities and Data Model (≈4 min)

*"The key decision: I don't store a note as one text blob that clients overwrite. I store it as a **log of small edit operations** plus periodic **snapshots**. That's what makes concurrent and offline edits mergeable."*

**Storage:** Postgres for users, note metadata, permissions and the recent update log (sharded by `note_id` when it grows); object storage (S3) only for attachments. On the device, **SQLite** (mobile) or IndexedDB (desktop/web) holds a full local copy of the user's notes.

**`users`**
```sql
users (
  user_id     UUID PRIMARY KEY,
  email       VARCHAR(255) NOT NULL UNIQUE,
  name        VARCHAR(255) NOT NULL,
  created_at  TIMESTAMP    NOT NULL
)
```

**`notes`**: one row per note, metadata only.
```sql
notes (
  note_id       UUID PRIMARY KEY,            -- generated by the CLIENT, so notes can be created offline
  owner_id      UUID NOT NULL REFERENCES users(user_id),
  title         VARCHAR(500),                -- denormalised from the content, for the list view
  latest_seq    BIGINT NOT NULL DEFAULT 0,   -- last sequence number assigned to an update
  created_at    TIMESTAMP NOT NULL,
  updated_at    TIMESTAMP NOT NULL,
  deleted_at    TIMESTAMP                    -- soft delete, so offline clients learn about it
)
```

**`note_updates`**: the append-only log of edits for each note. This is the heart of the design.
```sql
note_updates (
  note_id           UUID   NOT NULL REFERENCES notes(note_id),
  seq               BIGINT NOT NULL,          -- 1, 2, 3 … per note, assigned by the server
  client_id         UUID   NOT NULL,          -- one device installation
  client_update_id  BIGINT NOT NULL,          -- counter per device, makes retries idempotent
  author_id         UUID   NOT NULL REFERENCES users(user_id),
  payload           BYTEA  NOT NULL,          -- a CRDT update (a few bytes to a few KB)
  created_at        TIMESTAMP NOT NULL,
  PRIMARY KEY (note_id, seq),
  UNIQUE (note_id, client_id, client_update_id)
)
```
The primary key serves "give me everything after seq N for this note". The unique constraint drops a retried upload of the same edit.

**`note_snapshots`**: the note's merged state up to some `seq`, so opening a note doesn't replay its whole history.
```sql
note_snapshots (
  note_id     UUID PRIMARY KEY REFERENCES notes(note_id),
  upto_seq    BIGINT    NOT NULL,   -- snapshot includes updates 1..upto_seq
  state       BYTEA     NOT NULL,   -- compacted CRDT document
  created_at  TIMESTAMP NOT NULL
)
```

**`note_access`**: who can do what, and it doubles as each user's list of notes.
```sql
note_access (
  note_id           UUID NOT NULL REFERENCES notes(note_id),
  user_id           UUID NOT NULL REFERENCES users(user_id),
  role              VARCHAR(8) NOT NULL,        -- 'owner' | 'editor' | 'viewer'
  can_share         BOOLEAN    NOT NULL DEFAULT FALSE,   -- Q12's "share" permission
  granted_by        UUID REFERENCES users(user_id),
  last_activity_at  TIMESTAMP  NOT NULL,        -- sort key for "most recent" (Q13)
  change_seq        BIGINT     NOT NULL,        -- global sequence, bumped on any change; offline sync cursor
  revoked_at        TIMESTAMP,                  -- soft revoke, so offline devices learn about it
  PRIMARY KEY (note_id, user_id)
)
CREATE INDEX idx_access_user_recent ON note_access (user_id, last_activity_at DESC) WHERE revoked_at IS NULL;
CREATE INDEX idx_access_user_sync   ON note_access (user_id, change_seq);
```
The owner has a row too (`role='owner'`, `can_share=true`), so "notes I can see" is a single index scan whether I own them or not.

**Relationships.** A user owns many notes; a note has many `note_access` rows (one per person) and many `note_updates`; each note has at most one current snapshot. `note_access` is the many-to-many between users and notes.

**Device-side tables** (SQLite, mirrors the server): `local_notes(note_id, title, role, last_activity_at, state BLOB, last_seq)`, `outbox(note_id, client_update_id, payload, created_at)`, `sync_state(key, value)` holding the device's `change_seq` cursor.

## 4. API Design (≈3 min)

**1. Create a note**
```
POST /v1/notes
{ "note_id": "b1e0…", "title": "Q3 earnings thoughts" }
→ 201 Created   { "note_id": "b1e0…", "latest_seq": 0 }
```
The client makes up the `note_id` (UUID), so a note created offline has its final id immediately. Sending the same request again returns `200` with the existing note (idempotent). Codes: `201`, `200`, `400`, `401`, `409` if the id exists but belongs to someone else.

**2. List my notes** (Q13)
```
GET /v1/notes?limit=50&cursor=eyJ0Ijo…
→ 200 { "notes": [ { "note_id": "c7…", "title": "Fed minutes",
                     "role": "editor", "owner": "Priya", "shared_with_me": true,
                     "last_activity_at": "2026-09-28T09:58:02Z" }, … ],
        "next_cursor": "…" }
```
Owned and shared notes together, newest `last_activity_at` first. Keyset pagination on `(last_activity_at, note_id)`.

**3. Open a note**
```
GET /v1/notes/{note_id}
→ 200 { "role": "editor", "snapshot": "<base64 state>", "snapshot_seq": 1200,
        "updates": [ { "seq": 1201, "payload": "…" }, … ], "latest_seq": 1214 }
```
`403` without access, `404` if deleted.

**4. Live editing** (WebSocket, because the server must push other people's edits):
```
WS /v1/notes/{note_id}/live
client → { "type": "update", "client_update_id": 88, "payload": "…" }
server → { "type": "ack", "client_update_id": 88, "seq": 1215 }
server → { "type": "update", "seq": 1216, "author": "Priya", "payload": "…" }
server → { "type": "presence", "user": "Priya", "cursor": 342 }
server → { "type": "access_revoked" }   // then closes the socket
```

**5. Push and pull updates over HTTP** (offline catch-up; also the fallback when WebSockets are blocked):
```
POST /v1/notes/{note_id}/updates
{ "client_id": "d9…", "updates": [ { "client_update_id": 81, "payload": "…" }, … ] }
→ 200 { "acks": [ { "client_update_id": 81, "seq": 1190 }, … ] }

GET /v1/notes/{note_id}/updates?after_seq=1150
→ 200 { "updates": [ … ], "latest_seq": 1214 }
```
`403` if the user is (no longer) an editor.

**6. Sync what changed in my note list** (offline device reconnects)
```
GET /v1/sync?since_change_seq=40211
→ 200 { "changes": [ { "note_id": "c7…", "latest_seq": 1214, "role": "editor" },
                     { "note_id": "a2…", "revoked": true } ],
        "next_change_seq": 40377 }
```

**7. Share, change role, revoke** (Q12)
```
POST   /v1/notes/{note_id}/access          { "email": "sam@…", "role": "viewer", "can_share": false }  → 201
PATCH  /v1/notes/{note_id}/access/{user}   { "role": "editor" }                                           → 200
DELETE /v1/notes/{note_id}/access/{user}                                                                  → 204
```
`403` if the caller lacks `can_share`, or tries to grant more than their own role.

## 5. High-Level Design (≈13 min)

*"Let me start with the naive version and say why it breaks."* v1 would be: `PUT /notes/{id}` with the whole body and a `version`; the server rejects the save if the version moved on (optimistic locking). That's fine for a personal notes app, but with two people typing at once one of them gets a conflict every few seconds, and after a day offline the user would have to merge by hand. So I send **small edits** instead of whole notes, and I use a data structure where concurrent edits merge automatically: a **CRDT** (section 6.1).

```mermaid
flowchart LR
    subgraph DEV["Device (mobile / desktop)"]
      UI["Editor UI"]
      LDB[("Local store<br/>SQLite: notes, CRDT state,<br/>outbox, sync cursor")]
      SE["Sync Engine"]
      UI <--> LDB
      LDB <--> SE
    end
    SE -- "HTTPS: list, open, sync, share" --> API["Notes API<br/>stateless"]
    SE -- "WebSocket: live edits" --> CS["Collab Service<br/>WebSocket servers"]
    API --> PG[("Postgres<br/>notes · note_access<br/>note_updates · note_snapshots")]
    CS -- "append update, assign seq" --> PG
    CS <-- "publish / subscribe<br/>channel note:{id}" --> R[("Redis<br/>pub/sub · presence<br/>role cache")]
    API -- "access changed" --> R
    CJ["Compaction Worker"] -- "merge updates into snapshot" --> PG
    API -- "presigned URLs" --> S3[("S3: attachments")]
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Local store + Sync Engine** (on device) | The app reads and writes **only** the local store, so it works offline. The Sync Engine pushes the outbox and pulls remote changes whenever there's a connection. | local SQLite |
| **Notes API** | Stateless REST. Create, list, open, share, sync, HTTP push/pull. Every call checks `note_access`. | `notes`, `note_access`, `note_updates`, `note_snapshots` |
| **Collab Service** | Holds WebSockets for notes that are open. Checks the editor role, appends each update to the log (which assigns its `seq`), acks the sender, and broadcasts it to everyone else on that note. | writes `note_updates`, `notes.latest_seq`; Redis pub/sub |
| **Postgres** | Source of truth. Sharded by `note_id` when one instance isn't enough; `note_access` is also indexed by `user_id` for the list. | |
| **Redis** | Pub/sub channel per note, so a user on server 1 sees edits made through server 2. Also presence (who's viewing, cursors) and a short-lived role cache. Nothing in Redis is needed for correctness. | |
| **Compaction Worker** | For busy notes, merges the log into a new snapshot and trims old updates. | `note_snapshots`, `note_updates` |

### Workflow A: Create a note (works offline)

1. The user taps "New note". The app generates `note_id = UUID`, writes a row in `local_notes` and shows the editor immediately.
2. If online, the Sync Engine calls `POST /v1/notes {note_id, title}`. If offline, the create sits in the outbox.
3. The Notes API, in one transaction: inserts `notes(note_id, owner_id, latest_seq=0, …)` and `note_access(note_id, owner_id, role='owner', can_share=true, last_activity_at=now(), change_seq=nextval('change_seq'))`.
4. A retried create finds the row already there and returns 200 (same owner), so a flaky network can't make two notes.

### Workflow B: Open a note and edit it together (the Google Docs part)

1. The app opens the note from the local store instantly. In the background it calls `GET /v1/notes/{id}` (or `GET /updates?after_seq=<local last_seq>` if it already has a copy) to catch up, then opens `WS /v1/notes/{id}/live`.
2. The Collab Service checks the role: Redis `role:{note_id}:{user_id}` (60 s TTL), falling back to `note_access`. It subscribes the server to Redis channel `note:{note_id}`.
3. The user types. The editor applies the change to the **local** CRDT document at once (zero latency), writes the resulting small update to the outbox, and sends it: `{type: "update", client_update_id: 88, payload}`. Keystrokes are batched every ~200-500 ms.
4. The Collab Service rejects it if the role is `viewer`. Otherwise, in one transaction:
```sql
UPDATE notes SET latest_seq = latest_seq + 1, updated_at = now()
WHERE note_id = :note_id
RETURNING latest_seq;                          -- becomes :seq

INSERT INTO note_updates (note_id, seq, client_id, client_update_id, author_id, payload, created_at)
VALUES (:note_id, :seq, :client_id, 88, :user_id, :payload, now())
ON CONFLICT (note_id, client_id, client_update_id) DO NOTHING;
```
If the insert hit the conflict (a retry), the server rolls back and returns the `seq` it assigned the first time.
5. After commit, it acks the sender `{ack, client_update_id: 88, seq: 1215}` (the device deletes it from the outbox) and publishes `{seq: 1215, payload}` to `note:{note_id}`.
6. Every Collab server subscribed to that channel pushes the update to its sockets for that note. Each receiving device applies it to its local CRDT document. Because CRDT merges are commutative, it doesn't matter that Priya's device applied its own edit before seeing Sam's.
7. Each device tracks the highest contiguous `seq` it has applied. If it sees 1216 after 1214, it knows 1215 was missed (a dropped pub/sub message) and fetches `GET /updates?after_seq=1214`.

**Why persist before broadcasting:** an ack means "this is in Postgres". If the server dies after the ack, the edit is safe; if it dies before, the client still has it in the outbox and resends.

### Workflow C: Share a note (Q12's edit / view / share)

1. Alice calls `POST /v1/notes/{id}/access {email: "sam@…", role: "editor", can_share: false}`.
2. The Notes API loads Alice's row: she needs `can_share = true`, and she can't grant more than she has (a sharing editor can't create an owner; a viewer can't grant editor).
3. It upserts Sam's row: `role='editor'`, `granted_by=alice`, **`last_activity_at = now()`**, `change_seq = nextval('change_seq')`, `revoked_at = NULL`.
4. It deletes `role:{note_id}:{sam}` from Redis and publishes an `access_changed` event on `note:{note_id}` (so open sockets pick up a downgrade or revoke), and optionally sends Sam a notification.
5. **Revoke** sets `revoked_at = now()` and bumps `change_seq`. The Collab Service sends `access_revoked` to Sam's open sockets and closes them.

### Workflow D: List my notes, most recent first (Q13)

1. `GET /v1/notes?limit=50`. The query is a single index scan on `idx_access_user_recent`:
```sql
SELECT a.note_id, n.title, a.role, n.owner_id, a.last_activity_at
FROM note_access a
JOIN notes n ON n.note_id = a.note_id
WHERE a.user_id = :me AND a.revoked_at IS NULL AND n.deleted_at IS NULL
  AND (a.last_activity_at, a.note_id) < (:cursor_time, :cursor_id)   -- next pages only
ORDER BY a.last_activity_at DESC, a.note_id DESC
LIMIT 50;
```
2. **What moves a note to the top:** being shared with me (Workflow C step 3), and someone editing it. Edits bump `last_activity_at` for all collaborators **at most once a minute per note** (section 6.3), not on every keystroke.
3. On the device, the list is read from `local_notes` sorted the same way, so it works offline; the server list is used for first install and paging past what's cached.

### Workflow E: Offline editing and reconnect (Q10 / Q11)

1. **While offline:** every edit goes to the local CRDT state and the outbox. The user can read every note in `local_notes` (the device keeps all of the user's notes, which is feasible at ~50 notes × 100 KB). Viewers can read but the editor is read-only.
2. **On reconnect**, the Sync Engine does three steps in order:
   - **Pull the list delta:** `GET /v1/sync?since_change_seq=40211`. This returns notes newly shared, role changes, revokes and deletes, and which notes have a newer `latest_seq`.
   - **Pull note updates:** for each note with `latest_seq` > local `last_seq`, `GET /updates?after_seq=<last_seq>` and apply them to the local CRDT.
   - **Push the outbox:** `POST /updates` with the pending updates in order. Each gets a `seq`; retries are harmless thanks to `(note_id, client_id, client_update_id)`.
3. Because the local document already contains my offline edits **and** now everyone else's, and a CRDT merge gives the same result regardless of order, my device and the server end up with the same text. No "conflict" dialog.
4. The device stores `next_change_seq` as its new cursor.

### Flow diagrams

End-to-end: Priya and Sam edit the same note on different servers.
```mermaid
sequenceDiagram
    autonumber
    participant P as Priya's app
    participant C1 as Collab server 1
    participant DB as Postgres
    participant R as Redis pub/sub
    participant C2 as Collab server 2
    participant S as Sam's app
    P->>P: apply edit to local CRDT, add to outbox
    P->>C1: update {client_update_id: 88, payload}
    C1->>DB: latest_seq + 1 = 1215, insert note_updates
    DB-->>C1: committed
    C1-->>P: ack {88, seq 1215}
    C1->>R: publish note:{id} {1215, payload}
    R->>C2: {1215, payload}
    C2->>S: update {seq 1215}
    S->>S: merge into local CRDT
```

Offline reconnect:
```mermaid
flowchart TD
    A["Connection comes back"] --> B["GET /sync?since_change_seq=cursor"]
    B --> C{"For each changed note"}
    C -- "revoked or deleted" --> D["Remove from list; keep unsent edits<br/>as a private copy and tell the user"]
    C -- "new latest_seq" --> E["GET /updates?after_seq=local last_seq<br/>merge into local CRDT"]
    E --> F["POST /updates with outbox, in order"]
    F --> G{"Response"}
    G -- "acks with seqs" --> H["Delete from outbox, save cursor"]
    G -- "403 now a viewer" --> D
    G -- "network error" --> I["Retry later with same client_update_ids"]
```

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

*"The three things I'd go deep on: how concurrent and offline edits merge, how offline sync stays correct, and sharing with a 'most recent' list."*

### 6.1 Merging concurrent edits: why a CRDT

**Problem.** Priya and Sam both edit paragraph 3 at the same moment, or Sam edits for an hour on a plane. With whole-note saves, one of them loses, or gets a conflict to resolve by hand.

**Options.**
- **Last-writer-wins on the whole note:** simple, but silently throws away work. Only acceptable for a single-user app.
- **Operational Transformation (OT)**, what Google Docs uses: clients send operations ("insert 'x' at position 42"); a central server transforms each operation against the concurrent ones it has already applied so positions still line up. It works very well online, but every operation must go through a central server in order, and transforming a long offline session against hours of other edits is complex and fragile.
- **CRDT** (Conflict-free Replicated Data Type; libraries such as Yjs or Automerge): every character gets a unique id (device id + counter), and inserts say "after character X" instead of "at position 42". Deletes leave a tombstone. Any two copies that have seen the same set of updates are identical, **whatever order they arrived in**.

**Choice: CRDT, with the server keeping an ordered log.** The offline requirement decides it. A device can edit for a week and merge without the server doing any transformation. The server stays simple: it stores updates, numbers them, and relays them. It doesn't need to understand the text. The `seq` is not for merging; it's for **catch-up** ("send me everything after 1214") and gap detection.

**Trade-offs.**
- **Overhead:** each character carries metadata and deleted text remains as tombstones. Mitigated by compaction (below). Modern CRDT libraries keep a typical note within 1.5-3× its plain size.
- **"Correct" isn't always "intended":** if two people rewrite the same sentence, the CRDT keeps both edits interleaved deterministically. It never loses text, but a human may need to tidy it. That's the same experience Google Docs gives and is acceptable.
- **When I'd pick OT instead:** an always-online editor with a strong central server and no offline mode, especially if we already have OT infrastructure. When I'd pick LWW: single-user notes or per-field settings like the title's colour.

**Compaction.** The log grows forever. The Compaction Worker picks notes with more than ~1,000 updates since their snapshot, loads the snapshot, applies the updates, writes `note_snapshots(upto_seq = N)` and deletes `note_updates` with `seq <= N - 1000` (keeping a tail so recently-offline devices can catch up with small deltas). A device whose `last_seq` is older than the tail simply downloads the whole snapshot and merges it into its local copy, which a CRDT can do safely.

### 6.2 Offline sync that never loses or duplicates edits

**Problem.** Mobile networks drop mid-request. The app may be killed while syncing. The same edit may be sent twice, or a device may have missed updates.

**Solution: three guarantees, each with one mechanism.**
1. **Nothing is lost on the device:** every edit is written to SQLite (state + outbox) before anything is sent. The outbox is only cleared by an ack carrying a `seq`.
2. **Nothing is applied twice on the server:** `UNIQUE (note_id, client_id, client_update_id)`. A retry of update 88 finds the existing row and gets its original `seq` back. (CRDT updates are also idempotent to apply on devices, so a duplicate broadcast is harmless.)
3. **Nothing is missed by the device:** `seq` is gap-free per note. The device knows its last applied `seq` and asks for everything after it; pub/sub is only a fast path.

**Creating things offline** works because ids are client-generated UUIDs. There's no "temporary id, then rewrite everything when the server assigns a real one" step.

**Permissions change while offline.** Sam was an editor, went offline, edited, and in the meantime was downgraded to viewer. On reconnect the list delta says `role: viewer`, and pushing returns 403. We **don't** apply his edits (permissions win), but we don't silently drop them either: the app keeps them in a private "Sam's unsynced changes" copy and tells him. Same for a deleted note.

**Why not keep the device fully up to date all the time?** Mobile devices can't hold WebSockets open in the background. So the design is: WebSocket only for the note on screen; everything else syncs when the app opens (the `/sync` delta) or on a silent push notification.

**Trade-off:** storing every note on the device uses space. At ~50 notes it's trivial. For a heavy user with thousands of notes, I'd keep the list metadata for all of them and full content only for recently opened or pinned ones, and show "not available offline" for the rest.

### 6.3 Sharing, permissions and the "most recent" list (Q12 / Q13)

**Problem.** Permission checks happen on every WebSocket message. The list must include shared notes, sorted by recency, and a newly shared note must jump to the top.

**Permissions.** One row per (note, user) with `role` and `can_share` covers Q12's view / edit / share cleanly. Rules: only a row with `can_share` can share; you can't grant more than you hold; only the owner can delete the note or change the owner. The check is a primary-key lookup, cached in the Collab Service for the life of the socket, and refreshed when an `access_changed` event arrives on the note's channel. So a revoke takes effect on open sockets within milliseconds, and the 60 s Redis cache only affects new connections if the invalidation message were lost.

**Most recent first.** Putting `last_activity_at` on the per-user access row (not on the note) is what makes Q13 cheap:
- Sharing sets the recipient's `last_activity_at = now()`, so the note appears at the top of **their** list without changing anyone else's.
- The list is one index range scan `(user_id, last_activity_at DESC)`, no joins across all notes, no sort.

**Edits bumping recency:** a note with 5 editors typing produces ~10 updates/s; updating 5 access rows on each would be wasteful. The Collab Service updates `note_access.last_activity_at` (and `change_seq`) for all collaborators **at most once per minute per note** (it remembers the last bump time in memory, or `SET bump:{note_id} NX EX 60` in Redis). Trade-off: a list can be up to a minute behind on edit recency, which nobody notices. If product wanted "recent for me" to mean only my own opens/edits, I'd bump only the actor's row.

**Alternative:** a separate `user_notes` table for the list and a separate ACL table. Cleaner separation, but two writes to keep in sync on every share; one table is simpler at this scale.

### 6.4 Scaling and failures

- **Database growth.** `note_updates` is the big, write-heavy table (~40K inserts/s peak). Shard Postgres by `hash(note_id)`: all of a note's updates, snapshot and `latest_seq` counter live on one shard, so the sequence transaction is single-shard. `note_access` for the list is queried by `user_id`, so it's either a separate small database indexed by user or duplicated by user; it's tiny (a few rows per note).
- **The `latest_seq` row is a lock per note.** Fine for normal notes (a few writers). For a 100-editor desk memo, the Collab Service batches: it collects updates for that note for ~20 ms and assigns a range of seqs in one transaction. If it ever got hotter, I'd route all sockets of a hot note to **one** Collab server (consistent hashing on `note_id`), which becomes the sequencer in memory and writes batches.
- **Collab server crashes.** Clients reconnect to another server, catch up with `after_seq`, and resend anything unacked from the outbox with the same `client_update_id`. Worst case: some edits are applied twice to the wire and once to the log.
- **Redis pub/sub drops a message or Redis is down.** Clients detect the `seq` gap and fetch the missing updates; if Redis is fully down, clients fall back to polling `GET /updates` every few seconds. Slower, not wrong.
- **Postgres primary fails.** Synchronous replica promoted. Writes pause for seconds; clients keep typing locally and the outbox drains when it's back. That's the benefit of local-first: a server outage looks like a short offline period.

## 7. Interviewer Follow-ups

**1. "Why not just save the whole note with a version number and reject stale saves?"**
*Testing:* whether you can justify complexity.
*Answer:* that's optimistic locking and it's my v1 for a single-user app. With real-time collaboration, two typists would conflict every second, and after offline editing the user would have to merge by hand. Small mergeable updates remove conflicts entirely. If the interviewer drops collaboration and offline, I'd go back to v1.

**2. "Sam edited offline for a week and 500 updates happened meanwhile. Walk me through reconnect."**
*Testing:* offline sync mechanics.
*Answer:* `/sync` says the note has `latest_seq` 1,700 and his device is at 1,200. If 1,200 is still in the log tail, he downloads 500 small updates; if it was compacted away, he downloads the snapshot. His CRDT merges them with his local edits; then he pushes his outbox, gets seqs 1,701+, and everyone else receives those. Nobody resolves conflicts manually.

**3. "Two people delete and edit the same paragraph at the same time."**
*Testing:* whether you understand CRDT semantics, not just the buzzword.
*Answer:* the delete tombstones the characters that existed when the deleter saw them; the other person's new characters are inserted "after character X", so they survive, and everyone sees the new text where the paragraph was. Deterministic, nothing lost, maybe odd-looking. This matches Google Docs behaviour.

**4. "How do you revoke access immediately?"**
*Testing:* consistency of permissions vs. caches.
*Answer:* the revoke commits in Postgres first (source of truth), then invalidates the Redis role key and publishes `access_changed` on the note channel; Collab servers close that user's sockets. Every HTTP call checks the database or the invalidated cache. A copy already on the device can't be un-shown, as with any app; on next sync it's removed. If that's unacceptable (regulated data), I'd disable offline storage for those notes.

**5. "A desk memo is open by 300 people and 50 are typing."**
*Testing:* hot-key thinking.
*Answer:* the per-note seq row becomes the bottleneck. Route all its sockets to one Collab server via consistent hashing on `note_id`; that server sequences in memory and writes updates in batches every ~20-50 ms. Fan-out is 300 sockets on one server, which is fine. Presence (cursors) is throttled to a few updates per second per user, and isn't persisted.

**6. "Add version history: show the note as it was yesterday."**
*Testing:* whether the model supports it.
*Answer:* the update log already is history. Keep daily snapshots (`note_snapshots` becomes `(note_id, upto_seq)` with several rows) and store the log tail beyond that in cheaper storage. To show yesterday, load the snapshot before that time and replay updates up to the chosen `created_at`. Restore = a new update that sets the text back, so it merges like any other edit.

**7. "Share with a whole team, not individuals."**
*Testing:* how the permission model extends.
*Answer:* add `groups` and `group_members`, and allow `note_access` rows whose principal is a group. The check becomes "user row or any of the user's groups". For the list, either expand group shares into per-user rows asynchronously (fast list, fan-out on share) or query user and group rows and merge. With small teams I'd expand into per-user rows so the list query stays one index scan.

**8. "How would you add search across my notes?"**
*Testing:* adding a read path without hurting the write path.
*Answer:* the Compaction Worker (or a consumer of note changes) writes plain text of changed notes into Elasticsearch/OpenSearch every few seconds, with the list of user ids who can read it. Queries filter by user id. It's eventually consistent by a few seconds; on the device, SQLite full-text search covers offline.

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** a **local-first** client (SQLite with the note's CRDT state and an outbox) talks to a stateless **Notes API** for list, open, share and sync, and to a **Collab Service** over WebSockets for live editing. Redis pub/sub relays updates between Collab servers. Postgres is the source of truth.
- **Storage decisions:** notes stored as an **append-only log of CRDT updates** with a per-note gap-free `seq`, plus compacted **snapshots**. Permissions and each user's list live in one `note_access` table keyed by `(note_id, user_id)` and indexed by `(user_id, last_activity_at)`. Client-generated UUIDs for notes and `(client_id, client_update_id)` for idempotent uploads.
- **Critical data flow:** type → apply locally → outbox → Collab Service appends to the log and assigns `seq` → ack → publish → other devices merge. Offline: reconnect → `/sync` delta → pull updates after `last_seq` → push outbox.
- **Main trade-offs:**
  1. **Eventual consistency with automatic merge (CRDT) vs. locking or last-writer-wins.** Needed for offline; costs metadata and the occasional odd-looking merge.
  2. **CRDT vs. OT.** CRDT keeps the server a dumb ordered log and handles long offline sessions; OT is better for a purely online editor.
  3. **Denormalised recency on the access row**, debounced to once a minute, for a cheap "most recent first" list.
- **Biggest bottleneck:** the per-note sequence counter on very busy notes, handled by batching and, if needed, a single sequencer server per hot note. Device reconnect storms after an outage are absorbed because sync is incremental (`change_seq`, `after_seq`) and idempotent.

---

## Learning Notes (concepts worth being able to explain)

- **Local-first:** the app's source of reads and writes is the device's own database; the server is where copies meet. That single decision gives you offline (Q10/Q11), instant typing, and resilience to server outages.
- **CRDT in one sentence:** "each character has a unique id and inserts are relative to other characters, so applying the same set of edits in any order gives the same document." Be ready to contrast it with OT ("transform positions against concurrent ops on a central server").
- **Two different orderings:** CRDT merge order doesn't matter; the server's `seq` is only a catch-up cursor. Interviewers often probe whether you confuse the two.
- **Idempotency keys generated by the client** (`note_id`, `client_update_id`) make every retry safe, the same idea as Q1's `batch_id` and Q3's `event_id`.
- **Outbox pattern on the device:** persist first, send later, delete on ack. It's the client-side twin of Q3's "offset in the same transaction".
- **Soft deletes and tombstones for sync:** offline devices can only learn that something was revoked or deleted if the server keeps a record of it (`revoked_at`, `deleted_at`, `change_seq`).
- **How to present it:** start with v1 (whole-note save + version check), break it with "two people type at once" and "a day offline", then introduce the update log and CRDT. Volunteer the permission-revoked-while-offline case before being asked.
- **Compared with Q1-Q3:** Q1 was batch fan-out, Q2 low-latency streaming where only the latest value matters, Q3 counting and aggregation. Q5 is a **replication and merge** problem: many copies of the same data, edited independently, that must converge without losing work.
