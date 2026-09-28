# Q28. Local Market-Data Streamer: One Feed, Many Processes on the Same Machine

> **The question (from the PDF):** "Create a program which would stream data from some external data provider to several applications that are running on a machine. The external data provider sends info about trades being done on a stock exchange. Other applications are run as separate processes on the same machine; they can ask your program to send them data about exchange data on a certain stock. The main questions were about how to transfer data from your process to other processes, and how to support streaming of data of multiple stocks. Extra questions: what to do when the other processes that queried data die, and how do you manage the state of the application. No coding; we discussed approaches and I drew the solution on paper."

**Duplicates later in the PDF:** none. **Q29 (rate limiting service)** and **Q30 (notification service)** are different systems, so nothing is skipped.

**How this differs from Q2 (LSE feed for the Bloomberg Terminal):** Q2 had the same front end (a feed handler with sequence numbers and gap recovery) but delivered to **thousands of remote users over the network**, so it needed Kafka, Redis, WebSocket gateways and a history database. Q28 is **one machine**: one daemon and a handful of local processes. There is no database, no broker and no load balancer. The interview is about **operating-system mechanics**: which IPC mechanism moves data between processes, how one process fans out to many, how it notices a client died, and which process owns which state. Bringing Kafka into this answer would be the main way to fail it.

**Suggested 45-minute pacing:** requirements 5 min · entities + protocol 7 min · high-level design 13 min (IPC choice, control vs data channel, subscription registry, fan-out) · deep dive (slow consumers, client death, daemon restart and state, upstream gaps, scaling cores) 15 min · summary + questions 5 min.

---

## 1. Functional Requirements (≈5 min)

*"So there's one external feed of trades, and several processes on the same box that each want trades for some stocks. My program sits in the middle: it holds the single upstream connection and hands each local process exactly the symbols it asked for. The interviewer told us the hard parts: how bytes get from my process into theirs, how to handle many symbols at once, what happens when a client dies, and where state lives."*

1. **Connect to the external provider** and receive the stream of trades (symbol, price, quantity, time, trade id, sequence number).
2. **Local clients subscribe and unsubscribe** to individual stocks at any time, at runtime (e.g. "give me AAPL and MSFT", later "stop MSFT, add NVDA").
3. **Stream every trade** for a subscribed stock to each subscribing client, **in order**, with low latency.
4. **Support many stocks and many clients at once**: each client gets only its own symbols; the same symbol can go to several clients.
5. **Give a new subscriber the current state** (last trade, day volume) right away, so it doesn't wait for the next trade to know where the price is.
6. **Clean up when a client dies** (crash, `kill -9`, or hangs) without affecting anyone else, and **recover when my own process restarts**.

**Assumptions I'd state and confirm:**
- One machine (say a 32-core Linux trading or analytics server). **5–50 client processes**, written in C++, Java or Python, all run by us.
- The provider sends a **full feed of one exchange's trades over TCP** (or can take per-symbol subscriptions; I'll handle both). Around **8,000 symbols**, **~20K trades/s on average, bursts to ~300K/s** at the open and close.
- Latency goal: **tens of microseconds** from "trade arrives in my process" to "trade is readable by the client". This is market data on one box, so milliseconds would be a waste of the co-location. I'd confirm whether it's microseconds or milliseconds, because that choice changes the IPC mechanism (section 6.1).
- Clients want **every trade** (trades are events, so skipping one breaks a volume count or VWAP). This rules out simply sending "the latest price".

*Out of scope:* order entry, quotes/order books (same design, more messages), history storage, clients on other machines (a follow-up).

## 2. Non-Functional Requirements

| Requirement | Target | Why it matters here |
|---|---|---|
| **Low latency** | p99 < 20 µs daemon-in to client-readable; no syscall per message on the hot path | Clients are trading or pricing apps on the same box; that's the reason to be local. |
| **Isolation between clients** | One slow, hung or crashed client never delays or breaks the others | The classic failure of a naive fan-out is that one stuck reader blocks the writer. |
| **Ordering and completeness** | Per symbol, trades in exchange order; every gap is **detected and reported**, never silent | A client computing volume must know if it missed trades. |
| **Throughput** | 300K trades/s burst × fan-out to all interested clients | Bursts happen exactly when data matters most. |
| **Recoverability** | Daemon restart in ~1 s; clients reconnect and resubscribe automatically | A restart must be boring. |
| **Resource hygiene** | No leaked memory, shared-memory segments or upstream subscriptions after clients die | The daemon runs for weeks. |

**Key trade-offs I'd say out loud:**
- **Latency vs simplicity of IPC.** Unix domain sockets are simple and give me death detection and back-pressure for free, but cost a syscall and a copy per message. Shared memory is ~10× faster but I have to build framing, notification and liveness myself. I'll use **both**: sockets for control, shared memory for data.
- **Never block the producer vs never drop data.** On one machine with a live feed I can't do both for a client that stops reading. I choose **never block the daemon**; a slow client gets an explicit gap plus a fresh snapshot, and can replay recent trades.

## 3. Core Entities and Data Model (≈4 min)

There is **no database**. All state is in the daemon's memory, and I'd still describe it like a schema, because "how do you manage the state" is one of the asked questions. Each entity below says who owns it and whether it survives a restart.

- **Symbol**: a stock, interned to a small integer so hot-path lookups are array indexes, not string hashes.
- **Client session**: one connected process, with its control socket and its data ring.
- **Subscription**: a (client, symbol) pair. Kept in both directions: symbol → clients for fan-out, client → symbols for cleanup.
- **Trade message**: the fixed-size binary record written into rings.
- **Ring**: a shared-memory circular buffer, one per client, single writer (daemon), single reader (client).

### Symbols (array indexed by `symbol_id`)
```sql
symbols (
  symbol_id        UINT32  PRIMARY KEY,     -- dense 0..N, array index
  ticker           CHAR(8) UNIQUE,          -- 'AAPL'; hash map ticker -> symbol_id
  status           ENUM('LIVE','STALE','HALTED'),
  last_seq         UINT64,                  -- per-symbol trade sequence we assigned (1,2,3...)
  last_price       INT64,                   -- fixed-point, 1e-4 units (never floats for money)
  last_qty         UINT32,
  day_volume       UINT64,
  subscriber_count UINT32,                  -- refcount; drives upstream subscribe/unsubscribe
  unsub_deadline   TIMESTAMP NULL,          -- grace timer after last subscriber leaves
  recent_trades    RING<TradeMsg>[1024]     -- replay buffer for clients that fell behind
)
```

### Client sessions (map `client_id` → session)
```sql
client_sessions (
  client_id        UINT32  PRIMARY KEY,     -- assigned by daemon, never reused within a daemon epoch
  pid, uid         INT,                     -- from SO_PEERCRED on the socket; for logs and entitlements, NOT for liveness
  name             TEXT,                    -- 'risk-engine', from HELLO
  control_fd       INT,                     -- the Unix socket; EOF here = client is gone
  ring             SHM_REF,                 -- memfd + mapping, 4 MB = 65,536 slots x 64 B
  state            ENUM('ACTIVE','LAGGING','CLOSING'),
  dropped_msgs     UINT64,                  -- trades not written because the ring was full
  lag_events_1m    UINT32,                  -- how often it overflowed recently (eviction rule)
  last_heartbeat   TIMESTAMP
)
```

### Subscriptions (two in-memory indexes of the same fact)
```sql
subscriptions (
  symbol_id  UINT32  REFERENCES symbols,
  client_id  UINT32  REFERENCES client_sessions,
  PRIMARY KEY (symbol_id, client_id)        -- symbol -> small vector of client_ids (fan-out, hot path)
)
-- plus client_id -> set<symbol_id>        (cleanup when the client dies, cold path)
```

### Trade message in the ring (fixed 64 bytes = one cache line)
```
struct TradeMsg {           // written by daemon, read by client library
  u16 type;                 // TRADE, SNAPSHOT, GAP, STATUS, HEARTBEAT
  u16 version;
  u32 symbol_id;
  u64 symbol_seq;           // per-symbol, gap-free as seen by the daemon
  u64 exchange_seq;         // provider's sequence, for audit
  i64 price;                // fixed point 1e-4
  u32 qty;  u32 flags;      // flags: odd-lot, correction, ...
  u64 exchange_ts_ns;
  u64 daemon_rx_ts_ns;      // latency measurement
  u8  pad[8];
}
```

### Ring header (first cache lines of each shared-memory segment)
```
struct RingHeader {
  u64 magic, version, daemon_epoch;   // epoch changes on every daemon start
  u64 capacity;                       // 65,536 slots, power of two
  alignas(64) u64 write_seq;          // written ONLY by the daemon
  alignas(64) u64 read_seq;           // written ONLY by the client
  alignas(64) u64 daemon_heartbeat_ns;// daemon bumps every 100 ms; stale = daemon hung
}
```
The separate cache lines for `write_seq` and `read_seq` avoid false sharing between the two cores.

**Relationships:** symbol 1—N subscription N—1 client. A client owns exactly one ring. Symbol state and subscriptions are **soft state**: they can all be rebuilt (symbols from the provider's snapshot, subscriptions from the clients). That's the core of my answer to "how do you manage state" (section 6.4).

## 4. API Design (≈3 min)

There's no HTTP here; the "API" is a **local protocol over a Unix domain socket** plus a **client library** that apps link, which hides the shared memory. I'd keep the message set to what the requirements need.

**Transport:** `AF_UNIX`, `SOCK_SEQPACKET` at `/run/mdd/control.sock` (message boundaries preserved, connection-oriented, local only). File permissions on the socket plus `SO_PEERCRED` decide who may connect.

### HELLO (client → daemon, first message)
```
→ { "type": "HELLO", "protocol": 1, "name": "risk-engine", "want_notify_fd": true }
← { "type": "WELCOME", "client_id": 17, "daemon_epoch": 42,
    "ring_slots": 65536, "msg_size": 64 }
   + ancillary data (SCM_RIGHTS): ring memfd, eventfd
```
The daemon creates the ring with `memfd_create` and **passes the file descriptor over the socket**. No name in `/dev/shm`, so nothing to leak: the memory is freed when both sides close it.

### SUBSCRIBE / UNSUBSCRIBE
```
→ { "type": "SUBSCRIBE", "req_id": 5, "tickers": ["AAPL", "MSFT"] }
← { "type": "SUB_ACK", "req_id": 5,
    "results": [ { "ticker": "AAPL", "symbol_id": 311, "status": "OK" },
                 { "ticker": "MSFT", "symbol_id": 902, "status": "OK" } ] }
   then in the ring: SNAPSHOT(311, seq=88213, last=189.4200, vol=21.3M), SNAPSHOT(902, ...), TRADE ...

→ { "type": "UNSUBSCRIBE", "req_id": 6, "tickers": ["MSFT"] }
← { "type": "UNSUB_ACK", "req_id": 6 }
```
Idempotent: subscribing twice is a no-op that returns `OK` and a fresh snapshot.

### REPLAY (after a gap)
```
→ { "type": "REPLAY", "req_id": 9, "symbol_id": 311, "from_seq": 88214, "to_seq": 88790 }
← { "type": "REPLAY_ACK", "req_id": 9, "status": "OK" }            -- trades follow in the ring
← { "type": "REPLAY_ACK", "req_id": 9, "status": "TOO_OLD",
    "oldest_available": 88500 }                                     -- use the snapshot instead
```

### HEARTBEAT (both ways, every 1 s, over the socket)
Needed only to catch a client that is **alive but hung** (the socket stays open). A dead process is detected by the kernel closing its socket.

**Status codes:** `OK`, `UNKNOWN_SYMBOL`, `NOT_ENTITLED`, `LIMIT_EXCEEDED` (too many symbols for one client), `PROTOCOL_VERSION`, `TOO_OLD` (replay beyond buffer), `DAEMON_RESTARTING`.

### Client library (what app developers actually use)
```cpp
auto md = mdd::connect("risk-engine");          // HELLO, maps ring
md.subscribe({"AAPL", "MSFT"});
md.run([](const Trade& t) { ... },               // trades, in order per symbol
       [](const Gap& g)   { ... },               // explicit, never silent
       [](const Status& s){ ... });              // STALE / LIVE / DISCONNECTED
```
The library remembers the **desired subscription set** and replays it after any reconnect. That one detail answers "what if the daemon restarts".

## 5. High-Level Design (≈13 min)

*"I'll build it in two steps. Version 1: one daemon, a Unix socket per client, and I write each trade into every subscriber's socket. That works, and it's what I'd ship if the latency budget is milliseconds. Then I'll show why, at microseconds, I split it: control stays on the socket, data moves to a shared-memory ring per client."*

```mermaid
flowchart LR
  P[External data provider<br/>trades over TCP] -->|TCP, seq numbers| FH

  subgraph D[Market-data daemon · one process]
    FH[Feed handler thread<br/>decode · seq check · gap recovery]
    SS[(Symbol table<br/>last trade, volume, status,<br/>recent_trades 1024)]
    REG[(Subscription registry<br/>symbol → clients<br/>client → symbols)]
    FO[Fan-out<br/>same thread as feed handler]
    CT[Control thread<br/>epoll on Unix sockets]
    CQ[[SPSC command queue]]
    FH --> SS --> FO
    REG --> FO
    CT --> CQ --> FO
  end

  subgraph SHM[Shared memory · one ring per client]
    R1[Ring A · 4 MB]
    R2[Ring B · 4 MB]
    R3[Ring C · 4 MB]
  end

  FO -->|write TradeMsg, advance write_seq| R1
  FO --> R2
  FO --> R3

  A[Client A · risk engine] ---|control: Unix socket| CT
  B[Client B · VWAP calc] ---|control: Unix socket| CT
  C[Client C · UI server] ---|control: Unix socket| CT
  R1 -->|read, advance read_seq| A
  R2 --> B
  R3 --> C
  SD[systemd<br/>Restart=always] -.supervises.-> D
```

### Components

| Component | Responsibility | Reads / writes |
|---|---|---|
| **Feed handler** (thread, pinned core) | Holds the one TCP session to the provider, decodes frames into `TradeMsg`, checks the provider's sequence numbers, requests retransmit or snapshot on a gap, marks symbols `STALE` while recovering. | writes `symbols.last_*`, `day_volume`, `last_seq`, `recent_trades`, `status` |
| **Fan-out** (same thread) | For each trade: `subs = registry[symbol_id]`; for each client, write the 64-byte message into its ring and bump `write_seq`; signal eventfd if the client sleeps. | reads `subscriptions`; writes rings, `client_sessions.dropped_msgs` |
| **Control thread** | `epoll` on the listening socket and all client sockets. Handles HELLO, SUBSCRIBE, REPLAY, heartbeats, and hang-ups. Turns them into commands for the feed thread. | reads/writes `client_sessions` (socket side) |
| **Command queue** | Single-producer single-consumer queue from control thread to feed thread. Lets **one thread own all market state** without locks. | |
| **Rings** | Shared memory, one per client, single writer / single reader. | daemon writes slots + `write_seq`; client writes `read_seq` |
| **Client library** | Connects, maps the ring, spins or waits on eventfd, checks sequence numbers, calls the app's callbacks, auto-reconnects and resubscribes. | |
| **systemd** | Restarts the daemon if it crashes. | |

**Why one thread owns the state.** All mutations of symbols, subscriptions and ring writes happen on the feed thread, in the order they arrive. That kills whole classes of races: a subscribe can't interleave with a half-written trade, and the snapshot a new subscriber gets is exactly consistent with the next trade in its ring. The control thread does the slow, blocking things (accepting sockets, parsing requests) and never touches market state.

### Workflow A: a client connects and subscribes
1. Client library connects to `/run/mdd/control.sock`. The control thread reads `SO_PEERCRED` (pid, uid) and checks the uid against the entitlements file.
2. `HELLO`. Control thread creates a 4 MB `memfd`, writes the `RingHeader` (`daemon_epoch`, capacity), creates an `eventfd`, and sends both fds back in `WELCOME` with `SCM_RIGHTS`. Inserts `client_sessions(client_id=17, state=ACTIVE, ...)` and pushes `AddClient(17, ring)` to the command queue.
3. `SUBSCRIBE AAPL MSFT`. Control thread resolves tickers to `symbol_id`s and pushes `Subscribe(17, [311, 902])`.
4. Feed thread, **between two trades**, applies it: adds 17 to `registry[311]`, increments `subscriber_count`; if it went 0 → 1 and the provider supports per-symbol subscriptions, sends an upstream subscribe. Then writes `SNAPSHOT(311, seq=88213, last_price, day_volume, status)` into ring 17.
5. Every later AAPL trade (seq 88214, 88215, ...) is written to ring 17 after the snapshot. Because the same thread did both, there's no window where a trade is missed or duplicated between snapshot and stream.
6. Control thread sends `SUB_ACK`.

### Workflow B: a trade arrives and fans out
1. Feed handler reads a TCP frame, decodes it (ticker → `symbol_id` via the hash map, price to fixed point).
2. Checks the provider's `exchange_seq`. Expected → continue. Gap → section 6.5.
3. Updates `symbols[311]`: `last_seq += 1`, `last_price`, `last_qty`, `day_volume += qty`, appends to `recent_trades`.
4. For each client in `registry[311]` (typically 0–5 clients):
   - `if write_seq - read_seq < capacity`: copy 64 bytes into slot `write_seq % capacity`, then a **release store** of `write_seq + 1` (the client must never see the new index before the bytes).
   - else the ring is full → slow-consumer path (section 6.2).
5. If the client asked for notifications and is sleeping, `write(eventfd)` once per batch, not per message.
6. The client library spins on (or waits for) `write_seq`, reads the slot, checks `symbol_seq` is last + 1 for that symbol, calls `on_trade`, then **release-stores** `read_seq`.

Hot-path cost: an array lookup, a few 64-byte copies, no syscalls, no locks, no allocation. That's a few hundred nanoseconds per trade.

### Workflow C: a client dies
1. The process crashes or is `kill -9`ed. The kernel closes all its fds, including the control socket.
2. The control thread's `epoll` sees `EPOLLHUP`/EOF on `control_fd`. It marks the session `CLOSING` and pushes `RemoveClient(17)`.
3. Feed thread: for each `symbol_id` in `client → symbols[17]`, removes 17 from `registry[symbol_id]` and decrements `subscriber_count`. Any symbol reaching 0 gets `unsub_deadline = now + 30 s`.
4. Daemon closes its ring fd and unmaps it. The client's mapping died with the client, so the kernel frees the memory. Session row deleted.
5. Timer: if `unsub_deadline` passes and `subscriber_count` is still 0, send the upstream unsubscribe (only matters when the provider bills or throttles per symbol). The 30 s grace stops a client that is restarting from causing an unsubscribe/resubscribe storm upstream.

### Workflow D: the daemon restarts
1. Daemon crashes. Clients see EOF on the control socket (or, if it hung, `daemon_heartbeat_ns` in the ring header stops moving).
2. Client libraries report `STATUS: DISCONNECTED` to their apps and retry the connect with backoff (10 ms, 20 ms, ... capped at 1 s).
3. systemd restarts the daemon with a new `daemon_epoch`. It connects upstream, requests the provider's snapshot, marks all symbols `STALE` until the snapshot is in, then `LIVE`.
4. Each client library reconnects, gets a new ring, and **re-sends its desired subscription set**. Each symbol arrives as a `SNAPSHOT` followed by trades.
5. The library compares the new snapshot with the last trade it delivered: if the day volume or sequence moved, it emits a `GAP` to the app for the outage window rather than pretending nothing happened.

## 6. Deep Dive: Scalability, Trade-offs, Bottlenecks (≈15 min)

### 6.1 How to move data between processes (the main question)

**Problem:** the interviewer wants to see that I know the options and pick one for a reason.

| Mechanism | Latency / msg | Fan-out to N clients | Back-pressure / slow reader | Death detection | Verdict |
|---|---|---|---|---|---|
| **Unix domain socket** (stream or seqpacket) | ~2–5 µs, 1 syscall + 1 copy each side | N writes | Kernel buffer fills; non-blocking write returns EAGAIN, so I choose what to do | Free: EOF/EPOLLHUP | **Control channel.** Also a fine data channel if ms latency is OK |
| **TCP on localhost** | a bit worse than UDS | N writes | same | same | Only if clients may move to other hosts later |
| **Pipes / FIFOs** | like UDS | N pipes, one-way | same | EOF / SIGPIPE | Works, but one-way and no fd passing; UDS is strictly better |
| **POSIX / SysV message queues** | ~2–5 µs | N queues, kernel-limited sizes | fixed limits | none built-in; queues outlive processes | Awkward; leaks when clients die |
| **Shared memory ring per client** | ~0.1–0.3 µs, no syscall | N small copies | Daemon sees `read_seq`; never blocks | Not built-in; pair it with a socket | **Data channel** |
| **One shared broadcast ring, all clients read** (LMAX/Aeron style) | ~0.1 µs, one write total | 1 write, N readers filter | Slow reader is overwritten; detects it by sequence | Not built-in | Great for very wide fan-out; see trade-off below |
| **gRPC / HTTP / message broker** | 50 µs – ms | via the broker | yes | yes | Far too heavy for one box |

**Solution:** a **Unix socket per client for control** plus a **shared-memory ring per client for data**.

**Why it fits:**
- The socket gives me everything that's hard to build: connection identity (`SO_PEERCRED`), fd passing (so the ring needs no global name), and **kernel-guaranteed death detection**.
- The ring gives me the hot path with no syscalls, and **per-client isolation**: each client has its own buffer, so a slow one only fills its own.
- Per-client rings mean the daemon filters, so a client only ever sees its own symbols. That matters if some processes are not entitled to all data.

**Trade-offs and when to switch:**
- **Per-client ring vs one broadcast ring.** With a broadcast ring the daemon writes each trade once and every client reads everything and filters. That's cheaper when there are **many clients each wanting most symbols**. It costs: every client scans all trades (300K/s × 64 B = ~19 MB/s, cheap), no per-client entitlements, and a slow reader can't be helped because the writer never waits. With 5–50 clients each picking some symbols, per-client rings are simpler and cleaner. At 500 clients wanting the full feed, I'd switch.
- **If latency is milliseconds, I'd skip shared memory completely** and write to the Unix sockets. Half the code, and back-pressure and death detection come for free. I'd say this explicitly; it's the "don't overengineer" point.

### 6.2 A slow or hung client

**Problem:** client B stops reading (GC pause, bug, stuck on a lock). Its ring fills. The daemon can block, drop, or disconnect.

**Solution:** **never block the daemon**; degrade only that client, and make every loss explicit.
1. Ring full → don't write, count `dropped_msgs`, remember for each affected symbol the first skipped `symbol_seq`, set session state `LAGGING`.
2. When space frees up (checked on the next trade for that client, and on a 1 ms timer), write a `GAP(symbol_id, from_seq, to_seq)` and then a fresh `SNAPSHOT` for each affected symbol, and return to `ACTIVE`.
3. The client library either accepts the snapshot (fine for a price display) or sends `REPLAY` for the missing range, served from the symbol's `recent_trades` buffer of the last 1,024 trades (fine for a VWAP or volume calc). Replayed trades go into the ring in order before new ones for that symbol.
4. A client that overflows more than, say, 10 times a minute, or hasn't moved `read_seq` or sent a heartbeat for 5 s while its ring has data, is **disconnected** with a reason. Its library reconnects and starts clean.

**Why it fits:** blocking would let one bad client stall every trade for every other process, which is the worst outcome on a shared box. Dropping silently would corrupt everyone's volume counts. Gap + snapshot + optional replay keeps both properties.

**Trade-offs:** sizing matters. 65,536 slots at a 300K/s burst is ~200 ms of slack if the client subscribed to everything, and far more for a few symbols. Bigger rings hide pauses but use memory (50 clients × 4 MB = 200 MB, fine). **Alternative:** for a client that must never miss anything and can tolerate delay, offer a mode where it reads from a **journal file** instead (follow-up 7).

### 6.3 A client dies: detection and cleanup

**Problem:** processes crash, get `kill -9`ed, or hang. Shared memory has no idea anyone died.

**Solution:** liveness comes from the **control socket**, not from the ring and not from PIDs.
- **Crash / kill -9:** the kernel closes the socket → EOF within microseconds → cleanup as in Workflow C. Works even if the process had no chance to say goodbye.
- **Hung but alive:** socket stays open, so I add heartbeats every 1 s plus the "ring has data but `read_seq` hasn't moved for 5 s" rule → disconnect.
- **Why not PIDs:** polling `kill(pid, 0)` is racy because PIDs are reused. If I must track a process, `pidfd_open` gives a stable handle, but the socket is simpler and already there.
- **Memory:** because the ring came from `memfd` and was shared by fd, not by name, the kernel frees it when the last mapping and fd close. No `/dev/shm/*` files to garbage-collect after a crash. If I had to use named `shm_open` segments, I'd put `daemon_epoch` and `client_id` in the name and sweep stale ones at startup.
- **Safety:** the daemon treats everything in shared memory written by a client (just `read_seq`) as untrusted input: it clamps it to `[old read_seq, write_seq]`. A buggy or dying client can't make the daemon write out of bounds.
- **Upstream:** refcount + 30 s grace before unsubscribing upstream (Workflow C step 5).

### 6.4 Managing the state of the application

**Problem:** the interviewer asks "how do you manage state?" and wants to hear which state exists, who owns it, and what happens to it on each failure.

**Solution:** single owner, soft state, clients hold intent.

| State | Owner | Where | On client death | On daemon restart |
|---|---|---|---|---|
| Upstream session, last `exchange_seq` | feed thread | daemon memory | unaffected | rebuilt: reconnect + provider snapshot |
| Symbol table (last trade, volume, status, recent trades) | feed thread | daemon memory | unaffected | rebuilt from provider snapshot; `STALE` until then |
| Subscription registry (both directions) | feed thread | daemon memory | that client's rows removed | **rebuilt from clients**, which resubscribe |
| Client sessions, rings | control thread (socket side), feed thread (ring side) | daemon memory + shared memory | removed, memory freed | all gone; new epoch, new rings |
| **Desired subscriptions** | **client library** | client memory | gone with the client (correct) | **source of truth** for rebuilding the registry |
| Entitlements, config | ops | file on disk | — | re-read at start (and on SIGHUP) |

**Why it fits:** nothing in the daemon needs a database, because everything it holds can be recomputed from the provider (market state) or the clients (who wants what). That makes restart simple and correct. Concurrency is handled by **ownership, not locks**: one thread mutates market state and subscriptions; others send it commands through a queue.

**Trade-off:** trades that happen while the daemon is down are lost unless the provider supports replay by sequence. **Alternative:** persist `last_exchange_seq` (and optionally a journal of trades) to a local file every few ms; on restart, ask the provider to retransmit from there. I'd add that only if clients need completeness across daemon restarts, which I'd ask about.

### 6.5 Upstream gaps and a stale feed

**Problem:** the provider's TCP session drops, or its sequence numbers jump.

**Solution:** same pattern as Q2's feed handler, applied locally.
- Sequence gap → request retransmit of the missing range (or a snapshot if the provider has no retransmit). Buffer newer messages meanwhile.
- While recovering, mark affected symbols `STALE` and send `STATUS(STALE)` to their subscribers, so no app trades on a price it thinks is live.
- Disconnect → reconnect with backoff; optionally hold **two connections (primary and backup lines)** and take whichever copy of each sequence number arrives first (A/B arbitration).
- Recovered → `SNAPSHOT` + `STATUS(LIVE)`.

### 6.6 Traffic grows 10× or one core isn't enough

**Problem:** one feed thread decoding and fanning out 3M trades/s to many clients runs out of CPU.

**Solution, in order:**
1. **Measure first.** Decoding plus 64-byte copies is a few hundred ns per trade; one pinned core handles ~1–2M fan-out writes/s. Batch eventfd signals, keep the hot path allocation-free.
2. **Shard symbols across K feed threads** (hash of `symbol_id`, or by provider channel if the exchange already splits the feed). Each shard owns its symbols and subscriptions. Each client gets **one ring per shard** so every ring still has a single writer; the client library polls its K rings. Per-symbol order is preserved because a symbol lives on one shard.
3. If many clients want the whole feed, **switch those clients to a broadcast ring** (6.1) so the cost of a trade doesn't grow with the number of clients.

**Trade-off:** sharding loses ordering *across* symbols (AAPL on shard 1 and MSFT on shard 2 are no longer in one global order). Most consumers don't need it; if one does, it uses the `exchange_ts_ns`/`exchange_seq` to merge.

## 7. Interviewer Follow-ups

**1. "Why not let each application connect to the provider directly?"**
*Testing:* whether the middle process is justified.
*Answer:* The provider typically limits and bills sessions, and each app would decode the same bytes, handle the same gaps and reconnections, and use the same network bandwidth N times. One daemon gives one session, one decoder, consistent sequence handling, and one place to enforce entitlements. The cost is a single point of failure on the box, which is why restart has to be fast and clients reconnect on their own.

**2. "Why not just use Unix domain sockets for the data too?"**
*Testing:* whether shared memory is justified or just clever.
*Answer:* If the budget is milliseconds, I would. It's simpler, and the kernel gives me back-pressure and death detection. Shared memory wins when the target is microseconds: no syscall or kernel copy per message, and a client can busy-spin on a pinned core. I kept the socket anyway for control and liveness, so switching the data plane is a change inside the client library, not in the apps.

**3. "One client stops reading for 2 seconds. What happens to the others and to it?"**
*Testing:* isolation and explicit loss.
*Answer:* The others see nothing, since each has its own ring and the daemon never waits. The slow client's ring fills, the daemon stops writing to it and records what it skipped per symbol. When it catches up it gets `GAP` + `SNAPSHOT`, and can `REPLAY` from the last 1,024 trades per symbol. If it keeps happening, the daemon disconnects it and it reconnects fresh.

**4. "A client is killed with kill -9 while holding subscriptions to 500 stocks."**
*Testing:* resource cleanup without cooperation.
*Answer:* The kernel closes its socket, the control thread sees EOF, and the feed thread removes it from those 500 symbol lists using the client → symbols index. Refcounts that hit zero start a 30 s grace before an upstream unsubscribe. The ring was a memfd shared by fd, so the kernel frees it; nothing leaks in `/dev/shm`. No PID polling.

**5. "Your daemon crashes. What do clients see, and how do they recover?"**
*Testing:* state management and restart semantics.
*Answer:* EOF on the socket (or a frozen heartbeat in the ring header if it hung), so the library tells the app `DISCONNECTED` and retries. systemd restarts the daemon, which rebuilds market state from the provider snapshot. The libraries resubscribe from their own desired sets and get snapshots. Trades during the outage are reported as a gap. If that's not acceptable, the daemon persists its last upstream sequence and asks the provider to retransmit.

**6. "Now some consumers are on other machines."**
*Testing:* adapting the requirement.
*Answer:* Shared memory stops working across hosts. Remote consumers connect over TCP to the same daemon (a TCP transport next to the UDS one), or, at scale, the daemon republishes over UDP multicast on the LAN with sequence numbers and a retransmit service. Past that, you're in Q2: a distributed fan-out with gateways and a broker. The local path stays shared memory.

**7. "Some consumer must never miss a trade, even across its own restart."**
*Testing:* durability vs latency.
*Answer:* Add a **journal**: the feed thread appends each trade to a memory-mapped, append-only file per day (Chronicle Queue style). That consumer reads the journal by its own cursor, which it stores. It can lag or restart and resume from its cursor, with no gaps as long as the file exists. The live rings stay for latency-sensitive clients. The cost is disk I/O on the hot path, so the journal write is sequential and the flush is asynchronous.

**8. "How do you make sure a client only sees stocks it's entitled to?"**
*Testing:* security on a shared box.
*Answer:* The socket's `SO_PEERCRED` gives me the uid, checked against an entitlements file at `SUBSCRIBE` time (`NOT_ENTITLED`). Because each client has its own ring and the daemon filters, a client physically can't read other symbols. With a broadcast ring it could, which is one more reason for per-client rings here.

---

## 8. Final Interview Summary (≈2 min)

- **Core architecture:** one **market-data daemon** per machine holds the single provider connection. A **feed thread** decodes, checks sequence numbers, updates the symbol table and fans out. A **control thread** handles clients on a **Unix domain socket**. Each client gets a **shared-memory ring** (memfd passed over the socket) for data. A small **client library** hides it all and auto-reconnects. systemd restarts the daemon.
- **Storage decisions:** no database. In-memory **symbol table** (array by `symbol_id`, with last trade, day volume, status and a 1,024-trade replay buffer), a **two-way subscription registry**, **client sessions**. All soft state, rebuilt from the provider and from clients' desired subscriptions. Fixed 64-byte binary messages, fixed-point prices.
- **Critical data flow:** provider → feed thread (seq check) → symbol state → `registry[symbol]` → 64-byte write into each subscriber's ring → release `write_seq` → client library reads in order → callback. Subscribe = command to the feed thread, which writes `SNAPSHOT` then trades, so there's no gap or overlap.
- **Main trade-offs:**
  1. **Sockets for control, shared memory for data:** kernel-provided liveness and fd passing, plus syscall-free data. If latency were milliseconds I'd use sockets only.
  2. **Never block the daemon:** a slow client gets an explicit `GAP` + `SNAPSHOT` + optional `REPLAY`, and repeat offenders are disconnected. Others are unaffected.
  3. **Soft state with one owner thread:** simple restarts and no locks, at the cost of losing trades during a daemon outage unless we add a sequence checkpoint or journal.
- **Biggest bottleneck:** the single feed/fan-out thread during bursts (open/close), with fan-out cost growing with subscribers. Addressed with an allocation-free hot path, batched notifications, sharding symbols across threads with one ring per shard, and a broadcast ring for clients that want the whole feed.

---

## Learning Notes (concepts worth being able to explain)

- **IPC basics.** Processes don't share memory by default. The kernel moves bytes between them (sockets, pipes, queues: a syscall and a copy each way), or you map the same physical pages into both (shared memory: no kernel involvement per message, but you build framing and signalling yourself).
- **Unix domain sockets.** Sockets addressed by a file path, local only, faster than TCP on localhost. Two extras matter here: `SO_PEERCRED` (who is on the other end) and `SCM_RIGHTS` (send an open file descriptor to another process, which is how the daemon hands a client its ring).
- **memfd.** Anonymous memory with a file descriptor. Share it by passing the fd; the kernel frees it when the last user is gone. It avoids the leak problem of named `/dev/shm` segments.
- **SPSC ring buffer.** One writer, one reader, fixed slots, two counters. The writer only moves `write_seq`, the reader only moves `read_seq`; `write_seq - read_seq` is the fill level. No locks needed; you do need **memory ordering**: write the slot, then publish the counter with a release store; the reader loads the counter with acquire, then reads the slot.
- **False sharing.** Two cores writing different variables on the same 64-byte cache line slow each other down. Hence each counter on its own cache line and 64-byte messages.
- **Busy-spin vs eventfd.** A latency-critical client burns a core polling `write_seq` (lowest latency). Others block on an `eventfd` the daemon signals (a syscall, but no wasted CPU). Per client choice.
- **Death detection.** When a process dies, the kernel closes its fds. The peer of a socket sees EOF. That's why liveness belongs to the socket. PIDs are reused, so polling a PID is racy.
- **Single-writer principle.** If only one thread mutates a piece of state, you need no locks for it. Other threads send it commands through a queue. Same idea as an actor or an event loop.
- **Snapshot then stream.** A new subscriber needs the current state and then every change after it, with no gap or overlap. Doing both on the thread that applies changes makes that trivially consistent. Q2 and Q18 solved the same problem across machines with "subscribe first, then fetch snapshot, then discard older updates by sequence".
- **Compared with earlier questions:** Q2 is this design stretched across the network (Kafka instead of a thread, Redis instead of the symbol table, WebSocket gateways instead of rings, conflation instead of gap + replay). Q14 and Q18 also kept per-symbol state in memory owned by one worker. The ideas repeat; here the transport is the OS itself.
