# Architecture (lock before code)

This is the **constitution** for Chronos. Changing a locked decision after Phase 3 is a rewrite. Changing a listed extension is not.

**Amended 2026-08-18** after a spec self-audit: timer ownership, torn-write reachability, persist-before-send scope, HashMap crate coverage, scheduler keys, WAL/CRC, effect reordering, and enforcement gates are now locked below rather than left as "pick one later."

**Companion docs:** [01-understanding.md](01-understanding.md) (why), [03-research.md](03-research.md) (sources), [adr/README.md](adr/README.md) (decisions made since).

---

## How to read this document

| If you want… | Start here |
|--------------|------------|
| The one-sentence pitch | [Verdict](#verdict) |
| A mental model before details | [Big picture](#big-picture) |
| What to implement first | [Phase mapping](#phase-mapping-so-the-roadmap-does-not-fight-the-architecture) |
| The API contract (`Event` / `Effect`) | [The step function](#the-step-function-core-product-api) |
| Why we rejected Tokio / sync traits | [Locked decisions](#locked-decisions) |
| What not to build in v1 | [Explicit non-goals](#explicit-non-goals-v1) |

Read [01-understanding.md](01-understanding.md) first if terms like DST, linearizability, or persist-before-send are unfamiliar.

---

## Verdict

Build a **three-crate hexagonal system** whose core is a pure step function. Own the event loop. Do **not** put Tokio, MadSim, or Turmoil under the protocol. Model I/O as **submitted work + later completion events**, not as synchronous `write()`/`send()` inside Raft. Time is **tickless `u64` nanoseconds**. Storage records are **length-prefixed and checksummed** from day one. Default faults are crash / torn-tail / loss / delay / reorder / partition. **Fsync-lies stay off** until we implement protocol-aware recovery.

### The decision that prevents a Phase-4 rewrite

> **Raft never blocks on I/O.** It emits effects. The harness may crash between any two effects, and may delay or reorder **completions** of independent I/O. It must not reorder two `Append`s to the same node's WAL relative to emission order. Persist-before-send is an observable ordering on **vote and vote-grant** (and persist-before-ack on successful `AppendEntries` replies), not a blanket ban on `Send` in the same batch as `IoSubmit`.

Everything else in this document unpacks that sentence.

---

## Big picture

Chronos is not "Raft in Rust." It is **Raft as a pure function** that two different runtimes interpret:

```text
                         ┌─────────────────────────────────────┐
                         │         composition roots            │
                         │   chronos-sim        chronos-node    │
                         │   (deterministic)    (OS I/O)        │
                         └──────────────┬──────────────┬────────┘
                                        │              │
           inbound adapters              │              │  inbound adapters
           (scheduler, faults,           │              │  (TCP, CLI, timers)
            simulated clients)           │              │
                                        ▼              ▼
                         ┌─────────────────────────────────────┐
                         │   inbound port = Node::step         │
                         │   (State, Event) -> Vec<Effect>     │
                         │         chronos-protocol            │
                         └──────────────────┬──────────────────┘
                                            │ effects = outbound port
                                            ▼
                         ┌─────────────────────────────────────┐
                         │   outbound adapters (interpreters)  │
                         │  sim: queued net/disk/timer/entropy │
                         │  node: mio/files/SystemTime/rng     │
                         └─────────────────────────────────────┘
```

### One simulation tick (the product loop)

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant N as Node::step
    participant I as Interpreter (net/disk)
    participant C as Checkers

    S->>S: pop earliest WorldEvent (time, seq)
    S->>N: deliver Event
    N->>S: return Vec<Effect>
    S->>I: interpret effects in emission order
    I->>S: enqueue future completions / deliveries
    S->>C: run safety checks
    S->>S: append TraceRecord
```

1. Pick a **seed** → initialize one PRNG. All "random" choices (delays, drops, election timeouts) come from it.
2. A **single-threaded scheduler** holds a priority queue of world events.
3. Pop the earliest event, set virtual **now** to its timestamp, call `step(node, event) → effects`.
4. **Interpret** effects: queue delayed network delivery, mutate sim disk, schedule timer fires.
5. **Check** Raft safety after every event; check linearizability at end of run.
6. On failure: dump **seed + SHA-256(trace) + violating check**. Replay the seed on the same commit → same failure.

Raft is the protocol under test. The KV store is the demo application. **The replayable schedule is the product.**

### What "hexagonal" means here

Classic hexagonal architecture: the use case does not *call* outbound ports; it *returns* them as effects. Interpreters are the adapters.

| Layer | Role | Crate |
|-------|------|-------|
| Domain + protocol | Pure state transitions | `chronos-protocol` |
| Sim interpreter | Fake world for fuzzing | `chronos-sim` |
| Prod interpreter | Real files / sockets / clock | `chronos-node` |

This is the FoundationDB `INetwork` / `IAsyncFile` split — without pretending Raft is an async Rust service.

---

## Crate layout

**Do not add a fourth crate until it hurts.**

```text
chronos/
  Cargo.toml                  # workspace
  crates/
    chronos-protocol/         # domain + Raft + KV apply + Event/Effect types
    chronos-sim/              # scheduler, PRNG, sim net/disk, checker, fuzz, minify
    chronos-node/             # production interpreters + binary
  docs/
  clippy.toml                 # disallowed HashMap/Instant/fs/net/thread
```

### Dependency rule

Cargo enforces the crate graph; **Clippy + CI grep enforce what Cargo cannot:**

```text
chronos-protocol  ←── chronos-sim
       ↑
       └────────── chronos-node

sim and node never depend on each other outside tests
```

| Crate | May depend on | Must NOT import |
|-------|---------------|---------------|
| `chronos-protocol` | `std` only (+ tiny CRC if not hand-rolled) | `std::net`, `std::fs`, `std::thread`, `std::time::Instant`, `std::time::SystemTime`, `HashMap`, `HashSet` |
| `chronos-sim` | `chronos-protocol` | `HashMap`, `HashSet` (iteration order = determinism bug) |
| `chronos-node` | `chronos-protocol` | `HashMap` only for OS connection tables that never iterate into protocol state or hashed traces |

If `chronos-protocol` imports banned types, that is a **build-breaking bug** — even though Cargo would happily compile it.

### Source tree (protocol)

Feature-first and boring:

```text
src/
  lib.rs                 # re-exports; no I/O
  types.rs               # NodeId, Term, Index, RequestId, Timestamp(u64 ns)
  event.rs               # Event enum (what the world does to a node)
  effect.rs              # Effect enum (what a node asks of the world)
  raft/
    state.rs             # persistent + volatile + in-flight I/O
    step.rs              # the only state transition function
    log.rs               # append-only log + matching
    election.rs          # timeouts, votes, role
    replication.rs       # AppendEntries, nextIndex, matchIndex, commit rule
    base.rs              # when to build a base, taking one into use, sending and receiving one
  kv/
    machine.rs           # apply(entry) -> response; client sessions
    store.rs             # rows in three layers: tail, frozen tail, base
  wal/
    record.rs            # length + crc32 + payload (used by both sim and node)
  base/
    mod.rs               # one immutable file of sorted rows, sessions and hashed blocks; BaseOp
    build.rs             # old base + newer rows -> new file
    check.rs             # reads a new file back; shares no merge code with build.rs
  sha256.rs              # block names and trace digests
  codec.rs               # deterministic binary encoding for messages and WAL
```

### Source tree (sim)

No `interfaces/` folder with one implementation. No DI container. Composition lives in `cluster.rs` and `main.rs`.

```text
src/
  rng.rs                 # single seeded PRNG (ChaCha or Xoshiro, integer only)
  scheduler.rs           # min-heap keyed by (Timestamp, Seq)
  net.rs                 # delay/loss/dup/reorder/partition
  disk.rs                # per-node buffer + durable watermark + fault knobs
  bases.rs               # simulated base files and their faults
  model.rs               # the checker's own state machine and base file reader
  cluster.rs             # N nodes, dispatch Event to Node::step, interpret Effects
  trace.rs               # structured events; SHA-256; dump on failure
  check.rs               # five Raft safety properties
  history.rs             # client invoke/ok/fail for linearizability
  fuzz.rs                # swarm: seed → config → run
  minify.rs              # delta-debug the trace / fault schedule
  timeline.rs            # one run as JSON for the page in web/ (ADR-0006)
```

---

## The step function (core product API)

```rust
struct Node { /* raft + kv + in-flight io */ }

fn step(node: &mut Node, event: Event) -> Vec<Effect>
```

Properties:

- **Synchronous** — no hidden awaits inside Raft.
- **Single-threaded per node** — concurrency is many nodes in one scheduler loop.
- **No clock, no RNG** — `step` does not take `now` and never calls an RNG.
- **Allocation-honest** — effects are explicit; I/O is never "already done."

Timers are `ArmTimer { kind }`. The **interpreter** picks duration and deadline. Protocol code never computes an absolute timestamp.

Apply happens **inside** `step` when `commitIndex` advances. There is no `Effect::Apply`. The harness snapshots `last_applied` after `step` for checkers and the trace. One step applies at most `Limits::max_batch_bytes` of entries. If more is committed, as after a restart, `TimerKind::Apply` goes on with it, so that a leader with a long log still sends heartbeats. Reads wait for `last_applied`, so they never see the part in between.

### Events (world → node)

What the outside world can do to a node:

```text
enum Event {
    TimerFired { timer: TimerId },
    MessageReceived { from: NodeId, msg: Message },
    IoComplete { id: IoId, result: Result<(), IoError> },
    BaseDone { id: IoId, result: Result<BaseOut, BaseError> },     // completes BaseSubmit
    BlockRead { read: IoId, result: Result<Vec<u8>, IoError> },    // completes ReadBlock
    Recover { durable: Vec<u8> },   // durable WAL prefix after crash
    ClientRequest { req: ClientReq },
}

struct ClientReq {
    client: ClientId,
    request: RequestId,
    cmd: Cmd,                   // Get | OpenSession | Put { session, .. }. A Get never enters the log
}
```

**Crashes, partitions, and heals are world events**, not node events. The cluster harness applies them:

- **Crash** — discard volatile state and in-flight I/O for that node.
- **Recover** — deliver `Event::Recover` with whatever the sim disk (or real file) still considers durable.

On `Recover`, the node increments its I/O **incarnation** and resets the per-incarnation `IoId` counter. The harness **must** drop all in-flight I/O for that node on crash. Completions whose incarnation does not match are ignored. This prevents a late `IoComplete` from aliasing a post-restart submit.

### Effects (node → world)

What a node asks the world to do:

```text
enum Effect {
    Send { to: NodeId, msg: Message },
    IoSubmit { id: IoId, op: IoOp },
    BaseSubmit { id: IoId, op: BaseOp },   // work on base files, one at a time, in order
    ReadBlock { read: IoId, root: Hash, name: Hash, offset: u64, len: u32, source: BlockSource },
    DropBases { keep: Option<Hash> },      // delete every other base file; not answered
    Discard(Discarded),                    // entries and rows no longer needed; freeing them takes long
    ArmTimer { id: TimerId, kind: TimerKind },
    CancelTimer { id: TimerId },
    Reply { to: ClientId, request: RequestId, resp: ClientResp },
    Halt,  // disk failed: drop outstanding I/O, restart with Recover (ADR-0003)
}

enum TimerKind { Election, Heartbeat, BaseRetry, Apply }

enum IoOp {
    Append { bytes: Vec<u8> },  // one or more complete WAL records, emission order
    Fsync,
    Replace { wal: NewWal },    // the whole WAL, atomically; durable when it completes.
                                // Shares its entries with the log. The interpreter encodes them
}

struct IoId {
    incarnation: u64,
    local: u64,
}
```

**Who assigns IDs:**

| ID | Assigned by | Why |
|----|-------------|-----|
| `MsgId` | Harness (at enqueue) | Needed for trace minimization; not on `Send` effect |
| `IoId`, `TimerId` | Node | Completions and firings must match what `step` is waiting on |
| `ClientId`, `RequestId` | Client | Idempotency and linearizability checking |

### Walkthrough: election timeout without blocking

When a follower's election timer fires, `step` must **not** send `RequestVote` until the vote metadata is durable. A simplified sequence:

```text
Event:  TimerFired(Election)
Effect: [ IoSubmit(Append Meta{term, votedFor}), IoSubmit(Fsync) ]
        (no Send yet)

Event:  IoComplete(Fsync, Ok)
Effect: [ Send(RequestVote) ... ]

--- harness may crash anywhere above ---
```

If the harness crashes after `IoSubmit` but before `IoComplete`, the node restarts from the durable prefix. If it crashes after `IoComplete` but before `Send`, the vote may not have been sent — safe. If it crashes after `Send` but the vote was never persisted, the checker catches a persist-before-send violation.

### Walkthrough: leader replication (Send + IoSubmit in same batch is legal)

A leader may append an entry and immediately `Send` `AppendEntries` to followers in the **same effect batch**:

```text
Effect: [ IoSubmit(Append Entry), Send(AppendEntries) ... ]
```

That is legal. What is **not** legal: the leader counting itself toward `matchIndex` / commit before its own append's `IoComplete(Ok)`.

### Walkthrough: a read (ReadIndex, no log entry)

```text
Event:  ClientRequest(Get k)
Effect: [ Send(AppendEntries { round: r }) to every follower ]
        remember (k, read_index = max(commitIndex, index of this term's no-op), r)

Event:  MessageReceived(AppendEntriesResp { term: same, round >= r }) from a majority with us
        and lastApplied >= read_index
Effect: [ Reply(value of k) ]
```

Every `AppendEntries` carries the leader's `round`, and every answer echoes it, failed log matches and answers that waited for an fsync included. An answer to round `r` proves that the follower was still in this term after the round started, so no later leader existed when the read arrived. Reads that arrive while a round is unconfirmed share the next one. On loss of leadership, and on `Halt`, waiting reads are answered `NotLeader`.

### Bounded replication

- One `AppendEntries` holds at most `Limits::max_batch_bytes` (1 MiB) of encoded entries, or one larger entry.
- A follower owes an answer to at most one entry-carrying `AppendEntries`. While it does, it gets only empty messages for read rounds. A heartbeat assumes the batch was lost and sends it again.
- A leader keeps at most `Limits::max_waiting` (1,024) requests waiting and answers `Busy` beyond that. `Busy` means not executed.

- A follower that rejects an `AppendEntries` says how far the logs may agree: the end of its log, or the entry before the term that differs. The leader goes there at once instead of one entry back per round trip.

### Bases: the log is cut, the state is not lost

[ADR-0005](adr/0005-truth-check-hint.md) sections 4 to 7. The state machine has three layers: rows written since the last freeze, frozen rows that a build is merging, and the base, an immutable file of sorted rows in blocks. Every block is named by its SHA-256 in the head of the file, and the SHA-256 of the head is the root, which names the file.

```text
Enough was applied (Limits::build_bytes, 64 MiB)
Effect: BaseSubmit(Build)            freeze the rows, write the new file
Effect: BaseSubmit(Sync)             fsync, rename to the root, sync the directory
Effect: BaseSubmit(Check)            read it all back, compare with what it was built from
Effect: IoSubmit(Replace)            new WAL = Meta, BaseRef { index, term, root }, later entries
then    cut the log in memory, use the new base, DropBases { keep: root }
```

Each step waits for the completion of the one before. A crash finds the old WAL or the new one, and the base that it names is there. A failed `Build`, `Sync` or `Check` is counted, its file is deleted at once (a full disk needs the room for the WAL), and `TimerKind::BaseRetry` tries again from the same frozen rows. The leader answers writes `Busy` once the rows since the base pass four times the threshold.

`BaseOp::run` does every operation, in the protocol crate, against the small trait `BaseFiles`. An interpreter only supplies the files. It may run base operations on another thread, one at a time and in order, next to the WAL and to `ReadBlock`.

**Reads.** A read that needs a block emits `ReadBlock` and waits. `step` checks the bytes against the name. If the base changed meanwhile, the lookup starts again.

**Hints.** `ReadBlock` asks `BlockSource::Hint` first, then `BlockSource::Disk`. A hint may be wrong, slow or gone: an answer that does not match the name, an error, or silence until the next heartbeat all send the read to disk. They are counted (`hint_refused`, `hint_absent`) and never count as damage. A block that was read from disk and matched is offered back (`OfferHint`). In the simulator the hint of a node is honest or lies in nine ways (`chronos-sim/src/hints.rs`), and in about a third of the runs every node's hint lies.

**No usable base.** After `Recover`, a node reads the head of its base before it may campaign. If the head or a block does not match its name, the base is damaged: the node steps down, never campaigns, never answers reads, and says so in `AppendEntriesResp::needs_base`. It still votes and acknowledges entries. The leader sends its base in pieces (`InstallBase`, answered by `InstallBaseResp { received }`), and builds a newer one first if its own is older than what the follower needs. A follower whose next entry was cut gets the base in the same way. A received base goes through the same steps from `Sync` on. While its WAL is being replaced the node ignores `AppendEntries`, because the log in memory still belongs to the old WAL.

### Persist-before-send (narrow, checkable)

A `Send` in the same effect batch as an `IoSubmit` is **legal** for log replication. The load-bearing invariants (sofa-jraft class):

1. **Persist-before-send (votes).** Do not `Send` `RequestVote` or a *granting* `RequestVote` response until `IoComplete(Ok)` has returned for a persist whose cookie covers that `(term, votedFor)`.
2. **Persist-before-ack (log).** Do not `Send` a successful `AppendEntries` response until `IoComplete(Ok)` has returned for a persist whose cookie covers the acked log prefix.

Each in-flight persist carries a cookie the checker can read:

```text
struct PersistCookie {
    term: Term,
    voted_for: Option<NodeId>,
    last_index: Index,
    last_term: Term,
}
```

Node state includes `in_flight: BTreeMap<IoId, InFlight>` and `durable: PersistCookie`. Each `InFlight` carries the cookie and the log generation at submit. After `IoComplete(Ok)` of an `Fsync`, `durable` advances to that cookie. Two rules decide what the completion still proves:

- If the log was cut since submit (`log_gen` differs), the log part of the cookie is void.
- An `AppendEntries` ack is sent only if the log generation and the term are both unchanged. The leader resends, so a dropped ack costs one heartbeat.

`Node::truncate_log` is the only way to drop the end of the log outside recovery, apart from a received base that replaces a log it does not match. It lowers `durable`, bumps `log_gen`, and drops clients waiting on a cut entry.

The checker does **not** trust `durable`. It replays the durable bytes of the simulated disk and compares those with the outgoing vote or ack ([ADR-0004](adr/0004-disk-truth-oracle.md)).

### Disk errors stop the node

Any `IoComplete(Err)` makes `step` answer every waiting client `Io` (outcome unknown), emit `Effect::Halt`, and ignore everything except `Event::Recover`. The disk itself also stops: after its first error every later operation fails and changes nothing until the node restarts ([ADR-0003](adr/0003-fail-stop-disk.md)). Base files are the exception. An error there does not stop anything, because the WAL still holds what the new base was meant to replace.

### Why not synchronous `Disk::write() -> Result`

That API cannot express:

- fsync still in flight while a vote RPC is on the wire,
- disk delay of 40ms during an election,
- crash between "buffer updated" and "durable watermark advanced,"
- reordering disk *completion* vs message delivery.

TigerBeetle and Dropbox Trinity both intercept **completions**. We start there.

Phase 1 (trivial WAL KV) already uses submit/complete, so the toy store teaches the real pattern. A sync trait for the toy would be thrown away at Phase 2.

---

## Time, entropy, and identity

| Concern | Rule |
|---------|------|
| **Time** | `Timestamp(u64)` nanoseconds, origin 0. Scheduler sets `now` to the popped event's timestamp. No ticks. Heap key is `(time, seq)` with `seq` a **single global** `u64` incremented at enqueue, never per-node, never reset within a run. Do not PRNG-shuffle a ready list. Jitter the *scheduled* time so ties are rare; `seq` still breaks remaining ties. |
| **Entropy** | One `Rng` in the sim. Delays, drops, which node the client hits, **and election-timeout durations** all from it. Heartbeat duration is a fixed config value. Protocol never calls RNG: `ArmTimer { kind: Election }` is interpreted as `at = now + rng_in_[T, 2T]`. |
| **Ids** | `NodeId(u8)` from config. `IoId { incarnation, local }` and `TimerId(u64)` from the node. `MsgId(u64)` from the harness at enqueue. `ClientId(u64)`, `RequestId(u64)` from the client. |
| **Collections** | `BTreeMap` / `BTreeSet` / `Vec` in **protocol and sim**. `HashMap` / `HashSet` is a determinism bug in either crate. |
| **Numbers** | No `f64` in protocol or in scheduled times. Delays are integer nanoseconds. |
| **Encoding** | Hand-rolled little-endian length-prefixed binary. No JSON. No `serde`. Codec must be identical on Windows/Linux. |

Production entropy (the seeds `std` gives its hash maps) and production time (`Instant`) live only in `chronos-node`. The node interpreter turns `ArmTimer { kind: Election }` into an OS deadline using its own RNG / config range, same contract, different entropy source.

### Scheduler fairness

No OS thread scheduling. Heap key is total: `(Timestamp, Seq)` where `Seq` is one global counter on the scheduler, incremented every enqueue (timers, deliveries, completions, crashes, client ops).

A per-node seq would bias same-time events by `NodeId` and would change order when cluster size changes. **Never do that.**

---

## Simulated world

Single thread. One priority queue of world events.

```text
loop:
  pop earliest WorldEvent                    # key = (time, global_seq)
  now = event.time
  apply to cluster (deliver / complete io / fire timer / crash / partition / client)
  if it targeted a node: effects = node.step(...)
  interpret effects in emission order:
    Append: apply to bytes immediately, enqueue completion
    Fsync / Send / ArmTimer: enqueue completion or delivery
  check invariants
  append structured TraceRecord              # no host clock, no paths
```

Phase 1 uses a simpler `drive()` loop (delay-0 `VecDeque`) before the full heap scheduler lands in Phase 2. The contract above is the target shape.

### Network model

| Behavior | How it works |
|----------|--------------|
| **Send** | Harness assigns `MsgId`, computes `delivery_at = now + delay_ns` (delay from PRNG, possibly 0) |
| **Drop / duplicate** | Per link policy, seed-driven |
| **Partition** | Adjacency matrix (symmetric by default; asymmetric is a flag). Drop if `!connected(from, to)` |
| **Reorder** | Falls out of per-message random delay. No special reordering data structure until a test needs it |
| **Crash of sender** | Messages already on the wire survive. Receiver may still get them. Raft terms make stale RPCs safe |
| **Crash of receiver** | Disk `IoComplete`s for that node do **not** survive |

### Disk model

Per node:

- `bytes: Vec<u8>` — the buffer the process sees,
- `durable_len: usize` — last fsync the sim decided succeeded,
- in-flight `IoOp`s with scheduled completion times.

**Rules:**

| Operation | Behavior |
|-----------|----------|
| `Append` | Mutates `bytes` immediately, **in emission order**. Does **not** move `durable_len`. Two `Append`s from one `step` are never reordered on that node's byte buffer |
| `Fsync` | Submitted against a **length-at-submit** snapshot. On `Ok`, `durable_len` rises to it. A write issued after that fsync was submitted cannot sneak into it |
| `Replace` | Changes the file at once. Until it completes, a crash may bring the old file back. An fsync of the old file that completes late says nothing about the new one |
| Base files | A synced file is durable when `Sync` completes. Before that a crash leaves it missing, cut short or whole |
| Completions | `Append`, `Fsync`, and `Send` completions **may** be delayed and reordered relative to each other — that is the interleaving we test |

**Crash (honest durable prefix + torn suffix):**

1. Keep `bytes[0..durable_len]` intact.
2. Replace `bytes[durable_len..]` with a seed-chosen prefix of the in-flight `Append`s that had been applied to the buffer (0..=full pending tail). That prefix may end mid-record. This is the **torn tail**. It is **not** an fsync-lie: `durable_len` still means "fsync succeeded."
3. Drop in-flight I/O. Deliver `Recover`.

**Recover:** scan records from offset 0. A record whose CRC is right but that cannot be decoded is refused: the node does not start and the file stays as it is. Otherwise stop at first header that does not fit, or whose CRC fails. Truncate `bytes` (and `durable_len` if needed) to the end of the last good record. Then replay records into volatile Raft/KV state.

**Never in-place overwrite.** `(currentTerm, votedFor)` is a `Meta` record appended to the same WAL, not a separately-seeked header. Last `Meta` on recover wins. Log entries are `Entry` records. A `BaseRef` record says which base covers the start of the log. It only occurs right after the first `Meta`, because the whole WAL is replaced to write it.

### WAL record layout

Little-endian, identical in sim and node:

```text
[u32 payload_len][u32 crc32][payload]
```

`crc32` is CRC-32/ISO-HDLC (the zlib polynomial `0xEDB88320`) of `payload_len.to_le_bytes() || payload`. A torn `len` field fails the CRC or the "header does not fit" check.

### Fault knobs

All seed-driven, all recorded on the trace:

| Knob | Default fuzz | Notes |
|------|----------------|------|
| Delay I/O completions | on | Required for interleaving |
| Crash | on | |
| Torn suffix past `durable_len` | on | in-flight append prefix; CRC truncates |
| Fail fsync with Err | on | the disk stops, the node halts and restarts |
| Fail append with Err | on | same |
| Fail a write or sync of a base file | on | the build fails and is tried again |
| Wrong base with matching names | on | a build that lost a row or changed a session; the check refuses it |
| Slow builds | on | about as long as an election |
| Damage a base in use: a block, the head, or the whole file | on, for a minority of nodes | the node needs another node's base |
| Fail fsync with Ok but do not advance durable_len | **off** | lying firmware; needs PAR |
| Bitrot inside a durable record | off | needs replica repair |
| Misdirected write | off | PAR |

**Torn tail and fsync-lie are different knobs.** Torn tail mutates only `bytes[durable_len..]`. Fsync-lie reports success without moving `durable_len`.

---

## Raft vs KV (do not fuse them)

```text
Client -> (client_id, request_id, cmd) -> log entry -> replicate -> commit -> apply(KV)
```

| Concern | Rule |
|---------|------|
| Log payload | `NoOp`, `OpenSession`, or `Put` with its session and request number. There is no payload for a read |
| KV apply | If the session has seen the request number, answer the original result (no second mutation). DDIA exactly-once semantics. The state machine alone decides this, so a retry is one more log entry |
| Sessions | **State-machine state** inside `kv/machine.rs`. Per session: the highest number and a 64-bit window below it. A number more than 63 below the highest, or an unknown session, is `Expired` (outcome unknown). At most `Limits::max_sessions` (10,000); the least recently used one goes, judged by log index. Every node needs the same limit. Covered by State Machine Safety |
| Reads | **Not log entries.** The leader answers from its state machine after a round and its no-op ([walkthrough](#walkthrough-a-read-readindex-no-log-entry)). Serving `Get` without either one fails linearizability; both are planted bugs |
| New leader | Appends a **no-op** (or equivalent current-term entry) before committing old-term entries. Figure 8 is a checker case |
| Membership | Static cluster in v1. No membership change |
| Log | Holds only the entries after the [base](#bases-the-log-is-cut-the-state-is-not-lost). A recovered node starts with `commitIndex = lastApplied` at the index of its base |

---

## Checkers (two independent oracles)

Run **after every world event** (cheap) plus **at end of run** (history).

### White-box (Raft safety)

After each event, inspect all nodes' in-memory logs and roles:

1. **Election Safety** — at most one leader per term
2. **Leader Append-Only** — leaders never overwrite or delete entries in their own log
3. **Log Matching** — if two logs share index+term, all preceding entries match
4. **Leader Completeness** — committed entries in term T appear in every later-term leader
5. **State Machine Safety**: applied[index] unique across nodes, including the KV sessions

A log that was cut is not a blind spot: the checker keeps every applied entry and uses its own copy where a base has replaced the log.

**Engineering invariants** (catch bugs earlier):

- Persist-before-send / persist-before-ack (durable **bytes** vs outgoing vote/grant/AE-success, including the term and the exact entries)
- A leader commits an index only when a majority of disks hold that exact log prefix (`CommitNotDurable`)
- A durable WAL names only a base that the same disk durably holds, and the log starts exactly there (`BaseNotDurable`)
- Every base a node starts to use has the rows, sessions, index and term that the applied entries give (`BaseMismatch`). The checker reads the file with its own reader and compares it with its own state machine (`model.rs`)
- `commitIndex` never decreases
- A leader only counts replicas to commit entries with `entry.term == currentTerm`
- A leader does not advance its own `matchIndex[self]` for an entry until the corresponding `Fsync` has `IoComplete(Ok)`

### Black-box (KV linearizability)

Simulated clients record `{op, invoke (time, seq), complete (time, seq), result}` keyed by `(client, request)`. `Effect::Reply` carries `RequestId` so a late `NotLeader` cannot close an earlier in-flight op.

Happens-before is `(time, seq)`, not timestamp alone. At end (and on failure), check linearizability against a sequential map spec (Porcupine algorithm; small version for a register/map — state space is the map).

A retry with the same `(client, request)` is another attempt at the same operation. The operation fails only if every attempt definitely failed (`NotLeader`, `Busy`, `Invalid`).

Each key is searched on its own, because a history is linearizable exactly when the history of every key is. Unanswered writes whose value no read returned are left out: they cannot change the verdict.

Failed/unknown ops (timeout after possible apply, `Io`, `Expired`) stay in the history as incomplete. An unmatched `Reply` is a recorder error, not a silent drop.

**Do not** implement linearizability by comparing all KV maps every tick — partitions make them legally diverge on uncommitted data.

### Liveness (optional, separate flag)

If a majority remains fully connected for `T_ns = 10 * max_election_timeout` with no further crashes or partitions, a leader exists and a client write commits.

If that premise is false (window not elapsed, or no connected majority), the implication is vacuously true — do not fail. **Never enable this in a run that injects permanent partitions.**

**Quiet period (swarm).** Every swarm run ends with `quiet_ns = 10 * max_election_timeout` in which all faults stop, partitions heal, and dead nodes restart. Then one key is written, which proves the cluster still commits, and every key the run touched is read. An unanswered request is a `Liveness` failure, and so is a node that has not caught up by the end or still has a base it knows to be damaged. If a base was damaged, the period is three times as long and the client asks three times, because its read may be the first to find the damage. A read's value also feeds linearizability, so a lost acknowledged write shows up here. Delays are capped at 1 ms in this period, so repeated split votes cannot look like a liveness bug.

---

## Fuzzing and minimization (product loop)

```text
seed → PRNG → swarm config → run → check → (on fail) trace + minimize
```

1. Seed → PRNG → swarm config: `n` in {3,5}, timeouts, delay distributions, fault probabilities, buggify flags, client rate.
2. Run until `max_ns` or invariant fail.
3. On fail: write `fail-<seed>.trace`, print seed, hash, first violating check.
4. CI: run seed twice at the start of every sim test (`assert_eq!(hash(run(s)), hash(run(s)))`). Then N random seeds.
5. Minimize: delta-debug the **fault/delivery schedule** (the extra world events), not "randomly delete Raft internals." Re-run from seed with a filtered schedule, or replay a recorded event list if the recorder is complete. Prefer recording the schedule (drops, partitions, crashes, completion order) so replay does not need the PRNG to make the same choices after a deletion.

**Trace hash:** SHA-256 of the concatenation of little-endian encoded `TraceRecord`s. No wall clock, hostname, path, or `std::hash::Hasher` (toolchain-unstable). Same seed + same commit ⇒ same digest on Windows and Linux.

**Clients.** 75% of requests go to the node a client last knew if it still believes it leads, else to the leader of the moment. The rest go to a random node. 25% are sent again later with the same request id. Every written value is unique. A client opens its sessions through the protocol, sends `OpenSession` again until it is answered, and holds its writes until then.

**Isolation.** Half of the brutal runs cut one node off from all others. Single cut links do not produce stale reads: a deposed leader hears of its successor through another node.

**Low limits.** A quarter of the runs use small `Limits`, so batching, `Busy` and session eviction are reached. Their clients also open more sessions and skip request numbers, which reaches `Expired`. The quiet period uses the production limits, except for the number of sessions, which is replicated state.

**Bases.** 60% of the runs build a base after a few writes, with tiny blocks and pieces. Half of those damage the bases of a minority of nodes, and most of them spoil some builds. `--coverage` prints how many bases were built, received, refused and found damaged. A test fails if that stops happening.

**Minimizer delays.** Candidates run with default delays first, because that result replays from its atoms alone. If nothing shrinks, they run with the recorded delays.

**Buggify** (legal weirdness): extra delay on an otherwise-fast fsync; reject an RPC that could have been accepted (on a minority of nodes only); election timeout at the extreme of the legal range. Correctness must not depend on "fsync is always faster than the election timer."

**Fault rates:** keep a mode that is *mostly healthy*. A 90% drop rate only explores "no leader." Swarm should mix calm and brutal runs (FDB).

---

## Production node (so sim is not a cousin)

`chronos-node` interprets the same `Effect`s:

| Effect | Production interpreter |
|--------|------------------------|
| `Send` | A frame `[len][crc32][message]` on the TCP link to that node. A full queue or a broken link drops it: Raft sends again |
| `IoSubmit` | A thread that takes all waiting work, appends it, syncs once (`fdatasync`, `FlushFileBuffers` on Windows) and then reports all of it. Same WAL record format. `Replace` encodes the new file record by record, syncs it and renames it over the old one |
| `BaseSubmit`, `DropBases`, `Discard` | A second thread. Files in `<wal>.bases/`, one per root, through `BaseFiles`. A new file is synced every 1 MiB, or the WAL would wait for all of it |
| `ReadBlock` | `Hint`: a RAM cache with a byte limit, asked at once. `Disk`: a third thread, so that a read does not wait for a build |
| `ArmTimer` | A deadline by `Instant` (never `SystemTime`) that the loop sleeps until |
| `Reply` | A frame to the client. One that does not read its answers is disconnected |
| `Halt` | The process ends with exit code 1. Whoever started it starts it again (ADR-0003) |
| Completions | Become `Event`s in the queue of the one thread that owns the `Node` and calls `step` |

The election timeout still comes from a range in the node interpreter (`--election-ms`, and up to twice that), not from protocol code. A heartbeat is a sixth of it.

Whatever happened first is handled first: a timer that is due waits for the messages from other nodes that came before it was. After a long step, a heartbeat that came in time still stops the election. No step takes longer for a longer log: with 1,000,000 entries, the longest one after the start took 28 ms.

Every queue has a limit in bytes. Messages from other nodes have a queue of their own, and are taken before those of clients. While the WAL is 4,096 operations or 64 MiB behind, the loop takes no client requests, and their sockets wait. It still takes messages, or a node that replaces a large WAL would miss heartbeats and start elections. A length is checked before memory is set aside for it: 1 MiB for a client's request, 1 KiB more for a message.

Each node opens one connection to every other node and only sends on it. It pings it twice a second and drops it if no answer comes within a second.

The file `owner` in the data directory names the node and all members of its cluster. A node that is started with another `--id` or other `--peer`s refuses to use the directory, because the votes and entries in it are promises of one node to those others.

With `--record <dir>` the node also writes what it is given at each step, before the effects of that step leave the process. `chronos-sim --rewind` runs the recordings of a cluster again as one timeline ([ADR-0007](adr/0007-record-and-rewind.md)).

There is no authentication and no encryption, and the default addresses are loopback. Anybody who reaches the ports can read, write and vote: use a private network.

The end-to-end test (`crates/chronos-node/tests/cluster.rs`) runs three processes behind proxies. It needs its own linearizability checker, because the checker in `chronos-sim` stops at 64 operations and shares the model with the simulator. The tests use `chronos-sim` only to run recordings again. `chronos-sim/tests/register_checker.rs` compares the two.

---

## Determinism audit (12 layers)

Mapped from agent-wrapper failure modes to this runtime. Any "yes" is a leak.

| # | Layer | What corrupts a Chronos run | Code gate |
|---|--------|-----------------------------|-----------|
| 1 | Config / "system prompt" | Hidden timeouts, magic sleeps, `thread::sleep` | Ban in protocol; `ArmTimer` only |
| 2 | Session history | Global RNG or process-wide HashMap seed leaking across runs | New `Rng` per seed; no globals |
| 3 | Long-term memory | Durable bytes from a previous seed still on a reused buffer | Fresh disks per run |
| 4 | Distillation | Pretty-printed traces re-parsed as truth | Typed records; SHA-256 those |
| 5 | Active recall | Re-reading wall clock inside `step` | No `Instant`; no `now` arg |
| 6 | Tool selection | Sim accidentally calling real FS | crate graph |
| 7 | Tool execution | "We sent" without an Effect; hallucinated persist | effects are the only I/O |
| 8 | Tool interpretation | Ignoring `IoComplete` Err and sending a vote anyway | persist-before-send check |
| 9 | Answer shaping | Trace dump mutates order while formatting | dump is serialize(records) |
| 10 | Platform rendering | Windows vs Linux HashMap / endian / JSON | BTree in protocol **and** sim; LE codec |
| 11 | Hidden repair | Retry loop with real backoff inside protocol | retries are timers + events |
| 12 | Persistence | Using in-memory log after crash as if durable | Recover from durable prefix + CRC scan |

CI determinism test is the cheap detector. Do not wait for a Heisenbug.

---

## Locked decisions

Changing any row after Phase 3 is a rewrite.

| ID | Decision | Rejected alternative | Why the alternative bites later |
|----|----------|----------------------|--------------------------------|
| D1 | Rust | Go, Zig, C++ | Spec is trait-shaped; Zig is TB's world not ours; Go map iteration is also random and the interviewer expects Rust DST. |
| D2 | Own single-thread scheduler | Tokio + MadSim/Turmoil | Hides the step function; `cfg madsim` + getrandom patches; Windows-hostile; still leaks HashMap. |
| D3 | Effects + completions; persist-before-send/ack only for votes and AE-success | Sync `Disk`/`Network` traits; blanket "no Send with IoSubmit" | Sync cannot interleave crash with in-flight I/O. The blanket rule rejects legal leader `AppendEntries`. |
| D4 | Tickless `u64` ns; heap key `(time, global seq)` | Integer ticks + shuffle; per-node seq; PRNG among ties | TB already paid the tick rewrite. Per-node seq biases by `NodeId`. |
| D5 | Three crates | One crate "for now" | Sim will import `std::net` "just in a test" and poison protocol. |
| D6 | BTreeMap/BTreeSet/Vec in protocol **and** sim | Deterministic hasher; ban HashMap only in protocol | Sim iteration (net, disk, check, trace) is what D13 hashes. Hasher is easy to forget. |
| D7 | Get by ReadIndex, no log entry ([ADR-0005](adr/0005-truth-check-hint.md) replaced Get via log) | Leader memory reads | False linearizability failures and a fake "DST found a bug." |
| D8 | Sessions and request numbers on every write; they are SM state ([ADR-0005](adr/0005-truth-check-hint.md) replaced the unbounded table) | Retry without numbers; table as a side cache | "Bug" is the client protocol, not Raft. Divergent tables break State Machine Safety. |
| D9 | Checksummed append-only WAL from Phase 1; torn suffix is past `durable_len` | Raw byte buffer; torn write by shrinking `durable_len` | Format change later. Shrinking `durable_len` is an fsync-lie (D10). |
| D10 | Fsync-lie off by default | Always-on firmware lies | "Discovers" that paper Raft is unsafe (known). Pollutes Phase 7. |
| D11 | Static membership. The log is cut behind a checked base ([ADR-0005](adr/0005-truth-check-hint.md) replaced "no snapshots") | Full Raft | Membership is a second protocol. |
| D12 | Two checkers; apply inside `step` | Invariants only; optional `Effect::Apply` | KV can be wrong while Raft looks perfect. Optional Apply splits the oracle. |
| D13 | SHA-256 of encoded `TraceRecord`s as CI oracle | Eyeball logs; `std::hash::Hasher` | Hasher is toolchain-unstable. Host fields make Windows ≠ Linux. |
| D14 | Little-endian `[len][crc32(len\|\|payload)][payload]` | serde JSON / bincode; CRC over payload only | JSON object order; torn `len` is silent if CRC ignores it. |
| D15 | `ArmTimer { kind }`; harness owns durations and `now` | `SetTimer { at }`; `step(node, now, event)` | Protocol has no clock and no RNG. Absolute `at` forces both. |
| D16 | Clippy disallowed-types + CI grep | "Cargo will catch it" | Cargo only sees crate deps. `use std::fs` compiles. |
| D17 | WAL `Meta` + `Entry` records; Appends in emission order | In-place term/votedFor header; reorder Writes | In-place fights torn-tail. Reordered Appends scramble CRC boundaries. |

---

## Explicit non-goals (v1)

- Byzantine nodes
- Dynamic cluster membership
- Reads from followers
- Multi-datacenter / true clock drift
- Performance optimization of the production node
- A custom hypervisor
- Jepsen against real deploys (later complement, not a substitute)

---

## Phase mapping (so the roadmap does not fight the architecture)

The project guide's phases stay. Implementation *shape* is fixed now:

| Guide phase | What we actually build | Done when |
|-------------|------------------------|-----------|
| 1 Foundation | `Event`/`Effect`, WAL records (`Meta`/`Entry`), a **single-node** KV that only talks via step+effects; a **real** node interpreter *and* a stub sim interpreter | Swap interpreter without touching KV logic |
| 2 Simulator | Scheduler + global seq + PRNG + sim net + sim disk (torn suffix) + toy protocol (echo/ping is enough) | `hash(run(seed))` identical twice; test in CI |
| 3 Raft | Election + replication inside the same step function; no-op on leadership; KV apply; persist-before-send/ack | 3 nodes, no faults, one leader, logs match, KV Get/Put |
| 4 Faults | Partitions, loss, delay, crash/restart, torn tail, fsync Err | Scripted scenarios (partition leader; crash after persist-before-send) behave as predicted |
| 5 Properties | Five safety checks + persist-before-send/ack; plant `votedFor` not persisted | Planted bug fails; unplanted happy path passes |
| 6 Fuzz | Swarm seeds, headless, trace dump | 10k seeds on one machine is a goal, not a gate for starting |
| 7 Bug | Real violation or a documented near-miss with a planted production-class fault | Seed + minimized trace + root cause writeup |
| 8 Minify | Delta-debug schedule | 10k events → smallest subsequence |
| 9 Product | Coverage counters, CI seed batch, README scope | Merge blocked on new invariant fails |

**Do not** implement Raft in Phase 1. **Do not** add Tokio in Phase 2 "to go faster."

---

## What this architecture deliberately leaves on the table

If you want full-system DST of an unmodified binary, that is Antithesis/Hermit. If you want real kernel and NIC bugs, that is Jepsen/sinkhole. Chronos is the **co-designed** kind: like FoundationDB and TigerBeetle, the runtime exists so the protocol can be a function. That is the point of the exercise.
