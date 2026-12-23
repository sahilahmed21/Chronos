# ADR-0005: Bounded state, checked reads

**Date**: 2026-12-23
**Status**: accepted
**Deciders**: Sahil
**Amends**: D7 (reads), D8 (retry table), D11 (snapshots). D3, D5, D6, D12 stay as they are.

## Context

- The log is never cut. One million entries hold 206 MB in RAM for 10.8 MB of live rows, and each new request scans the log for 4.9 ms.
- Every `Get` is a log entry, so each read is written and synced on a majority of nodes.
- The retry table keeps every request forever.
- One `AppendEntries` carries the whole missing suffix, and the leader resends unacknowledged entries on every request.
- Nothing checks that bytes read back from storage are the right ones, only that they are intact.

## Principle

Keep three things apart:

1. **Truth**: the Raft log, plus a base that was checked before the log was cut.
2. **Check**: every block of the base is named by the SHA-256 of its bytes. The names live in the index, not next to the data.
3. **Hint**: anything that returns bytes for a name (RAM cache, disk, later a generated codec). A hint may be wrong, slow or gone. Wrong bytes do not match the name, so a wrong hint is a miss.

## Decision

### 1. Reads do not enter the log (ReadIndex)

- A `Get` on the leader records `read_index = max(commit_index, index of this term's no-op)` and waits for (a) a majority, counting the leader, to answer a heartbeat round started at or after the read arrived, in the same term, and (b) `last_applied >= read_index`.
- `AppendEntries` carries `round: u64` and the response echoes it, for failed log matches too. Rounds are per leader term.
- A read that arrives while a round is unconfirmed waits for the next round. One round serves every read waiting for it.
- On loss of leadership every waiting read is answered `NotLeader`. That is safe, because reads change nothing.
- `Get` needs no session and is not deduplicated. A retried `Get` may run again.

### 2. Replication is bounded

- One `AppendEntries` holds at most 1 MiB of encoded entries, and always at least one entry when any are due.
- At most one entry-carrying `AppendEntries` is outstanding per follower. New entries go in the next one. A heartbeat clears the outstanding mark, so a lost message only delays.
- The leader accepts at most 1,024 waiting requests. Beyond that it answers `Busy`, which means "not executed, safe to retry".

### 3. Retry memory is bounded (sessions)

- `Cmd::OpenSession` goes through the log. The session id is the log index of that entry. A retried `OpenSession` may leave a spare session, which is harmless.
- Every `Put` carries a session id and a request number that starts at 1. Per session the state machine keeps the highest number and a 64-bit window.
- Seen in the window: answer the original result and do not execute. More than 63 below the highest: `Expired`, meaning "outcome unknown". Unknown session: `Expired`.
- At most 10,000 sessions. When full, the one whose last use has the lowest log index is dropped. This depends only on the log, so all nodes agree.
- The state machine alone decides duplicates. The scan of the log for a duplicate request is removed.

### 4. Tail and base

- **Tail**: `BTreeMap` of rows written since the base, in RAM.
- **Frozen tail**: the tail being merged. Lookups go tail, frozen tail, base.
- **Base**: one immutable file of rows sorted by key, cut into blocks of about 4 KiB, plus the sessions and an index of `(first key, offset, length, name)`. Its **root** is the SHA-256 of the index, the sessions, and the `(index, term)` it covers. The file for one state is byte-identical however it was built.
- A build starts when the entries applied since the last base pass a size threshold (configuration, default 64 MiB) and no build is running. It never blocks `step`.

### 5. The log is cut only after the base is proven

Order, each step durable before the next:

1. Build the new base from the old base and the frozen tail. Sync the file and its directory.
2. Read the new file back and compare it with the old base and the frozen tail using a **separate** function that shares no merge code with the builder.
3. Atomically replace the WAL with one that holds `Meta`, `BaseRef { index, term, root }` and the entries after `index`.
4. Cut the log in RAM, switch to the new base, drop the frozen tail, delete the old base.

A crash between any two steps recovers from whichever `BaseRef` the WAL holds. Files it does not name are deleted at start. A failed build or check (disk full included) is not fatal: keep the log, count it, retry later. If the tail passes four times the threshold, writes get `Busy`. While a base transfer to a follower makes progress, a new build waits until the tail passes twice the threshold, because a new base makes the transfer start again. A transfer that stalls for a few heartbeats holds nothing back. A WAL error still stops the node (ADR-0003).

### 6. Reading a block

- `Effect::ReadBlock { read, name, offset, len, source }`, completed by `Event::BlockRead { read, result }`. `step` checks the SHA-256 against the name. No synchronous I/O inside `step`.
- Sources in order: `Hint`, then `Disk`. A miss, error or mismatch moves to the next source and is counted by source.
- If the base changed while a read waited, the lookup restarts.
- If `Disk` fails the check, the base is damaged: see 7.

### 7. A node without a usable base

- It keeps its term, vote, log and `BaseRef`. It never campaigns and never answers reads. It may vote and may acknowledge entries. If it was leader it steps down.
- Its `AppendEntries` responses carry `needs_base: Option<Index>`, the lowest base index it can use (its own `BaseRef` index). A follower whose next entry was already cut is treated the same way.
- The leader sends its base with `InstallBase { term, index, base_term, root, total, offset, bytes }`, 64 KiB at a time, one chunk outstanding, restarting on a new leader or a new root. If its own base is older than the index asked for, it starts a build at once and sends the new one.
- The receiver checks the root and every block name before adopting it in the same order as section 5. It keeps log entries after `index` only if its entry at `index` has the same term, and rebuilds the tail by applying the kept committed entries again.
- An installed base never moves `commit_index` or `last_applied` backwards.
- A node restarts its election timer only when it grants a vote or hears from the current leader, not when it merely adopts a higher term. A damaged node with the longest log refuses others, and each refusal used to delay the only node that could win.

### 8. Hints

- The contract is `fetch(name) -> bytes or nothing` and `offer(name, bytes)`. It has no ordering, no invalidation and no durability. A block is offered (`Effect::OfferHint`) after a disk read that matched its name.
- The deadline of a hint is the leader's next heartbeat: reads that still wait for one then go to disk. The protocol needs no clock or new timer for it, and a later answer finds nobody waiting.
- The first hint is a plain RAM cache in `chronos-node`. It may never be needed for capacity: the node must carry its load from disk alone.
- Generated codecs are a later experiment, in their own process with a deadline. See Evidence.

## Alternatives considered

- **Mutable engine that is told about every write, with a summed fingerprint per block**: needs the old value on every write, one lie poisons a block, and no key order. Naming immutable blocks removes all three.
- **Dropping a hint at its first wrong answer**: turns a rare miss into a sudden loss of the whole cache. A checked miss is cheaper.
- **Leader leases for reads**: need a bound on clock drift.
- **Keeping only the highest request number per client**: drops valid writes that arrive out of order.
- **Comparing bases between nodes instead of checking them**: a repeatable builder bug gives every node the same wrong base.
- **A fourth crate**: the new code is pure logic and belongs to `chronos-protocol`.

## Consequences

- Each node keeps a full copy of the data on disk, and a build rewrites it (measured about 13 s per GB on one laptop).
- Still trusted: Raft, the WAL, the tail, the check and the verifier. The simulator, planted bugs and the client's own checking cover them.
- Not included: range scans, transactions, membership changes, TLS or authentication (private network only), follower reads.
- WAL records and peer messages change. Nothing is deployed, so there is no migration. A WAL without `BaseRef` still opens. An intact WAL record that cannot be decoded, such as a client entry from before this decision, stops the node from starting and leaves the file as it is. Only a torn suffix is cut.

## Evidence

- Log growth and rebuild cost: throwaway measurements, 2026-12-23, one laptop.
- Generated codecs, one attempt per dataset, trained on older rows and tested on newer ones, 4 KiB blocks, against zstd-19 with a trained dictionary: Wikipedia page table 1.15x smaller, GitHub events 1.09x, NOAA readings 1.97x. Ordinary compression already gives 3x to 12x at that block size, so codecs are not part of this decision.
- Similar ideas in use: [TigerBeetle](https://docs.tigerbeetle.com/about/internals/data_file) keeps block checksums outside the block, and Lampson's [Hints for Computer System Design](https://www.cl.cam.ac.uk/teaching/1011/R01/p33-lampson.pdf) defines a hint as something that may be wrong and must be checked against the truth.

## Phases

Each phase leaves the workspace green: `cargo test` with and without `chronos-sim/mutants`, clippy, `scripts/check-determinism-gates.sh`, 100,000 clean swarm seeds, and every planted bug caught.

| Phase | Builds | Accepted when |
|---|---|---|
| 1 | Sections 1 and 2 | Planted bugs caught: read served without a round, read served before the term's no-op commits. No `Get` in the WAL. |
| 2 | Section 3 | Long runs hold constant session memory. Planted bugs caught: window lost, evicted session treated as new. |
| 3 | Section 4 as pure code, plus the verifier | Random operations match a model through many builds. Every planted builder fault (missing, duplicate, stale, swapped, reordered or cut-off rows) is caught by the verifier. |
| 4 | Sections 5, 6 (`Disk` only) and 7 in the simulator | Runs of 100,000+ entries hold steady memory. Crashes at every step of section 5 recover. Planted bugs caught: log cut before the base is durable, base adopted without the check, base-less node campaigns. |
| 5 | Section 6 `Hint` and 8 in the simulator | Zero wrong answers with a hint that lies, stalls or vanishes on every node. The same seeds fail when the check is switched off. |
| 6 | `chronos-node` as a real three-node cluster: TCP, timers, base files, group commit, RAM cache, counters | A client that checks every answer sees none wrong through `kill -9`, a full disk and a cut link. |

### Phase 6 as built

- A new base file is synced every 1 MiB while it is written. Synced once at the end, a file of 200 MB makes the sync of a small file next to it wait: 3.4 to 8.3 s in three runs without any node, against 0.04 to 0.13 s in three runs like this. It costs speed: on one laptop with three nodes on one disk, 28% fewer writes per second with 64 clients, and filling an empty cluster takes 34% longer.
- **Known limit:** this makes the stall of writes during a build shorter and rarer, but does not end it. With 16 clients, half of whose requests are writes, 4 of 12 periods of 10 s had a write that took over a second before (9.7 s at most), and 12 of 120 do now (4.7 s at most). The two were not measured for equally long. The stall is spread out as well as cut down: while all three nodes build at once, the disk is busy all the time and the slowest period did 136 requests per second, against 797 before and about 2,300 between builds. Not tried: a disk for each node, a limit on the speed of a build, nodes that build at different times.
- A node with a full disk whose missing entries the leader has already cut cannot take the base it needs. It neither halts nor catches up until there is room. The others go on without it.
- A full disk was tested in two ways: a limit on the size of files (`EFBIG`), which every run of the end-to-end test includes, and a `tmpfs` that is really full (`ENOSPC`), which needs Docker and is run by hand.
- `kill -9` leaves unsynced bytes in the page cache, so the end-to-end test cannot find a missing sync. The simulator does.

### Corrected after a review, 2026-12-23

The first version kept `step` free of disk work but not of work that grows with the log. Measured on one laptop with three nodes:

- A restarted node applied its whole log in one step, 1.3 s for 1,000,000 small entries, and the new leader sent no heartbeat meanwhile. With election timeouts from 200 ms this gave four leaders in a row. A step applies at most 1 MiB now, and `TimerKind::Apply` does the rest: one election.
- The entries for the new WAL were encoded inside `step`, up to 1.1 s with values of 600 KB. Now `IoOp::Replace` shares them with the log, and the thread that writes the file encodes them.
- The cut entries and the merged rows were freed inside `step`, up to 0.2 s for 620,000 entries. Now `Effect::Discard` hands them to another thread.
- The event loop held back messages from other nodes together with client requests while the WAL was behind, so followers missed heartbeats: seven role changes in 45 s of writing values of 600 KB. Now it holds back only client requests: none. Apart from that the two are taken in the order they came. Taking messages first cost 13% to 25% of the reads per second, probably because each read round then confirmed fewer reads.
- A failed build left what it had written on the full disk until the next build. The next append to the WAL could then fail, which halts the node, against section 5. Now the file is deleted at once.
