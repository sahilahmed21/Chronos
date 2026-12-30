# Chronos

**Deterministic simulation testing for a Raft key-value store, with measured oracle detection power.** The same Raft state machine runs under a deterministic simulator — where every source of nondeterminism (time, network, disk, entropy) is controlled — and under a production-style node that uses the real OS. Failures produce a **seed**, a **SHA-256 trace digest**, and a **minimized fault schedule** that can be replayed byte-for-byte. Chronos also measures how good its own checkers are: it plants known protocol bugs and counts how many seeds it takes to catch each.

[![CI](https://github.com/sahilahmed21/Chronos/actions/workflows/ci.yml/badge.svg)](https://github.com/sahilahmed21/Chronos/actions/workflows/ci.yml)

**[Try it in your browser](https://sahilahmed21.github.io/Chronos/):** plant a bug, watch the cluster give a wrong answer, and share the exact run as a link.

**Rewind a real cluster:** nodes started with `--record` can be run again on another machine, with the bug fixed or a message late, to see the first decision that changes. See [Rewind](#rewind-a-real-cluster).

## Real bugs found

A review on 2026-12-22 found seven protocol bugs. All are fixed, each has a regression test in [`crates/chronos-protocol/tests/audit.rs`](crates/chronos-protocol/tests/audit.rs), and the first five below are now mutants.

| Bug | Effect |
|---|---|
| Cutting the log did not lower the durable position | A follower acked entries before they were on disk; a leader could commit what one of three disks held |
| An ack earned in an old term was sent with the current term | A leader could commit an entry only it had |
| A client waiting on an overwritten entry stayed matched to its index | `Put k=b` was answered `Ok a`, or its retries were ignored forever |
| A node acked in a term it had not saved | After a crash it could obey an older leader and overwrite acked entries |
| A node carried on after a failed disk write | Two nodes applied different values at the same index |
| A message could claim 4 billion entries | 29 bytes asked for 309 GB of memory |

(The third row is two bugs with one cause.) They were missed because the durability checks asked the node what it had saved instead of reading its disk ([ADR-0004](docs/adr/0004-disk-truth-oracle.md)), and because the simulator never failed an append ([ADR-0003](docs/adr/0003-fail-stop-disk.md)). The nightly did catch the third row: of 289 failing seeds in 40 red nightlies, 31 were that bug and 258 were false alarms from a checker that ignored successful retries.

## Oracle detection power

Nineteen deliberate protocol bugs ("mutants") are compiled in only with the `mutants` feature ([ADR-0002](docs/adr/0002-feature-gated-mutants.md)). Each ran through the swarm with the bug active on every node (seeds 0 to 99,999, release build, Linux, 2026-12-23). The unmutated code was clean over the same seeds.

| Mutant | Bug | Detected per 100,000 | First seed | Check that fired |
|---|---|---|---|---|
| `skip-vote-persist` | vote sent or granted before term and vote are synced | 100,000 | 0 | PersistBeforeSend |
| `ack-before-fsync` | follower acks AppendEntries before fsync | 100,000 | 0 | PersistBeforeAck |
| `drop-idempotency` | a retried request runs again | 42,586 | 1 | BaseMismatch, Linearizability |
| `ignore-io-error` \* | a failed append or fsync is treated as a success | 42,396 | 0 | PersistBeforeSend, PersistBeforeAck, CommitNotDurable, BaseNotDurable |
| `window-lost` | a session forgets which numbers below its highest it has seen | 39,740 | 1 | BaseMismatch, Linearizability |
| `cut-before-sync` | the log is cut while the new base is still being synced | 33,977 | 1 | BaseNotDurable, BaseMismatch |
| `adopt-unchecked` | a new base is used without reading its rows back (some builds are spoiled) | 15,669 | 3 | BaseMismatch |
| `trust-hint` | a block from the hint is used without comparing it with its name | 8,283 | 8 | Linearizability |
| `restamp-old-ack` \* | an ack from an old term is sent with the current term | 7,318 | 9 | PersistBeforeAck |
| `no-leader-noop` | new leader skips the current-term no-op | 2,660 | 14 | Linearizability |
| `commit-old-term` | leader commits old-term entries by counting replicas (Figure 8) | 2,408 | 23 | CurrentTermCommit |
| `stale-durable-index` \* | cutting the log does not lower the durable position | 2,172 | 14 | PersistBeforeAck, CommitNotDurable |
| `evicted-session-is-new` | a request for an evicted session runs instead of `Expired` | 2,042 | 29 | BaseMismatch, Linearizability |
| `campaign-without-base` | a node whose base is damaged campaigns and leads | 1,753 | 6 | Liveness |
| `get-from-memory` | leader answers Get at once, without a round or its no-op | 903 | 136 | Linearizability |
| `ack-unsaved-term` \* | follower acks in a term it has not saved | 569 | 6 | PersistBeforeAck |
| `read-before-noop` | leader answers Get before the no-op of its term commits | 504 | 111 | Linearizability |
| `stale-waiters` \* | a client waiting on an overwritten entry gets another's answer | 88 | 3,091 | Linearizability, Liveness |
| `read-without-round` | leader answers Get without confirming that it still leads | 49 | 881 | Linearizability |

\* A bug this repo really had.

**The swarm catches all of them.** The previous version of this table had two zeros. `no-leader-noop` broke nothing while reads went through the log; reads that wait for the no-op depend on it. `ack-unsaved-term` needs two AppendEntries with nothing new in them to arrive while a term is being saved, and read rounds now send those. `read-without-round` is the hardest to catch. It was missed completely until the swarm could cut one node off from all others, because after a single cut link a deposed leader hears of its successor through a third node. The session bugs are now mostly caught by `BaseMismatch`, long before a client sees a wrong answer: a base built from wrong sessions differs from the checker's own model.

**The nightly** runs 100,000 seeds starting at `run_number * 100000`, so each night covers new seeds. It logs the start seed, so any failure reproduces. The default swarm costs about 10 ms per seed on one core.

## Agent harness (scripted agents only)

[`agent/`](agent/README.md) applies the same method (seed, trace digest, delta debugging) to tool-using agents: seeded tool faults, invariants, and shrinking of the fault schedule. **Every agent number comes from scripted Python agents, not a real model.** Real-model evals and record/replay of model calls belong to Atlas, a separate repo. Try `python -m chronos_agent demo` from `agent/`.

```text
                    chronos-sim                 chronos-node
                 (scheduler + faults)         (TCP + real files)
                              \                      /
                               v                    v
                            chronos-protocol
                     fn step(node, event) -> Vec<Effect>
```

| | |
|--|--|
| **Language** | Rust 2021 |
| **Layout** | Three crates: `chronos-protocol`, `chronos-sim`, `chronos-node` |
| **Core API** | Synchronous `step` — no Tokio under the protocol |
| **Verification** | Continuous integration on Linux; swarm fuzz on every push |

---

## What it does

Chronos treats correctness as a first-class product concern: the Raft + KV state machine never touches the wall clock, sockets, or filesystem directly. All I/O is expressed as `Effect`s interpreted by the runtime. The simulator explores schedules with a seeded PRNG, checks Raft safety and linearizability after every event, and dumps reproducible artifacts on failure.

**Checked invariants:** Election Safety · Leader Append-Only · Log Matching · Leader Completeness · State Machine Safety · persist-before-send / persist-before-ack (read from the simulated disk) · commits held by a majority of disks · every base durable before the log is cut and equal to the checker's own model · client-history linearizability · progress once faults stop.

**v1 includes:** deterministic DST harness, static-cluster Raft, Put via the log with client sessions, Get by ReadIndex, a log that is cut behind a checked base ([ADR-0005](docs/adr/0005-truth-check-hint.md)), swarm fuzz, schedule minify, coverage reporting, planted persist regressions, a real cluster of `chronos-node` processes over TCP with an end-to-end test that checks every answer, Linux CI.

**v1 does not include:** dynamic membership, authentication, encryption, range scans, transactions, Jepsen, Antithesis, or fsync-lie-by-default.

Design reference: [docs/02-architecture.md](docs/02-architecture.md).

---

## Results

- **Determinism:** `cargo run -p chronos-sim --release -- --seed 7` produces the same SHA-256 digest across runs on the same commit (no host paths or wall clock in the hash).
- **CI:** `ci / verify` on `main` runs format checks, `cargo test --workspace --release`, clippy (`-D warnings`), determinism gates, and a swarm batch — [workflow](https://github.com/sahilahmed21/Chronos/actions/workflows/ci.yml).
- **Swarm at scale:** a **1000-seed** run with coverage completed successfully on GitHub Actions ([example run](https://github.com/sahilahmed21/Chronos/actions/runs/32767856965); log reports `# coverage runs=1000`).
- **Harness proof:** skipping durable `votedFor` persist fails Election Safety; the unplanted control stays clean. The hook exists only in builds with `--features chronos-sim/mutants` ([ADR-0002](docs/adr/0002-feature-gated-mutants.md)); default builds panic if one is selected, and swarm/CLI minify never select one.
- **Oracle hardening:** a Linearizability failure on seed 281 was traced to treating fsync `Io` errors as definite misses when the put may already have applied. The checker now treats `Io` as unknown. A second fix treats retries of one request as attempts at one operation, so a `NotLeader` reply no longer hides a later success.


---

- **Bounded memory:** one node, 1,000,000 writes of 100-byte values to 10,000 keys: 10.5 MB resident with a base every 1 MB of entries, 210.8 MB if the log is never cut (2026-12-23, one laptop, base file included). The default threshold is 64 MB.
- **A real cluster under faults:** three `chronos-node` processes and 12 clients for 12 minutes, 306 faults (34 of each of 9 kinds, see [below](#end-to-end-test)): 666,539 writes and 4,222,519 reads answered, none wrong. 471 writes had an unknown outcome and were checked as such. 34 halts on a disk error, 68 damaged bases, 252 bases taken from another node (2026-12-23, one laptop, 400 keys, a base every 150 KB).
- **What the end-to-end test can catch:** of 11 planted protocol bugs tried, one run of about a minute each, the clients noticed wrong answers from 4 (`get-from-memory`, `read-without-round`, `read-before-noop`, `drop-idempotency`), and a fifth (`campaign-without-base`) left the cluster without progress. The other 6 passed unnoticed. The simulator catches all of them.

### Speed of a real cluster

Three nodes on one laptop (Intel Core Ultra 7 255U, one NVMe disk with ext4, Linux), each reached through a proxy, all syncing to the same disk. 200,000 keys, values of 1,000 bytes, default settings. Each client has one request at a time. Lowest and highest of three runs of 10 s, with a 64 MiB cache:

| Load | Per second | p50 | p99 | Slowest |
|---|---|---|---|---|
| Writes, 1 client | 21 to 169 | 2.2 to 39 ms | 42 to 119 ms | 236 ms |
| Writes, 16 clients | 1,343 to 1,900 | 3.8 to 4.9 ms | 51 to 59 ms | 167 ms |
| Writes, 64 clients | 3,136 to 4,016 | 7.8 to 9.0 ms | 54 to 63 ms | 129 ms |
| Reads, 1 client | 1,321 to 1,868 | 0.42 to 0.68 ms | 1.5 to 1.8 ms | 56 ms |
| Reads, 16 clients | 16,314 to 18,065 | 0.81 to 0.91 ms | 1.8 to 2.0 ms | 78 ms |
| Reads, 64 clients | 18,760 to 21,960 | 2.9 to 3.3 ms | 5.1 to 6.1 ms | 90 ms |

The disk sets the speed of writes, and it varies a lot from run to run. Without the cache, reads are about as fast (16,056 to 17,706 per second with 16 clients), but the operating system keeps the base files in its own memory, so this says nothing about a data set larger than RAM.

Longer runs are worse. With 16 clients and half writes for four times 5 minutes, 12 of 120 periods of 10 s had a write that took more than a second, 4.7 s at most, and the slowest period did 136 requests per second. That is while all three nodes build a base on the same disk ([ADR-0005](docs/adr/0005-truth-check-hint.md), "Phase 6 as built").

**Memory** of a node with these 200,000 rows under that load: at most 241 MB, with almost no growth after the first 3 of 5 minutes, if started with `MALLOC_ARENA_MAX=2`. Without it glibc keeps memory for every thread, and the leader was still growing after 5 minutes: from 322 to 397 MB with the cache, from 256 to 339 MB without.

Repeat it with `CHRONOS_MEASURE_SECS=300 cargo test -p chronos-node --release --test cluster measure -- --ignored --nocapture`.

## Limitations

- Swarm workloads are small: at most 40 client ops per run (8 to 32 typical), two keys, a 5 s virtual horizon in brutal runs. The linearizability checker caps at 64 ops.
- Coverage counts which fault types fired, not protocol states reached.
- The mutant table measures the oracles against known bugs only. A clean swarm is not a proof.
- WAL corruption inside the durable prefix is not detected: recovery stops at the first bad record. Damage inside a base is detected, and another node's base replaces it. A node on its own cannot recover from that.
- Static membership. A data directory belongs to one node of one set of nodes, and is refused to any other.
- `chronos-node` has no authentication and no encryption. Anybody who reaches the client port can read and overwrite every key. Anybody who reaches the peer port can say it is another node of the cluster, and so replace data, depose the leader or stop the cluster from making progress. The checksums find accidents, not attacks. Its default addresses are loopback. Use a private network that only the nodes and their clients can reach.
- The end-to-end test kills processes, not machines. `kill -9` loses nothing that was written, synced or not, so only the simulator tests the loss of unsynced bytes. All its nodes share one machine, one clock and one disk.
- Writes can wait for seconds while the nodes build a base, see [Speed of a real cluster](#speed-of-a-real-cluster).
- A node whose disk is full and that fell behind the leader's log cannot take the base it needs. It tries again until there is room.

---

## Build and test

```bash
git clone https://github.com/sahilahmed21/Chronos.git
cd Chronos

cargo build --workspace --release
cargo test --workspace --release
cargo clippy -p chronos-protocol -p chronos-sim --all-targets -- -D warnings
```

On Windows without a local MSVC linker, use Docker:

```bash
docker run --rm -v c:/projects/Chronos:/work -w /work -e RUST_TEST_THREADS=1 \
  rust:1-bookworm cargo test --workspace --release
```

---

## Demo

### In a browser

Live at <https://sahilahmed21.github.io/Chronos/>. To run it from a clone:

```bash
rustup target add wasm32-wasip1
scripts/build-web.sh
python3 -m http.server --directory web 8000      # http://localhost:8000
```

Pick one of the 19 mutants and a seed, watch the cluster until the check fires, and share the run as a link. It is the same simulator, compiled to WebAssembly, and CI compares the two byte for byte ([ADR-0006](docs/adr/0006-simulator-in-the-browser.md)).

### Rewind a real cluster

Add `--record <dir>` to each node, and put the files of all nodes into one directory. Then:

```bash
cargo run -p chronos-sim --release -- --pack <dir> run.chronos     # one file from all recordings
cargo run -p chronos-sim --release -- --rewind run.chronos         # the same steps again, answers judged
cargo run -p chronos-sim --release -- --rewind run.chronos --fix   # without a planted bug (needs --features mutants)
cargo run -p chronos-sim --release -- --rewind run.chronos --late <step> --by 1500   # one message 1.5 s late
```

`--fix` turns off a planted bug. Code that you changed yourself is compared the same way, without the flag. Or open the file in `web/rewind.html`, which starts with an example: a leader that was cut off goes on answering from memory, 94 reads get impossible answers, and with the fix the first read asks the other nodes instead.

Measured on one laptop (Linux in WSL, 16 clients, 2026-12-31):

- A recording is about 60 bytes a step: 11 MB for 31 s of a three-node cluster under nine kinds of fault, which replays in 1.2 s.
- Recording showed no cost above the noise of the machine. Over 20 pairs of runs, recorded over plain throughput had a median of 1.09 for writes and 1.02 for reads, and half the pairs were between 0.90 and 1.28. A cost of a few percent would not be visible.

A recording starts with the process, has no rotation and is held in memory to replay, so it is for minutes and not for days. It holds every key and value in plain text. What the replay cannot do is listed in [ADR-0007](docs/adr/0007-record-and-rewind.md). Repeat the measurement with `cargo test -p chronos-node --release --test cluster measure_the_cost -- --ignored --nocapture`.

### Deterministic seed

```bash
cargo run -p chronos-sim --release -- --seed 7
```

Prints a SHA-256 digest. Running the same seed again yields the **same** digest.

### Swarm batch

```bash
mkdir -p traces
cargo run -p chronos-sim --release -- --seeds 32 --start 1 --out traces --coverage
```

Exit code `0` if every seed passes. On failure, writes `traces/fail-<seed>.trace` and a planned schedule. `--coverage` reports which fault combinations fired.

### Replay and minify

```bash
cargo run -p chronos-sim --release -- --replay traces/fail-<seed>.trace
cargo run -p chronos-sim --release -- --minify --seed <seed> --out traces
```

### Planted Election Safety regression

```bash
cargo test -p chronos-sim --features mutants --test properties planted_skip_vote_persist_fails_election_safety -- --exact
cargo test -p chronos-sim --features mutants --test properties unplanted_solo_campaign_passes_persist_before_send -- --exact
```

The planted hook needs `--features mutants` and is never enabled in swarm or CLI minify.

### Mutant detection

```bash
cargo run -p chronos-sim --release --features mutants -- --mutant commit-old-term --seeds 100000
```

### A real cluster

Three nodes on one machine, each started again whenever it ends. A node ends with exit code 1 when its disk fails ([ADR-0003](docs/adr/0003-fail-stop-disk.md)), so it needs a supervisor. Here that is a shell loop. With systemd it is `Restart=always`. `MALLOC_ARENA_MAX=2` keeps memory from growing with the number of threads.

```bash
cargo build -p chronos-node --release
mkdir -p data
export MALLOC_ARENA_MAX=2
for id in 0 1 2; do
  peers=$(for p in 0 1 2; do [ $p = $id ] || echo "--peer $p=127.0.0.1:710$p"; done)
  while :; do target/release/chronos-node serve --id $id --data data/$id $peers; sleep 1; done &
done

NODES=127.0.0.1:7400,127.0.0.1:7401,127.0.0.1:7402
target/release/chronos-node client $NODES put greeting hello
target/release/chronos-node client $NODES get greeting
target/release/chronos-node client $NODES stats      # role, term, log, bases, reads by source, syncs

kill $(jobs -p); pkill -f 'chronos-node serve'       # stops the loops, then the nodes
```

Each node writes one line to stderr when its role changes, a base is built, received, damaged or fails, a link goes up or down, or it halts. It never logs keys or values.

### End-to-end test

```bash
cargo test -p chronos-node --release --test cluster -- --nocapture
CHRONOS_E2E_SECS=600 cargo test -p chronos-node --release --test cluster no_client_sees -- --nocapture
cargo test -p chronos-node --release --features mutants --test cluster planted -- --nocapture
```

Three real processes, 12 clients that check every answer, and `kill -9` of the leader, a follower or all nodes, cut and stalled links, deleted and overwritten base files, and files that cannot grow. The last command plants a leader that answers reads from memory, and passes only if the clients notice.

### Single-node WAL

```bash
cargo run -p chronos-node --release
```

Persists to a local WAL file and serves Put/Get through the same `step` function, in one process and without a network.

---

## CLI reference

| Goal | Command |
|------|---------|
| One seed | `cargo run -p chronos-sim --release -- --seed <S>` |
| Batch | `cargo run -p chronos-sim --release -- --seeds N --start 1 --out traces --coverage` |
| Replay | `cargo run -p chronos-sim --release -- --replay traces/fail-<S>.trace` |
| Minify | `cargo run -p chronos-sim --release -- --minify --seed <S> --out traces` |
| One run as JSON | `cargo run -p chronos-sim --release --features mutants -- --timeline --seed <S> [--mutant NAME]` |
| Tests | `cargo test --workspace --release` |
| One node | `chronos-node serve --id N --data DIR [--listen ADDR] [--clients ADDR] [--peer ID=ADDR]... [--build-bytes N] [--cache-bytes N] [--election-ms N]` |
| Client | `chronos-node client ADDR[,ADDR]... get KEY \| put KEY VALUE \| stats` |

CI runs **32** seeds (`--start 1`) on push/PR and **100,000** seeds on the nightly schedule, starting at `run_number * 100000` and logged in the job summary. Manual `workflow_dispatch` takes `swarm_seeds` and `swarm_start`. Workflow: [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

---

## Architecture

1. **`chronos-protocol`** — `step(state, event) → Vec<Effect>`. No clocks, sockets, files, threads, or `HashMap`.
2. **`chronos-sim`** — single-threaded tickless scheduler (heap key `(time, global seq)`), seeded RNG, simulated net/disk, checkers, swarm, minify.
3. **`chronos-node`**: interprets the same effects against a real append-only WAL (`[len][crc32][payload]`), base files next to it, TCP and timers. One thread calls `step`. Disks and sockets have their own.

Disk model: process-visible buffer vs durable watermark; torn writes only past the durable prefix; fsync-lie is modeled but off by default. The first disk error stops the disk and the node, which restarts from what is on disk.

---

## Documentation

| Document | Contents |
|----------|----------|
| [docs/01-understanding.md](docs/01-understanding.md) | Shared vocabulary — DST, Raft safety properties, product constraints |
| [docs/02-architecture.md](docs/02-architecture.md) | Locked design decisions (D1–D17) — the architectural constitution |
| [docs/03-research.md](docs/03-research.md) | Prior art survey — FoundationDB, TigerBeetle, Dropbox Nucleus, PAR |
| [docs/adr](docs/adr/README.md) | Decisions made since, with the evidence for each |

---

## License

MIT — see [LICENSE](LICENSE).
