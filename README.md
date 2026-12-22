# Chronos

**Deterministic simulation testing for a Raft key-value store, with measured oracle detection power.** The same Raft state machine runs under a deterministic simulator — where every source of nondeterminism (time, network, disk, entropy) is controlled — and under a production-style node that uses the real OS. Failures produce a **seed**, a **SHA-256 trace digest**, and a **minimized fault schedule** that can be replayed byte-for-byte. Chronos also measures how good its own checkers are: it plants known protocol bugs and counts how many seeds it takes to catch each.

[![CI](https://github.com/sahilahmed21/Chronos/actions/workflows/ci.yml/badge.svg)](https://github.com/sahilahmed21/Chronos/actions/workflows/ci.yml)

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

Eleven deliberate protocol bugs ("mutants") are compiled in only with the `mutants` feature ([ADR-0002](docs/adr/0002-feature-gated-mutants.md)). Each ran through the swarm with the bug active on every node (`chronos-sim --mutant <name> --seeds 100000 --start 0`, release build, Linux, 2026-12-22). The unmutated code was clean over the same seeds.

| Mutant | Bug | Detected per 100,000 | First seed | Check that fired |
|---|---|---|---|---|
| `skip-vote-persist` | vote sent or granted before term and vote are synced | 100,000 | 0 | PersistBeforeSend |
| `ack-before-fsync` | follower acks AppendEntries before fsync | 100,000 | 0 | PersistBeforeAck |
| `ignore-io-error` * | a failed append or fsync is treated as a success | 43,102 | 0 | PersistBeforeSend, PersistBeforeAck, CommitNotDurable |
| `restamp-old-ack` * | an ack from an old term is sent with the current term | 8,842 | 6 | PersistBeforeAck |
| `drop-idempotency` | a retried request runs again | 7,656 | 44 | Linearizability |
| `stale-durable-index` * | cutting the log does not lower the durable position | 3,317 | 33 | PersistBeforeAck, CommitNotDurable |
| `get-from-memory` | leader serves Get from memory, not the log | 556 | 62 | Linearizability |
| `commit-old-term` | leader commits old-term entries by counting replicas (Figure 8) | 377 | 66 | CurrentTermCommit |
| `stale-waiters` * | a client waiting on an overwritten entry gets another's answer | 57 | 1,067 | Linearizability, Liveness |
| `ack-unsaved-term` * | follower acks in a term it has not saved | **0** | none | none |
| `no-leader-noop` | new leader skips the current-term no-op | **0** | none | none |

\* A bug this repo really had.

**The swarm misses two.** `ack-unsaved-term` needs two identical AppendEntries with nothing new in them to arrive while the new term is still being saved. The swarm never produced that, so only the scripted test `p12` in `audit.rs` covers it. `no-leader-noop` breaks no property checked here: reads go through the log, so the next request commits the older entries.

Two rows in the previous version of this table were wrong. `no-leader-noop` (12) and `drop-idempotency` (9) were credited with failures that came from false alarms and from the bugs above. `drop-idempotency` could not be caught at all: a second lookup in the log still found the retried request. The mutant now skips both lookups, and the swarm now retries 25% of requests.

**The nightly** runs 100,000 seeds starting at `run_number * 100000`, so each night covers new seeds. It logs the start seed, so any failure reproduces. The default swarm costs about 7 ms per seed on one core.

## Agent harness (scripted agents only)

[`agent/`](agent/README.md) applies the same method (seed, trace digest, delta debugging) to tool-using agents: seeded tool faults, invariants, and shrinking of the fault schedule. **Every agent number comes from scripted Python agents, not a real model.** Real-model evals and record/replay of model calls belong to Atlas, a separate repo. Try `python -m chronos_agent demo` from `agent/`.

```text
                    chronos-sim                 chronos-node
                 (scheduler + faults)         (single-node WAL)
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

**Checked invariants:** Election Safety · Leader Append-Only · Log Matching · Leader Completeness · State Machine Safety · persist-before-send / persist-before-ack (read from the simulated disk) · commits held by a majority of disks · client-history linearizability · progress once faults stop.

**v1 includes:** deterministic DST harness, static-cluster Raft, Get/Put via the log, swarm fuzz, schedule minify, coverage reporting, planted persist regressions, Linux CI.

**v1 does not include:** dynamic membership, snapshots, read-index, multi-node TCP HA, Jepsen, Antithesis, or fsync-lie-by-default. `chronos-node` is a single-process WAL demo using the same protocol crate.

Design reference: [docs/02-architecture.md](docs/02-architecture.md).

---

## Results

- **Determinism:** `cargo run -p chronos-sim --release -- --seed 7` produces the same SHA-256 digest across runs on the same commit (no host paths or wall clock in the hash).
- **CI:** `ci / verify` on `main` runs format checks, `cargo test --workspace --release`, clippy (`-D warnings`), determinism gates, and a swarm batch — [workflow](https://github.com/sahilahmed21/Chronos/actions/workflows/ci.yml).
- **Swarm at scale:** a **1000-seed** run with coverage completed successfully on GitHub Actions ([example run](https://github.com/sahilahmed21/Chronos/actions/runs/32767856965); log reports `# coverage runs=1000`).
- **Harness proof:** skipping durable `votedFor` persist fails Election Safety; the unplanted control stays clean. The hook exists only in builds with `--features chronos-sim/mutants` ([ADR-0002](docs/adr/0002-feature-gated-mutants.md)); default builds panic if one is selected, and swarm/CLI minify never select one.
- **Oracle hardening:** a Linearizability failure on seed 281 was traced to treating fsync `Io` errors as definite misses when the put may already have applied. The checker now treats `Io` as unknown. A second fix treats retries of one request as attempts at one operation, so a `NotLeader` reply no longer hides a later success.


---

## Limitations

- Swarm workloads are small: at most 40 client ops per run (8 to 32 typical), two keys, a 5 s virtual horizon in brutal runs. The linearizability checker caps at 48 ops.
- Coverage counts which fault types fired, not protocol states reached.
- The mutant table measures the oracles against known bugs only. A clean swarm is not a proof.
- WAL corruption inside the durable prefix is not detected: recovery stops at the first bad record.
- Static membership, no snapshots, no ReadIndex; `chronos-node` is a single-process WAL demo.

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

### Single-node WAL

```bash
cargo run -p chronos-node --release
```

Persists to a local WAL file and serves Put/Get through the same `step` function (one process; not a multi-node TCP cluster).

---

## CLI reference

| Goal | Command |
|------|---------|
| One seed | `cargo run -p chronos-sim --release -- --seed <S>` |
| Batch | `cargo run -p chronos-sim --release -- --seeds N --start 1 --out traces --coverage` |
| Replay | `cargo run -p chronos-sim --release -- --replay traces/fail-<S>.trace` |
| Minify | `cargo run -p chronos-sim --release -- --minify --seed <S> --out traces` |
| Tests | `cargo test --workspace --release` |

CI runs **32** seeds (`--start 1`) on push/PR and **100,000** seeds on the nightly schedule, starting at `run_number * 100000` and logged in the job summary. Manual `workflow_dispatch` takes `swarm_seeds` and `swarm_start`. Workflow: [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

---

## Architecture

1. **`chronos-protocol`** — `step(state, event) → Vec<Effect>`. No clocks, sockets, files, threads, or `HashMap`.
2. **`chronos-sim`** — single-threaded tickless scheduler (heap key `(time, global seq)`), seeded RNG, simulated net/disk, checkers, swarm, minify.
3. **`chronos-node`** — interprets the same effects against a real append-only WAL (`[len][crc32][payload]`).

Disk model: process-visible buffer vs durable watermark; torn writes only past the durable prefix; fsync-lie is modeled but off by default. The first disk error stops the disk and the node, which restarts from what is on disk.

---

## Documentation

| Document | Contents |
|----------|----------|
| [docs/00-project-guide.md](docs/00-project-guide.md) | Problem statement, architecture overview, and Raft primer |
| [docs/01-understanding.md](docs/01-understanding.md) | Shared vocabulary — DST, Raft safety properties, product constraints |
| [docs/02-architecture.md](docs/02-architecture.md) | Locked design decisions (D1–D17) — the architectural constitution |
| [docs/03-research.md](docs/03-research.md) | Prior art survey — FoundationDB, TigerBeetle, Dropbox Nucleus, PAR |

---

## License

MIT — see [LICENSE](LICENSE).
