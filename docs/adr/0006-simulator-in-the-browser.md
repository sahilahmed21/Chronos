# ADR-0006: The simulator runs in a browser

**Date**: 2026-12-30
**Status**: accepted
**Deciders**: Sahil

## Context

A failing seed is only convincing to somebody who has Rust and a clone of this repo. The simulator has no clock, no threads and no outside crates, so it compiles to WebAssembly unchanged. A page can let anybody plant one of the 19 bugs of [ADR-0002](0002-feature-gated-mutants.md), watch what goes wrong and share the run as a link.

Three things were missing. Nothing recorded when a message was sent or when a node changed. The check of the client history named a key, but not the answer that was wrong. No command showed one run with a bug planted.

## Decision

- **Same program.** The page runs the `chronos-sim` command itself, built for `wasm32-wasip1`. `--timeline --seed N [--mutant NAME]` prints one run as JSON. Exit code 0 means that every check passed, 1 that one failed, 2 that the arguments were wrong.
- **Whole runs.** A run is computed first and then played back. Going back costs nothing and the page holds no simulator state.
- **Recording is off by default.** `Cluster::record_timeline` turns it on. Nothing in the simulator reads the timeline, and a test compares digests with and without it.
- **The first impossible answer.** `History::first_impossible_answer` cuts the history after each answer in turn and names the first one for which no order exists. More operations cannot repair a history that has none, so this answer is exact and not a guess. It runs only when the check has failed.
- **The page never judges.** It draws what the simulator says. It adds one fact: the newest write of the same key that was confirmed before the bad read began.
- **A link is bug, seed and the start of the digest.** Nothing is stored anywhere. If the digest differs, the page says that the simulator has changed.
- **A worker does the work,** and the page stops a search by ending the worker.

## Alternatives considered

- **`wasm-bindgen` and live stepping.** Would let visitors add faults during a run, but brings the first outside crate, and a whole run takes only milliseconds.
- **Own exported functions.** `#[no_mangle]` counts as unsafe code, which the workspace forbids.
- **Recorded runs only.** No WebAssembly, but visitors could not try a seed of their own.
- **Drawing from the trace that is hashed.** It has no send times and no contents, and adding them would change every digest.

## Consequences

- `web/wasi.js` implements the few system calls the program makes. It gives no files, clock or random numbers.
- `scripts/build-web.sh` runs in CI. It compares output, errors and exit codes of 310 runs byte for byte between native and WebAssembly: every bug with its example seed and ten more, and 100 seeds without a bug. It also fails if the page and the simulator list different bugs.
- A change to the simulator changes what old links show. So the site is published by hand and not on every push.
- **Known limit:** the digest covers the order and kind of events, not the contents of messages. A change that alters only contents gives no warning.
- **Known limit:** the page shows lost messages without their kind.
