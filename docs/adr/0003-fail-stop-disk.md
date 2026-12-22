# ADR-0003: A disk error stops the node

**Date**: 2026-12-22
**Status**: accepted
**Deciders**: Sahil

## Context

After a failed append or fsync the node used to answer `Io` and carry on. Three things went wrong:

- A leader reused the `(index, term)` of an entry it had already sent, so two nodes applied different values.
- Appends after a failed one left a hole in the WAL, so recovery rebuilt a shifted log.
- A later fsync that succeeded was taken as proof for the bytes of the failed one. On Linux it is not: the kernel may mark the failed pages clean ([PostgreSQL wiki, Fsync Errors](https://wiki.postgresql.org/wiki/Fsync_Errors)).

The simulator hid the last two because it never failed an append and kept the bytes of a failed fsync.

## Decision

- The disk (`SimDisk` and `FileDisk`) stops at its first error. Every later operation returns `Err` and changes nothing until the node restarts.
- `step` answers every waiting client `Io` and emits `Effect::Halt`, then ignores everything except `Event::Recover`.
- The simulator turns `Halt` into a crash and a restart. `chronos-node` exits non-zero and leaves the restart to its supervisor.
- `FileDisk::open` copies the valid WAL prefix to a new file, syncs it and renames it over the old one before the node trusts it. Bytes read back after a crash may exist only in the page cache.

## Alternatives Considered

### Alternative 1: process completions in submission order
- **Pros**: no restart.
- **Cons**: measured over 48,000 seeds with failing appends, logs still diverged, because the WAL already had a hole.
- **Why not**: does not fix the problem.

### Alternative 2: a private `failed` flag on `Node`
- **Pros**: smaller diff.
- **Cons**: an interpreter that ignores it hangs its clients silently.
- **Why not**: a new `Effect` variant makes the compiler point at every interpreter.

## Consequences

### Positive
- One rule covers every disk error. The per-error recovery code is gone.

### Negative
- One transient disk error costs a restart.

### Risks
- A permanently bad disk becomes a restart loop. The supervisor must back off.
- `FileDisk::open` rewrites the whole WAL, so startup time grows with the log. Revisit with snapshots.
- The rename path has run on Linux only.
