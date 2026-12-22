# ADR-0004: Durability checks read the disk, not the node

**Date**: 2026-12-22
**Status**: accepted
**Deciders**: Sahil

## Context

`PersistBeforeSend` and `PersistBeforeAck` compared each message with `Node::durable()`, the node's own belief. A node with a wrong belief therefore passed. In 100,000 seeds a leader committed something most disks did not hold 165 times, and no check fired.

## Decision

- The checks replay the durable bytes of the simulated disk and compare the term, the vote and the exact entries.
- A new check, `CommitNotDurable`, requires a majority of disks to hold the exact prefix a leader commits.
- The oracle has its own short WAL replay instead of calling the protocol's `recover`.
- Every real bug found becomes a mutant (extends [ADR-0002](0002-feature-gated-mutants.md)).

## Alternatives Considered

### Alternative 1: share `recover` with the oracle
- **Pros**: about 15 fewer lines.
- **Cons**: a replay bug would be invisible to the check meant to find it.
- **Why not**: an oracle must not depend on the code it judges.

## Consequences

### Positive
- The unfixed protocol failed on 6,156 of 100,000 seeds that had all been reported clean.

### Negative
- A new WAL record type must be handled in two replays. The record decoder (`scan`) is still shared, so the oracle cannot see a bug in the decoder itself.

### Risks
- None measured on speed: 15.6 s against 15.2 s per 5,000 seeds when introduced.
