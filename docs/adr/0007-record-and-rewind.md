# ADR-0007: A live cluster can be recorded and run again

**Date**: 2026-12-31
**Status**: accepted
**Deciders**: Sahil

## Context

A seed reproduces a run of the simulator, but not what a real cluster did last night. The protocol is a pure step function, so what each node was given is enough to compute everything it did. An earlier probe recorded every input in full and replayed each node on its own: 195 MB for 274,106 steps, about 710 bytes a step. It could not say what another node would have done if anything had gone differently.

## Decision

- **Do not store what a replay can rebuild.** `--record` writes client requests and the log read at start in full. A message from a peer is 8 bytes of its digest: the replay of the sender produces its content. A disk result is whether it worked and how long it took, because base files are rebuilt in memory. Each step also has a digest of its effects. A step is about 60 bytes.
- **One timeline.** Steps of all nodes are ordered by their clocks, except that no message arrives before it is sent.
- **Follow the recording while it is true.** The replay takes the recorded inputs until a step gives other effects than it did (the bug is fixed with `--fix`, or the code changed), or until a message that `--late` delays. From there the rest is simulated: client requests, crashes and restarts happen at their recorded times, links keep order, and a disk, a network or a timer behaves like the nearest recorded one in time.
- **The judge needs no search.** The log already orders the writes. A read is wrong exactly if it is older than something a client knew before it asked. It uses the model of the simulator, not the node's own store.
- **Written before it is sent.** A step is in the file before its messages leave the process. A node that cannot write its recording goes on without it and says so.
- **The page runs the same program.** `web/rewind.html` gives the file to `chronos-sim --rewind -` compiled to WebAssembly ([ADR-0006](0006-simulator-in-the-browser.md)).

## Alternatives considered

- **Recording full messages.** Simple, and each node replays alone, but it is ten times the size and cannot simulate a different delivery.
- **Recording effects too.** A digest is enough to find the first step that differs.
- **Snapshots, to keep only the last hour.** A node's state would need a format of its own. Not built.

## Consequences

- The end-to-end tests record. They check that the replay of a run with nine kinds of fault is the same step for step and has no wrong answer, and that a planted bug gives the same wrong answers again and none with `--fix`.
- **Limit:** a recording must begin when its process starts, and the replay holds all of it in memory. There is no rotation. An hour of a busy cluster does not fit yet.
- **Limit:** the file is not synced. A killed process loses nothing; a machine that loses power can lose the end.
- **Limit:** after the replay leaves the recording, it is a simulation. Clients do not retry elsewhere, and a disk that was damaged is not damaged again. It shows what could have happened, not what would have.
- **Limit:** clocks of different machines are only corrected as far as messages force it.
- **Limit:** the replay needs the same code, or code that takes the same inputs.
- A recording holds every key and value that clients sent, in plain text.
