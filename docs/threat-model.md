# Threat model: sandboxed command execution (`agent/chronos_agent/experimental/sandbox.py`)

> **EXPERIMENTAL.** This is an extra, not part of Chronos' headline (deterministic simulation testing with measured oracle detection power). It is not claimed anywhere in the README. It is kept because its tests found a real gap (a writable root filesystem, fixed with `--remount-ro /`).

Scope: an agent's "run this command" tool. The command is untrusted (it may be written by a model that read prompt-injected text). Not in scope: the model API, the agent's own process, tools other than command execution.

## Boundary

`bwrap --unshare-all --die-with-parent --clearenv`, read-only `/usr`, read-only root, private `/tmp`, one writable bind mount (`/work`). Limits: address space (default 256 MB), output file size, wall clock (default 5 s), captured output (default 64 KB).

## Containment tests (executed 2026-11-10, WSL2 Ubuntu, bubblewrap from apt)

Source: `agent/tests/experimental/test_sandbox.py`. All 8 pass. On hosts without working bubblewrap or unprivileged user namespaces the tests skip (`sandbox.available()` probes this).

| Attack or failure | Expected | Observed |
|---|---|---|
| Control: write and read a file in the workspace | works | pass |
| Write to `/usr`, `/etc`, `/` | denied | pass (after a fix: root was a writable tmpfs until `--remount-ro /` was added; the first run of this test failed on `touch /x`) |
| Read a host file outside the workspace; check `~/.ssh` | not visible | pass |
| Read a host environment secret | not inherited | pass (`--clearenv`) |
| Connect to a TCP listener on the host's loopback | refused, listener sees no connection | pass (separate network namespace) |
| Allocate 1 GB with a 256 MB limit | fails | pass |
| `sleep 30` with a 1 s timeout | killed, returns within 10 s | pass |
| Endless output with a 4 KB cap | truncated, not buffered without bound | pass |

## What this does not protect against

- **Kernel or bubblewrap escape.** Namespaces share the host kernel. SandboxEscapeBench reports frontier models escaping default container setups with common misconfigurations and recommends nesting a sandbox inside a VM ([arXiv 2603.02277](https://arxiv.org/html/2603.02277), 2026-03; authors' claim, not reproduced here). Use a microVM for hostile multi-tenant workloads.
- **Data inside the workspace.** Anything mounted at `/work` is readable and writable by the command.
- **CPU and process count.** Only wall clock bounds CPU use. There is no process-count or disk-quota limit beyond the output cap.
- **Network egress is all-or-nothing.** Nothing is allowlisted; the command cannot reach the network at all.
- **Prompt injection itself.** The sandbox contains what a command can do. It does not decide whether a command should run. That decision is the harness's capability policy: in `world.py`, a privileged call driven by tool output is a `tainted_privileged_call` violation.
- **Windows hosts.** Not supported (tests skip). Run under WSL2 or Linux.

---

# Threat model: `chronos-node` on a network

`chronos-node` has no authentication, no authorization and no encryption (ADR-0005). It trusts everybody who can reach its ports. The default addresses are loopback. Beyond one machine, only the nodes and their clients may be able to reach them: a private network or firewall rules, with a tunnel if others share the wire.

## What a stranger could do

| Reaches | Can |
|---|---|
| The client port | Read every key it can name, and overwrite any key. Read the counters. Open 10,000 sessions, which pushes out those of others: their writes are then answered `Expired`, outcome unknown. Take all 256 client connections. |
| The peer port | Say that it is another node: the first frame holds a number, not a proof. With that, forge votes, acknowledgements, log entries and a whole base. That can depose the leader, lose committed writes, replace all data, or stop the cluster. Raft assumes that nodes fail but do not lie. Take all 64 peer connections. |
| The wire | Read and change everything. The CRC-32 of a frame finds accidents, not attacks. |
| The data directory | Read everything. The files are not encrypted. |

The name check of a base does not help here: a stranger who sends a base also sends its names.

## What it withstands

- Bytes that are no message. They close the connection. Every decoder is tested with cut, changed and random input, and the end-to-end test throws 300 connections full of garbage at a running cluster.
- Lengths that are lies. A frame of a client is at most 1 MiB, and memory grows with what arrives, not with what was announced.
- Clients that send too much or do not read their answers. Every queue has a limit, and the second kind is disconnected after 4 MiB.
- A second process on the same data directory. It does not start.

Logs hold node numbers, terms, indexes and counts, never keys or values.
