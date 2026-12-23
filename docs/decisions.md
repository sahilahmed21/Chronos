# Decisions I must be able to defend

Fill in each answer yourself, in under five lines and without looking at the code. An answer you cannot write from memory is a gap to study, not a line to copy.

1. Why must `RequestVote` wait for the term/votedFor fsync? Describe the crash that breaks it.
   -
2. Why does a new leader need the no-op entry, and why can it only commit current-term entries by counting replicas (Figure 8)?
   -
3. Gets do not go through the log. Why does ReadIndex need both a round and the term's no-op, and what breaks with leases and clock drift?
   -
4. What is the linearizability checker's complexity, why is it capped at 64 operations, and what does per-key decomposition buy?
   -
5. Seed 281: how did you know the checker was wrong and the protocol was right? Why is `Io` indeterminate but `NotLeader` definite?
   -
6. Why should anyone believe the simulator is not wrong? What does the mutant table prove, and what does it not?
   -
7. What exactly guarantees `same seed -> same digest`, and what could silently break it?
   -
8. What does ddmin guarantee (1-minimal, not minimal), and why does the minimizer need `ReplayBook`?
   -
9. Which storage faults does the WAL survive, and which can Raft not survive (fsync lies, bitrot in the durable prefix)?
   -
10. What does a session remember, when does it answer `Expired`, and why may only the log decide which session is evicted?
   -
11. Why is a new base synced, read back and named by the WAL before the log is cut, and what may a node do whose base is damaged?
   -
12. Agent harness: why does `pass^k` here not measure model variance?
   -
13. (Optional, experimental extra.) What stops a prompt-injected tool result from becoming a privileged call, and what does the sandbox not stop?
   -
