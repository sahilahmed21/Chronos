// Every bug that can be planted, with a seed that shows it. `check.mjs` fails if this list and
// the simulator disagree, or if a seed no longer shows its bug.
export const BUGS = [
  {
    group: "A client gets a wrong answer",
    bugs: [
      ["get-from-memory", 136, "The leader answers reads from memory at once. It does not ask whether it still leads, or whether it knows everything that was saved before it took over."],
      ["read-without-round", 881, "The leader answers reads without asking the others whether it still leads. If they have already elected somebody else, its answer is old."],
      ["read-before-noop", 111, "A new leader answers reads before it knows which of the older writes were saved."],
      ["no-leader-noop", 14, "A new leader does not start its term with an empty entry, so it can answer reads before it knows which older writes were saved."],
      ["trust-hint", 8, "A node believes data from an untrusted cache without comparing it with its hash."],
      ["stale-waiters", 3091, "A client waits for a write that was thrown away, and is given the answer to somebody else's write. This repo really had this bug."],
    ],
  },
  {
    group: "Retries are handled wrongly",
    bugs: [
      ["drop-idempotency", 13, "A write that a client sends twice, because the first answer was lost, is carried out twice. It can undo a newer write."],
      ["window-lost", 13, "The cluster remembers a client's highest request number, but not which lower ones it has already carried out."],
      ["evicted-session-is-new", 29, "A client that the cluster has forgotten is treated as new, so an old write can run again."],
    ],
  },
  {
    group: "A node promises what is not on its disk",
    bugs: [
      ["ack-before-fsync", 0, "A follower says it has saved an entry before the entry is on its disk."],
      ["skip-vote-persist", 0, "A node votes before its vote is on its disk. After a crash it could vote twice."],
      ["ignore-io-error", 0, "A node carries on after a failed disk write as if it had worked. This repo really had this bug."],
      ["restamp-old-ack", 9, "An answer from an old term is sent as if it belonged to the current one. This repo really had this bug."],
      ["ack-unsaved-term", 6, "A follower answers in a term that it has not saved yet. This repo really had this bug."],
      ["stale-durable-index", 14, "After a node cuts its log, it still believes that the cut part is on disk. This repo really had this bug."],
    ],
  },
  {
    group: "Committing and compacting the log",
    bugs: [
      ["commit-old-term", 23, "A leader counts copies of an entry from an older term and calls it saved. This is Figure 8 of the Raft paper."],
      ["cut-before-sync", 1, "The log is cut while the file that replaces it is still being written."],
      ["adopt-unchecked", 3, "A new base file is used without reading its rows back first."],
      ["campaign-without-base", 6, "A node whose base file is damaged becomes leader anyway."],
    ],
  },
];
