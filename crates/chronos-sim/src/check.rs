//! Five Raft safety properties plus persist-before-send/ack. After every world event.
//!
//! Halt is the caller's job: these methods return `CheckFail` and never panic.
//! Spec: `docs/02-architecture.md` § Checkers.

use std::collections::BTreeMap;
use std::fmt;

use crate::disk::{DiskView, SimDisk};
use crate::model::{read_base, BaseContents, Model, Rows};
use chronos_protocol::{
    BaseRef, Hash, Index, Limits, Log, LogEntry, Message, Node, NodeId, PersistCookie, Role, Term,
    Timestamp,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckName {
    ElectionSafety,
    LeaderAppendOnly,
    LogMatching,
    LeaderCompleteness,
    StateMachineSafety,
    PersistBeforeSend,
    PersistBeforeAck,
    CommitIndexMonotonic,
    CurrentTermCommit,
    MatchIndexSelfFsync,
    CommitNotDurable,
    /// A durable WAL names a base that its disk does not durably hold, or the log starts elsewhere.
    BaseNotDurable,
    /// A base in use differs from what the applied entries give.
    BaseMismatch,
    Linearizability,
    CheckerCapacity,
    UnmatchedReply,
    Liveness,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeSnap {
    pub id: NodeId,
    pub alive: bool,
    pub life: u64,
    pub role: Role,
    pub term: Term,
    pub commit: Index,
    pub last_applied: Index,
    pub last_index: Index,
    pub durable: PersistCookie,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckFail {
    pub check: CheckName,
    pub detail: String,
    pub snapshots: Vec<NodeSnap>,
}

impl CheckFail {
    pub fn new(check: CheckName, detail: impl Into<String>) -> Self {
        Self {
            check,
            detail: detail.into(),
            snapshots: Vec::new(),
        }
    }
}

impl CheckName {
    /// Recorder/capacity faults. Not a Raft or linearizability finding.
    pub fn is_abort(self) -> bool {
        matches!(self, Self::CheckerCapacity | Self::UnmatchedReply)
    }

    pub fn as_label(self) -> &'static str {
        match self {
            Self::ElectionSafety => "ElectionSafety",
            Self::LeaderAppendOnly => "LeaderAppendOnly",
            Self::LogMatching => "LogMatching",
            Self::LeaderCompleteness => "LeaderCompleteness",
            Self::StateMachineSafety => "StateMachineSafety",
            Self::PersistBeforeSend => "PersistBeforeSend",
            Self::PersistBeforeAck => "PersistBeforeAck",
            Self::CommitIndexMonotonic => "CommitIndexMonotonic",
            Self::CurrentTermCommit => "CurrentTermCommit",
            Self::MatchIndexSelfFsync => "MatchIndexSelfFsync",
            Self::CommitNotDurable => "CommitNotDurable",
            Self::BaseNotDurable => "BaseNotDurable",
            Self::BaseMismatch => "BaseMismatch",
            Self::Linearizability => "Linearizability",
            Self::CheckerCapacity => "CheckerCapacity",
            Self::UnmatchedReply => "UnmatchedReply",
            Self::Liveness => "Liveness",
        }
    }

    pub fn from_label(s: &str) -> Option<Self> {
        match s {
            "ElectionSafety" => Some(Self::ElectionSafety),
            "LeaderAppendOnly" => Some(Self::LeaderAppendOnly),
            "LogMatching" => Some(Self::LogMatching),
            "LeaderCompleteness" => Some(Self::LeaderCompleteness),
            "StateMachineSafety" => Some(Self::StateMachineSafety),
            "PersistBeforeSend" => Some(Self::PersistBeforeSend),
            "PersistBeforeAck" => Some(Self::PersistBeforeAck),
            "CommitIndexMonotonic" => Some(Self::CommitIndexMonotonic),
            "CurrentTermCommit" => Some(Self::CurrentTermCommit),
            "MatchIndexSelfFsync" => Some(Self::MatchIndexSelfFsync),
            "CommitNotDurable" => Some(Self::CommitNotDurable),
            "BaseNotDurable" => Some(Self::BaseNotDurable),
            "BaseMismatch" => Some(Self::BaseMismatch),
            "Linearizability" => Some(Self::Linearizability),
            "CheckerCapacity" => Some(Self::CheckerCapacity),
            "UnmatchedReply" => Some(Self::UnmatchedReply),
            "Liveness" => Some(Self::Liveness),
            _ => None,
        }
    }
}

impl fmt::Display for CheckFail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.check, self.detail)
    }
}

pub struct CheckView<'a> {
    pub now: Timestamp,
    pub nodes: &'a [Node],
    pub alive: &'a [bool],
    pub life: &'a [u64],
    /// Includes the disks of crashed nodes: their durable bytes still count.
    pub disks: &'a [SimDisk],
}

#[derive(Clone, Debug)]
pub struct Checker {
    leaders_by_term: BTreeMap<Term, NodeId>,
    es_ok: bool,
    leader_log: BTreeMap<(Term, NodeId), Log>,
    /// Where the log of each leader started when its missing part was last compared.
    compared_from: BTreeMap<(Term, NodeId), Index>,
    committed: BTreeMap<Index, (Term, LogEntry)>,
    /// Every entry any node applied, kept after the nodes cut it from their logs.
    applied: BTreeMap<Index, LogEntry>,
    commit_hi: BTreeMap<(NodeId, u64), Index>,
    /// The state after the last base that was checked.
    model: Model,
    /// The base each node had when it was last checked, and in which life.
    base_seen: BTreeMap<NodeId, (u64, BaseRef)>,
    /// What the bases in use hold, read from disk by the checker itself.
    bases: BTreeMap<Hash, BaseContents>,
    /// Life, last applied entry and base of each node whose state was compared last.
    states_seen: Vec<(NodeId, u64, Index, Option<BaseRef>)>,
}

impl Checker {
    pub fn new() -> Self {
        Self::with_max_sessions(Limits::default().max_sessions)
    }

    /// `max_sessions`: the limit every node runs with.
    pub fn with_max_sessions(max_sessions: usize) -> Self {
        Self {
            leaders_by_term: BTreeMap::new(),
            es_ok: true,
            leader_log: BTreeMap::new(),
            compared_from: BTreeMap::new(),
            committed: BTreeMap::new(),
            applied: BTreeMap::new(),
            commit_hi: BTreeMap::new(),
            model: Model::new(max_sessions),
            base_seen: BTreeMap::new(),
            bases: BTreeMap::new(),
            states_seen: Vec::new(),
        }
    }

    /// The entry a log has at `index`, or had before a base covered it.
    fn entry_in<'a>(&'a self, log: &'a Log, index: u64) -> Option<&'a LogEntry> {
        let index = Index(index);
        if index > log.start() {
            log.entry(index)
        } else {
            self.applied.get(&index)
        }
    }

    /// Whether the disk holds exactly the entries `1..=upto` of `log`. A base holds what it covers:
    /// `bases_are_durable` and `adopted_bases` judge the bases themselves.
    fn holds(&self, disk: &DiskView, log: &Log, upto: u64) -> bool {
        let covered = disk.base.is_none_or(|base| {
            let entry = self.entry_in(log, base.index.0);
            entry.is_some_and(|e| e.term == base.term) || base.index.0 > upto
        });
        covered
            && (disk.start() + 1..=upto).all(|i| {
                let held = disk.entry(i);
                held.is_some() && held == self.entry_in(log, i)
            })
    }

    pub fn election_safety_ok(&self) -> bool {
        self.es_ok
    }

    /// Persist-before-send and persist-before-ack, judged by the bytes on `disk`. The node's own
    /// `durable()` claim is not consulted: a wrong claim is one of the bugs to catch.
    /// `mem` is the sender's in-memory log.
    pub fn observe_send(
        &self,
        from: NodeId,
        to: NodeId,
        msg: &Message,
        mem: &Log,
        disk: &SimDisk,
    ) -> Result<(), CheckFail> {
        let (term, vote) = match msg {
            Message::RequestVote { term, .. } => (*term, from),
            Message::RequestVoteResp {
                term,
                granted: true,
            } => (*term, to),
            Message::AppendEntriesResp {
                term,
                success: true,
                match_index,
                ..
            } => {
                let view = disk.view();
                let n = match_index.0;
                let held = self.holds(&view, mem, n);
                if view.term >= *term && held {
                    return Ok(());
                }
                let last = view.start() + view.log.len() as u64;
                return Err(CheckFail::new(
                    CheckName::PersistBeforeAck,
                    format!(
                        "node {from:?} acked match_index {n} term {} but disk has term {} and {last} entries{}",
                        term.0,
                        view.term.0,
                        if last >= n && !held {
                            ", not the acked ones"
                        } else {
                            ""
                        }
                    ),
                ));
            }
            _ => return Ok(()),
        };
        let view = disk.view();
        if view.term == term && view.voted_for == Some(vote) {
            return Ok(());
        }
        Err(CheckFail::new(
            CheckName::PersistBeforeSend,
            format!(
                "node {from:?} sent a vote for {vote:?} in term {} but disk has term {} voted_for {:?}",
                term.0, view.term.0, view.voted_for
            ),
        ))
    }

    pub fn after_event(&mut self, view: CheckView<'_>, engineering: bool) -> Result<(), CheckFail> {
        self.election_safety(&view)?;
        self.leader_append_only(&view)?;
        self.log_matching(&view)?;
        self.note_commits(&view, engineering)?;
        self.leader_completeness(&view)?;
        self.state_machine_safety(&view)?;
        bases_are_durable(&view)?;
        self.adopted_bases(&view)?;
        self.same_state(&view)?;
        if engineering {
            self.match_index_self_fsync(&view)?;
        }
        Ok(())
    }

    pub fn check_liveness(
        &self,
        now: Timestamp,
        last_fault: Timestamp,
        election_max_ns: u64,
        view: CheckView<'_>,
        majority_connected: bool,
    ) -> Result<(), CheckFail> {
        let window = election_max_ns.saturating_mul(10);
        if now.0.saturating_sub(last_fault.0) < window {
            return Ok(());
        }
        if !majority_connected {
            return Ok(());
        }
        let has_leader =
            view.nodes.iter().enumerate().any(|(i, n)| {
                view.alive.get(i).copied().unwrap_or(false) && n.role() == Role::Leader
            });
        if !has_leader {
            return Err(CheckFail::new(
                CheckName::Liveness,
                "majority connected long enough but no leader",
            ));
        }
        let wrote = view.nodes.iter().enumerate().any(|(i, n)| {
            view.alive.get(i).copied().unwrap_or(false) && n.commit_index() > Index(0)
        });
        if !wrote {
            return Err(CheckFail::new(
                CheckName::Liveness,
                "majority connected long enough but nothing committed",
            ));
        }
        Ok(())
    }

    fn election_safety(&mut self, view: &CheckView<'_>) -> Result<(), CheckFail> {
        for (i, node) in view.nodes.iter().enumerate() {
            if !alive_at(view, i) || node.role() != Role::Leader {
                continue;
            }
            let id = node.id();
            let term = node.current_term();
            match self.leaders_by_term.get(&term).copied() {
                None => {
                    self.leaders_by_term.insert(term, id);
                }
                Some(existing) if existing != id => {
                    self.es_ok = false;
                    return Err(CheckFail::new(
                        CheckName::ElectionSafety,
                        format!("two leaders in term {}: {existing:?} and {id:?}", term.0),
                    ));
                }
                Some(_) => {}
            }
        }
        Ok(())
    }

    fn leader_append_only(&mut self, view: &CheckView<'_>) -> Result<(), CheckFail> {
        for (i, node) in view.nodes.iter().enumerate() {
            if !alive_at(view, i) || node.role() != Role::Leader {
                continue;
            }
            let log = node.log();
            let key = (node.current_term(), node.id());
            if let Some(old) = self.leader_log.get_mut(&key) {
                let what = if log.last_index() < old.last_index() {
                    Some("shrank")
                } else if log.start() < old.start()
                    || log.term_at(log.start()) != old.term_at(log.start())
                {
                    Some("starts elsewhere")
                } else {
                    let kept = log.start().0 + 1..=old.last_index().0;
                    kept.map(Index)
                        .any(|i| log.entry(i) != old.entry(i))
                        .then_some("overwrote a prefix")
                };
                if let Some(what) = what {
                    return Err(CheckFail::new(
                        CheckName::LeaderAppendOnly,
                        format!(
                            "leader {:?} term {} log {what}: {:?}..={:?} -> {:?}..={:?}",
                            node.id(),
                            node.current_term().0,
                            old.start(),
                            old.last_index(),
                            log.start(),
                            log.last_index()
                        ),
                    ));
                }
                old.cut(log.start());
                for i in old.last_index().0 + 1..=log.last_index().0 {
                    old.append(log.entry(Index(i)).cloned().unwrap_or_else(|| {
                        unreachable!("a log has every entry from its start to its end")
                    }));
                }
            } else {
                self.leader_log.insert(key, log.clone());
            }
        }
        Ok(())
    }

    fn log_matching(&self, view: &CheckView<'_>) -> Result<(), CheckFail> {
        let alive: Vec<&Node> = view
            .nodes
            .iter()
            .enumerate()
            .filter(|(i, _)| alive_at(view, *i))
            .map(|(_, n)| n)
            .collect();
        for (a, left) in alive.iter().enumerate() {
            for right in alive.iter().skip(a + 1) {
                let (left_log, right_log) = (left.log(), right.log());
                let max = left.last_log_index().min(right.last_log_index());
                let min = left_log.start().max(right_log.start());
                // The highest shared (index, term) covers every lower one.
                let Some(top) = (min.0..=max.0).rev().map(Index).find(|&i| {
                    let term = left_log.term_at(i);
                    term.is_some() && term == right_log.term_at(i)
                }) else {
                    continue;
                };
                // Where one log was cut and the other not, compare with what was applied.
                let from = left_log.start().min(right_log.start()).0 + 1;
                let differs = (from..=top.0)
                    .find(|&k| self.entry_in(left_log, k) != self.entry_in(right_log, k));
                if let Some(k) = differs {
                    return Err(CheckFail::new(
                        CheckName::LogMatching,
                        format!(
                            "nodes {:?} and {:?} share ({}, term {}) but prefixes differ at {}",
                            left.id(),
                            right.id(),
                            top.0,
                            left_log.term_at(top).unwrap_or_default().0,
                            k
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    fn note_commits(&mut self, view: &CheckView<'_>, engineering: bool) -> Result<(), CheckFail> {
        for (i, node) in view.nodes.iter().enumerate() {
            if !alive_at(view, i) {
                continue;
            }
            let life = view.life.get(i).copied().unwrap_or(0);
            let id = node.id();
            let key = (id, life);
            let prev = self.commit_hi.get(&key).copied().unwrap_or(Index(0));
            let cur = node.commit_index();
            if cur < prev {
                if engineering {
                    return Err(CheckFail::new(
                        CheckName::CommitIndexMonotonic,
                        format!(
                            "node {id:?} life {life} commitIndex {} -> {}",
                            prev.0, cur.0
                        ),
                    ));
                }
            } else if cur > prev {
                if node.role() == Role::Leader {
                    if engineering {
                        match node.log().entry(cur) {
                            Some(e) if e.term == node.current_term() => {}
                            Some(e) => {
                                return Err(CheckFail::new(
                                    CheckName::CurrentTermCommit,
                                    format!(
                                        "leader {id:?} committed index {} term {} while currentTerm {}",
                                        cur.0,
                                        e.term.0,
                                        node.current_term().0
                                    ),
                                ));
                            }
                            None => {
                                return Err(CheckFail::new(
                                    CheckName::CurrentTermCommit,
                                    format!("leader {id:?} commitIndex {} past log", cur.0),
                                ));
                            }
                        }
                    }
                    if engineering {
                        self.commit_is_durable(view, node, cur)?;
                    }
                    for n in prev.0.saturating_add(1)..=cur.0 {
                        let idx = Index(n);
                        if let Some(entry) = node.log().entry(idx) {
                            self.committed
                                .entry(idx)
                                .or_insert((node.current_term(), entry.clone()));
                        }
                    }
                }
                self.commit_hi.insert(key, cur);
            }
        }
        Ok(())
    }

    fn leader_completeness(&mut self, view: &CheckView<'_>) -> Result<(), CheckFail> {
        for (i, node) in view.nodes.iter().enumerate() {
            if !alive_at(view, i) || node.role() != Role::Leader {
                continue;
            }
            let (log, key) = (node.log(), (node.current_term(), node.id()));
            // What a base covers cannot change under a leader, so once for each start is enough.
            let compared = self.compared_from.insert(key, log.start());
            let from = match compared {
                Some(start) if start == log.start() => start.0 + 1,
                _ => 0,
            };
            for (idx, (term, entry)) in self.committed.range(Index(from)..) {
                if node.current_term() <= *term {
                    continue;
                }
                match self.entry_in(log, idx.0) {
                    Some(e) if e == entry => {}
                    other => {
                        return Err(CheckFail::new(
                            CheckName::LeaderCompleteness,
                            format!(
                                "term {} committed {:?} at {} but later leader {:?} has {other:?}",
                                term.0,
                                entry.term,
                                idx.0,
                                node.id()
                            ),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    fn state_machine_safety(&mut self, view: &CheckView<'_>) -> Result<(), CheckFail> {
        for (i, node) in view.nodes.iter().enumerate() {
            if !alive_at(view, i) {
                continue;
            }
            let last = node.last_applied();
            for n in node.log().start().0 + 1..=last.0 {
                let idx = Index(n);
                let Some(entry) = node.log().entry(idx) else {
                    return Err(CheckFail::new(
                        CheckName::StateMachineSafety,
                        format!(
                            "node {:?} last_applied {} missing log entry {}",
                            node.id(),
                            last.0,
                            n
                        ),
                    ));
                };
                match self.applied.get(&idx) {
                    None => {
                        self.applied.insert(idx, entry.clone());
                    }
                    Some(prev) if prev != entry => {
                        return Err(CheckFail::new(
                            CheckName::StateMachineSafety,
                            format!("index {} applied {:?} then {:?}", n, prev.term, entry.term),
                        ));
                    }
                    Some(_) => {}
                }
            }
        }
        Ok(())
    }

    /// A base is read once per node and life, when the node starts to use it: from the disk, by the
    /// checker's own reader, and compared with the checker's own model.
    fn adopted_bases(&mut self, view: &CheckView<'_>) -> Result<(), CheckFail> {
        for (i, node) in view.nodes.iter().enumerate() {
            let (Some(disk), true) = (view.disks.get(i), alive_at(view, i)) else {
                continue;
            };
            let life = view.life.get(i).copied().unwrap_or(0);
            let base = node.base_ref();
            let start = node.log().start();
            let start_term = node.log().term_at(start);
            if (start, start_term)
                != base.map_or((Index(0), Some(Term(0))), |b| (b.index, Some(b.term)))
            {
                return Err(CheckFail::new(
                    CheckName::BaseNotDurable,
                    format!(
                        "node {:?} log starts at {start:?} but its base is {base:?}",
                        node.id()
                    ),
                ));
            }
            let Some(base) = base else {
                continue;
            };
            if self.base_seen.get(&node.id()) == Some(&(life, base)) {
                continue;
            }
            if disk.named_base() != Some(base) {
                return Err(CheckFail::new(
                    CheckName::BaseNotDurable,
                    format!(
                        "node {:?} uses {base:?} but its disk names {:?}",
                        node.id(),
                        disk.named_base()
                    ),
                ));
            }
            self.base_seen.insert(node.id(), (life, base));
            if disk.bases.is_broken(base.root) {
                continue;
            }
            let contents = disk.bases.durable_bytes(base.root).and_then(read_base);
            self.advance_model(base.index)?;
            let model = &self.model;
            let term = self.applied.get(&base.index).map(|e| e.term);
            let differs = match &contents {
                None => Some("is unreadable"),
                Some(c) if c.id != base || term != Some(base.term) => Some("has another name"),
                Some(c) if c.rows != model.rows => Some("has wrong rows"),
                Some(c) if c.sessions != model.sessions() => Some("has wrong sessions"),
                Some(_) => None,
            };
            if let Some(differs) = differs {
                return Err(CheckFail::new(
                    CheckName::BaseMismatch,
                    format!("node {:?} base at {} {differs}", node.id(), base.index.0),
                ));
            }
            self.bases.extend(contents.map(|c| (base.root, c)));
            let used: Vec<Hash> = self.base_seen.values().map(|(_, b)| b.root).collect();
            self.bases.retain(|root, _| used.contains(root));
        }
        Ok(())
    }

    /// Brings the model to the state after `index`.
    fn advance_model(&mut self, index: Index) -> Result<(), CheckFail> {
        if self.model.index > index.0 {
            self.model = self.model.restart();
        }
        while self.model.index < index.0 {
            let next = self.model.index + 1;
            let Some(entry) = self.applied.get(&Index(next)) else {
                return Err(CheckFail::new(
                    CheckName::BaseMismatch,
                    format!("a base covers entry {next}, which nobody applied"),
                ));
            };
            self.model.apply(entry);
        }
        Ok(())
    }

    /// Nodes that applied the same entries have the same rows and sessions, wherever each one's
    /// base ends. The state changes only with what `states_seen` holds.
    fn same_state(&mut self, view: &CheckView<'_>) -> Result<(), CheckFail> {
        // The rows of a base that the harness broke are unknown, and so are the sessions of a node
        // that has not read its base yet.
        let states: Vec<(&Node, Option<&Rows>)> = view
            .nodes
            .iter()
            .enumerate()
            .filter(|(i, n)| alive_at(view, *i) && n.last_applied() > Index(0) && n.knows_state())
            .filter_map(|(_, n)| match n.base_ref() {
                None => Some((n, None)),
                Some(base) => Some((n, Some(&self.bases.get(&base.root)?.rows))),
            })
            .collect();
        let seen: Vec<_> = states
            .iter()
            .map(|(n, _)| {
                let life = view.life.get(usize::from(n.id().0)).copied().unwrap_or(0);
                (n.id(), life, n.last_applied(), n.base_ref())
            })
            .collect();
        if seen == self.states_seen {
            return Ok(());
        }
        self.states_seen = seen;
        for (a, (left, left_base)) in states.iter().enumerate() {
            for (right, right_base) in states.iter().skip(a + 1) {
                if left.last_applied() != right.last_applied() {
                    continue;
                }
                let same_rows = all_rows(left, *left_base) == all_rows(right, *right_base);
                if !same_rows || left.sessions() != right.sessions() {
                    return Err(CheckFail::new(
                        CheckName::StateMachineSafety,
                        format!(
                            "nodes {:?} and {:?} share last_applied {} but KV/sessions differ",
                            left.id(),
                            right.id(),
                            left.last_applied().0
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    /// A leader may commit an index only when a majority of disks hold that exact log prefix.
    fn commit_is_durable(
        &self,
        view: &CheckView<'_>,
        leader: &Node,
        commit: Index,
    ) -> Result<(), CheckFail> {
        let held = view
            .disks
            .iter()
            .filter(|d| self.holds(&d.view(), leader.log(), commit.0))
            .count();
        if held * 2 > view.disks.len() {
            return Ok(());
        }
        Err(CheckFail::new(
            CheckName::CommitNotDurable,
            format!(
                "leader {:?} term {} committed index {} held by {held} of {} disks",
                leader.id(),
                leader.current_term().0,
                commit.0,
                view.disks.len()
            ),
        ))
    }

    fn match_index_self_fsync(&self, view: &CheckView<'_>) -> Result<(), CheckFail> {
        for (i, node) in view.nodes.iter().enumerate() {
            if !alive_at(view, i) {
                continue;
            }
            if node.match_index_self() > node.durable().last_index {
                return Err(CheckFail::new(
                    CheckName::MatchIndexSelfFsync,
                    format!(
                        "node {:?} matchIndex[self] {} > durable last_index {}",
                        node.id(),
                        node.match_index_self().0,
                        node.durable().last_index.0
                    ),
                ));
            }
        }
        Ok(())
    }
}

impl Default for Checker {
    fn default() -> Self {
        Self::new()
    }
}

/// Whatever base a durable WAL names is durable too, on the disks of crashed nodes as well. What the
/// harness broke on purpose does not count.
fn bases_are_durable(view: &CheckView<'_>) -> Result<(), CheckFail> {
    for (i, disk) in view.disks.iter().enumerate() {
        let Some(base) = disk.named_base() else {
            continue;
        };
        let held = disk.bases.durable_bytes(base.root).is_some();
        if !held && !disk.bases.is_broken(base.root) {
            return Err(CheckFail::new(
                CheckName::BaseNotDurable,
                format!("the WAL of node {i} names {base:?}, which is not durable"),
            ));
        }
    }
    Ok(())
}

/// The rows of the base under the rows written since.
fn all_rows<'a>(node: &'a Node, base: Option<&'a Rows>) -> BTreeMap<&'a [u8], &'a [u8]> {
    let base = base.into_iter().flatten();
    let base = base.map(|(k, v)| (k.as_slice(), v.as_slice()));
    base.chain(node.recent_rows()).collect()
}

fn alive_at(view: &CheckView<'_>, i: usize) -> bool {
    view.alive.get(i).copied().unwrap_or(false)
}

pub fn majority_fully_connected(
    n: u8,
    alive: &[bool],
    connected: impl Fn(NodeId, NodeId) -> bool,
) -> bool {
    let need = usize::from(n) / 2 + 1;
    let ids: Vec<NodeId> = (0..n)
        .map(NodeId)
        .filter(|id| alive.get(usize::from(id.0)).copied().unwrap_or(false))
        .collect();
    if ids.len() < need {
        return false;
    }
    let m = ids.len();
    if m >= 31 {
        return false;
    }
    let limit = 1u32 << m;
    for mask in 1..limit {
        if mask.count_ones() as usize != need {
            continue;
        }
        let mut ok = true;
        for a in 0..m {
            if mask & (1 << a) == 0 {
                continue;
            }
            for b in 0..m {
                if a == b || mask & (1 << b) == 0 {
                    continue;
                }
                if !connected(ids[a], ids[b]) {
                    ok = false;
                    break;
                }
            }
            if !ok {
                break;
            }
        }
        if ok {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronos_protocol::{encode_record, LogPayload, WalRecord};

    fn noop(term: u64) -> LogEntry {
        LogEntry {
            term: Term(term),
            payload: LogPayload::NoOp,
        }
    }

    fn disk_with(records: &[WalRecord]) -> SimDisk {
        let mut disk = SimDisk::new();
        for r in records {
            disk.bytes.extend(encode_record(r).unwrap());
        }
        disk.durable_len = disk.bytes.len();
        disk
    }

    fn meta(term: u64, vote: Option<u8>) -> WalRecord {
        WalRecord::Meta {
            term: Term(term),
            voted_for: vote.map(NodeId),
        }
    }

    fn ack(term: u64, match_index: u64) -> Message {
        Message::AppendEntriesResp {
            term: Term(term),
            success: true,
            match_index: Index(match_index),
            round: 1,
            needs_base: None,
        }
    }

    /// `mem[0]` is the dummy at index 0.
    fn send(msg: &Message, mem: &[LogEntry], disk: &SimDisk) -> Option<CheckName> {
        let mut log = Log::new();
        for entry in mem.iter().skip(1) {
            log.append(entry.clone());
        }
        Checker::new()
            .observe_send(NodeId(0), NodeId(1), msg, &log, disk)
            .err()
            .map(|e| e.check)
    }

    #[test]
    fn request_vote_needs_the_vote_on_disk() {
        let msg = Message::RequestVote {
            term: Term(1),
            last_log_index: Index(0),
            last_log_term: Term(0),
        };
        let before = Some(CheckName::PersistBeforeSend);
        assert_eq!(send(&msg, &[], &SimDisk::new()), before);
        assert_eq!(send(&msg, &[], &disk_with(&[meta(1, None)])), before);
        assert_eq!(send(&msg, &[], &disk_with(&[meta(1, Some(0))])), None);
    }

    #[test]
    fn ack_needs_the_same_entries_and_term_on_disk() {
        let mem = [noop(0), noop(1), noop(2)];
        let one = WalRecord::Entry(noop(1));
        let two = WalRecord::Entry(noop(2));
        let early = Some(CheckName::PersistBeforeAck);
        let good = disk_with(&[meta(2, None), one.clone(), two.clone()]);
        assert_eq!(send(&ack(2, 2), &mem, &good), None);
        // Too short.
        let short = disk_with(&[meta(2, None), one.clone()]);
        assert_eq!(send(&ack(2, 2), &mem, &short), early);
        // Long enough, but index 2 is still the entry the node cut from memory.
        let stale = disk_with(&[meta(2, None), one.clone(), one.clone()]);
        assert_eq!(send(&ack(2, 2), &mem, &stale), early);
        // Entries are there, the term is not.
        let old_term = disk_with(&[meta(1, None), one, two]);
        assert_eq!(send(&ack(2, 2), &mem, &old_term), early);
    }

    #[test]
    fn bytes_past_the_durable_length_do_not_count() {
        let mut disk = disk_with(&[meta(1, None), WalRecord::Entry(noop(1))]);
        disk.durable_len -= 1;
        assert_eq!(
            send(&ack(1, 1), &[noop(0), noop(1)], &disk),
            Some(CheckName::PersistBeforeAck)
        );
    }

    #[test]
    fn capacity_and_unmatched_reply_are_harness_aborts() {
        assert!(CheckName::CheckerCapacity.is_abort());
        assert!(CheckName::UnmatchedReply.is_abort());
        assert!(!CheckName::ElectionSafety.is_abort());
        assert!(!CheckName::Linearizability.is_abort());
    }

    #[test]
    fn check_name_label_roundtrips() {
        assert_eq!(
            CheckName::from_label(CheckName::ElectionSafety.as_label()),
            Some(CheckName::ElectionSafety)
        );
        assert_eq!(
            CheckName::from_label(CheckName::UnmatchedReply.as_label()),
            Some(CheckName::UnmatchedReply)
        );
        assert_eq!(CheckName::from_label("none"), None);
        assert_eq!(CheckName::from_label("not-a-check"), None);
    }

    #[test]
    fn majority_clique_of_two_in_three() {
        let alive = [true, true, false];
        assert!(majority_fully_connected(3, &alive, |_, _| true));
        assert!(!majority_fully_connected(3, &alive, |_, _| false));
    }

    #[test]
    fn liveness_is_vacuous_before_the_window() {
        let c = Checker::new();
        let nodes: [Node; 0] = [];
        let alive: [bool; 0] = [];
        let life: [u64; 0] = [];
        let view = CheckView {
            now: Timestamp(100),
            nodes: &nodes,
            alive: &alive,
            life: &life,
            disks: &[],
        };
        assert!(c
            .check_liveness(Timestamp(100), Timestamp(0), 50, view, true)
            .is_ok());
    }

    #[test]
    fn liveness_is_vacuous_without_a_connected_majority() {
        let c = Checker::new();
        let nodes: [Node; 0] = [];
        let alive: [bool; 0] = [];
        let life: [u64; 0] = [];
        let view = CheckView {
            now: Timestamp(1_000),
            nodes: &nodes,
            alive: &alive,
            life: &life,
            disks: &[],
        };
        assert!(c
            .check_liveness(Timestamp(1_000), Timestamp(0), 50, view, false)
            .is_ok());
    }
}
