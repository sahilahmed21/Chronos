//! Five Raft safety properties plus persist-before-send/ack. After every world event.
//!
//! Halt is the caller's job: these methods return `CheckFail` and never panic.
//! Spec: `docs/02-architecture.md` § Checkers.

use std::collections::BTreeMap;
use std::fmt;

use crate::disk::SimDisk;
use chronos_protocol::{
    Index, LogEntry, Message, Node, NodeId, PersistCookie, Role, Term, Timestamp,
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
    leader_log: BTreeMap<(Term, NodeId), Vec<LogEntry>>,
    committed: BTreeMap<Index, (Term, LogEntry)>,
    applied: BTreeMap<Index, LogEntry>,
    commit_hi: BTreeMap<(NodeId, u64), Index>,
}

impl Checker {
    pub fn new() -> Self {
        Self {
            leaders_by_term: BTreeMap::new(),
            es_ok: true,
            leader_log: BTreeMap::new(),
            committed: BTreeMap::new(),
            applied: BTreeMap::new(),
            commit_hi: BTreeMap::new(),
        }
    }

    pub fn election_safety_ok(&self) -> bool {
        self.es_ok
    }

    /// Persist-before-send and persist-before-ack, judged by the bytes on `disk`. The node's own
    /// `durable()` claim is not consulted: a wrong claim is one of the bugs to catch.
    /// `mem` is the sender's in-memory log, sentinel included.
    pub fn observe_send(
        &self,
        from: NodeId,
        to: NodeId,
        msg: &Message,
        mem: &[LogEntry],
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
            } => {
                let view = disk.view();
                let n = match_index.0 as usize;
                let held = view.log.get(..n);
                if view.term >= *term && held.is_some() && held == mem.get(1..=n) {
                    return Ok(());
                }
                return Err(CheckFail::new(
                    CheckName::PersistBeforeAck,
                    format!(
                        "node {from:?} acked match_index {n} term {} but disk has term {} and {} entries{}",
                        term.0,
                        view.term.0,
                        view.log.len(),
                        if held.is_some() && held != mem.get(1..=n) {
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
            let snap = node.log().entries().to_vec();
            let key = (node.current_term(), node.id());
            match self.leader_log.get(&key) {
                None => {
                    self.leader_log.insert(key, snap);
                }
                Some(old) => {
                    if snap.len() < old.len() {
                        return Err(CheckFail::new(
                            CheckName::LeaderAppendOnly,
                            format!(
                                "leader {:?} term {} log shrank {} -> {}",
                                node.id(),
                                node.current_term().0,
                                old.len(),
                                snap.len()
                            ),
                        ));
                    }
                    if snap[..old.len()] != old[..] {
                        return Err(CheckFail::new(
                            CheckName::LeaderAppendOnly,
                            format!(
                                "leader {:?} term {} overwrote a prefix",
                                node.id(),
                                node.current_term().0
                            ),
                        ));
                    }
                    self.leader_log.insert(key, snap);
                }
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
                let max = left.last_log_index().min(right.last_log_index());
                // The highest shared (index, term) covers every lower one.
                let Some(top) = (0..=max.0).rev().map(Index).find(|&i| {
                    let term = left.log().term_at(i);
                    term.is_some() && term == right.log().term_at(i)
                }) else {
                    continue;
                };
                let differs = (0..=top.0)
                    .find(|&k| left.log().entry(Index(k)) != right.log().entry(Index(k)));
                if let Some(k) = differs {
                    return Err(CheckFail::new(
                        CheckName::LogMatching,
                        format!(
                            "nodes {:?} and {:?} share ({}, term {}) but prefixes differ at {}",
                            left.id(),
                            right.id(),
                            top.0,
                            left.log().term_at(top).unwrap_or_default().0,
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
                        commit_is_durable(view, node, cur)?;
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

    fn leader_completeness(&self, view: &CheckView<'_>) -> Result<(), CheckFail> {
        for (idx, (term, entry)) in &self.committed {
            for (i, node) in view.nodes.iter().enumerate() {
                if !alive_at(view, i) || node.role() != Role::Leader {
                    continue;
                }
                if node.current_term() <= *term {
                    continue;
                }
                match node.log().entry(*idx) {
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
            for n in 1..=last.0 {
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
        let alive: Vec<&Node> = view
            .nodes
            .iter()
            .enumerate()
            .filter(|(i, _)| alive_at(view, *i))
            .map(|(_, n)| n)
            .collect();
        for (a, left) in alive.iter().enumerate() {
            for right in alive.iter().skip(a + 1) {
                if left.last_applied() != right.last_applied() || left.last_applied() == Index(0) {
                    continue;
                }
                if left.kv_store() != right.kv_store() || left.idempotency() != right.idempotency()
                {
                    return Err(CheckFail::new(
                        CheckName::StateMachineSafety,
                        format!(
                            "nodes {:?} and {:?} share last_applied {} but KV/idempotency differ",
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

/// A leader may commit an index only when a majority of disks hold that exact log prefix.
fn commit_is_durable(view: &CheckView<'_>, leader: &Node, commit: Index) -> Result<(), CheckFail> {
    let n = commit.0 as usize;
    let want = leader.log().entries().get(1..=n);
    let held = view
        .disks
        .iter()
        .filter(|d| want.is_some() && d.view().log.get(..n) == want)
        .count();
    if held * 2 > view.disks.len() {
        return Ok(());
    }
    Err(CheckFail::new(
        CheckName::CommitNotDurable,
        format!(
            "leader {:?} term {} committed index {n} held by {held} of {} disks",
            leader.id(),
            leader.current_term().0,
            view.disks.len()
        ),
    ))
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
        }
    }

    fn send(msg: &Message, mem: &[LogEntry], disk: &SimDisk) -> Option<CheckName> {
        Checker::new()
            .observe_send(NodeId(0), NodeId(1), msg, mem, disk)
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
