//! Persistent + volatile node state and in-flight I/O (`PersistCookie`, `IoId` incarnation).
//!
//! Spec: `docs/02-architecture.md`.

use std::collections::{BTreeMap, BTreeSet};

use crate::effect::{ClientError, ClientResp, Effect, IoOp, TimerKind};
use crate::kv::machine::Sessions;
use crate::kv::store::Store;
use crate::raft::base::{BlockWait, Incoming, NewBase, Outgoing};
use crate::raft::log::Log;
use crate::types::{BaseRef, ClientId, Index, IoId, NodeId, RequestId, Term, TimerId};
use crate::wal::record::{encode_entry, encode_record, WalRecord};

pub const TIMER_ELECTION: TimerId = TimerId(0);
pub const TIMER_HEARTBEAT: TimerId = TimerId(1);
pub const TIMER_BASE_RETRY: TimerId = TimerId(2);
pub const TIMER_APPLY: TimerId = TimerId(3);

/// Deliberate protocol bugs used to measure checker detection power (ADR-0002).
///
/// The type always exists, but the bug behavior is compiled in only with the
/// `mutants` feature; `Node::set_mutant(Some(_))` panics without it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutant {
    /// Send/grant votes before the term+votedFor fsync completes.
    SkipVotePersist,
    /// Leader commits old-term entries by counting replicas (Raft Figure 8).
    CommitOldTerm,
    /// Leader answers `Get` from memory at once: no round, no wait for its no-op.
    GetFromMemory,
    /// Leader waits for its no-op but not for a majority to confirm that it still leads.
    ReadWithoutRound,
    /// Leader confirms the round but reads before its no-op commits, so before it knows what
    /// older terms committed.
    ReadBeforeNoop,
    /// A retried request runs again: the session is asked for nothing but its existence.
    DropIdempotency,
    /// A session keeps its highest number but not which lower ones it has seen.
    WindowLost,
    /// A request for an evicted session opens it again instead of answering `Expired`.
    EvictedSessionIsNew,
    /// Follower acks `AppendEntries` before its fsync completes.
    AckBeforeFsync,
    /// New leader does not append the current-term no-op entry.
    NoLeaderNoop,
    /// The WAL is replaced and the log cut while the new base is still being synced.
    CutBeforeSync,
    /// A new base is used without reading its rows back. Its names are still checked.
    AdoptUnchecked,
    /// A node without a usable base campaigns, and goes on leading.
    CampaignWithoutBase,
    /// A block from the hint is used without checking it against its name.
    TrustHint,
    // The rest are bugs this repo really had, found on 2026-12-22 (`tests/audit.rs`).
    /// Cutting the log does not lower the durable position, so new entries are acked unsynced.
    StaleDurableIndex,
    /// An ack earned in an old term is sent stamped with the current one.
    RestampOldAck,
    /// Clients waiting on a cut entry stay matched to its index and get the next entry's answer.
    StaleWaiters,
    /// Follower acks in a term that is not on disk yet.
    AckUnsavedTerm,
    /// The node treats a failed append or fsync as a success.
    IgnoreIoError,
}

impl Mutant {
    pub const ALL: [Mutant; 19] = [
        Mutant::SkipVotePersist,
        Mutant::CommitOldTerm,
        Mutant::GetFromMemory,
        Mutant::ReadWithoutRound,
        Mutant::ReadBeforeNoop,
        Mutant::DropIdempotency,
        Mutant::WindowLost,
        Mutant::EvictedSessionIsNew,
        Mutant::AckBeforeFsync,
        Mutant::NoLeaderNoop,
        Mutant::CutBeforeSync,
        Mutant::AdoptUnchecked,
        Mutant::CampaignWithoutBase,
        Mutant::TrustHint,
        Mutant::StaleDurableIndex,
        Mutant::RestampOldAck,
        Mutant::StaleWaiters,
        Mutant::AckUnsavedTerm,
        Mutant::IgnoreIoError,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Mutant::SkipVotePersist => "skip-vote-persist",
            Mutant::CommitOldTerm => "commit-old-term",
            Mutant::GetFromMemory => "get-from-memory",
            Mutant::ReadWithoutRound => "read-without-round",
            Mutant::ReadBeforeNoop => "read-before-noop",
            Mutant::DropIdempotency => "drop-idempotency",
            Mutant::WindowLost => "window-lost",
            Mutant::EvictedSessionIsNew => "evicted-session-is-new",
            Mutant::AckBeforeFsync => "ack-before-fsync",
            Mutant::NoLeaderNoop => "no-leader-noop",
            Mutant::CutBeforeSync => "cut-before-sync",
            Mutant::AdoptUnchecked => "adopt-unchecked",
            Mutant::CampaignWithoutBase => "campaign-without-base",
            Mutant::TrustHint => "trust-hint",
            Mutant::StaleDurableIndex => "stale-durable-index",
            Mutant::RestampOldAck => "restamp-old-ack",
            Mutant::StaleWaiters => "stale-waiters",
            Mutant::AckUnsavedTerm => "ack-unsaved-term",
            Mutant::IgnoreIoError => "ignore-io-error",
        }
    }

    pub fn from_name(name: &str) -> Option<Mutant> {
        Mutant::ALL.into_iter().find(|m| m.name() == name)
    }
}

/// Cookie the checker (P5) compares against outgoing vote/ack.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PersistCookie {
    pub term: Term,
    pub voted_for: Option<NodeId>,
    pub last_index: Index,
    pub last_term: Term,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum VoteWork {
    Campaign,
    Reply { to: NodeId, granted: bool },
    Silent,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct AeAck {
    pub to: NodeId,
    pub success: bool,
    pub match_index: Index,
    pub leader_commit: Index,
    pub round: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum IoKind {
    Append,
    VoteFsync { work: VoteWork },
    LogFsync { ack: Option<AeAck> },
    Replace,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct InFlight {
    /// `Node::log_gen` at submit. If the log was cut since, the log part of `cookie` is void.
    pub log_gen: u64,
    pub cookie: PersistCookie,
    pub kind: IoKind,
}

pub(crate) struct PersistSpec {
    pub meta: bool,
    pub truncate_to: Option<Index>,
    pub log_from: Option<Index>,
    pub fsync: IoKind,
}

#[derive(Clone, Debug)]
pub(crate) struct Pending {
    pub index: Index,
    pub client: ClientId,
    pub request: RequestId,
}

/// A `Get` waiting on a leader.
#[derive(Clone, Debug)]
pub(crate) struct PendingRead {
    pub client: ClientId,
    pub request: RequestId,
    pub key: Vec<u8>,
    /// Everything committed when the read arrived is at or below this index.
    pub read_index: Index,
    /// A majority must answer this round or a later one. `None` until a round starts.
    pub round: Option<u64>,
}

impl PendingRead {
    pub fn reply(&self, resp: ClientResp) -> Effect {
        Effect::Reply {
            to: self.client,
            request: self.request,
            resp,
        }
    }
}

/// The one entry-carrying `AppendEntries` a follower has not answered yet.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SentBatch {
    pub round: u64,
    /// The commit index it carried. If the leader has moved on, the follower must be told.
    pub commit: Index,
}

/// Bounds on what a node holds. Tests lower them so that a short run reaches them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Encoded entries in one `AppendEntries`, and applied in one step. One larger entry is still
    /// sent, alone.
    pub max_batch_bytes: usize,
    /// Requests a leader keeps waiting. Beyond that it answers `Busy`.
    pub max_waiting: usize,
    /// Open client sessions. Part of the replicated state: every node of a cluster needs the same
    /// value, and it must not change once the log has a session.
    pub max_sessions: usize,
    /// Encoded entries applied since the last base that start the next build. At four times this,
    /// a leader answers writes `Busy`.
    pub build_bytes: usize,
    /// Rows in one block of a base. One larger row gets a block of its own.
    pub block_bytes: usize,
    /// Bytes of a base in one `InstallBase`.
    pub install_bytes: usize,
}

/// What an operator should know about. Kept through `Event::Recover`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Bases taken into use, built here and received from another node.
    pub bases_built: u64,
    pub bases_received: u64,
    /// New bases that could not be written, synced or confirmed. The log stays whole.
    pub base_failures: u64,
    /// Reads answered from a block of the hint, and those answered from a block on disk.
    pub hint_reads: u64,
    pub disk_reads: u64,
    /// Times the hint had nothing, or was still silent at the next heartbeat.
    pub hint_absent: u64,
    /// Times the hint gave bytes that do not match the name.
    pub hint_refused: u64,
    /// Times `BlockSource::Disk` did not have the right bytes, which leaves no usable base.
    pub disk_misses: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_batch_bytes: 1 << 20,
            max_waiting: 1024,
            max_sessions: 10_000,
            build_bytes: 64 << 20,
            block_bytes: 4096,
            install_bytes: 64 << 10,
        }
    }
}

pub struct Node {
    pub(crate) id: NodeId,
    pub(crate) peers: Vec<NodeId>,
    pub(crate) role: Role,
    pub(crate) current_term: Term,
    pub(crate) voted_for: Option<NodeId>,
    pub(crate) log: Log,
    pub(crate) commit_index: Index,
    pub(crate) last_applied: Index,
    pub(crate) next_index: BTreeMap<NodeId, Index>,
    pub(crate) match_index: BTreeMap<NodeId, Index>,
    pub(crate) match_index_self: Index,
    pub(crate) votes: BTreeSet<NodeId>,
    pub(crate) log_gen: u64,
    pub(crate) store: Store,
    pub(crate) sessions: Sessions,
    /// The base that the WAL names. The log starts at its index.
    pub(crate) base_ref: Option<BaseRef>,
    /// The base in use cannot be read. Cleared by taking another one into use.
    pub(crate) damaged: bool,
    /// Set after `Recover` until the head of the base has been read.
    pub(crate) opening: Option<IoId>,
    pub(crate) new_base: Option<NewBase>,
    pub(crate) incoming: Option<Incoming>,
    pub(crate) in_flight: BTreeMap<IoId, InFlight>,
    pub(crate) durable: PersistCookie,
    pub(crate) incarnation: u64,
    pub(crate) next_local: u64,
    pub(crate) pending: Vec<Pending>,
    /// Leader only: the last round started, and the last one each follower answered.
    pub(crate) round: u64,
    pub(crate) round_acks: BTreeMap<NodeId, u64>,
    pub(crate) sent: BTreeMap<NodeId, SentBatch>,
    pub(crate) reads: Vec<PendingRead>,
    pub(crate) block_waits: BTreeMap<IoId, BlockWait>,
    pub(crate) outgoing: BTreeMap<NodeId, Outgoing>,
    /// Leader only: this term's no-op. Once it commits, so has everything older terms committed.
    pub(crate) noop_index: Index,
    pub(crate) limits: Limits,
    pub(crate) counters: Counters,
    /// Sim buggify: nack a matching AppendEntries. Default false. No RNG.
    pub(crate) reject_ok_ae: bool,
    /// Set by `halt`. Cleared only by `Event::Recover`.
    pub(crate) halted: bool,
    /// Deliberate bug, effective only with the `mutants` feature (ADR-0002).
    pub(crate) mutant: Option<Mutant>,
}

impl Node {
    /// Creates a new Raft node with the given ID and peer list.
    ///
    /// Initializes the node as a Follower at term 0 with an empty log and storage.
    pub fn new(id: NodeId, peers: Vec<NodeId>) -> Self {
        Self {
            id,
            peers,
            role: Role::Follower,
            current_term: Term(0),
            voted_for: None,
            log: Log::new(),
            commit_index: Index(0),
            last_applied: Index(0),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            match_index_self: Index(0),
            votes: BTreeSet::new(),
            log_gen: 0,
            store: Store::default(),
            sessions: Sessions::new(),
            base_ref: None,
            damaged: false,
            opening: None,
            new_base: None,
            incoming: None,
            in_flight: BTreeMap::new(),
            durable: PersistCookie::default(),
            incarnation: 0,
            next_local: 0,
            pending: Vec::new(),
            round: 0,
            round_acks: BTreeMap::new(),
            sent: BTreeMap::new(),
            reads: Vec::new(),
            block_waits: BTreeMap::new(),
            outgoing: BTreeMap::new(),
            noop_index: Index(0),
            limits: Limits::default(),
            counters: Counters::default(),
            reject_ok_ae: false,
            halted: false,
            mutant: None,
        }
    }

    /// Sets whether the node should simulate buggify by rejecting valid `AppendEntries`.
    pub fn set_reject_ok_ae(&mut self, yes: bool) {
        self.reject_ok_ae = yes;
    }

    /// Replaces the production limits.
    pub fn set_limits(&mut self, limits: Limits) {
        self.limits = limits;
    }

    /// Selects a deliberate bug. Panics if `Some` is passed in a build without the
    /// `mutants` feature, so a production binary can never run with one active.
    pub fn set_mutant(&mut self, mutant: Option<Mutant>) {
        assert!(
            mutant.is_none() || cfg!(feature = "mutants"),
            "built without the `mutants` feature"
        );
        self.mutant = mutant;
    }

    /// Returns the active mutant (always `None` without the `mutants` feature).
    pub fn mutant(&self) -> Option<Mutant> {
        self.mutant
    }

    /// True when `m` is active. Const-false without the feature, so hook code is dead there.
    pub(crate) fn is_mutant(&self, m: Mutant) -> bool {
        cfg!(feature = "mutants") && self.mutant == Some(m)
    }

    /// Compatibility wrapper for the planted ElectionSafety pack.
    pub fn set_skip_vote_persist(&mut self, yes: bool) {
        self.set_mutant(yes.then_some(Mutant::SkipVotePersist));
    }

    /// Returns the node's own match index (highest log entry replicated to itself).
    pub fn match_index_self(&self) -> Index {
        self.match_index_self
    }

    /// The rows written since the base, oldest layer first. A row may be in both.
    pub fn recent_rows(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        let frozen = self.store.frozen.iter().flat_map(|f| f.job.rows.iter());
        let rows = frozen.chain(&self.store.tail);
        rows.map(|(k, v)| (k.as_slice(), v.as_slice()))
    }

    /// Encoded entries applied since the base, which `Limits::build_bytes` is compared with.
    pub fn tail_bytes(&self) -> usize {
        self.store.bytes()
    }

    /// The base this node uses, or used before it was damaged.
    pub fn base_ref(&self) -> Option<BaseRef> {
        self.base_ref
    }

    pub fn counters(&self) -> Counters {
        self.counters
    }

    /// Whether rows and sessions are those after `last_applied`. Not so while the head of the base
    /// has not been read.
    pub fn knows_state(&self) -> bool {
        self.base_ref.is_none() || self.store.base.is_some()
    }

    /// Returns the open client sessions.
    pub fn sessions(&self) -> &Sessions {
        &self.sessions
    }

    /// Returns the ID of the node.
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// Returns the current role of the node (Leader, Follower, or Candidate).
    pub fn role(&self) -> Role {
        self.role
    }

    /// Returns the node's commit index.
    pub fn commit_index(&self) -> Index {
        self.commit_index
    }

    /// Returns the highest log index applied to the state machine.
    pub fn last_applied(&self) -> Index {
        self.last_applied
    }

    /// Returns the last log index present in the node's log.
    pub fn last_log_index(&self) -> Index {
        self.log.last_index()
    }

    /// Returns the term of the last log entry present in the node's log.
    pub fn last_log_term(&self) -> Term {
        self.log.last_term()
    }

    /// Returns the node's current term.
    pub fn current_term(&self) -> Term {
        self.current_term
    }

    /// Returns the node ID that this node voted for in the current term, if any.
    pub fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
    }

    /// Returns the node's durable state (persisted term, vote, log index/term).
    pub fn durable(&self) -> PersistCookie {
        self.durable
    }

    /// Returns a reference to the node's log.
    pub fn log(&self) -> &Log {
        &self.log
    }

    /// The value of a key that was written since the base.
    pub fn kv_get(&self, key: &[u8]) -> Option<&[u8]> {
        self.store.recent(key)
    }

    /// Returns the total size of the cluster (peers + self).
    pub(crate) fn cluster_size(&self) -> usize {
        1 + self.peers.len()
    }

    /// Checks if a given number constitutes a majority of the cluster.
    pub(crate) fn is_majority(&self, n: usize) -> bool {
        n * 2 > self.cluster_size()
    }

    /// Creates a snapshot of the current state for persistence checks.
    pub(crate) fn cookie(&self) -> PersistCookie {
        PersistCookie {
            term: self.current_term,
            voted_for: self.voted_for,
            last_index: self.log.last_index(),
            last_term: self.log.last_term(),
        }
    }

    /// Allocates a new unique `IoId` for tracking an I/O operation.
    pub(crate) fn alloc_io(&mut self) -> IoId {
        let id = IoId {
            incarnation: self.incarnation,
            local: self.next_local,
        };
        self.next_local = self.next_local.saturating_add(1);
        id
    }

    /// Checks if a given NodeId is part of the cluster.
    pub(crate) fn is_member(&self, id: NodeId) -> bool {
        id == self.id || self.peers.contains(&id)
    }

    /// Drops entries after `keep`, plus everything that described them: in-flight fsyncs (through
    /// `log_gen`), the durable position, and clients waiting on a dropped entry. Those clients
    /// get no reply. The outcome is unknown to them, so they retry with the same request id.
    pub(crate) fn truncate_log(&mut self, keep: Index) -> bool {
        if !self.log.truncate_after(keep) {
            return false;
        }
        self.bump_log_gen();
        if self.durable.last_index > keep && !self.is_mutant(Mutant::StaleDurableIndex) {
            self.durable.last_index = keep;
            self.durable.last_term = self.log.last_term();
        }
        self.match_index_self = self.match_index_self.min(keep);
        if !self.is_mutant(Mutant::StaleWaiters) {
            self.pending.retain(|p| p.index <= keep);
        }
        true
    }

    /// Bumps the log generation counter, used to invalidate pending I/O acks.
    pub(crate) fn bump_log_gen(&mut self) {
        self.log_gen = self.log_gen.saturating_add(1);
    }

    /// Creates an `AeAck` acknowledging an `AppendEntries` operation.
    pub(crate) fn ae_ack(
        &self,
        to: NodeId,
        success: bool,
        match_index: Index,
        leader_commit: Index,
        round: u64,
    ) -> AeAck {
        AeAck {
            to,
            success,
            match_index,
            leader_commit,
            round,
        }
    }

    /// Updates the durably recorded last index and term after a successful log sync.
    pub(crate) fn note_durable_index(&mut self, last_index: Index, last_term: Term) {
        let last_index = last_index.min(self.log.last_index());
        if last_index > self.durable.last_index {
            self.durable.last_index = last_index;
            self.durable.last_term = if last_index == self.log.last_index() {
                self.log.last_term()
            } else {
                last_term
            };
        }
    }

    /// Updates the durable metadata (term and vote) after a successful sync.
    pub(crate) fn note_durable_meta(&mut self, cookie: PersistCookie) {
        if cookie.term > self.durable.term {
            self.durable.term = cookie.term;
            self.durable.voted_for = cookie.voted_for;
        } else if cookie.term == self.durable.term {
            self.durable.voted_for = cookie.voted_for;
        }
        self.note_durable_index(cookie.last_index, cookie.last_term);
    }

    /// Pushes an effect to start or reset the election timer.
    pub(crate) fn arm_election(effects: &mut Vec<Effect>) {
        effects.push(Effect::ArmTimer {
            id: TIMER_ELECTION,
            kind: TimerKind::Election,
        });
    }

    /// Pushes an effect to start or reset the heartbeat timer.
    pub(crate) fn arm_heartbeat(effects: &mut Vec<Effect>) {
        effects.push(Effect::ArmTimer {
            id: TIMER_HEARTBEAT,
            kind: TimerKind::Heartbeat,
        });
    }

    /// Pushes an effect to cancel the election timer.
    pub(crate) fn cancel_election(effects: &mut Vec<Effect>) {
        effects.push(Effect::CancelTimer { id: TIMER_ELECTION });
    }

    /// Pushes an effect to cancel the heartbeat timer.
    pub(crate) fn cancel_heartbeat(effects: &mut Vec<Effect>) {
        effects.push(Effect::CancelTimer {
            id: TIMER_HEARTBEAT,
        });
    }

    /// Steps down the node to Follower role in a new term. An election timer that runs already is
    /// left alone: only a granted vote or a message from the leader may reset it. A leader has none
    /// running, so it gets one.
    pub(crate) fn step_down_to(&mut self, term: Term, effects: &mut Vec<Effect>) {
        let was_leader = self.role == Role::Leader;
        self.current_term = term;
        self.voted_for = None;
        self.role = Role::Follower;
        self.votes.clear();
        self.incoming = None;
        self.clear_leader_state(effects);
        if was_leader {
            Self::cancel_heartbeat(effects);
            Self::arm_election(effects);
        }
    }

    /// Steps down to `term` and saves it.
    pub(crate) fn adopt_term(&mut self, term: Term, effects: &mut Vec<Effect>) {
        self.step_down_to(term, effects);
        self.persist(
            PersistSpec {
                meta: true,
                truncate_to: None,
                log_from: None,
                fsync: IoKind::VoteFsync {
                    work: VoteWork::Silent,
                },
            },
            effects,
        );
    }

    /// Becomes a follower without a new term.
    pub(crate) fn follow(&mut self, effects: &mut Vec<Effect>) {
        self.role = Role::Follower;
        self.votes.clear();
        self.clear_leader_state(effects);
        Self::cancel_heartbeat(effects);
        Self::arm_election(effects);
    }

    /// Drops everything only a leader needs. Waiting reads are told `NotLeader`, which is safe
    /// because a read changes nothing.
    pub(crate) fn clear_leader_state(&mut self, effects: &mut Vec<Effect>) {
        self.next_index.clear();
        self.match_index.clear();
        self.round = 0;
        self.round_acks.clear();
        self.sent.clear();
        self.noop_index = Index(0);
        self.outgoing.clear();
        let waits = std::mem::take(&mut self.block_waits);
        let reads = std::mem::take(&mut self.reads);
        for read in waits.into_values().map(|w| w.read).chain(reads) {
            effects.push(read.reply(ClientResp::Err(ClientError::NotLeader)));
        }
    }

    /// Persist Meta, optional Truncate, and/or log entries, then one Fsync.
    /// Encodes fully before submitting.
    pub(crate) fn persist(&mut self, spec: PersistSpec, effects: &mut Vec<Effect>) {
        let Some((meta, tail)) = self.encode_spec(&spec) else {
            // Unreachable: `fits_record` vets every entry before it enters the log. Submitting
            // nothing is safe, because without an fsync the node never acks or votes.
            debug_assert!(false, "accepted an entry that does not fit a WAL record");
            return;
        };
        if meta.is_empty() && tail.is_empty() {
            return;
        }
        // Meta stays a separate append so a torn tail can keep the term and lose the entries.
        for bytes in [meta, tail] {
            if !bytes.is_empty() {
                self.submit(IoKind::Append, IoOp::Append { bytes }, effects);
            }
        }
        self.submit(spec.fsync, IoOp::Fsync, effects);
    }

    /// Encodes the Meta record and the Truncate + Entry records of `spec`.
    fn encode_spec(&self, spec: &PersistSpec) -> Option<(Vec<u8>, Vec<u8>)> {
        let mut meta = Vec::new();
        if spec.meta {
            meta = encode_record(&WalRecord::Meta {
                term: self.current_term,
                voted_for: self.voted_for,
            })?;
        }
        let mut tail = Vec::new();
        if let Some(index) = spec.truncate_to {
            tail.extend(encode_record(&WalRecord::Truncate { index })?);
        }
        if let Some(from) = spec.log_from {
            for i in from.0..=self.log.last_index().0 {
                if let Some(entry) = self.log.entry(Index(i)) {
                    tail.extend(encode_entry(entry)?);
                }
            }
        }
        Some((meta, tail))
    }

    /// Submits one I/O and tracks it with a snapshot of what it will make durable.
    pub(crate) fn submit(&mut self, kind: IoKind, op: IoOp, effects: &mut Vec<Effect>) -> IoId {
        let id = self.alloc_io();
        self.in_flight.insert(
            id,
            InFlight {
                log_gen: self.log_gen,
                cookie: self.cookie(),
                kind,
            },
        );
        effects.push(Effect::IoSubmit { id, op });
        id
    }

    /// Emits a single `Fsync` effect without appending data, tracking it in flight.
    pub(crate) fn persist_fsync_only(&mut self, fsync: IoKind, effects: &mut Vec<Effect>) {
        self.submit(fsync, IoOp::Fsync, effects);
    }

    /// Stops the node after a disk error. Waiting writers are told `Io`: the outcome is unknown,
    /// because their entries may already be on other nodes.
    pub(crate) fn halt(&mut self) -> Vec<Effect> {
        self.halted = true;
        self.in_flight.clear();
        let mut effects = Vec::new();
        self.clear_leader_state(&mut effects);
        for p in std::mem::take(&mut self.pending) {
            effects.push(Effect::Reply {
                to: p.client,
                request: p.request,
                resp: ClientResp::Err(ClientError::Io),
            });
        }
        effects.push(Effect::Halt);
        effects
    }

    /// Whether an `Fsync` in flight will ack `match_index` (or more) when it completes. That ack
    /// then answers `round` too, or reads would wait for another round.
    pub(crate) fn log_fsync_covers(&mut self, match_index: Index, round: u64) -> bool {
        let (log_gen, term) = (self.log_gen, self.current_term);
        self.in_flight
            .values_mut()
            .filter(|job| job.log_gen == log_gen && job.cookie.term == term)
            .any(|job| match &mut job.kind {
                IoKind::LogFsync { ack: Some(ack) }
                    if ack.success && ack.match_index >= match_index =>
                {
                    ack.round = ack.round.max(round);
                    true
                }
                IoKind::LogFsync { ack: None } => job.cookie.last_index >= match_index,
                _ => false,
            })
    }
}

impl Default for Node {
    /// Implements the `Default` trait, creating a new `Node` with ID 0.
    fn default() -> Self {
        Self::new(NodeId(0), Vec::new())
    }
}
