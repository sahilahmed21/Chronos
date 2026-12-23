//! When a node builds a base, how it takes a new one into use, and how a node without a usable one
//! gets another node's (ADR-0005 sections 5 and 7).
//!
//! A new base is built or received, then synced, then read back, then named by the WAL. Only after
//! that is the log cut and the old base deleted. Each step waits for the one before.

use std::sync::Arc;

use crate::base::{Base, BaseError, BaseOp, BaseOut};
use crate::effect::{BlockSource, ClientError, ClientResp, Discarded, Effect, IoOp, TimerKind};
use crate::event::{IoError, Message};
use crate::kv::store::{value_in, Found};
use crate::raft::replication;
use crate::raft::state::{
    IoKind, Mutant, Node, PendingRead, PersistCookie, Role, TIMER_BASE_RETRY,
};
use crate::sha256::sha256;
use crate::types::{BaseRef, Hash, Index, IoId, NodeId};
use crate::wal::record::NewWal;

/// A base on its way into use.
#[derive(Clone, Debug)]
pub(crate) struct NewBase {
    /// The operation it waits for.
    id: IoId,
    step: Step,
    /// Set if another node sent it. Otherwise it is built from the frozen rows.
    received: Option<BaseRef>,
    base: Option<Arc<Base>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Build,
    Sync,
    Check,
    Wal,
}

/// Another node's base, arriving in pieces.
#[derive(Clone, Debug)]
pub(crate) struct Incoming {
    from: NodeId,
    id: BaseRef,
    total: u64,
    received: u64,
    /// A write in flight and how many bytes it adds.
    writing: Option<(IoId, u64)>,
}

/// This leader's base, on its way to a follower.
#[derive(Clone, Debug)]
pub(crate) struct Outgoing {
    root: Hash,
    /// How much the follower has.
    offset: u64,
    /// A read in flight and the offset it is for.
    reading: Option<(IoId, u64)>,
    /// Heartbeats since the follower last got further, or said that it has everything.
    idle_beats: u8,
}

/// A transfer that is idle for this many heartbeats no longer holds a build back.
const STALLED_BEATS: u8 = 3;

/// A read that waits for a block of the base with this root.
#[derive(Clone, Debug)]
pub(crate) struct BlockWait {
    pub read: PendingRead,
    pub root: Hash,
    source: BlockSource,
}

impl Node {
    /// Whether this node knows its whole state. One that does not may vote and acknowledge
    /// entries, but it never campaigns and never answers reads.
    pub(crate) fn has_usable_base(&self) -> bool {
        !self.damaged && self.opening.is_none()
    }

    /// The lowest base index this node could use, if it has no usable base and must be sent one.
    pub(crate) fn needs_base(&self) -> Option<Index> {
        self.damaged.then(|| self.log.start())
    }

    /// Whether the WAL is being replaced by one that starts at a received base. The log in memory
    /// is still the old one, so nothing may be appended to it.
    pub(crate) fn is_installing(&self) -> bool {
        self.new_base
            .as_ref()
            .is_some_and(|new| new.step == Step::Wal && new.received.is_some())
    }

    fn could_use(&self, index: Index) -> bool {
        match self.needs_base() {
            Some(lowest) => index >= lowest,
            None => index > self.commit_index,
        }
    }

    fn submit_base(&mut self, op: BaseOp, effects: &mut Vec<Effect>) -> IoId {
        let id = self.alloc_io();
        effects.push(Effect::BaseSubmit { id, op });
        id
    }
}

/// Starts to read the base that the WAL names. Until that is done the node has no usable base.
pub(crate) fn open(node: &mut Node, effects: &mut Vec<Effect>) {
    let keep = node.base_ref.map(|b| b.root);
    effects.push(Effect::DropBases { keep });
    if let Some(root) = keep {
        node.opening = Some(node.submit_base(BaseOp::Open { root }, effects));
    }
}

/// Builds a base once enough was applied since the last one. After a failed build only the retry
/// timer, or a node in need, starts the next.
///
/// A new base replaces the one that a follower is being sent, and the follower has to start again.
/// So a transfer that gets on may take until the tail is twice as long.
pub(crate) fn build_if_due(node: &mut Node, effects: &mut Vec<Effect>) {
    let gets_on = |o: &Outgoing| o.idle_beats < STALLED_BEATS;
    let times = if node.outgoing.values().any(gets_on) {
        2
    } else {
        1
    };
    let due = node.limits.build_bytes.saturating_mul(times);
    if node.store.frozen.is_none() && node.store.bytes() >= due {
        build(node, effects);
    }
}

fn build(node: &mut Node, effects: &mut Vec<Effect>) {
    let receiving = node
        .incoming
        .as_ref()
        .is_some_and(|i| node.could_use(i.id.index));
    if node.new_base.is_some() || receiving || !node.has_usable_base() {
        return;
    }
    node.incoming = None;
    if node.store.frozen.is_none() {
        let index = node.last_applied;
        let Some(term) = node.log.term_at(index).filter(|_| index > node.log.start()) else {
            return;
        };
        let block_bytes = node.limits.block_bytes;
        node.store.freeze(index, term, &node.sessions, block_bytes);
    }
    let Some(job) = node.store.frozen.as_ref().map(|f| f.job.clone()) else {
        return;
    };
    let id = node.submit_base(BaseOp::Build(job), effects);
    node.new_base = Some(NewBase {
        id,
        step: Step::Build,
        received: None,
        base: None,
    });
}

/// The retry timer runs for as long as frozen rows wait and nothing builds from them.
pub(crate) fn on_retry_timer(node: &mut Node) -> Vec<Effect> {
    let mut effects = Vec::new();
    if node.store.frozen.is_some() {
        build(node, &mut effects);
        retry_later(node, &mut effects);
    }
    effects
}

fn retry_later(node: &Node, effects: &mut Vec<Effect>) {
    if node.store.frozen.is_some() && node.new_base.is_none() && !node.damaged {
        effects.push(Effect::ArmTimer {
            id: TIMER_BASE_RETRY,
            kind: TimerKind::BaseRetry,
        });
    }
}

/// A new base came to nothing. The log is still whole, so nothing is lost. Its file goes at once: if
/// the disk is full, the WAL needs the room, and a WAL that cannot grow halts the node.
fn give_up(node: &mut Node, effects: &mut Vec<Effect>) {
    let keep = node.base_ref.map(|b| b.root);
    effects.push(Effect::DropBases { keep });
    node.counters.base_failures = node.counters.base_failures.saturating_add(1);
    retry_later(node, effects);
}

/// The base in use turned out to be bad. The node stops leading and waits for another node's.
fn damage(node: &mut Node, effects: &mut Vec<Effect>) {
    node.counters.disk_misses = node.counters.disk_misses.saturating_add(1);
    node.damaged = true;
    node.opening = None;
    // From `Wal` on, the new base is checked and replaces the bad one.
    node.new_base = node.new_base.take().filter(|new| new.step == Step::Wal);
    if node.role != Role::Follower && !node.is_mutant(Mutant::CampaignWithoutBase) {
        node.follow(effects);
    }
}

pub(crate) fn on_base_done(
    node: &mut Node,
    id: IoId,
    result: Result<BaseOut, BaseError>,
) -> Vec<Effect> {
    let mut effects = Vec::new();
    if id.incarnation != node.incarnation {
        return effects;
    }
    if node.opening == Some(id) {
        on_opened(node, result, &mut effects);
    } else if node.new_base.as_ref().is_some_and(|new| new.id == id) {
        advance(node, result, &mut effects);
    } else if let Some(incoming) = node
        .incoming
        .take_if(|i| i.writing.is_some_and(|w| w.0 == id))
    {
        on_piece_written(node, incoming, result, &mut effects);
    } else {
        let is_reader = |o: &Outgoing| o.reading.is_some_and(|r| r.0 == id);
        let peer = node.outgoing.iter().find(|(_, o)| is_reader(o));
        if let Some(peer) = peer.map(|(peer, _)| *peer) {
            on_piece_read(node, peer, result, &mut effects);
        }
    }
    build_if_due(node, &mut effects);
    effects
}

fn on_opened(node: &mut Node, result: Result<BaseOut, BaseError>, effects: &mut Vec<Effect>) {
    match result {
        Ok(BaseOut::Base(base)) if Some(base.id()) == node.base_ref => {
            node.opening = None;
            node.sessions = base.sessions();
            node.store.base = Some(base);
            replication::apply_committed(node, effects);
        }
        _ => damage(node, effects),
    }
}

/// Moves a new base one step on.
fn advance(node: &mut Node, result: Result<BaseOut, BaseError>, effects: &mut Vec<Effect>) {
    let Some(mut new) = node.new_base.take() else {
        return;
    };
    let base = match result {
        Ok(BaseOut::Base(base)) => Some(base),
        Ok(_) => new.base.take(),
        Err(BaseError::Damaged) => return damage(node, effects),
        Err(BaseError::Io | BaseError::Wrong) => return give_up(node, effects),
    };
    let root = match (&new.received, &base) {
        (Some(id), _) => id.root,
        (None, Some(base)) => base.id().root,
        (None, None) => return give_up(node, effects),
    };
    let (step, op) = match new.step {
        Step::Build => (Step::Sync, BaseOp::Sync { root }),
        Step::Sync if node.is_mutant(Mutant::AdoptUnchecked) => {
            (Step::Check, BaseOp::Open { root })
        }
        Step::Sync => {
            let frozen = node.store.frozen.as_ref().map(|f| f.job.clone());
            let built_from = frozen.filter(|_| new.received.is_none());
            (Step::Check, BaseOp::Check { root, built_from })
        }
        Step::Check | Step::Wal => return replace_wal(node, new.received, base, effects),
    };
    let id = node.submit_base(op, effects);
    if new.step == Step::Build && node.is_mutant(Mutant::CutBeforeSync) {
        return replace_wal(node, None, base, effects);
    }
    node.new_base = Some(NewBase {
        id,
        step,
        received: new.received,
        base,
    });
}

/// Replaces the WAL with one that starts at the new base, which is durable and checked.
fn replace_wal(
    node: &mut Node,
    received: Option<BaseRef>,
    base: Option<Arc<Base>>,
    effects: &mut Vec<Effect>,
) {
    let id = base.as_ref().map(|base| base.id());
    // The node may have moved on while the base arrived.
    let useful = |id: BaseRef| node.role == Role::Follower && node.could_use(id.index);
    let wanted = match received {
        Some(expected) => id.filter(|id| *id == expected && useful(expected)),
        None => id,
    };
    let Some(id) = wanted else {
        return give_up(node, effects);
    };
    debug_assert!(received.is_some() || id.index <= node.last_applied);
    let wal = new_wal(node, id);
    let id = node.submit(IoKind::Replace, IoOp::Replace { wal }, effects);
    node.new_base = Some(NewBase {
        id,
        step: Step::Wal,
        received,
        base,
    });
}

fn new_wal(node: &Node, base: BaseRef) -> NewWal {
    let stays = node.log.matches(base.index, base.term);
    NewWal {
        term: node.current_term,
        voted_for: node.voted_for,
        base,
        entries: if stays {
            node.log.after(base.index)
        } else {
            Vec::new()
        },
    }
}

/// The WAL names the new base now. Cuts the log and takes the base into use.
pub(crate) fn on_wal_replaced(node: &mut Node, cookie: PersistCookie) -> Vec<Effect> {
    let mut effects = Vec::new();
    node.note_durable_meta(cookie);
    let Some(new) = node.new_base.take() else {
        return effects;
    };
    let Some(base) = new.base else {
        return effects;
    };
    let id = base.id();
    let entries;
    if node.log.matches(id.index, id.term) {
        entries = node.log.cut(id.index);
        node.note_durable_index(id.index, id.term);
    } else {
        entries = node.log.reset(id.index, id.term);
        node.bump_log_gen();
        node.match_index_self = node.match_index_self.min(id.index);
        node.durable.last_index = id.index;
        node.durable.last_term = id.term;
    }
    node.base_ref = Some(id);
    node.damaged = false;
    node.opening = None;
    node.outgoing.clear();
    let rows;
    if new.received.is_some() {
        node.counters.bases_received = node.counters.bases_received.saturating_add(1);
        // The base covers these entries, so nothing here will ever answer them.
        node.pending
            .retain(|p| p.index > id.index && p.index <= node.log.last_index());
        node.sessions = base.sessions();
        rows = node.store.received(base);
        node.commit_index = node.commit_index.max(id.index);
        // Everything committed after the base is still in the log and is applied again now.
        node.last_applied = id.index;
        replication::apply_committed(node, &mut effects);
    } else {
        node.counters.bases_built = node.counters.bases_built.saturating_add(1);
        rows = node.store.built(base).into_iter().collect();
    }
    let keep = Some(id.root);
    effects.push(Effect::DropBases { keep });
    effects.push(Effect::Discard(Discarded { entries, rows }));
    replication::on_durable(node, &mut effects);
    build_if_due(node, &mut effects);
    effects
}

/// Leader: `peer` cannot go on from this log. Sends it the base, or builds one that it can use.
pub(crate) fn offer(
    node: &mut Node,
    peer: NodeId,
    lowest: Option<Index>,
    effects: &mut Vec<Effect>,
) {
    let lowest = lowest.unwrap_or(Index(0));
    let root = match &node.store.base {
        Some(base) if base.id().index >= lowest => base.id().root,
        _ => {
            if node.last_applied >= lowest {
                build(node, effects);
            }
            return;
        }
    };
    // One on its way goes on by the follower's answers and the heartbeat.
    if node.outgoing.get(&peer).is_none_or(|o| o.root != root) {
        let start = Outgoing {
            root,
            offset: 0,
            reading: None,
            idle_beats: 0,
        };
        node.outgoing.insert(peer, start);
        send_piece(node, peer, effects);
    }
}

/// Assumes that unanswered pieces are lost. A follower that has everything gets an empty piece, in
/// case it lost what it had.
pub(crate) fn resend_pieces(node: &mut Node, effects: &mut Vec<Effect>) {
    for peer in node.outgoing.keys().copied().collect::<Vec<_>>() {
        if let Some(out) = node.outgoing.get_mut(&peer) {
            out.idle_beats = out.idle_beats.saturating_add(1);
        }
        send_piece(node, peer, effects);
    }
}

fn send_piece(node: &mut Node, peer: NodeId, effects: &mut Vec<Effect>) {
    let (Some(base), Some(out)) = (node.store.base.clone(), node.outgoing.get(&peer)) else {
        return;
    };
    if out.reading.is_some() {
        return;
    }
    let (offset, len) = (out.offset, node.limits.install_bytes);
    let id = node.submit_base(BaseOp::Read { base, offset, len }, effects);
    if let Some(out) = node.outgoing.get_mut(&peer) {
        out.reading = Some((id, offset));
    }
}

fn on_piece_read(
    node: &mut Node,
    peer: NodeId,
    result: Result<BaseOut, BaseError>,
    effects: &mut Vec<Effect>,
) {
    let reading = node.outgoing.get_mut(&peer).and_then(|o| o.reading.take());
    let (Some((_, offset)), Some(base)) = (reading, &node.store.base) else {
        return;
    };
    // `outgoing` is cleared when the base changes, so this was a read of the current one.
    let Ok(BaseOut::Bytes(bytes)) = result else {
        return damage(node, effects);
    };
    let id = base.id();
    effects.push(Effect::Send {
        to: peer,
        msg: Message::InstallBase {
            term: node.current_term,
            index: id.index,
            base_term: id.term,
            root: id.root,
            total: base.file_len(),
            offset,
            bytes,
        },
    });
}

pub(crate) fn on_install_base_resp(node: &mut Node, from: NodeId, msg: Message) -> Vec<Effect> {
    let Message::InstallBaseResp {
        term,
        root,
        received,
    } = msg
    else {
        return Vec::new();
    };
    let mut effects = Vec::new();
    if term > node.current_term {
        node.adopt_term(term, &mut effects);
        return effects;
    }
    if term != node.current_term || node.role != Role::Leader {
        return effects;
    }
    let total = node.store.base.as_ref().map_or(0, |base| base.file_len());
    let Some(out) = node.outgoing.get_mut(&from).filter(|o| o.root == root) else {
        return effects;
    };
    if received > out.offset || received == total {
        out.idle_beats = 0;
    }
    if received != out.offset && received <= total {
        out.offset = received;
        if received < total {
            send_piece(node, from, &mut effects);
        }
    }
    effects
}

pub(crate) fn on_install_base(node: &mut Node, from: NodeId, msg: Message) -> Vec<Effect> {
    let Message::InstallBase {
        term,
        index,
        base_term,
        root,
        total,
        offset,
        bytes,
    } = msg
    else {
        return Vec::new();
    };
    let mut effects = Vec::new();
    if term < node.current_term {
        answer(node, from, root, 0, &mut effects);
        return effects;
    }
    if term > node.current_term {
        node.adopt_term(term, &mut effects);
    } else if node.role != Role::Follower {
        node.follow(&mut effects);
    }
    Node::arm_election(&mut effects);

    let id = BaseRef {
        index,
        term: base_term,
        root,
    };
    match &node.new_base {
        Some(new) if new.received == Some(id) => {
            answer(node, from, root, total, &mut effects);
            return effects;
        }
        // Let it finish. The next heartbeat tells the leader where this node is then.
        Some(new) if new.received.is_some() || new.step == Step::Wal => return effects,
        _ => {}
    }
    if !node.could_use(index) {
        answer(node, from, root, total, &mut effects);
        return effects;
    }
    if node.incoming.as_ref().is_none_or(|i| i.id != id) {
        if offset != 0 {
            answer(node, from, root, 0, &mut effects);
            return effects;
        }
        node.incoming = Some(Incoming {
            from,
            id,
            total,
            received: 0,
            writing: None,
        });
        // There is one new file, and this node needs the leader's base more than its own next one.
        node.new_base = None;
        retry_later(node, &mut effects);
    }
    let Some(incoming) = node.incoming.as_ref().filter(|i| i.writing.is_none()) else {
        return effects;
    };
    let len = bytes.len() as u64;
    let fits = len > 0
        && offset
            .checked_add(len)
            .is_some_and(|end| end <= incoming.total);
    if offset != incoming.received || !fits {
        let received = incoming.received;
        answer(node, from, root, received, &mut effects);
        return effects;
    }
    let io = node.submit_base(BaseOp::Receive { offset, bytes }, &mut effects);
    if let Some(incoming) = &mut node.incoming {
        incoming.writing = Some((io, len));
    }
    effects
}

fn on_piece_written(
    node: &mut Node,
    mut incoming: Incoming,
    result: Result<BaseOut, BaseError>,
    effects: &mut Vec<Effect>,
) {
    let written = incoming.writing.take().map_or(0, |w| w.1);
    if result.is_err() {
        // The leader hears that nothing is here and starts again.
        return give_up(node, effects);
    }
    incoming.received = incoming.received.saturating_add(written);
    let (id, from, received) = (incoming.id, incoming.from, incoming.received);
    if received == incoming.total {
        let root = id.root;
        let io = node.submit_base(BaseOp::Sync { root }, effects);
        node.new_base = Some(NewBase {
            id: io,
            step: Step::Sync,
            received: Some(id),
            base: None,
        });
    } else {
        node.incoming = Some(incoming);
    }
    answer(node, from, id.root, received, effects);
}

fn answer(node: &Node, to: NodeId, root: Hash, received: u64, effects: &mut Vec<Effect>) {
    let msg = Message::InstallBaseResp {
        term: node.current_term,
        root,
        received,
    };
    effects.push(Effect::Send { to, msg });
}

/// Answers a confirmed read, or asks the hint for the one block that can hold its key.
pub(crate) fn answer_read(node: &mut Node, read: PendingRead, effects: &mut Vec<Effect>) {
    answer_from(node, read, BlockSource::Hint, effects);
}

fn answer_from(node: &mut Node, read: PendingRead, source: BlockSource, effects: &mut Vec<Effect>) {
    let resp = match node.store.find(&read.key) {
        Found::Value(value) => ClientResp::Ok {
            value: value.to_vec(),
        },
        Found::Missing => ClientResp::Err(ClientError::NotFound),
        Found::InBlock(block) => {
            let (name, offset, len) = (block.name, block.offset, block.len);
            let Some(root) = node.base_ref.map(|b| b.root) else {
                return;
            };
            let id = node.alloc_io();
            node.block_waits
                .insert(id, BlockWait { read, root, source });
            effects.push(Effect::ReadBlock {
                read: id,
                root,
                name,
                offset,
                len,
                source,
            });
            return;
        }
    };
    effects.push(read.reply(resp));
}

/// The deadline of a hint is the leader's heartbeat: reads that still wait for one go to disk. The
/// answer that comes later finds nobody waiting for it.
pub(crate) fn give_up_on_hints(node: &mut Node, effects: &mut Vec<Effect>) {
    let waits = std::mem::take(&mut node.block_waits);
    for (id, wait) in waits {
        if wait.source == BlockSource::Hint {
            hint_was_absent(node);
            answer_from(node, wait.read, BlockSource::Disk, effects);
        } else {
            node.block_waits.insert(id, wait);
        }
    }
}

fn hint_was_absent(node: &mut Node) {
    node.counters.hint_absent = node.counters.hint_absent.saturating_add(1);
}

pub(crate) fn on_block_read(
    node: &mut Node,
    id: IoId,
    result: Result<Vec<u8>, IoError>,
) -> Vec<Effect> {
    let mut effects = Vec::new();
    let Some(wait) = node.block_waits.remove(&id) else {
        return effects;
    };
    if node.base_ref.map(|b| b.root) != Some(wait.root) {
        answer_read(node, wait.read, &mut effects);
        return effects;
    }
    let is_hint = wait.source == BlockSource::Hint;
    let block = node
        .store
        .base
        .as_ref()
        .and_then(|b| b.find(&wait.read.key));
    let name = block.map(|block| block.name);
    let trusted = is_hint && node.is_mutant(Mutant::TrustHint);
    let matches = |bytes: &[u8]| trusted || name == Some(Hash(sha256(bytes)));
    match (result, name) {
        (Ok(bytes), Some(name)) if matches(&bytes) => {
            let value = value_in(&bytes, &wait.read.key).map(<[u8]>::to_vec);
            let missing = ClientResp::Err(ClientError::NotFound);
            let resp = value.map_or(missing, |value| ClientResp::Ok { value });
            effects.push(wait.read.reply(resp));
            let counters = &mut node.counters;
            if is_hint {
                counters.hint_reads = counters.hint_reads.saturating_add(1);
            } else {
                counters.disk_reads = counters.disk_reads.saturating_add(1);
                effects.push(Effect::OfferHint { name, bytes });
            }
        }
        (result, _) if is_hint => {
            if result.is_ok() {
                node.counters.hint_refused = node.counters.hint_refused.saturating_add(1);
            } else {
                hint_was_absent(node);
            }
            answer_from(node, wait.read, BlockSource::Disk, &mut effects);
        }
        _ => {
            // Answered `NotLeader` with the others when this node steps down.
            node.block_waits.insert(id, wait);
            damage(node, &mut effects);
        }
    }
    effects
}
