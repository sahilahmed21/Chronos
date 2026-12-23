//! AppendEntries, nextIndex, matchIndex, current-term commit (Figure 8), no-op on leadership,
//! and reads confirmed by a round (ADR-0005).
//!
//! Persist-before-ack: successful AE Send only after covering log Fsync Ok.
//! Spec: `docs/02-architecture.md`.

use crate::effect::{ClientError, ClientResp, Effect, TimerKind};
use crate::event::{ClientReq, Message};
use crate::kv::machine::{self, Session};
use crate::raft::base;
use crate::raft::state::{
    AeAck, IoKind, Mutant, Node, Pending, PendingRead, PersistCookie, PersistSpec, Role, SentBatch,
    TIMER_APPLY,
};
use crate::types::{ClientId, Cmd, Index, NodeId, RequestId, SessionId, Term};
use crate::wal::record::{fits_record, log_entry_len, LogEntry, LogPayload};

/// Sends one `AppendEntries` to every follower that has answered its last batch. The others get
/// the news when they answer, or with the next heartbeat.
fn replicate(node: &mut Node, effects: &mut Vec<Effect>) {
    node.round = node.round.saturating_add(1);
    for peer in node.peers.clone() {
        if !node.sent.contains_key(&peer) {
            send_append(node, peer, effects);
        }
    }
}

/// Starts a round that serves every read not yet in one. A follower that answers it was still in
/// this term after those reads arrived.
pub(crate) fn start_round(node: &mut Node, effects: &mut Vec<Effect>) {
    node.round = node.round.saturating_add(1);
    for read in &mut node.reads {
        read.round.get_or_insert(node.round);
    }
    for peer in node.peers.clone() {
        send_append(node, peer, effects);
    }
}

/// Sends an `AppendEntries` for the current round to one peer: a batch of the entries it lacks,
/// or an empty message if there are none or its last batch is unanswered.
///
/// A peer gets at most one message per round, so an answer names the message it answers.
fn send_append(node: &mut Node, peer: NodeId, effects: &mut Vec<Effect>) {
    let next = node.next_index.get(&peer).copied().unwrap_or(Index(1));
    // Before the start of the log there is only the base. The message still serves as a heartbeat,
    // and its answer starts the transfer of the base.
    let is_cut = next <= node.log.start();
    let prev_index = Index(next.0.saturating_sub(1)).max(node.log.start());
    let entries = if is_cut || node.sent.contains_key(&peer) {
        Vec::new()
    } else {
        node.log.batch_from(next, node.limits.max_batch_bytes)
    };
    if !entries.is_empty() {
        node.sent.insert(
            peer,
            SentBatch {
                round: node.round,
                commit: node.commit_index,
            },
        );
    }
    effects.push(Effect::Send {
        to: peer,
        msg: Message::AppendEntries {
            term: node.current_term,
            prev_index,
            prev_term: node.log.term_at(prev_index).unwrap_or(Term(0)),
            entries,
            leader_commit: node.commit_index,
            round: node.round,
        },
    });
}

/// Handles the heartbeat timer firing.
///
/// If the node is a leader, it assumes that unanswered batches are lost, starts a round, and
/// rearms the heartbeat timer.
pub(crate) fn on_heartbeat(node: &mut Node) -> Vec<Effect> {
    if node.role != Role::Leader {
        return Vec::new();
    }
    let mut effects = Vec::new();
    node.sent.clear();
    base::give_up_on_hints(node, &mut effects);
    start_round(node, &mut effects);
    base::resend_pieces(node, &mut effects);
    base::build_if_due(node, &mut effects);
    Node::arm_heartbeat(&mut effects);
    effects
}

/// The highest round that a majority, counting this leader, has answered.
fn confirmed_round(node: &Node) -> u64 {
    let needed = node.cluster_size() / 2;
    if needed == 0 {
        return u64::MAX;
    }
    let mut acks: Vec<u64> = node.round_acks.values().copied().collect();
    acks.sort_unstable_by(|a, b| b.cmp(a));
    acks.get(needed - 1).copied().unwrap_or(0)
}

/// Answers every read whose round is confirmed and whose index is applied. Then starts the next
/// round if reads wait for one and none is in flight.
fn advance_reads(node: &mut Node, effects: &mut Vec<Effect>) {
    serve_reads(node, effects);
    let confirmed = confirmed_round(node);
    let in_flight = |r: &PendingRead| r.round.is_some_and(|round| round > confirmed);
    if node.reads.iter().any(|r| r.round.is_none()) && !node.reads.iter().any(in_flight) {
        start_round(node, effects);
        // Alone in the cluster, the leader has just confirmed its own round.
        serve_reads(node, effects);
    }
}

fn serve_reads(node: &mut Node, effects: &mut Vec<Effect>) {
    let confirmed = confirmed_round(node);
    let unconfirmed_ok = node.is_mutant(Mutant::ReadWithoutRound);
    for read in std::mem::take(&mut node.reads) {
        let round_ok = unconfirmed_ok || read.round.is_some_and(|round| round <= confirmed);
        if round_ok && read.read_index <= node.last_applied {
            base::answer_read(node, read, effects);
        } else {
            node.reads.push(read);
        }
    }
}

/// Leader: more of its own log may be on disk.
pub(crate) fn on_durable(node: &mut Node, effects: &mut Vec<Effect>) {
    if node.role == Role::Leader {
        node.match_index_self = node.durable.last_index;
        maybe_commit(node, effects);
        advance_reads(node, effects);
    }
}

/// Handles a successful `fsync` of the log.
///
/// Updates the node's durable state based on the provided cookie. If the node is a leader,
/// it checks if it can commit any new entries and replies to clients. If the sync was
/// for a follower's `AppendEntries` processing (indicated by `ack`), it sends the reply to the leader.
///
/// `log_current` is false when the log was cut after this fsync was submitted.
pub(crate) fn on_log_fsync_ok(
    node: &mut Node,
    cookie: PersistCookie,
    ack: Option<AeAck>,
    log_current: bool,
) -> Vec<Effect> {
    node.note_durable_meta(cookie);
    // An ack speaks for one log in one term. If either moved on, the leader's resend earns a
    // new one.
    let same_term = cookie.term == node.current_term || node.is_mutant(Mutant::RestampOldAck);
    let ack = ack.filter(|_| log_current && same_term);
    let mut effects = Vec::new();
    on_durable(node, &mut effects);
    if let Some(ack) = ack {
        let index = ack.match_index;
        effects.push(append_resp(node, ack.to, ack.success, index, ack.round));
        if ack.success {
            advance_follower_commit(
                node,
                ack.leader_commit
                    .min(node.durable.last_index)
                    .min(ack.match_index),
            );
            apply_committed(node, &mut effects);
        }
    }
    effects
}

fn append_resp(node: &Node, to: NodeId, success: bool, match_index: Index, round: u64) -> Effect {
    Effect::Send {
        to,
        msg: Message::AppendEntriesResp {
            term: node.current_term,
            success,
            match_index,
            round,
            needs_base: node.needs_base(),
        },
    }
}

/// The highest index at which this log may agree with one that has a different entry at `prev`:
/// before every entry of that term here, or the end of the log. What is committed does agree.
fn agreement_hint(node: &Node, prev: Index) -> Index {
    let log = &node.log;
    if prev > log.last_index() {
        return log.last_index();
    }
    let term = log.term_at(prev);
    let mut hint = prev;
    while hint > node.commit_index && log.term_at(hint) == term {
        hint = Index(hint.0 - 1);
    }
    hint
}

/// Handles an incoming `AppendEntries` RPC.
///
/// Performs term and log-matching checks. If successful, it truncates any conflicting log
/// entries, appends new ones, and schedules an `fsync` before replying to the leader.
pub(crate) fn on_append_entries(node: &mut Node, from: NodeId, msg: Message) -> Vec<Effect> {
    let Message::AppendEntries {
        term,
        prev_index,
        prev_term,
        entries,
        leader_commit,
        round,
    } = msg
    else {
        return Vec::new();
    };
    let mut effects = Vec::new();
    // While a received base replaces the WAL, no entry has a place to go. The leader sends again.
    if !entries.iter().all(fits_record) || node.is_installing() {
        return effects;
    }
    if term < node.current_term {
        effects.push(append_resp(node, from, false, Index(0), round));
        return effects;
    }
    let mut persist_meta = false;
    if term > node.current_term {
        node.step_down_to(term, &mut effects);
        persist_meta = true;
    } else if node.role != Role::Follower {
        node.follow(&mut effects);
    }
    Node::arm_election(&mut effects);

    // What a base covers is committed, so this leader has the same.
    let start = node.log.start();
    let agrees = prev_index < start || node.log.matches(prev_index, prev_term);
    if !agrees || node.reject_ok_ae {
        let hint = if agrees {
            Index(prev_index.0.saturating_sub(1))
        } else {
            agreement_hint(node, prev_index)
        };
        let ack = node.ae_ack(from, false, hint, leader_commit, round);
        if persist_meta {
            node.persist(
                PersistSpec {
                    meta: true,
                    truncate_to: None,
                    log_from: None,
                    fsync: IoKind::LogFsync { ack: Some(ack) },
                },
                &mut effects,
            );
        } else {
            effects.push(append_resp(node, from, false, hint, round));
        }
        return effects;
    }

    let mut idx = prev_index.0.saturating_add(1);
    let mut first_appended = None;
    let mut truncate_to = None;
    let mut appended = false;
    for entry in entries {
        if Index(idx) <= start {
            // In the base.
        } else if let Some(existing) = node.log.term_at(Index(idx)) {
            if existing != entry.term {
                if node.truncate_log(Index(idx.saturating_sub(1))) {
                    truncate_to = Some(Index(idx.saturating_sub(1)));
                }
                node.log.append(entry);
                appended = true;
                if first_appended.is_none() {
                    first_appended = Some(Index(idx));
                }
            }
        } else {
            node.log.append(entry);
            appended = true;
            if first_appended.is_none() {
                first_appended = Some(Index(idx));
            }
        }
        idx = idx.saturating_add(1);
    }
    let ack_index = Index(idx.saturating_sub(1));
    let ack = node.ae_ack(from, true, ack_index, leader_commit, round);

    if !appended && !persist_meta {
        // The ack also promises this term is on disk. Otherwise a crash could forget the term
        // and obey an older leader that overwrites the acked entries.
        let term_durable =
            node.durable.term == node.current_term || node.is_mutant(Mutant::AckUnsavedTerm);
        if term_durable && ack_index <= node.durable.last_index {
            advance_follower_commit(
                node,
                leader_commit.min(node.durable.last_index).min(ack_index),
            );
            apply_committed(node, &mut effects);
            effects.push(append_resp(node, from, true, ack_index, round));
        } else if node.log_fsync_covers(ack_index, round) {
            // Covering LogFsync already in flight; do not ack until it completes.
        } else {
            node.persist_fsync_only(IoKind::LogFsync { ack: Some(ack) }, &mut effects);
        }
        return effects;
    }

    node.persist(
        PersistSpec {
            meta: persist_meta,
            truncate_to,
            log_from: first_appended,
            fsync: IoKind::LogFsync { ack: Some(ack) },
        },
        &mut effects,
    );
    if node.is_mutant(Mutant::AckBeforeFsync) {
        effects.push(append_resp(node, from, true, ack_index, round));
    }
    effects
}

/// Handles an incoming `AppendEntriesResp` (reply) from a peer.
///
/// If successful, the leader updates its `match_index` and `next_index` for the peer,
/// checks if it can advance its commit index, and sends further entries if needed.
/// If unsuccessful, it lowers `next_index` to what the follower hints at and retries, or sends its
/// base if the entries the follower lacks are no longer in the log.
pub(crate) fn on_append_entries_resp(node: &mut Node, from: NodeId, msg: Message) -> Vec<Effect> {
    let Message::AppendEntriesResp {
        term,
        success,
        match_index,
        round,
        needs_base,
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
    let acked = node.round_acks.entry(from).or_insert(0);
    *acked = round.max(*acked);
    let answered = node.sent.get(&from).copied().filter(|b| b.round == round);
    if answered.is_some() {
        node.sent.remove(&from);
    }
    if success {
        let held = node.match_index.entry(from).or_insert(Index(0));
        // Answers can overtake each other, so an older one must not move the follower back.
        *held = match_index.max(*held);
        let next = Index(held.0.saturating_add(1));
        node.next_index.insert(from, next);
        if needs_base.is_none() {
            node.outgoing.remove(&from);
        }
        let told = maybe_commit(node, &mut effects);
        let behind =
            next <= node.log.last_index() || answered.is_some_and(|b| b.commit < node.commit_index);
        if behind && !told {
            send_unless_waiting(node, from, &mut effects);
        }
    } else {
        let next = node.next_index.get(&from).copied().unwrap_or(Index(1));
        // The hint may be old or wrong, so it only ever lowers `next`.
        let lower = match_index.0.min(next.0.saturating_sub(2));
        let next = Index(lower.saturating_add(1));
        node.next_index.insert(from, next);
        if next > node.log.start() {
            send_unless_waiting(node, from, &mut effects);
        } else if needs_base.is_none() {
            base::offer(node, from, None, &mut effects);
        }
    }
    if needs_base.is_some() {
        base::offer(node, from, needs_base, &mut effects);
    }
    advance_reads(node, &mut effects);
    effects
}

/// Sends `peer` one `AppendEntries` in a round of its own, unless its last batch is unanswered.
fn send_unless_waiting(node: &mut Node, peer: NodeId, effects: &mut Vec<Effect>) {
    if !node.sent.contains_key(&peer) {
        node.round = node.round.saturating_add(1);
        send_append(node, peer, effects);
    }
}

/// Processes a new client request.
///
/// If the node is not a leader, it rejects the request. A `Get` waits for a round. Anything else
/// is appended to the log, retries included: only the state machine decides what is a duplicate.
pub(crate) fn client_request(node: &mut Node, req: ClientReq) -> Vec<Effect> {
    let refuse = |error| {
        vec![Effect::Reply {
            to: req.client,
            request: req.request,
            resp: ClientResp::Err(error),
        }]
    };
    if node.role != Role::Leader {
        return refuse(ClientError::NotLeader);
    }
    let waiting = node.pending.len() + node.reads.len() + node.block_waits.len();
    let is_read = matches!(req.cmd, Cmd::Get { .. });
    let tail_is_full = node.store.bytes() >= node.limits.build_bytes.saturating_mul(4);
    if waiting >= node.limits.max_waiting || (tail_is_full && !is_read) {
        return refuse(ClientError::Busy);
    }
    let payload = match req.cmd {
        Cmd::Get { key } => return read(node, req.client, req.request, key),
        Cmd::OpenSession => LogPayload::OpenSession,
        Cmd::Put { .. } if req.request.0 == 0 => return refuse(ClientError::Invalid),
        Cmd::Put {
            session,
            key,
            value,
        } => LogPayload::Put {
            session,
            request: req.request,
            key,
            value,
        },
    };
    let entry = LogEntry {
        term: node.current_term,
        payload,
    };
    if !fits_record(&entry) {
        return refuse(ClientError::Invalid);
    }
    let index = node.log.append(entry);
    node.pending.push(Pending {
        index,
        client: req.client,
        request: req.request,
    });
    let mut effects = Vec::new();
    node.persist(
        PersistSpec {
            meta: false,
            truncate_to: None,
            log_from: Some(index),
            fsync: IoKind::LogFsync { ack: None },
        },
        &mut effects,
    );
    replicate(node, &mut effects);
    effects
}

/// Queues a `Get` until a round and the state machine have caught up with it.
fn read(node: &mut Node, client: ClientId, request: RequestId, key: Vec<u8>) -> Vec<Effect> {
    let read_index = if node.is_mutant(Mutant::ReadBeforeNoop) {
        node.commit_index
    } else {
        node.commit_index.max(node.noop_index)
    };
    let read = PendingRead {
        client,
        request,
        key,
        read_index,
        round: None,
    };
    let mut effects = Vec::new();
    if node.is_mutant(Mutant::GetFromMemory) {
        base::answer_read(node, read, &mut effects);
        return effects;
    }
    node.reads.push(read);
    advance_reads(node, &mut effects);
    effects
}

/// Attempts to advance the leader's commit index to the highest entry that a majority has on disk.
///
/// Only an entry of the current term may be committed by counting copies. If the highest one is
/// older, so is everything before it. Applies what is committed now and tells the followers.
/// Returns whether anything was.
fn maybe_commit(node: &mut Node, effects: &mut Vec<Effect>) -> bool {
    let best = majority_index(node).min(node.log.last_index());
    let countable =
        node.log.term_at(best) == Some(node.current_term) || node.is_mutant(Mutant::CommitOldTerm);
    if best <= node.commit_index || !countable {
        return false;
    }
    node.commit_index = best;
    apply_committed(node, effects);
    replicate(node, effects);
    true
}

/// The highest index that a majority of the nodes, counting this leader, has on disk.
fn majority_index(node: &Node) -> Index {
    let of_peer = |peer| node.match_index.get(peer).copied().unwrap_or(Index(0));
    let mut held: Vec<Index> = node.peers.iter().map(of_peer).collect();
    held.push(node.match_index_self);
    held.sort_unstable();
    held[(held.len() - 1) / 2]
}

/// Safely advances a follower's commit index based on the leader's commit index.
///
/// The follower's commit index is bounded by what it has durably persisted and
/// the last index it has appended to its log.
fn advance_follower_commit(node: &mut Node, up_to: Index) {
    let cap = up_to
        .min(node.durable.last_index)
        .min(node.log.last_index());
    if cap > node.commit_index {
        node.commit_index = cap;
    }
}

/// Applies committed log entries to the key-value state machine, a batch at most: a node that has a
/// long log to go through must not miss heartbeats for it. A timer does the rest.
///
/// If the node is the leader, it also answers the clients that wait for these entries. Does nothing
/// while the sessions of the base are not known.
pub(crate) fn apply_committed(node: &mut Node, effects: &mut Vec<Effect>) {
    if !node.knows_state() {
        return;
    }
    let mut applied = 0usize;
    while node.last_applied < node.commit_index {
        if applied >= node.limits.max_batch_bytes {
            effects.push(Effect::ArmTimer {
                id: TIMER_APPLY,
                kind: TimerKind::Apply,
            });
            break;
        }
        node.last_applied = Index(node.last_applied.0.saturating_add(1));
        let index = node.last_applied;
        let Some(entry) = node.log.entry(index).cloned() else {
            break;
        };
        let bytes = log_entry_len(&entry);
        node.store.tail_bytes = node.store.tail_bytes.saturating_add(bytes);
        applied = applied.saturating_add(bytes);
        let resp = match entry.payload {
            LogPayload::NoOp => continue,
            LogPayload::OpenSession => {
                machine::open_session(&mut node.sessions, node.limits.max_sessions, index)
            }
            LogPayload::Put {
                session,
                request,
                key,
                value,
            } => {
                plant_session_bug(node, session);
                let id = (session, request);
                let rows = &mut node.store.tail;
                machine::put(rows, &mut node.sessions, index, id, key, value)
            }
        };
        let Some(pos) = node.pending.iter().position(|p| p.index == index) else {
            continue;
        };
        let p = node.pending.remove(pos);
        if node.role == Role::Leader {
            effects.push(Effect::Reply {
                to: p.client,
                request: p.request,
                resp,
            });
        }
    }
    base::build_if_due(node, effects);
}

/// Goes on with what `apply_committed` left. Reads may have waited for it.
pub(crate) fn on_apply_timer(node: &mut Node) -> Vec<Effect> {
    let mut effects = Vec::new();
    apply_committed(node, &mut effects);
    if node.role == Role::Leader {
        advance_reads(node, &mut effects);
    }
    effects
}

/// Damages the session table just before a `Put`, the way the selected mutant would.
fn plant_session_bug(node: &mut Node, id: SessionId) {
    if node.is_mutant(Mutant::EvictedSessionIsNew) {
        let new = Session::new(node.last_applied);
        node.sessions.entry(id).or_insert(new);
    }
    let window = if node.is_mutant(Mutant::DropIdempotency) {
        0
    } else if node.is_mutant(Mutant::WindowLost) {
        1
    } else {
        return;
    };
    if let Some(session) = node.sessions.get_mut(&id) {
        session.window = window;
    }
}
