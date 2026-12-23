//! `fn step(node, event) -> Vec<Effect>`. Synchronous. No `now`, no RNG.
//!
//! Spec: `docs/02-architecture.md`.

use crate::effect::Effect;
use crate::event::{Event, IoError, Message};
use crate::raft::base;
use crate::raft::election;
use crate::raft::replication;
use crate::raft::state::{
    IoKind, Mutant, Node, PersistCookie, TIMER_APPLY, TIMER_BASE_RETRY, TIMER_ELECTION,
    TIMER_HEARTBEAT,
};
use crate::types::Index;
use crate::wal::record::{scan, WalRecord};

impl Node {
    /// Main entry point for advancing the node's state.
    ///
    /// Delegates to the free function `step`.
    pub fn step(&mut self, event: Event) -> Vec<Effect> {
        step(self, event)
    }
}

/// Advances the node's state machine based on the given event.
///
/// Dispatches the event to the appropriate subsystem (timers, replication, election, recovery).
/// Returns a list of effects (I/O, messages, replies) that the environment must execute.
pub fn step(node: &mut Node, event: Event) -> Vec<Effect> {
    if node.halted && !matches!(event, Event::Recover { .. }) {
        return Vec::new();
    }
    match event {
        Event::TimerFired { timer } if timer == TIMER_ELECTION => {
            election::on_election_timeout(node)
        }
        Event::TimerFired { timer } if timer == TIMER_HEARTBEAT => replication::on_heartbeat(node),
        Event::TimerFired { timer } if timer == TIMER_BASE_RETRY => base::on_retry_timer(node),
        Event::TimerFired { timer } if timer == TIMER_APPLY => replication::on_apply_timer(node),
        Event::TimerFired { .. } => Vec::new(),
        Event::MessageReceived { from, msg } => {
            if !node.is_member(from) {
                return Vec::new();
            }
            match msg {
                Message::Ping => Vec::new(),
                Message::RequestVote { .. } => election::on_request_vote(node, from, msg),
                Message::RequestVoteResp { .. } => election::on_request_vote_resp(node, from, msg),
                Message::AppendEntries { .. } => replication::on_append_entries(node, from, msg),
                Message::AppendEntriesResp { .. } => {
                    replication::on_append_entries_resp(node, from, msg)
                }
                Message::InstallBase { .. } => base::on_install_base(node, from, msg),
                Message::InstallBaseResp { .. } => base::on_install_base_resp(node, from, msg),
            }
        }
        Event::Recover { durable } => recover(node, durable),
        Event::ClientRequest { req } => replication::client_request(node, req),
        Event::IoComplete { id, result } => io_complete(node, id, result),
        Event::BaseDone { id, result } => base::on_base_done(node, id, result),
        Event::BlockRead { read, result } => base::on_block_read(node, read, result),
    }
}

/// Rebuilds the node's state from the durable WAL.
///
/// Increments the incarnation to invalidate pending I/O operations from before the crash,
/// and replays WAL entries (metadata, log entries, and truncations) to reconstruct the log.
/// Halts if an intact record cannot be decoded: starting without it could break a promise.
fn recover(node: &mut Node, durable: Vec<u8>) -> Vec<Effect> {
    let id = node.id;
    let peers = node.peers.clone();
    let incarnation = node.incarnation.saturating_add(1);
    let reject_ok_ae = node.reject_ok_ae;
    let mutant = node.mutant;
    let limits = node.limits;
    let counters = node.counters;
    *node = Node::new(id, peers);
    node.incarnation = incarnation;
    node.reject_ok_ae = reject_ok_ae;
    node.mutant = mutant;
    node.limits = limits;
    node.counters = counters;

    let Ok((records, _)) = scan(&durable) else {
        return node.halt();
    };
    for record in records {
        match record {
            WalRecord::Meta { term, voted_for } => {
                node.current_term = term;
                node.voted_for = voted_for;
            }
            WalRecord::Entry(entry) => {
                node.log.append(entry);
            }
            WalRecord::Truncate { index } => {
                if node.log.truncate_after(index) {
                    node.bump_log_gen();
                }
            }
            WalRecord::BaseRef(base) => {
                node.log.reset(base.index, base.term);
                node.base_ref = Some(base);
            }
        }
    }
    node.durable = PersistCookie {
        term: node.current_term,
        voted_for: node.voted_for,
        last_index: node.log.last_index(),
        last_term: node.log.last_term(),
    };
    // Only committed entries are in a base.
    node.commit_index = node.log.start();
    node.last_applied = node.log.start();

    let mut effects = Vec::new();
    Node::arm_election(&mut effects);
    base::open(node, &mut effects);
    effects
}

/// Handles the completion of an I/O operation.
///
/// Matches the I/O completion to its pending operation. If the I/O corresponds to an older
/// incarnation (i.e. before a crash), it is ignored. Otherwise, it triggers the appropriate
/// success handling (e.g., sending queued messages after an `fsync`). Any error halts the node.
fn io_complete(
    node: &mut Node,
    id: crate::types::IoId,
    result: Result<(), IoError>,
) -> Vec<Effect> {
    if id.incarnation != node.incarnation {
        return Vec::new();
    }
    let Some(mut job) = node.in_flight.remove(&id) else {
        return Vec::new();
    };
    let log_current = job.log_gen == node.log_gen;
    if !log_current {
        // The bytes are on disk, but they describe entries that were cut since.
        job.cookie.last_index = Index(0);
    }
    if result.is_err() && !node.is_mutant(Mutant::IgnoreIoError) {
        return node.halt();
    }
    match job.kind {
        IoKind::Append => Vec::new(),
        IoKind::VoteFsync { work } => {
            node.note_durable_meta(job.cookie);
            election::on_vote_fsync_ok(node, work, job.cookie.term)
        }
        IoKind::LogFsync { ack } => {
            replication::on_log_fsync_ok(node, job.cookie, ack, log_current)
        }
        IoKind::Replace => base::on_wal_replaced(node, job.cookie),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::effect::{ClientError, ClientResp, Effect, IoOp};
    use crate::event::{ClientReq, Event, IoError, Message};
    use crate::raft::state::Role;
    use crate::types::{ClientId, Cmd, Index, NodeId, RequestId, SessionId, Term};
    use crate::wal::record::{LogEntry, LogPayload};
    use std::collections::VecDeque;

    /// The session `solo_leader` opens, right after the no-op.
    const SESSION: SessionId = SessionId(2);

    fn put_value(request: u64, value: &[u8]) -> Event {
        Event::ClientRequest {
            req: ClientReq {
                client: ClientId(1),
                request: RequestId(request),
                cmd: Cmd::Put {
                    session: SESSION,
                    key: b"k".to_vec(),
                    value: value.to_vec(),
                },
            },
        }
    }

    /// Helper function to create a test `Put` client request event.
    fn put(request: u64) -> Event {
        put_value(request, b"v")
    }

    /// Helper function to create a test `Get` client request event.
    fn get(request: u64) -> Event {
        Event::ClientRequest {
            req: ClientReq {
                client: ClientId(1),
                request: RequestId(request),
                cmd: Cmd::Get { key: b"k".to_vec() },
            },
        }
    }

    /// Recursively executes all I/O effects returned from an event, simulating success or failure.
    fn drain_io(
        node: &mut Node,
        start: Vec<Effect>,
        append_ok: bool,
        fsync_ok: bool,
    ) -> Vec<ClientResp> {
        let mut replies = Vec::new();
        let mut q = VecDeque::from(start);
        while let Some(eff) = q.pop_front() {
            match eff {
                Effect::Reply { resp, .. } => replies.push(resp),
                Effect::IoSubmit { id, op } => {
                    let result = match op {
                        IoOp::Append { .. } => {
                            if append_ok {
                                Ok(())
                            } else {
                                Err(IoError::IoFailed)
                            }
                        }
                        IoOp::Fsync | IoOp::Replace { .. } => {
                            if fsync_ok {
                                Ok(())
                            } else {
                                Err(IoError::FsyncFailed)
                            }
                        }
                    };
                    q.extend(node.step(Event::IoComplete { id, result }));
                }
                _ => {}
            }
        }
        replies
    }

    /// Simulates a single-node election, making the node a Leader.
    fn elect_solo(node: &mut Node) {
        let effects = node.step(Event::TimerFired {
            timer: TIMER_ELECTION,
        });
        let _ = drain_io(node, effects, true, true);
        assert_eq!(node.role(), Role::Leader);
    }

    /// Creates and returns a single-node cluster already in the Leader state, with an open session.
    fn solo_leader() -> Node {
        let mut node = Node::new(NodeId(0), Vec::new());
        node.step(Event::Recover { durable: vec![] });
        elect_solo(&mut node);
        let open = Event::ClientRequest {
            req: ClientReq {
                client: ClientId(1),
                request: RequestId(0),
                cmd: Cmd::OpenSession,
            },
        };
        assert_eq!(
            drive(&mut node, open, true),
            vec![ClientResp::Session { id: SESSION }]
        );
        node
    }

    /// Drives a node with a starting event and specific I/O success parameters.
    fn drive_results(
        node: &mut Node,
        start: Event,
        append_ok: bool,
        fsync_ok: bool,
    ) -> Vec<ClientResp> {
        let effects = node.step(start);
        drain_io(node, effects, append_ok, fsync_ok)
    }

    /// Drives a node assuming appends are always successful.
    fn drive(node: &mut Node, start: Event, fsync_ok: bool) -> Vec<ClientResp> {
        drive_results(node, start, true, fsync_ok)
    }

    /// Extracts the `IoId`s corresponding to `Fsync` operations.
    fn fsync_ids(effects: &[Effect]) -> Vec<crate::types::IoId> {
        effects
            .iter()
            .filter_map(|e| match e {
                Effect::IoSubmit {
                    id,
                    op: IoOp::Fsync,
                } => Some(*id),
                _ => None,
            })
            .collect()
    }

    /// Extracts the `IoId`s corresponding to `Append` operations.
    fn append_ids(effects: &[Effect]) -> Vec<crate::types::IoId> {
        effects
            .iter()
            .filter_map(|e| match e {
                Effect::IoSubmit {
                    id,
                    op: IoOp::Append { .. },
                } => Some(*id),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn put_then_fsync_ok_then_get_sees_value() {
        let mut node = solo_leader();
        let put_replies = drive(&mut node, put(1), true);
        assert_eq!(
            put_replies,
            vec![ClientResp::Ok {
                value: b"v".to_vec()
            }]
        );
        let get_replies = drive(&mut node, get(2), true);
        assert_eq!(
            get_replies,
            vec![ClientResp::Ok {
                value: b"v".to_vec()
            }]
        );
    }

    #[test]
    fn follower_client_request_is_not_leader() {
        let mut node = Node::new(NodeId(0), Vec::new());
        node.step(Event::Recover { durable: vec![] });
        let replies = drive(&mut node, put(1), true);
        assert_eq!(replies, vec![ClientResp::Err(ClientError::NotLeader)]);
    }

    /// The put's bytes may or may not be on disk, and a later fsync cannot tell. So no later
    /// request may build on it: the node stops until it has recovered.
    #[test]
    fn fsync_err_answers_io_then_ignores_everything_until_recover() {
        let mut node = solo_leader();
        let submitted = node.step(put(1));
        let fsync = fsync_ids(&submitted)[0];
        let effects = node.step(Event::IoComplete {
            id: fsync,
            result: Err(IoError::FsyncFailed),
        });
        assert!(matches!(
            effects[..],
            [
                Effect::Reply {
                    resp: ClientResp::Err(ClientError::Io),
                    ..
                },
                Effect::Halt
            ]
        ));
        assert!(node.step(get(2)).is_empty());
        assert!(node
            .step(Event::TimerFired {
                timer: TIMER_HEARTBEAT
            })
            .is_empty());
        node.step(Event::Recover { durable: vec![] });
        elect_solo(&mut node);
        assert_eq!(
            drive(&mut node, get(3), true),
            vec![ClientResp::Err(ClientError::NotFound)]
        );
    }

    /// Two attempts of one request are waiting, so both get an answer.
    #[test]
    fn halt_answers_every_waiting_attempt() {
        let mut node = solo_leader();
        let submitted = node.step(put(1));
        node.step(put(1));
        let effects = node.step(Event::IoComplete {
            id: fsync_ids(&submitted)[0],
            result: Err(IoError::FsyncFailed),
        });
        let io = effects
            .iter()
            .filter(|e| matches!(e, Effect::Reply { .. }))
            .count();
        assert_eq!(io, 2);
    }

    #[test]
    fn fsync_err_then_recover_loses_put() {
        let mut node = solo_leader();
        drive(&mut node, put(1), false);
        node.step(Event::Recover { durable: vec![] });
        elect_solo(&mut node);
        let get_replies = drive(&mut node, get(2), true);
        assert_eq!(get_replies, vec![ClientResp::Err(ClientError::NotFound)]);
    }

    #[test]
    fn crash_before_fsync_recover_loses_put() {
        let mut node = solo_leader();
        let effects = node.step(put(1));
        assert!(effects.iter().any(|e| matches!(
            e,
            Effect::IoSubmit {
                op: IoOp::Append { .. },
                ..
            }
        )));
        node.step(Event::Recover { durable: vec![] });
        elect_solo(&mut node);
        let get_replies = drive(&mut node, get(2), true);
        assert_eq!(get_replies, vec![ClientResp::Err(ClientError::NotFound)]);
    }

    #[test]
    fn duplicate_after_apply_is_answered_but_does_not_run_again() {
        let mut node = solo_leader();
        drive(&mut node, put_value(1, b"old"), true);
        drive(&mut node, put_value(2, b"new"), true);
        assert_eq!(
            drive(&mut node, put_value(1, b"old"), true),
            vec![ClientResp::Ok {
                value: b"old".to_vec()
            }]
        );
        assert_eq!(node.kv_get(b"k"), Some(b"new".as_slice()));
    }

    #[test]
    fn put_without_a_session_or_a_number_does_not_run() {
        let mut node = solo_leader();
        let expired = vec![ClientResp::Err(ClientError::Expired)];
        let unknown = Event::ClientRequest {
            req: ClientReq {
                client: ClientId(1),
                request: RequestId(1),
                cmd: Cmd::Put {
                    session: SessionId(99),
                    key: b"k".to_vec(),
                    value: b"v".to_vec(),
                },
            },
        };
        assert_eq!(drive(&mut node, unknown, true), expired);
        let invalid = vec![ClientResp::Err(ClientError::Invalid)];
        assert_eq!(drive(&mut node, put(0), true), invalid);
        assert!(node.kv_get(b"k").is_none());
    }

    #[test]
    fn duplicate_in_flight_replies_when_committed() {
        let mut node = solo_leader();
        let first = node.step(put(1));
        let second = node.step(put(1));
        let mut replies = Vec::new();
        replies.extend(drain_io(&mut node, first, true, true));
        replies.extend(drain_io(&mut node, second, true, true));
        assert_eq!(replies.len(), 2);
        assert!(replies.iter().all(|r| matches!(r, ClientResp::Ok { .. })));
    }

    #[test]
    fn pipelined_fsync_reorder_does_not_regress_durable() {
        let mut node = solo_leader();
        let e1 = node.step(put(1));
        let e2 = node.step(put(2));
        for id in append_ids(&e1).into_iter().chain(append_ids(&e2)) {
            node.step(Event::IoComplete { id, result: Ok(()) });
        }
        let f2 = fsync_ids(&e2)[0];
        let f1 = fsync_ids(&e1)[0];
        node.step(Event::IoComplete {
            id: f2,
            result: Ok(()),
        });
        let after_first = node.durable().last_index;
        node.step(Event::IoComplete {
            id: f1,
            result: Ok(()),
        });
        assert_eq!(node.durable().last_index, after_first);
        assert!(node.durable().last_index >= crate::types::Index(2));
    }

    #[test]
    fn append_err_does_not_apply() {
        let mut node = solo_leader();
        let applied = node.last_applied();
        let put_replies = drive_results(&mut node, put(1), false, true);
        assert_eq!(put_replies, vec![ClientResp::Err(ClientError::Io)]);
        assert_eq!(node.last_applied(), applied);
        assert!(drive(&mut node, get(2), true).is_empty());
    }

    #[test]
    fn recover_rebuilds_log_without_applying() {
        let open = WalRecord::Entry(LogEntry {
            term: Term(1),
            payload: LogPayload::OpenSession,
        });
        let mut bytes = crate::wal::record::encode_record(&open).unwrap();
        bytes.extend(
            crate::wal::record::encode_record(&crate::wal::record::WalRecord::Entry(LogEntry {
                term: Term(1),
                payload: LogPayload::Put {
                    session: SessionId(1),
                    request: RequestId(1),
                    key: b"k".to_vec(),
                    value: b"v".to_vec(),
                },
            }))
            .unwrap(),
        );
        let mut node = Node::new(NodeId(0), Vec::new());
        node.step(Event::Recover { durable: bytes });
        assert_eq!(node.commit_index(), Index(0));
        assert!(node.kv_get(b"k").is_none());
        assert_eq!(node.last_log_index(), Index(2));
        elect_solo(&mut node);
        assert_eq!(node.kv_get(b"k"), Some(b"v".as_slice()));
    }

    #[test]
    fn stale_completion_after_recover_is_ignored() {
        let mut node = solo_leader();
        let effects = node.step(put(1));
        let fsync_id = effects
            .iter()
            .find_map(|e| match e {
                Effect::IoSubmit {
                    id,
                    op: IoOp::Fsync,
                } => Some(*id),
                _ => None,
            })
            .unwrap();
        node.step(Event::Recover { durable: vec![] });
        let replies = node.step(Event::IoComplete {
            id: fsync_id,
            result: Ok(()),
        });
        assert!(replies.is_empty());
    }

    #[test]
    fn vote_fsync_err_does_not_become_leader() {
        let mut node = Node::new(NodeId(0), Vec::new());
        node.step(Event::Recover { durable: vec![] });
        let campaign = node.step(Event::TimerFired {
            timer: TIMER_ELECTION,
        });
        for id in append_ids(&campaign) {
            node.step(Event::IoComplete { id, result: Ok(()) });
        }
        for id in fsync_ids(&campaign) {
            node.step(Event::IoComplete {
                id,
                result: Err(IoError::FsyncFailed),
            });
        }
        assert_eq!(node.role(), Role::Candidate);
    }

    #[test]
    fn request_vote_not_sent_in_same_batch_as_persist() {
        let mut node = Node::new(NodeId(0), vec![NodeId(1)]);
        node.step(Event::Recover { durable: vec![] });
        let campaign = node.step(Event::TimerFired {
            timer: TIMER_ELECTION,
        });
        assert!(!campaign.iter().any(|e| matches!(e, Effect::Send { .. })));
        for id in append_ids(&campaign) {
            let more = node.step(Event::IoComplete { id, result: Ok(()) });
            assert!(!more.iter().any(|e| matches!(e, Effect::Send { .. })));
        }
        let mut sent = Vec::new();
        for id in fsync_ids(&campaign) {
            sent.extend(node.step(Event::IoComplete { id, result: Ok(()) }));
        }
        assert!(sent.iter().any(|e| matches!(
            e,
            Effect::Send {
                to: NodeId(1),
                msg: Message::RequestVote { .. },
            }
        )));
        assert_eq!(node.role(), Role::Candidate);
    }

    #[test]
    fn append_entries_success_not_sent_before_fsync() {
        let mut follower = Node::new(NodeId(1), vec![NodeId(0)]);
        follower.step(Event::Recover { durable: vec![] });
        let ae = Message::AppendEntries {
            term: Term(1),
            prev_index: Index(0),
            prev_term: Term(0),
            entries: vec![LogEntry {
                term: Term(1),
                payload: LogPayload::NoOp,
            }],
            leader_commit: Index(0),
            round: 1,
        };
        let effects = follower.step(Event::MessageReceived {
            from: NodeId(0),
            msg: ae,
        });
        assert!(!effects.iter().any(|e| matches!(
            e,
            Effect::Send {
                msg: Message::AppendEntriesResp { success: true, .. },
                ..
            }
        )));
        assert!(effects.iter().any(|e| matches!(
            e,
            Effect::IoSubmit {
                op: IoOp::Fsync,
                ..
            }
        )));
        let mut after = Vec::new();
        for id in append_ids(&effects) {
            after.extend(follower.step(Event::IoComplete { id, result: Ok(()) }));
        }
        assert!(!after.iter().any(|e| matches!(
            e,
            Effect::Send {
                msg: Message::AppendEntriesResp { success: true, .. },
                ..
            }
        )));
        for id in fsync_ids(&effects) {
            after.extend(follower.step(Event::IoComplete { id, result: Ok(()) }));
        }
        assert!(after.iter().any(|e| matches!(
            e,
            Effect::Send {
                msg: Message::AppendEntriesResp { success: true, .. },
                ..
            }
        )));
    }

    /// Helper function to create an `AppendEntries` message with a NoOp entry.
    fn ae_noop(term: u64) -> Message {
        Message::AppendEntries {
            term: Term(term),
            prev_index: Index(0),
            prev_term: Term(0),
            entries: vec![LogEntry {
                term: Term(term),
                payload: LogPayload::NoOp,
            }],
            leader_commit: Index(0),
            round: 1,
        }
    }

    /// Checks if a list of effects contains a successful `AppendEntriesResp`.
    fn has_ae_success(effects: &[Effect]) -> bool {
        effects.iter().any(|e| {
            matches!(
                e,
                Effect::Send {
                    msg: Message::AppendEntriesResp { success: true, .. },
                    ..
                }
            )
        })
    }

    #[test]
    fn buggify_reject_ok_ae_nacks_matching_append() {
        let mut follower = Node::new(NodeId(1), vec![NodeId(0)]);
        follower.set_reject_ok_ae(true);
        follower.step(Event::Recover { durable: vec![] });
        let effects = follower.step(Event::MessageReceived {
            from: NodeId(0),
            msg: ae_noop(1),
        });
        assert!(!has_ae_success(&effects));
        let mut after = Vec::new();
        for id in append_ids(&effects) {
            after.extend(follower.step(Event::IoComplete { id, result: Ok(()) }));
        }
        for id in fsync_ids(&effects) {
            after.extend(follower.step(Event::IoComplete { id, result: Ok(()) }));
        }
        assert!(after.iter().any(|e| matches!(
            e,
            Effect::Send {
                msg: Message::AppendEntriesResp { success: false, .. },
                ..
            }
        )));
        assert_eq!(follower.last_log_index(), Index(0));
    }

    #[test]
    fn duplicate_ae_does_not_ack_until_durable() {
        let mut follower = Node::new(NodeId(1), vec![NodeId(0)]);
        follower.step(Event::Recover { durable: vec![] });
        let first = follower.step(Event::MessageReceived {
            from: NodeId(0),
            msg: ae_noop(1),
        });
        assert!(!has_ae_success(&first));
        let retry = follower.step(Event::MessageReceived {
            from: NodeId(0),
            msg: ae_noop(1),
        });
        assert!(!has_ae_success(&retry));
        assert!(!retry.iter().any(|e| matches!(
            e,
            Effect::IoSubmit {
                op: IoOp::Append { .. },
                ..
            }
        )));
        let mut after = Vec::new();
        for id in append_ids(&first) {
            after.extend(follower.step(Event::IoComplete { id, result: Ok(()) }));
        }
        for id in fsync_ids(&first) {
            after.extend(follower.step(Event::IoComplete { id, result: Ok(()) }));
        }
        assert!(has_ae_success(&after));
        assert_eq!(follower.durable().last_index, Index(1));
    }

    #[test]
    fn recover_refuses_an_intact_record_it_cannot_decode() {
        // An entry with payload tag 1, which older versions wrote for client requests.
        let payload = [1, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        let len = 10u32.to_le_bytes();
        let crc = crate::codec::crc32(&[&len[..], &payload].concat());
        let durable = [&len[..], &crc.to_le_bytes(), &payload].concat();
        let mut node = Node::new(NodeId(0), Vec::new());
        assert_eq!(node.step(Event::Recover { durable }), vec![Effect::Halt]);
        let timer = TIMER_ELECTION;
        assert!(node.step(Event::TimerFired { timer }).is_empty());
    }

    #[test]
    fn stale_log_fsync_after_truncate_does_not_ack_old_prefix() {
        let mut follower = Node::new(NodeId(1), vec![NodeId(0)]);
        follower.step(Event::Recover { durable: vec![] });
        let first = follower.step(Event::MessageReceived {
            from: NodeId(0),
            msg: ae_noop(1),
        });
        let second = follower.step(Event::MessageReceived {
            from: NodeId(0),
            msg: ae_noop(2),
        });
        assert!(!has_ae_success(&second));
        for id in append_ids(&first) {
            follower.step(Event::IoComplete { id, result: Ok(()) });
        }
        let mut stale = Vec::new();
        for id in fsync_ids(&first) {
            stale.extend(follower.step(Event::IoComplete { id, result: Ok(()) }));
        }
        assert!(!has_ae_success(&stale));
        let mut live = Vec::new();
        for id in append_ids(&second) {
            live.extend(follower.step(Event::IoComplete { id, result: Ok(()) }));
        }
        for id in fsync_ids(&second) {
            live.extend(follower.step(Event::IoComplete { id, result: Ok(()) }));
        }
        assert!(has_ae_success(&live));
        assert_eq!(follower.log().term_at(Index(1)), Some(Term(2)));
        assert_eq!(follower.last_log_index(), Index(1));
    }

    #[test]
    fn recover_applies_truncate_and_does_not_keep_discarded_suffix() {
        let put =
            crate::wal::record::encode_record(&crate::wal::record::WalRecord::Entry(LogEntry {
                term: Term(1),
                payload: LogPayload::Put {
                    session: SessionId(1),
                    request: RequestId(1),
                    key: b"k".to_vec(),
                    value: b"old".to_vec(),
                },
            }))
            .unwrap();
        let cut = crate::wal::record::encode_record(&crate::wal::record::WalRecord::Truncate {
            index: Index(0),
        })
        .unwrap();
        let noop =
            crate::wal::record::encode_record(&crate::wal::record::WalRecord::Entry(LogEntry {
                term: Term(2),
                payload: LogPayload::NoOp,
            }))
            .unwrap();
        let mut durable = put;
        durable.extend_from_slice(&cut);
        durable.extend_from_slice(&noop);
        let mut node = Node::new(NodeId(0), Vec::new());
        node.step(Event::Recover { durable });
        assert_eq!(node.last_log_index(), Index(1));
        assert_eq!(node.log().term_at(Index(1)), Some(Term(2)));
        assert!(node.kv_get(b"k").is_none());
    }

    #[test]
    fn non_member_rpc_is_ignored() {
        let mut node = Node::new(NodeId(0), vec![NodeId(1)]);
        node.step(Event::Recover { durable: vec![] });
        let effects = node.step(Event::MessageReceived {
            from: NodeId(9),
            msg: Message::RequestVote {
                term: Term(1),
                last_log_index: Index(0),
                last_log_term: Term(0),
            },
        });
        assert!(effects.is_empty());
        assert_eq!(node.current_term(), Term(0));
    }

    #[test]
    fn non_member_vote_does_not_win_election() {
        let mut node = Node::new(NodeId(0), vec![NodeId(1), NodeId(2)]);
        node.step(Event::Recover { durable: vec![] });
        let campaign = node.step(Event::TimerFired {
            timer: TIMER_ELECTION,
        });
        let _ = drain_io(&mut node, campaign, true, true);
        assert_eq!(node.role(), Role::Candidate);
        let effects = node.step(Event::MessageReceived {
            from: NodeId(9),
            msg: Message::RequestVoteResp {
                term: node.current_term(),
                granted: true,
            },
        });
        assert!(effects.is_empty());
        assert_eq!(node.role(), Role::Candidate);
    }
}
