//! ADR-0005 sections 1 and 2: reads confirmed by a round, and bounded replication.
use chronos_protocol::*;
use std::collections::VecDeque;

fn client(request: u64, cmd: Cmd) -> Event {
    Event::ClientRequest {
        req: ClientReq {
            client: ClientId(1),
            request: RequestId(request),
            cmd,
        },
    }
}

fn get(request: u64) -> Event {
    client(request, Cmd::Get { key: b"k".to_vec() })
}

/// Opened by `leader_with_a_session`. Elsewhere puts only have to reach the log.
const SESSION: SessionId = SessionId(2);

fn put(request: u64, value: &[u8]) -> Event {
    client(
        request,
        Cmd::Put {
            session: SESSION,
            key: b"k".to_vec(),
            value: value.to_vec(),
        },
    )
}

fn from(node: u8, msg: Message) -> Event {
    Event::MessageReceived {
        from: NodeId(node),
        msg,
    }
}

fn heartbeat() -> Event {
    Event::TimerFired {
        timer: TIMER_HEARTBEAT,
    }
}

/// Steps the node and completes every I/O it submits. Returns the other effects.
fn go(node: &mut Node, event: Event) -> Vec<Effect> {
    let mut out = vec![];
    let mut queue = VecDeque::from(node.step(event));
    while let Some(effect) = queue.pop_front() {
        if let Effect::IoSubmit { id, .. } = effect {
            queue.extend(node.step(Event::IoComplete { id, result: Ok(()) }));
        } else {
            out.push(effect);
        }
    }
    out
}

fn node3(id: u8) -> Node {
    let peers = (0..3).filter(|&i| i != id).map(NodeId).collect();
    let mut node = Node::new(NodeId(id), peers);
    node.step(Event::Recover { durable: vec![] });
    node
}

/// `(to, round, entries, leader_commit)` of every `AppendEntries`.
fn appends(effects: &[Effect]) -> Vec<(u8, u64, usize, u64)> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Send {
                to,
                msg:
                    Message::AppendEntries {
                        round,
                        entries,
                        leader_commit,
                        ..
                    },
            } => Some((to.0, *round, entries.len(), leader_commit.0)),
            _ => None,
        })
        .collect()
}

fn replies(effects: &[Effect]) -> Vec<(u64, ClientResp)> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Reply { request, resp, .. } => Some((request.0, resp.clone())),
            _ => None,
        })
        .collect()
}

fn round_to(effects: &[Effect], peer: u8) -> u64 {
    appends(effects)
        .iter()
        .find(|a| a.0 == peer)
        .expect("nothing sent to the peer")
        .1
}

fn answer(node: &Node, success: bool, match_index: u64, round: u64) -> Message {
    Message::AppendEntriesResp {
        term: node.current_term(),
        success,
        match_index: Index(match_index),
        round,
        needs_base: None,
    }
}

/// Node 0 as leader of three. Its no-op at index 1 is not committed. Returns the first round.
fn fresh_leader() -> (Node, u64) {
    let mut node = node3(0);
    go(
        &mut node,
        Event::TimerFired {
            timer: TIMER_ELECTION,
        },
    );
    let vote = Message::RequestVoteResp {
        term: node.current_term(),
        granted: true,
    };
    let sent = go(&mut node, from(1, vote));
    assert_eq!(node.role(), Role::Leader);
    (node, round_to(&sent, 1))
}

/// Node 0 as leader with its no-op committed and acknowledged by both followers.
fn settled_leader() -> Node {
    let (mut node, round) = fresh_leader();
    let msg = answer(&node, true, 1, round);
    go(&mut node, from(1, msg.clone()));
    go(&mut node, from(2, msg));
    assert_eq!(node.commit_index(), Index(1));
    node
}

/// As `settled_leader`, with a session at index 2 that follower 1 holds too.
fn leader_with_a_session() -> Node {
    let mut node = settled_leader();
    let sent = go(&mut node, client(0, Cmd::OpenSession));
    let msg = answer(&node, true, 2, round_to(&sent, 1));
    assert_eq!(
        replies(&go(&mut node, from(1, msg))),
        vec![(0, ClientResp::Session { id: SESSION })]
    );
    node
}

fn ok(value: &[u8]) -> ClientResp {
    ClientResp::Ok {
        value: value.to_vec(),
    }
}

const NOT_FOUND: ClientResp = ClientResp::Err(ClientError::NotFound);

#[test]
fn a_get_waits_for_a_round_and_writes_nothing() {
    let mut node = settled_leader();
    let effects = node.step(get(1));
    assert!(!effects.iter().any(|e| matches!(e, Effect::IoSubmit { .. })));
    assert_eq!(node.last_log_index(), Index(1));
    assert!(replies(&effects).is_empty());
    let round = round_to(&effects, 2);
    // An answer to an older round says nothing about now.
    let old = answer(&node, true, 1, round - 1);
    assert!(replies(&go(&mut node, from(2, old))).is_empty());
    let now = answer(&node, true, 1, round);
    assert_eq!(replies(&go(&mut node, from(2, now))), vec![(1, NOT_FOUND)]);
}

/// The round needs only "still in this term", so a failed log match confirms it too.
#[test]
fn a_nack_confirms_the_round() {
    let mut node = settled_leader();
    let round = round_to(&node.step(get(1)), 1);
    let nack = answer(&node, false, 0, round);
    assert_eq!(replies(&go(&mut node, from(1, nack))), vec![(1, NOT_FOUND)]);
}

#[test]
fn a_get_waits_for_the_noop_of_the_term() {
    let (mut node, first) = fresh_leader();
    let round = round_to(&node.step(get(1)), 1);
    let confirmed = answer(&node, true, 0, round);
    assert!(replies(&go(&mut node, from(1, confirmed))).is_empty());
    let noop = answer(&node, true, 1, first);
    assert_eq!(replies(&go(&mut node, from(1, noop))), vec![(1, NOT_FOUND)]);
}

#[test]
fn reads_that_arrive_during_a_round_share_the_next_one() {
    let mut node = settled_leader();
    let first = round_to(&node.step(get(1)), 1);
    assert!(node.step(get(2)).is_empty());
    assert!(node.step(get(3)).is_empty());
    let msg = answer(&node, true, 1, first);
    let effects = go(&mut node, from(1, msg));
    assert_eq!(replies(&effects), vec![(1, NOT_FOUND)]);
    let second = round_to(&effects, 1);
    let msg = answer(&node, true, 1, second);
    let effects = go(&mut node, from(1, msg));
    assert_eq!(replies(&effects), vec![(2, NOT_FOUND), (3, NOT_FOUND)]);
    assert!(appends(&effects).is_empty());
}

/// All answers to the round are lost. The next heartbeat is a round of its own.
#[test]
fn a_heartbeat_serves_reads_whose_round_was_lost() {
    let mut node = settled_leader();
    node.step(get(1));
    node.step(get(2));
    let round = round_to(&node.step(heartbeat()), 2);
    let msg = answer(&node, true, 1, round);
    assert_eq!(
        replies(&go(&mut node, from(2, msg))),
        vec![(1, NOT_FOUND), (2, NOT_FOUND)]
    );
}

#[test]
fn a_deposed_leader_answers_waiting_reads_not_leader() {
    let mut node = settled_leader();
    node.step(get(1));
    node.step(get(2));
    let higher = Message::AppendEntriesResp {
        term: Term(node.current_term().0 + 1),
        success: false,
        match_index: Index(0),
        round: 0,
        needs_base: None,
    };
    let refused = ClientResp::Err(ClientError::NotLeader);
    assert_eq!(
        replies(&go(&mut node, from(1, higher))),
        vec![(1, refused.clone()), (2, refused)]
    );
}

#[test]
fn a_full_leader_answers_busy_and_does_not_execute() {
    let mut node = leader_with_a_session();
    node.set_limits(Limits {
        max_waiting: 2,
        ..Limits::default()
    });
    node.step(get(1));
    go(&mut node, put(2, b"a"));
    let last = node.last_log_index();
    for request in [get(3), put(4, b"b")] {
        let busy = ClientResp::Err(ClientError::Busy);
        assert_eq!(replies(&node.step(request))[0].1, busy);
    }
    assert_eq!(node.last_log_index(), last);
    // One answer makes room again.
    let msg = answer(&node, true, 3, u64::MAX);
    assert_eq!(
        replies(&go(&mut node, from(1, msg))),
        vec![(2, ok(b"a")), (1, ok(b"a"))]
    );
    assert!(replies(&node.step(put(4, b"b"))).is_empty());
}

#[test]
fn one_batch_is_outstanding_per_follower_until_answered_or_a_heartbeat() {
    let mut node = settled_leader();
    let first = go(&mut node, put(1, b"a"));
    assert_eq!(
        appends(&first).iter().map(|a| a.2).collect::<Vec<_>>(),
        [1, 1]
    );
    assert!(appends(&go(&mut node, put(2, b"b"))).is_empty());
    // A read round still goes out, without entries.
    let read = go(&mut node, get(3));
    assert_eq!(
        appends(&read).iter().map(|a| a.2).collect::<Vec<_>>(),
        [0, 0]
    );
    // The answer to that empty message does not free the slot. The answer to the batch does.
    let msg = answer(&node, true, 1, round_to(&read, 1));
    assert!(appends(&go(&mut node, from(1, msg))).is_empty());
    let msg = answer(&node, true, 2, round_to(&first, 1));
    let next = go(&mut node, from(1, msg));
    let entries: Vec<_> = appends(&next).iter().map(|a| (a.0, a.2, a.3)).collect();
    assert_eq!(entries, [(1, 1, 2)]);
    // Follower 2 never answered. The heartbeat assumes the batch is lost and sends both.
    let beat = go(&mut node, heartbeat());
    let entries: Vec<_> = appends(&beat).iter().map(|a| (a.0, a.2)).collect();
    assert_eq!(entries, [(1, 1), (2, 2)]);
}

/// The commit came while follower 2 owed an answer, so it is told as soon as it answers.
#[test]
fn a_follower_learns_a_commit_it_missed_when_it_answers() {
    let mut node = settled_leader();
    let sent = go(&mut node, put(1, b"a"));
    let msg = answer(&node, true, 2, round_to(&sent, 1));
    let after = go(&mut node, from(1, msg.clone()));
    assert_eq!(node.commit_index(), Index(2));
    assert_eq!(appends(&after).iter().map(|a| a.0).collect::<Vec<_>>(), [1]);
    let after = go(&mut node, from(2, msg));
    let told: Vec<_> = appends(&after).iter().map(|a| (a.0, a.2, a.3)).collect();
    assert_eq!(told, [(2, 0, 2)]);
}

#[test]
fn a_follower_far_behind_catches_up_in_bounded_batches() {
    let mut leader = settled_leader();
    leader.set_limits(Limits {
        max_batch_bytes: 100,
        ..Limits::default()
    });
    for i in 1..=20 {
        // Request 7 is larger than a whole batch and must still go through, alone.
        go(
            &mut leader,
            put(i, &vec![b'v'; if i == 7 { 500 } else { 1 }]),
        );
    }
    let mut follower = node3(2);
    let mut to_follower: Vec<Message> = vec![];
    let collect = |effects: Vec<Effect>| -> Vec<Message> {
        effects
            .into_iter()
            .filter_map(|e| match e {
                Effect::Send { to: NodeId(2), msg } => Some(msg),
                _ => None,
            })
            .collect()
    };
    to_follower.extend(collect(go(&mut leader, heartbeat())));
    while let Some(msg) = to_follower.pop() {
        let Message::AppendEntries { entries, .. } = &msg else {
            unreachable!()
        };
        let bytes: usize = entries
            .iter()
            .map(|e| encode_record(&WalRecord::Entry(e.clone())).unwrap().len() - 9)
            .sum();
        assert!(bytes <= 100 || entries.len() == 1, "{bytes} bytes");
        for effect in go(&mut follower, from(0, msg)) {
            if let Effect::Send { msg, .. } = effect {
                to_follower.extend(collect(go(&mut leader, from(2, msg))));
            }
        }
        assert!(to_follower.len() <= 1, "more than one batch on the way");
    }
    assert_eq!(follower.last_log_index(), leader.last_log_index());
    assert_eq!(follower.commit_index(), leader.commit_index());
}

fn append(term: u64, prev: (u64, u64), entries: Vec<LogEntry>, round: u64) -> Event {
    let msg = Message::AppendEntries {
        term: Term(term),
        prev_index: Index(prev.0),
        prev_term: Term(prev.1),
        entries,
        leader_commit: Index(0),
        round,
    };
    from(0, msg)
}

fn noop(term: u64) -> LogEntry {
    LogEntry {
        term: Term(term),
        payload: LogPayload::NoOp,
    }
}

fn answers(effects: &[Effect]) -> Vec<(bool, u64)> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Send {
                msg: Message::AppendEntriesResp { success, round, .. },
                ..
            } => Some((*success, *round)),
            _ => None,
        })
        .collect()
}

#[test]
fn every_kind_of_answer_echoes_the_round() {
    let mut node = node3(1);
    // New term and failed match: answered after the term is saved.
    assert_eq!(
        answers(&go(&mut node, append(2, (5, 2), vec![], 11))),
        [(false, 11)]
    );
    // Failed match in the same term.
    assert_eq!(
        answers(&go(&mut node, append(2, (5, 2), vec![], 12))),
        [(false, 12)]
    );
    // New entry, answered after its fsync.
    assert_eq!(
        answers(&go(&mut node, append(2, (0, 0), vec![noop(2)], 13))),
        [(true, 13)]
    );
    // Nothing new, all durable.
    assert_eq!(
        answers(&go(&mut node, append(2, (1, 2), vec![], 14))),
        [(true, 14)]
    );
    // Old term.
    assert_eq!(
        answers(&go(&mut node, append(1, (0, 0), vec![], 15))),
        [(false, 15)]
    );
    node.set_reject_ok_ae(true);
    assert_eq!(
        answers(&go(&mut node, append(2, (1, 2), vec![], 16))),
        [(false, 16)]
    );
    assert_eq!(
        answers(&go(&mut node, append(3, (1, 2), vec![], 17))),
        [(false, 17)]
    );
}

/// A later round finds the same entry still on its way to disk. The one ack that follows the
/// fsync must answer the later round, and must not come before the fsync.
#[test]
fn an_ack_that_waits_for_its_fsync_answers_the_latest_round() {
    let mut node = node3(1);
    let saving = node.step(append(1, (0, 0), vec![noop(1)], 1));
    assert!(answers(&node.step(append(1, (0, 0), vec![noop(1)], 2))).is_empty());
    let mut after = vec![];
    for effect in saving {
        if let Effect::IoSubmit { id, .. } = effect {
            after.extend(node.step(Event::IoComplete { id, result: Ok(()) }));
        }
    }
    assert_eq!(answers(&after), [(true, 2)]);
}
