//! Chronos audit, 22 December 2026, against commit 86bb9c5.
//! Regression tests for the protocol bugs it found. Each one failed on that commit.
//! Run: cargo test -p chronos-protocol --release --test audit -- --test-threads=1 --nocapture
use chronos_protocol::*;
use std::collections::VecDeque;

fn open() -> Event {
    Event::ClientRequest {
        req: ClientReq {
            client: ClientId(1),
            request: RequestId(0),
            cmd: Cmd::OpenSession,
        },
    }
}
fn put(s: u64, r: u64, v: &[u8]) -> Event {
    Event::ClientRequest {
        req: ClientReq {
            client: ClientId(1),
            request: RequestId(r),
            cmd: Cmd::Put {
                session: SessionId(s),
                key: b"k".to_vec(),
                value: v.to_vec(),
            },
        },
    }
}
fn noop(t: u64) -> LogEntry {
    LogEntry {
        term: Term(t),
        payload: LogPayload::NoOp,
    }
}
fn cput(t: u64, s: u64, r: u64, v: &[u8]) -> LogEntry {
    LogEntry {
        term: Term(t),
        payload: LogPayload::Put {
            session: SessionId(s),
            request: RequestId(r),
            key: b"k".to_vec(),
            value: v.to_vec(),
        },
    }
}
fn ae(term: u64, prev: u64, prev_t: u64, entries: Vec<LogEntry>, commit: u64) -> Message {
    Message::AppendEntries {
        term: Term(term),
        prev_index: Index(prev),
        prev_term: Term(prev_t),
        entries,
        leader_commit: Index(commit),
        round: 1,
    }
}
fn msg(from: u8, msg: Message) -> Event {
    Event::MessageReceived {
        from: NodeId(from),
        msg,
    }
}
fn ios(e: &[Effect]) -> Vec<(IoId, bool)> {
    e.iter()
        .filter_map(|x| match x {
            Effect::IoSubmit { id, op } => Some((*id, matches!(op, IoOp::Fsync))),
            _ => None,
        })
        .collect()
}
/// Completes every I/O in `e` (and any it spawns) successfully; returns all other effects.
fn ok_io(n: &mut Node, e: Vec<Effect>) -> Vec<Effect> {
    let mut out = vec![];
    let mut q = VecDeque::from(e);
    while let Some(x) = q.pop_front() {
        if let Effect::IoSubmit { id, .. } = x {
            q.extend(n.step(Event::IoComplete { id, result: Ok(()) }));
        } else {
            out.push(x);
        }
    }
    out
}
fn go(n: &mut Node, e: Event) -> Vec<Effect> {
    let x = n.step(e);
    ok_io(n, x)
}
fn node3(id: u8) -> Node {
    let peers = (0..3).filter(|&i| i != id).map(NodeId).collect();
    let mut n = Node::new(NodeId(id), peers);
    n.step(Event::Recover { durable: vec![] });
    n
}
fn elect(n: &mut Node, voter: u8) -> Vec<Effect> {
    go(
        n,
        Event::TimerFired {
            timer: TIMER_ELECTION,
        },
    );
    let t = n.current_term();
    let e = go(
        n,
        msg(
            voter,
            Message::RequestVoteResp {
                term: t,
                granted: true,
            },
        ),
    );
    assert_eq!(n.role(), Role::Leader);
    e
}
fn acks(e: &[Effect]) -> Vec<(u64, bool, u64)> {
    e.iter()
        .filter_map(|x| match x {
            Effect::Send {
                msg:
                    Message::AppendEntriesResp {
                        term,
                        success,
                        match_index,
                        ..
                    },
                ..
            } => Some((term.0, *success, match_index.0)),
            _ => None,
        })
        .collect()
}
fn replies(e: &[Effect]) -> Vec<(u64, ClientResp)> {
    e.iter()
        .filter_map(|x| match x {
            Effect::Reply { request, resp, .. } => Some((request.0, resp.clone())),
            _ => None,
        })
        .collect()
}

/// A waiter is matched by log index only.
#[test]
fn p01_waiter_gets_someone_elses_answer() {
    let mut n = node3(0);
    elect(&mut n, 1); // term 1, noop@1
    go(&mut n, open()); // session 2 @2
    go(&mut n, put(2, 11, b"mine")); // @3, not replicated
                                     // term 2 leader (node 2) overwrites @3 with request 13
    go(
        &mut n,
        msg(2, ae(2, 2, 1, vec![cput(2, 2, 13, b"theirs")], 0)),
    );
    // node 0 becomes leader again in term 3 and commits
    go(
        &mut n,
        Event::TimerFired {
            timer: TIMER_ELECTION,
        },
    );
    let t = n.current_term();
    go(
        &mut n,
        msg(
            1,
            Message::RequestVoteResp {
                term: t,
                granted: true,
            },
        ),
    );
    let last = n.last_log_index();
    let e = go(
        &mut n,
        msg(
            1,
            Message::AppendEntriesResp {
                term: t,
                success: true,
                match_index: last,
                round: 0,
                needs_base: None,
            },
        ),
    );
    let r = replies(&e);
    println!("replies: {r:?}");
    assert!(
        !r.iter()
            .any(|(q, a)| *q == 11 && matches!(a, ClientResp::Ok { .. })),
        "request 11 told Ok: {r:?}"
    );
}

/// Stale waiter swallows retries forever.
#[test]
fn p02_retry_is_swallowed_after_overwrite() {
    let mut n = node3(0);
    elect(&mut n, 1);
    go(&mut n, put(1, 11, b"mine")); // @2
    go(&mut n, msg(2, ae(2, 1, 1, vec![noop(2)], 0))); // @2 becomes a no-op
    elect(&mut n, 1);
    let t = n.current_term();
    let last = n.last_log_index();
    go(
        &mut n,
        msg(
            1,
            Message::AppendEntriesResp {
                term: t,
                success: true,
                match_index: last,
                round: 0,
                needs_base: None,
            },
        ),
    );
    let before = n.last_log_index();
    for _ in 0..5 {
        let e = go(&mut n, put(1, 11, b"mine"));
        println!("retry effects: {}", e.len());
    }
    assert!(
        n.last_log_index() > before,
        "healthy leader never proposed the retry; log stayed at {before:?}"
    );
}

/// durable.last_index is not lowered on truncate, so a heartbeat is acked before the new entry's fsync.
#[test]
fn p03_ack_before_fsync_after_truncate() {
    let mut n = node3(0);
    go(
        &mut n,
        msg(1, ae(1, 0, 0, vec![noop(1), noop(1), noop(1)], 0)),
    ); // 3 durable entries
    assert_eq!(n.durable().last_index, Index(3));
    // term 2 leader replaces @2.. ; I/O NOT completed
    let pending = n.step(msg(2, ae(2, 1, 1, vec![noop(2)], 0)));
    assert!(!ios(&pending).is_empty());
    // retransmission / heartbeat carrying the same entry
    let e = n.step(msg(2, ae(2, 1, 1, vec![noop(2)], 0)));
    println!("durable claims {:?}, acks {:?}", n.durable(), acks(&e));
    assert!(
        !acks(&e).iter().any(|a| a.1),
        "acked an entry whose fsync has not completed: {:?}",
        acks(&e)
    );
}

/// An ack created in term 1 is sent stamped with a later term.
#[test]
fn p04_old_ack_restamped_with_new_term() {
    let mut f = node3(2);
    // term 1 leader = node 0 sends 3 entries; fsync still in flight
    let slow = f.step(msg(0, ae(1, 0, 0, vec![noop(1), noop(1), noop(1)], 0)));
    // node 0 campaigns again in term 3 with a log that ends in term 2; f grants the vote
    let v = f.step(msg(
        0,
        Message::RequestVote {
            term: Term(3),
            last_log_index: Index(1),
            last_log_term: Term(2),
        },
    ));
    let _ = ok_io(&mut f, v);
    // now the term 1 fsync completes
    let e = ok_io(&mut f, slow);
    println!("acks: {:?}", acks(&e));
    assert!(
        !acks(&e).iter().any(|a| a.0 == 3 && a.1),
        "term 1 ack sent as a term 3 ack: {:?}",
        acks(&e)
    );
}

/// End to end version of p04: the new leader commits an entry only it holds.
#[test]
fn p05_old_ack_causes_false_commit() {
    let mut l = node3(0);
    let mut f = node3(2);
    // term 1: node 0 leads, log = [noop1, a, b], follower f's fsync is slow
    elect(&mut l, 1);
    go(&mut l, put(1, 1, b"a"));
    go(&mut l, put(1, 2, b"b"));
    let slow = f.step(msg(
        0,
        ae(1, 0, 0, l.log().batch_from(Index(1), usize::MAX), 0),
    ));
    // term 2: node 1 leads and overwrites node 0's log with a single term 2 entry
    go(&mut l, msg(1, ae(2, 0, 0, vec![noop(2)], 0)));
    assert_eq!(l.last_log_index(), Index(1));
    // term 3: node 0 campaigns, f votes for it, node 0 leads with noop3@2
    let c = go(
        &mut l,
        Event::TimerFired {
            timer: TIMER_ELECTION,
        },
    );
    let rv = c
        .iter()
        .find_map(|e| match e {
            Effect::Send { to: NodeId(2), msg } => Some(msg.clone()),
            _ => None,
        })
        .unwrap();
    let g = f.step(msg(0, rv));
    let g = ok_io(&mut f, g);
    let grant = g
        .iter()
        .find_map(|e| match e {
            Effect::Send { msg, .. } => Some(msg.clone()),
            _ => None,
        })
        .unwrap();
    println!("grant: {grant:?}");
    go(&mut l, msg(2, grant));
    assert_eq!(l.role(), Role::Leader);
    assert_eq!(l.commit_index(), Index(0));
    // f's term 1 fsync finally completes, its ack reaches node 0
    let late = ok_io(&mut f, slow);
    for e in late {
        if let Effect::Send {
            to: NodeId(0),
            msg: m,
        } = e
        {
            println!("late: {m:?}");
            go(&mut l, msg(2, m));
        }
    }
    let ci = l.commit_index();
    println!(
        "leader commit={ci:?} entry={:?}; follower has {:?}",
        l.log().entry(ci),
        f.log().entry(ci)
    );
    assert!(
        ci == Index(0) || l.log().entry(ci) == f.log().entry(ci),
        "leader committed {ci:?} but no other node holds that entry"
    );
}

/// Leader append error: the entry was already sent, then its (index, term) is reused.
#[test]
fn p06_leader_append_error_reuses_index_and_term() {
    let mut l = node3(0);
    let mut f = node3(1);
    let e = elect(&mut l, 1);
    let mut inbox: Vec<Message> = e
        .into_iter()
        .filter_map(|x| match x {
            Effect::Send { to: NodeId(1), msg } => Some(msg),
            _ => None,
        })
        .collect();
    go(&mut l, open()); // session 2 @2
                        // put A: append fails on the leader, but AppendEntries(A) is already out
    let a = l.step(put(2, 1, b"A"));
    for x in &a {
        match x {
            Effect::Send { to: NodeId(1), msg } => inbox.push(msg.clone()),
            Effect::IoSubmit {
                id,
                op: IoOp::Append { .. },
            } => {
                let r = l.step(Event::IoComplete {
                    id: *id,
                    result: Err(IoError::IoFailed),
                });
                println!("client told: {:?}", replies(&r));
            }
            _ => {}
        }
    }
    // put B succeeds
    let b = go(&mut l, put(2, 2, b"B"));
    inbox.extend(b.into_iter().filter_map(|x| match x {
        Effect::Send { to: NodeId(1), msg } => Some(msg),
        _ => None,
    }));
    // deliver everything to follower 1 and feed acks back until quiet
    let mut to_f = VecDeque::from(inbox);
    let mut steps = 0;
    while let Some(m) = to_f.pop_front() {
        steps += 1;
        if steps > 50 {
            break;
        }
        for x in go(&mut f, msg(0, m)) {
            if let Effect::Send {
                to: NodeId(0),
                msg: m,
            } = x
            {
                for y in go(&mut l, msg(1, m)) {
                    if let Effect::Send { to: NodeId(1), msg } = y {
                        to_f.push_back(msg);
                    }
                }
            }
        }
    }
    println!(
        "leader   commit={:?} k={:?}",
        l.commit_index(),
        l.kv_get(b"k").map(String::from_utf8_lossy)
    );
    println!(
        "follower commit={:?} k={:?}",
        f.commit_index(),
        f.kv_get(b"k").map(String::from_utf8_lossy)
    );
    assert_eq!(
        l.kv_get(b"k"),
        f.kv_get(b"k"),
        "replicas applied different values at the same index"
    );
}

/// Follower append error while overwriting: memory has the new entry, disk still has the old one, node acks.
#[test]
fn p07_follower_append_error_then_ack() {
    let mut n = node3(0);
    let first = n.step(msg(1, ae(1, 0, 0, vec![noop(1), cput(1, 1, 1, b"old")], 0)));
    let mut disk: Vec<u8> = vec![];
    for x in &first {
        if let Effect::IoSubmit {
            op: IoOp::Append { bytes },
            ..
        } = x
        {
            disk.extend(bytes);
        }
    }
    ok_io(&mut n, first);
    // term 2 leader overwrites @2; the Truncate+Entry append fails (disk full)
    let e = n.step(msg(2, ae(2, 1, 1, vec![cput(2, 1, 2, b"new")], 0)));
    let mut seen_meta = false;
    for x in &e {
        if let Effect::IoSubmit { id, op } = x {
            match op {
                IoOp::Append { bytes } if !seen_meta => {
                    seen_meta = true;
                    disk.extend(bytes);
                    n.step(Event::IoComplete {
                        id: *id,
                        result: Ok(()),
                    });
                }
                IoOp::Append { .. } => {
                    n.step(Event::IoComplete {
                        id: *id,
                        result: Err(IoError::IoFailed),
                    });
                }
                IoOp::Fsync | IoOp::Replace { .. } => {
                    n.step(Event::IoComplete {
                        id: *id,
                        result: Ok(()),
                    });
                }
            }
        }
    }
    let hb = go(&mut n, msg(2, ae(2, 2, 2, vec![], 0)));
    println!("acks after failed write: {:?}", acks(&hb));
    let mut after = node3(0);
    after.step(Event::Recover { durable: disk });
    println!(
        "memory @2 = {:?}\ndisk   @2 = {:?}",
        n.log().entry(Index(2)),
        after.log().entry(Index(2))
    );
    assert!(
        !acks(&hb).iter().any(|a| a.1 && a.2 >= 2),
        "acked @2 but disk still holds the old entry"
    );
}

/// Meta append fails, a later unrelated fsync succeeds, node believes the vote is durable.
#[test]
fn p08_failed_meta_append_later_marked_durable() {
    let mut n = node3(0);
    let e = n.step(msg(
        1,
        Message::RequestVote {
            term: Term(5),
            last_log_index: Index(0),
            last_log_term: Term(0),
        },
    ));
    for x in &e {
        if let Effect::IoSubmit {
            id,
            op: IoOp::Append { .. },
        } = x
        {
            n.step(Event::IoComplete {
                id: *id,
                result: Err(IoError::IoFailed),
            });
        }
    }
    go(&mut n, msg(1, ae(5, 0, 0, vec![noop(5)], 0)));
    println!("durable claims {:?}", n.durable());
    assert!(
        n.durable().term < Term(5),
        "no Meta record for term 5 was ever written, yet durable.term = 5"
    );
}

/// A tiny message claims 4 billion entries. It must not allocate for them.
#[test]
fn p09_decode_huge_count() {
    let mut b = vec![3u8];
    b.extend([0u8; 24]);
    b.extend(u32::MAX.to_le_bytes());
    println!("decoding {} bytes", b.len());
    assert!(Message::decode(&b).is_none());
}

/// End to end p03: client is told Ok, then the write disappears after one crash and one dead leader.
#[test]
fn p10_acknowledged_write_is_lost() {
    // f (node 1) holds 3 old durable entries from a term 1 leader
    let mut f = node3(1);
    let mut disk: Vec<u8> = vec![];
    let old = f.step(msg(2, ae(1, 0, 0, vec![noop(1), noop(1), noop(1)], 0)));
    for x in &old {
        if let Effect::IoSubmit {
            op: IoOp::Append { bytes },
            ..
        } = x
        {
            disk.extend(bytes);
        }
    }
    ok_io(&mut f, old);
    // node 0 has only the first entry and becomes leader of term 2
    let mut l = node3(0);
    go(&mut l, msg(2, ae(1, 0, 0, vec![noop(1)], 0)));
    go(
        &mut l,
        Event::TimerFired {
            timer: TIMER_ELECTION,
        },
    );
    let t = l.current_term();
    go(
        &mut l,
        msg(
            2,
            Message::RequestVoteResp {
                term: t,
                granted: true,
            },
        ),
    );
    assert_eq!(l.role(), Role::Leader); // log = [1, noop(2)]
    go(&mut l, open()); // session 3 @3
    go(&mut l, put(3, 7, b"paid")); // @4
    let ents = l.log().batch_from(Index(2), usize::MAX);
    // f receives the entries twice (retransmission); its disk has finished nothing yet
    let _never_completes = f.step(msg(0, ae(t.0, 1, 1, ents.clone(), 0)));
    let e = f.step(msg(0, ae(t.0, 1, 1, ents, 0)));
    let mut told = vec![];
    for x in e {
        if let Effect::Send {
            to: NodeId(0),
            msg: m,
        } = x
        {
            told.extend(replies(&go(&mut l, msg(1, m))));
        }
    }
    println!("client told: {told:?}");
    // f crashes before its fsync; node 0 dies for good; f + node 2 carry on
    let mut f2 = node3(1);
    f2.step(Event::Recover { durable: disk });
    go(
        &mut f2,
        Event::TimerFired {
            timer: TIMER_ELECTION,
        },
    );
    let t = f2.current_term();
    go(
        &mut f2,
        msg(
            2,
            Message::RequestVoteResp {
                term: t,
                granted: true,
            },
        ),
    );
    let last = f2.last_log_index();
    go(
        &mut f2,
        msg(
            2,
            Message::AppendEntriesResp {
                term: t,
                success: true,
                match_index: last,
                round: 0,
                needs_base: None,
            },
        ),
    );
    println!(
        "new leader commit={:?} k={:?}",
        f2.commit_index(),
        f2.kv_get(b"k")
    );
    assert!(
        told.is_empty() || f2.kv_get(b"k").is_some(),
        "client was told Ok, the surviving majority has no such write"
    );
}

/// The follower holds the entry, but its new term is still on the way to disk.
#[test]
fn p12_no_ack_before_the_term_is_on_disk() {
    let mut n = node3(0);
    go(&mut n, msg(1, ae(1, 0, 0, vec![noop(1)], 0)));
    let heartbeat = || msg(2, ae(2, 1, 1, vec![], 0));
    let saving_term = n.step(heartbeat());
    let e = n.step(heartbeat());
    assert!(
        acks(&e).is_empty(),
        "acked term 2 before saving it: {:?}",
        acks(&e)
    );
    let mut late = ok_io(&mut n, saving_term);
    late.extend(ok_io(&mut n, e));
    assert!(acks(&late).contains(&(2, true, 1)), "{:?}", acks(&late));
}

/// Not a pass/fail test: prints the cost of catching up a follower that is N entries behind.
#[test]
fn p11_catch_up_cost() {
    for n in [100u64, 400, 1000] {
        let mut l = node3(0);
        go(
            &mut l,
            msg(
                1,
                ae(
                    1,
                    0,
                    0,
                    (0..n).map(|i| cput(1, 1, i, b"0123456789abcdef")).collect(),
                    0,
                ),
            ),
        );
        let e = elect(&mut l, 1);
        let mut f = node3(2);
        let mut q: VecDeque<Message> = e
            .into_iter()
            .filter_map(|x| match x {
                Effect::Send { to: NodeId(2), msg } => Some(msg),
                _ => None,
            })
            .collect();
        let (mut rt, mut bytes) = (0u64, 0u64);
        while let Some(m) = q.pop_front() {
            rt += 1;
            bytes += m.encode().unwrap().len() as u64;
            for x in go(&mut f, msg(0, m)) {
                if let Effect::Send {
                    to: NodeId(0),
                    msg: m,
                } = x
                {
                    for y in go(&mut l, msg(2, m)) {
                        if let Effect::Send { to: NodeId(2), msg } = y {
                            q.push_back(msg);
                        }
                    }
                }
            }
            if f.last_log_index() == l.last_log_index() {
                break;
            }
        }
        let once: u64 = ae(1, 0, 0, l.log().batch_from(Index(1), usize::MAX), 0)
            .encode()
            .unwrap()
            .len() as u64;
        println!(
            "{n} behind: {rt} round trips, {} KB sent, log itself is {} KB",
            bytes / 1024,
            once / 1024
        );
    }
}
