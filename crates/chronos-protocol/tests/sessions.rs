//! ADR-0005 section 3, through `step`: a long run holds constant session memory.
use chronos_protocol::*;
use std::collections::VecDeque;

/// Steps a one-node cluster, completes its I/O, and returns the only reply.
fn ask(node: &mut Node, request: u64, cmd: Cmd) -> ClientResp {
    let req = ClientReq {
        client: ClientId(1),
        request: RequestId(request),
        cmd,
    };
    let mut replies = go(node, Event::ClientRequest { req });
    assert_eq!(replies.len(), 1);
    replies.remove(0)
}

fn go(node: &mut Node, event: Event) -> Vec<ClientResp> {
    let mut replies = vec![];
    let mut queue = VecDeque::from(node.step(event));
    while let Some(effect) = queue.pop_front() {
        match effect {
            Effect::IoSubmit { id, .. } => {
                queue.extend(node.step(Event::IoComplete { id, result: Ok(()) }));
            }
            Effect::Reply { resp, .. } => replies.push(resp),
            _ => {}
        }
    }
    replies
}

fn elect(node: &mut Node) {
    let timer = TIMER_ELECTION;
    go(node, Event::TimerFired { timer });
    assert_eq!(node.role(), Role::Leader);
}

fn open(node: &mut Node) -> SessionId {
    match ask(node, 0, Cmd::OpenSession) {
        ClientResp::Session { id } => id,
        other => panic!("{other:?}"),
    }
}

fn put(node: &mut Node, session: SessionId, number: u64) -> ClientResp {
    let cmd = Cmd::Put {
        session,
        key: b"k".to_vec(),
        value: number.to_le_bytes().to_vec(),
    };
    ask(node, number, cmd)
}

#[test]
fn a_long_run_keeps_only_the_most_recently_used_sessions() {
    let mut node = Node::new(NodeId(0), Vec::new());
    elect(&mut node);
    let max = Limits::default().max_sessions;
    assert_eq!(max, 10_000);

    let busy = open(&mut node);
    let idle = open(&mut node);
    for number in 1..=3 * max as u64 {
        let id = open(&mut node);
        assert_eq!(id.0, node.last_log_index().0);
        assert!(matches!(
            put(&mut node, busy, number),
            ClientResp::Ok { .. }
        ));
        assert!(node.sessions().len() <= max);
    }
    assert_eq!(node.sessions().len(), max);
    assert!(node.sessions().contains_key(&busy));
    let expired = ClientResp::Err(ClientError::Expired);
    assert_eq!(put(&mut node, idle, 1), expired);
}

/// The log alone decides, so a node that replays it ends with the same sessions.
#[test]
fn a_restarted_node_rebuilds_the_same_sessions() {
    let mut node = Node::new(NodeId(0), Vec::new());
    node.set_limits(Limits {
        max_sessions: 3,
        ..Limits::default()
    });
    elect(&mut node);
    let mut ids = vec![];
    for number in 1..=40 {
        if number % 4 == 1 {
            ids.push(open(&mut node));
        }
        put(&mut node, ids[ids.len() / 2], number);
    }
    let before = node.sessions().clone();
    assert_eq!(before.len(), 3);
    let entries = node.log().batch_from(Index(1), usize::MAX);
    let durable = entries
        .into_iter()
        .flat_map(|e| encode_record(&WalRecord::Entry(e)).unwrap())
        .collect();
    node.step(Event::Recover { durable });
    assert!(node.sessions().is_empty());
    elect(&mut node);
    assert_eq!(*node.sessions(), before);
}
