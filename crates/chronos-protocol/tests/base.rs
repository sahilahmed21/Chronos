//! ADR-0005 sections 5 to 7 on single nodes: the order of the steps, reads from a base, and nodes
//! without a usable one. Whole clusters under faults are in `chronos-sim`.
use chronos_protocol::*;
use std::collections::BTreeMap;

const LEADER: NodeId = NodeId(0);

fn limits() -> Limits {
    Limits {
        build_bytes: 200,
        block_bytes: 40,
        install_bytes: 50,
        ..Limits::default()
    }
}

/// A node with its disk. Every operation succeeds and completes at once unless a test holds it.
struct Host {
    node: Node,
    wal: Vec<u8>,
    new: Vec<u8>,
    named: BTreeMap<Hash, Vec<u8>>,
    /// Stop before this operation, once.
    hold: Option<fn(&Effect) -> bool>,
    held: Vec<Effect>,
    /// Every effect that asks for something durable, in order.
    steps: Vec<&'static str>,
    /// What the hint answers to every name. `None` is a miss.
    hint: Option<Vec<u8>>,
    offered: Vec<(Hash, Vec<u8>)>,
}

struct Files<'a>(&'a mut Vec<u8>, &'a mut BTreeMap<Hash, Vec<u8>>);

impl BaseFiles for Files<'_> {
    fn size(&mut self, root: Hash) -> Result<u64, IoError> {
        let file = self.1.get(&root).ok_or(IoError::IoFailed)?;
        Ok(file.len() as u64)
    }
    fn read(&mut self, root: Hash, offset: u64, len: usize) -> Result<Vec<u8>, IoError> {
        let file = self.1.get(&root).ok_or(IoError::IoFailed)?;
        let bytes = file.get(offset as usize..offset as usize + len);
        Ok(bytes.ok_or(IoError::IoFailed)?.to_vec())
    }
    fn write_new(&mut self, offset: u64, bytes: &[u8]) -> Result<(), IoError> {
        self.0.resize(offset as usize, 0);
        self.0.extend(bytes);
        Ok(())
    }
    fn sync_new(&mut self, root: Hash) -> Result<(), IoError> {
        self.1.insert(root, std::mem::take(self.0));
        Ok(())
    }
}

impl Host {
    fn new(id: u8, n: u8) -> Self {
        let peers = (0..n).filter(|p| *p != id).map(NodeId).collect();
        let mut node = Node::new(NodeId(id), peers);
        node.set_limits(limits());
        let mut host = Self {
            node,
            wal: vec![],
            new: vec![],
            named: BTreeMap::new(),
            hold: None,
            held: vec![],
            steps: vec![],
            hint: None,
            offered: vec![],
        };
        host.restart();
        host
    }

    fn restart(&mut self) -> Vec<Effect> {
        let durable = self.wal.clone();
        self.held.clear();
        self.go(Event::Recover { durable })
    }

    /// Steps the node and performs what it asks. Returns the messages, replies and timers.
    fn go(&mut self, event: Event) -> Vec<Effect> {
        let first = self.node.step(event);
        self.perform(first)
    }

    fn perform(&mut self, first: Vec<Effect>) -> Vec<Effect> {
        let mut out = vec![];
        let mut queue = std::collections::VecDeque::from(first);
        while let Some(effect) = queue.pop_front() {
            if self.hold.is_some_and(|hold| hold(&effect)) {
                self.hold = None;
                self.held.push(effect);
                continue;
            }
            let event = match effect {
                Effect::IoSubmit { id, op } => {
                    match op {
                        IoOp::Append { bytes } => self.wal.extend(bytes),
                        IoOp::Fsync => {}
                        IoOp::Replace { wal } => {
                            self.steps.push("wal");
                            self.wal = wal.encode().unwrap();
                        }
                    }
                    Event::IoComplete { id, result: Ok(()) }
                }
                Effect::BaseSubmit { id, op } => {
                    self.steps.push(match op {
                        BaseOp::Open { .. } => "open",
                        BaseOp::Build(_) => "build",
                        BaseOp::Receive { .. } => "receive",
                        BaseOp::Sync { .. } => "sync",
                        BaseOp::Check { .. } => "check",
                        BaseOp::Read { .. } => "read",
                    });
                    let result = op.run(&mut Files(&mut self.new, &mut self.named));
                    Event::BaseDone { id, result }
                }
                Effect::ReadBlock {
                    read,
                    source: BlockSource::Hint,
                    ..
                } => {
                    let result = self.hint.clone().ok_or(IoError::IoFailed);
                    Event::BlockRead { read, result }
                }
                Effect::OfferHint { name, bytes } => {
                    self.offered.push((name, bytes));
                    continue;
                }
                Effect::ReadBlock {
                    read,
                    root,
                    offset,
                    len,
                    source: BlockSource::Disk,
                    ..
                } => {
                    let mut files = Files(&mut self.new, &mut self.named);
                    let result = files.read(root, offset, len as usize);
                    Event::BlockRead { read, result }
                }
                Effect::DropBases { keep } => {
                    self.steps.push("drop");
                    self.named.retain(|root, _| Some(*root) == keep);
                    self.new.clear();
                    continue;
                }
                Effect::Discard(_) => continue,
                other => {
                    out.push(other);
                    continue;
                }
            };
            queue.extend(self.node.step(event));
        }
        out
    }

    fn release(&mut self) -> Vec<Effect> {
        let held = std::mem::take(&mut self.held);
        self.perform(held)
    }

    fn receive(&mut self, from: NodeId, msg: Message) -> Vec<Effect> {
        self.go(Event::MessageReceived { from, msg })
    }

    fn timer(&mut self, timer: TimerId) -> Vec<Effect> {
        self.go(Event::TimerFired { timer })
    }

    fn client(&mut self, request: u64, cmd: Cmd) -> Vec<Effect> {
        let req = ClientReq {
            client: ClientId(1),
            request: RequestId(request),
            cmd,
        };
        self.go(Event::ClientRequest { req })
    }

    /// Alone in its cluster: request `n` writes `n` to one of ten keys.
    fn put(&mut self, n: u64) -> Vec<Effect> {
        self.client(n, put(SessionId(2), n))
    }

    fn get(&mut self, n: u64) -> Vec<ClientResp> {
        replies(&self.client(0, Cmd::Get { key: key(n) }))
    }

    fn start(&self) -> u64 {
        self.node.log().start().0
    }
}

fn key(n: u64) -> Vec<u8> {
    format!("key{}", n % 10).into_bytes()
}

fn put(session: SessionId, n: u64) -> Cmd {
    let (key, value) = (key(n), n.to_string().into_bytes());
    Cmd::Put {
        session,
        key,
        value,
    }
}

fn ok(n: u64) -> Vec<ClientResp> {
    let value = n.to_string().into_bytes();
    vec![ClientResp::Ok { value }]
}

fn refused(error: ClientError) -> Vec<ClientResp> {
    vec![ClientResp::Err(error)]
}

fn replies(effects: &[Effect]) -> Vec<ClientResp> {
    let resp = |e: &Effect| match e {
        Effect::Reply { resp, .. } => Some(resp.clone()),
        _ => None,
    };
    effects.iter().filter_map(resp).collect()
}

fn messages_to(node: NodeId, effects: &[Effect]) -> Vec<Message> {
    let msg = |e: &Effect| match e {
        Effect::Send { to, msg } if *to == node => Some(msg.clone()),
        _ => None,
    };
    effects.iter().filter_map(msg).collect()
}

fn solo() -> Host {
    let mut host = Host::new(0, 1);
    host.timer(TIMER_ELECTION);
    host.client(0, Cmd::OpenSession);
    host.steps.clear();
    host
}

/// Delivers everything the two say to each other until they are quiet.
fn talk(leader: &mut Host, other: &mut Host, first: Vec<Effect>) {
    let id = other.node.id();
    let mut to_other = messages_to(id, &first);
    for _ in 0..500 {
        if to_other.is_empty() {
            return;
        }
        let mut back = vec![];
        for msg in to_other.drain(..) {
            back.extend(other.receive(LEADER, msg));
        }
        for msg in messages_to(LEADER, &back) {
            to_other.extend(messages_to(id, &leader.receive(id, msg)));
        }
    }
    panic!("they never stop talking");
}

fn beat(leader: &mut Host, other: &mut Host) {
    let sent = leader.timer(TIMER_HEARTBEAT);
    talk(leader, other, sent);
}

/// Node 0 leads three nodes and has cut its log. Node 1 followed all of it, node 2 heard nothing.
fn cluster(writes: u64) -> (Host, Host, Host) {
    let (mut a, mut b, c) = (Host::new(0, 3), Host::new(1, 3), Host::new(2, 3));
    let sent = a.timer(TIMER_ELECTION);
    talk(&mut a, &mut b, sent);
    let sent = a.client(0, Cmd::OpenSession);
    talk(&mut a, &mut b, sent);
    for n in 1..=writes {
        let sent = a.client(n, put(SessionId(2), n));
        talk(&mut a, &mut b, sent);
    }
    beat(&mut a, &mut b);
    assert_eq!(a.node.commit_index(), Index(writes + 2));
    (a, b, c)
}

fn same_place(a: &Host, b: &Host) {
    assert_eq!(a.node.last_applied(), b.node.last_applied());
    assert_eq!(a.node.sessions(), b.node.sessions());
}

#[test]
fn the_log_is_cut_only_after_every_step_before_it() {
    let mut host = solo();
    let holds: [fn(&Effect) -> bool; 4] = [
        |e| matches!(e, Effect::BaseSubmit { .. }),
        |e| {
            matches!(
                e,
                Effect::BaseSubmit {
                    op: BaseOp::Sync { .. },
                    ..
                }
            )
        },
        |e| {
            matches!(
                e,
                Effect::BaseSubmit {
                    op: BaseOp::Check { .. },
                    ..
                }
            )
        },
        |e| {
            matches!(
                e,
                Effect::IoSubmit {
                    op: IoOp::Replace { .. },
                    ..
                }
            )
        },
    ];
    let mut n = 0;
    for hold in holds {
        host.hold = Some(hold);
        host.steps.clear();
        let start = host.start();
        while host.held.is_empty() {
            n += 1;
            assert_eq!(replies(&host.put(n)), ok(n));
        }
        // Reads and writes go on, and nothing is cut or deleted.
        for _ in 0..4 {
            n += 1;
            assert_eq!(replies(&host.put(n)), ok(n));
            assert_eq!(host.get(n), ok(n));
        }
        assert_eq!(host.start(), start);
        assert!(!host.steps.contains(&"drop") && !host.steps.contains(&"wal"));
        host.release();
        assert!(host.start() > start);
        assert_eq!(host.steps, ["build", "sync", "check", "wal", "drop"]);
        assert_eq!(host.named.len(), 1);
    }
    for key in n - 9..=n {
        assert_eq!(host.get(key), ok(key));
    }
    assert!(host.wal.len() < 500);
}

#[test]
fn a_restart_reads_the_base_and_remembers_sessions() {
    let mut host = solo();
    for n in 1..=20 {
        host.put(n);
    }
    let base = host.node.base_ref().unwrap();
    host.restart();
    assert_eq!(host.node.base_ref(), Some(base));
    assert!(host.node.commit_index() >= base.index);
    host.timer(TIMER_ELECTION);
    // A retry of an old request does not run again.
    assert_eq!(replies(&host.client(11, put(SessionId(2), 11))), ok(11));
    assert_eq!(host.get(11), ok(11));
    host.put(21);
    host.client(11, put(SessionId(2), 11));
    assert_eq!(host.get(21), ok(21));
}

#[test]
fn a_failed_build_keeps_the_log_and_is_tried_again_by_the_timer() {
    let mut host = solo();
    host.hold = Some(|e| matches!(e, Effect::BaseSubmit { .. }));
    let mut n = 0;
    while host.held.is_empty() {
        n += 1;
        host.put(n);
    }
    let Some(Effect::BaseSubmit { id, .. }) = host.held.pop() else {
        unreachable!()
    };
    // What it wrote before the disk was full. The next WAL write needs that room.
    host.new = b"part of a base".to_vec();
    let result = Err(BaseError::Io);
    let effects = host.go(Event::BaseDone { id, result });
    assert!(host.new.is_empty());
    let armed = Effect::ArmTimer {
        id: TIMER_BASE_RETRY,
        kind: TimerKind::BaseRetry,
    };
    assert_eq!(effects, [armed]);
    assert_eq!(host.node.counters().base_failures, 1);
    host.steps.clear();
    // Only the timer tries again. At four times the threshold, writes are refused and reads go on.
    loop {
        match replies(&host.put(n + 1)) {
            r if r == refused(ClientError::Busy) => break,
            r => assert_eq!(r, ok(n + 1)),
        }
        n += 1;
        assert!(n < 100);
    }
    assert_eq!(host.start(), 0);
    assert!(host.steps.is_empty());
    assert_eq!(host.get(n), ok(n));
    host.timer(TIMER_BASE_RETRY);
    assert!(host.start() > 0);
    assert_eq!(replies(&host.put(n + 1)), ok(n + 1));
}

/// A node that restarts has a long log and has applied none of it. If one step applied all of it, a
/// leader would send no heartbeat for as long as that takes.
#[test]
fn a_long_log_is_applied_in_steps_and_reads_wait_for_it() {
    let mut host = solo();
    host.node.set_limits(Limits {
        max_batch_bytes: 100,
        ..Limits::default()
    });
    for n in 1..=50 {
        assert_eq!(replies(&host.put(n)), ok(n));
    }
    host.restart();
    host.timer(TIMER_ELECTION);
    assert_eq!(host.get(50), []);
    let (mut answers, mut steps) = (vec![], 0);
    while host.node.last_applied() < host.node.commit_index() {
        let before = host.node.last_applied().0;
        answers.extend(replies(&host.timer(TIMER_APPLY)));
        assert!((1..=3).contains(&(host.node.last_applied().0 - before)));
        steps += 1;
    }
    assert!(steps > 10);
    assert_eq!(answers, ok(50));
    assert_eq!(host.timer(TIMER_APPLY), []);
}

/// The block was asked for, then the base changed. The answer must come from the new one.
#[test]
fn a_read_starts_again_if_the_base_changes_under_it() {
    let mut host = solo();
    host.put(1);
    for n in 10..=20 {
        host.put(n * 10);
    }
    assert!(host.start() > 0 && host.node.kv_get(&key(1)).is_none());
    host.hold = Some(|e| matches!(e, Effect::ReadBlock { .. }));
    assert_eq!(host.get(1), []);
    let old = host.node.base_ref();
    // The key is written, frozen and moved into the next base before the block arrives.
    host.put(201);
    for n in 21..=40 {
        host.put(n * 10);
    }
    assert!(host.node.kv_get(&key(1)).is_none());
    assert_ne!(host.node.base_ref(), old);
    assert_eq!(replies(&host.release()), ok(201));
    assert_eq!(host.node.counters().disk_misses, 0);
}

#[test]
fn a_leader_that_finds_damage_steps_down_and_does_not_campaign() {
    let mut host = solo();
    for n in 1..=20 {
        host.put(n);
    }
    let old = (1..=20).find(|n| host.node.kv_get(&key(*n)).is_none());
    let damaged = host.named.values_mut().next().unwrap();
    for byte in damaged.iter_mut() {
        *byte ^= 0x55;
    }
    // The first read finds the damage. Another one that waits is refused with it.
    assert_eq!(host.get(old.unwrap()), refused(ClientError::NotLeader));
    assert_eq!(host.node.role(), Role::Follower);
    assert_eq!(host.node.counters().disk_misses, 1);
    let term = host.node.current_term();
    for restarted in [false, true] {
        if restarted {
            host.restart();
        }
        let effects = host.timer(TIMER_ELECTION);
        assert!(matches!(effects[..], [Effect::ArmTimer { .. }]));
        assert_eq!(host.node.role(), Role::Follower);
        assert_eq!(host.node.current_term(), term);
    }
    // It still votes, and says what it needs.
    let mut other = Host::new(1, 3);
    other.wal = host.wal.clone();
    other.restart();
    let vote = Message::RequestVote {
        term: Term(9),
        last_log_index: Index(99),
        last_log_term: Term(8),
    };
    let sent = messages_to(LEADER, &other.receive(LEADER, vote));
    assert!(matches!(
        sent[..],
        [Message::RequestVoteResp { granted: true, .. }]
    ));
    let append = Message::AppendEntries {
        term: Term(9),
        prev_index: Index(98),
        prev_term: Term(8),
        entries: vec![],
        leader_commit: Index(0),
        round: 5,
    };
    let sent = messages_to(LEADER, &other.receive(LEADER, append));
    let Message::AppendEntriesResp {
        round, needs_base, ..
    } = sent[0]
    else {
        panic!("{sent:?}");
    };
    assert_eq!((round, needs_base.unwrap().0), (5, other.start()));
}

#[test]
fn a_follower_behind_the_cut_gets_the_base_and_the_rest_of_the_log() {
    let (mut a, _, mut c) = cluster(30);
    assert!(a.start() > 0);
    beat(&mut a, &mut c);
    // The last pieces and entries follow the next heartbeat.
    beat(&mut a, &mut c);
    beat(&mut a, &mut c);
    same_place(&a, &c);
    assert_eq!(c.node.base_ref(), a.node.base_ref());
    assert_eq!(c.named, a.named);
    assert_eq!(c.node.counters().bases_received, 1);
    let at = c.steps.iter().position(|s| *s == "sync").unwrap();
    assert!(c.steps[..at].iter().filter(|s| **s == "receive").count() > 3);
    assert_eq!(c.steps[at..], ["sync", "check", "wal", "drop"]);
    c.restart();
    assert_eq!(c.node.base_ref(), a.node.base_ref());
    assert_eq!(c.node.last_log_index(), a.node.last_log_index());
}

/// Every piece twice, and the previous one once more after it.
#[test]
fn repeated_and_late_pieces_do_no_harm() {
    let (mut a, _, mut c) = cluster(30);
    let mut last: Option<Message> = None;
    for _ in 0..6 {
        let mut to_c = messages_to(NodeId(2), &a.timer(TIMER_HEARTBEAT));
        for _ in 0..200 {
            let Some(msg) = to_c.pop() else { break };
            let mut back = vec![];
            for msg in [Some(msg.clone()), Some(msg.clone()), last.replace(msg)] {
                back.extend(msg.map(|m| c.receive(LEADER, m)).unwrap_or_default());
            }
            for msg in messages_to(LEADER, &back) {
                to_c.extend(messages_to(NodeId(2), &a.receive(NodeId(2), msg)));
            }
        }
    }
    same_place(&a, &c);
    assert_eq!(c.named, a.named);
    assert_eq!(c.node.counters().bases_received, 1);
    assert_eq!(c.node.counters().base_failures, 0);
}

/// Node 1 takes over while node 2 has half of node 0's base.
#[test]
fn a_new_leader_starts_the_transfer_again() {
    let (mut a, mut b, mut c) = cluster(30);
    let mut to_c = messages_to(NodeId(2), &a.timer(TIMER_HEARTBEAT));
    while c.steps.iter().filter(|s| **s == "receive").count() < 3 {
        let msg = to_c.pop().unwrap();
        for msg in messages_to(LEADER, &c.receive(LEADER, msg)) {
            to_c.extend(messages_to(NodeId(2), &a.receive(NodeId(2), msg)));
        }
    }
    // Swap names so that `talk` can be used: node 1 leads now.
    let mut asked = b.timer(TIMER_ELECTION);
    let lead = NodeId(1);
    for _ in 0..200 {
        let mut back = vec![];
        for msg in messages_to(NodeId(2), &asked) {
            back.extend(c.receive(lead, msg));
        }
        asked.clear();
        for msg in messages_to(lead, &back) {
            asked.extend(b.receive(NodeId(2), msg));
        }
        if asked.is_empty() {
            asked = b.timer(TIMER_HEARTBEAT);
        }
    }
    assert_eq!(b.node.role(), Role::Leader);
    same_place(&b, &c);
    assert_eq!(c.named, b.named);
}

/// The follower lost a base that is newer than the leader's own.
#[test]
fn a_leader_with_an_older_base_builds_one_at_once() {
    let (mut a, mut b, _) = cluster(12);
    a.node.set_limits(Limits {
        build_bytes: 1 << 20,
        ..limits()
    });
    for n in 13..=30 {
        let sent = a.client(n, put(SessionId(2), n));
        talk(&mut a, &mut b, sent);
    }
    beat(&mut a, &mut b);
    let lost = b.node.base_ref().unwrap();
    assert!(lost.index > a.node.base_ref().unwrap().index);
    b.named.clear();
    b.restart();
    for _ in 0..4 {
        beat(&mut a, &mut b);
    }
    assert!(a.node.base_ref().unwrap().index >= lost.index);
    assert_eq!(b.node.base_ref(), a.node.base_ref());
    same_place(&a, &b);
}

#[test]
fn a_base_older_than_what_the_node_has_is_not_taken() {
    let (mut a, mut b, _) = cluster(30);
    let base = a.node.base_ref().unwrap();
    let before = (b.node.base_ref(), b.node.commit_index(), b.wal.clone());
    let msg = Message::InstallBase {
        term: a.node.current_term(),
        index: base.index,
        base_term: base.term,
        root: base.root,
        total: 90,
        offset: 0,
        bytes: vec![0; 90],
    };
    let sent = messages_to(LEADER, &b.receive(LEADER, msg));
    let done = Message::InstallBaseResp {
        term: a.node.current_term(),
        root: base.root,
        received: 90,
    };
    assert_eq!(sent, [done]);
    let after = (b.node.base_ref(), b.node.commit_index(), b.wal.clone());
    assert_eq!(after, before);
    beat(&mut a, &mut b);
    same_place(&a, &b);
}

/// The pieces add up to `total`, but the file is not what the root says.
#[test]
fn a_received_file_that_does_not_match_is_thrown_away() {
    let (a, _, mut c) = cluster(30);
    let base = a.node.base_ref().unwrap();
    let file = a.named[&base.root].clone();
    for at in [0, file.len() / 2, file.len() - 9, file.len() - 1] {
        let mut bytes = file.clone();
        bytes[at] ^= 1;
        let failures = c.node.counters().base_failures;
        c.receive(
            LEADER,
            Message::InstallBase {
                term: a.node.current_term(),
                index: base.index,
                base_term: base.term,
                root: base.root,
                total: bytes.len() as u64,
                offset: 0,
                bytes,
            },
        );
        assert_eq!(c.node.counters().base_failures, failures + 1);
        assert_eq!((c.node.base_ref(), c.start()), (None, 0));
    }
}

/// One rejection is enough, however many entries are missing or differ.
#[test]
fn a_rejection_says_where_to_go_on() {
    let mut node = Host::new(1, 3);
    let noop = |term| LogEntry {
        term: Term(term),
        payload: LogPayload::NoOp,
    };
    let append = |term, prev: (u64, u64), entries| Message::AppendEntries {
        term: Term(term),
        prev_index: Index(prev.0),
        prev_term: Term(prev.1),
        entries,
        leader_commit: Index(0),
        round: 1,
    };
    let entries = [1, 1, 2, 2, 2, 2].map(noop).to_vec();
    node.receive(LEADER, append(2, (0, 0), entries));
    let mut hint = |prev| {
        let sent = messages_to(LEADER, &node.receive(LEADER, append(3, prev, vec![])));
        match sent[..] {
            [Message::AppendEntriesResp {
                success: false,
                match_index,
                ..
            }] => match_index.0,
            _ => panic!("{sent:?}"),
        }
    };
    assert_eq!(hint((50, 3)), 6);
    assert_eq!(hint((6, 3)), 2);
}

fn noops(term: u64, n: usize) -> Vec<LogEntry> {
    let entry = LogEntry {
        term: Term(term),
        payload: LogPayload::NoOp,
    };
    vec![entry; n]
}

fn append(term: u64, prev: (u64, u64), entries: Vec<LogEntry>) -> Message {
    Message::AppendEntries {
        term: Term(term),
        prev_index: Index(prev.0),
        prev_term: Term(prev.1),
        entries,
        leader_commit: Index(0),
        round: 1,
    }
}

fn acked(effects: &[Effect]) -> Vec<u64> {
    let ack = |msg| match msg {
        Message::AppendEntriesResp {
            success: true,
            match_index,
            ..
        } => Some(match_index.0),
        _ => None,
    };
    let sent = messages_to(LEADER, effects);
    sent.into_iter().filter_map(ack).collect()
}

/// The base of `a` as one piece, sent in `term`.
fn whole_base(a: &Host, term: u64) -> Message {
    let base = a.node.base_ref().unwrap();
    let bytes = a.named[&base.root].clone();
    Message::InstallBase {
        term: Term(term),
        index: base.index,
        base_term: base.term,
        root: base.root,
        total: bytes.len() as u64,
        offset: 0,
        bytes,
    }
}

const IS_FSYNC: fn(&Effect) -> bool = |e| {
    matches!(
        e,
        Effect::IoSubmit {
            op: IoOp::Fsync,
            ..
        }
    )
};
const IS_REPLACE: fn(&Effect) -> bool = |e| {
    matches!(
        e,
        Effect::IoSubmit {
            op: IoOp::Replace { .. },
            ..
        }
    )
};

/// Node 2 holds entries of a dead term that go past the base. None of them counts as durable for
/// the entries that take their place, not even when their own fsync completes late.
#[test]
fn an_installed_base_voids_what_was_durable_after_it() {
    let (a, _, mut c) = cluster(30);
    let base = a.node.base_ref().unwrap().index.0;
    let old = noops(7, base as usize + 5);
    c.receive(LEADER, append(7, (0, 0), old));
    c.hold = Some(IS_FSYNC);
    c.receive(LEADER, append(7, (base + 5, 7), noops(7, 1)));
    let late_fsync = c.held.pop().unwrap();

    c.receive(LEADER, whole_base(&a, 8));
    assert_eq!((c.start(), c.node.last_log_index().0), (base, base));
    c.hold = Some(IS_FSYNC);
    let next = append(8, (base, 1), noops(8, 6));
    assert_eq!(acked(&c.receive(LEADER, next)), []);
    // Everything there, nothing new. Only the base is durable so far.
    let empty = append(8, (base + 6, 8), vec![]);
    c.hold = Some(IS_FSYNC);
    assert_eq!(acked(&c.receive(LEADER, empty.clone())), []);
    c.hold = None;
    c.perform(vec![late_fsync]);
    c.hold = Some(IS_FSYNC);
    assert_eq!(acked(&c.receive(LEADER, empty)), []);
    c.hold = None;
    assert!(acked(&c.release()).contains(&(base + 6)));
}

/// Until the new WAL is there, the log in memory is the old one and must not grow.
#[test]
fn nothing_is_appended_while_a_received_base_replaces_the_wal() {
    let (a, _, mut c) = cluster(30);
    c.receive(LEADER, append(1, (0, 0), noops(1, 1)));
    c.hold = Some(IS_REPLACE);
    c.receive(LEADER, whole_base(&a, 1));
    assert_eq!(c.held.len(), 1);
    assert_eq!(c.receive(LEADER, append(1, (1, 1), noops(1, 2))), []);
    let term = c.node.current_term();
    c.timer(TIMER_ELECTION);
    assert_eq!(
        (c.node.role(), c.node.current_term()),
        (Role::Follower, term)
    );
    c.release();
    let last = c.node.last_log_index();
    assert_eq!(last, a.node.base_ref().unwrap().index);
    c.restart();
    assert_eq!(c.node.last_log_index(), last);
    c.timer(TIMER_ELECTION);
    assert_eq!(c.node.role(), Role::Candidate);
}

/// It would leave a hole between that base and the log.
#[test]
fn a_damaged_node_refuses_a_base_from_before_its_log() {
    let (mut a, _, _) = cluster(12);
    let old = whole_base(&a, 5);
    for n in 13..=40 {
        // Node 1 is not needed: node 2 acknowledges everything.
        let sent = a.client(n, put(SessionId(2), n));
        for msg in messages_to(NodeId(1), &sent) {
            let Message::AppendEntries {
                prev_index,
                entries,
                round,
                ..
            } = msg
            else {
                continue;
            };
            let answer = Message::AppendEntriesResp {
                term: a.node.current_term(),
                success: true,
                match_index: Index(prev_index.0 + entries.len() as u64),
                round,
                needs_base: None,
            };
            a.receive(NodeId(1), answer);
        }
    }
    let base = a.node.base_ref();
    a.named.clear();
    a.restart();
    assert_eq!(a.node.counters().disk_misses, 1);
    let wal = a.wal.clone();
    a.receive(NodeId(1), old);
    assert_eq!(a.node.base_ref(), base);
    assert!(a.named.is_empty() && a.wal.starts_with(&wal));
}

/// How often node 0 offered its base from the start, and whether node 2 got it, while node 0 takes
/// one write after every message to node 2.
fn transfer_under_load(writes: u64) -> (usize, bool) {
    let (mut a, mut b, mut c) = cluster(30);
    let mut n = 30;
    let mut starts = 0;
    let mut to_c = messages_to(NodeId(2), &a.timer(TIMER_HEARTBEAT));
    while c.node.base_ref().is_none() && n < 30 + writes {
        let mut back = vec![];
        for msg in to_c.drain(..) {
            starts += usize::from(matches!(msg, Message::InstallBase { offset: 0, .. }));
            back.extend(c.receive(LEADER, msg));
        }
        for msg in messages_to(LEADER, &back) {
            to_c.extend(messages_to(NodeId(2), &a.receive(NodeId(2), msg)));
        }
        n += 1;
        let sent = a.client(n, put(SessionId(2), n));
        to_c.extend(messages_to(NodeId(2), &sent));
        talk(&mut a, &mut b, sent);
        if to_c.is_empty() {
            to_c = messages_to(NodeId(2), &a.timer(TIMER_HEARTBEAT));
        }
    }
    (starts, c.node.base_ref().is_some())
}

/// Each write is a third of what starts a build, so without a pause every base is replaced before
/// the follower has it.
#[test]
fn writes_do_not_starve_a_transfer() {
    let (starts, received) = transfer_under_load(200);
    assert!(received, "started {starts} times");
}

/// Node 2 took one piece and fell silent.
#[test]
fn a_stalled_transfer_does_not_hold_a_build_back() {
    let (mut a, mut b, mut c) = cluster(30);
    let first = messages_to(NodeId(2), &a.timer(TIMER_HEARTBEAT));
    for msg in first {
        for msg in messages_to(LEADER, &c.receive(LEADER, msg)) {
            a.receive(NodeId(2), msg);
        }
    }
    let built = a.node.counters().bases_built;
    let mut n = 30;
    let mut held = 0;
    while a.node.counters().bases_built == built {
        n += 1;
        let sent = a.client(n, put(SessionId(2), n));
        talk(&mut a, &mut b, sent);
        held = n - 30;
        assert!(held < 100);
        if held == 8 {
            // Still below twice the threshold.
            assert_eq!(a.node.counters().bases_built, built, "did not wait");
            for _ in 0..4 {
                beat(&mut a, &mut b);
            }
            assert_eq!(a.node.counters().bases_built, built + 1);
        }
    }
    assert_eq!(held, 8);
}

/// Alone in its cluster, with key 1 only in the base, and the block that holds it.
fn solo_with_a_block() -> (Host, Vec<u8>) {
    let mut host = solo();
    host.put(1);
    for n in 10..=20 {
        host.put(n * 10);
    }
    assert!(host.node.kv_get(&key(1)).is_none());
    assert_eq!(host.get(1), ok(1));
    let (name, block) = host.offered.pop().unwrap();
    assert_eq!(Hash(sha256::sha256(&block)), name);
    (host, block)
}

#[test]
fn a_hint_is_used_only_if_its_bytes_match_the_name() {
    let (mut host, block) = solo_with_a_block();
    let before = host.node.counters();
    assert_eq!((before.hint_absent, before.disk_reads), (1, 1));

    host.hint = Some(block.clone());
    assert_eq!(host.get(1), ok(1));
    let after = host.node.counters();
    assert_eq!((after.hint_reads, after.disk_reads), (1, 1));

    let mut flipped = block.clone();
    flipped[0] ^= 1;
    let cut = block[..block.len() - 1].to_vec();
    let longer = [&block[..], &[0]].concat();
    for (i, wrong) in [flipped, cut, longer, vec![]].into_iter().enumerate() {
        host.hint = Some(wrong);
        assert_eq!(host.get(1), ok(1));
        let after = host.node.counters();
        let refused = i as u64 + 1;
        assert_eq!(
            (after.hint_refused, after.disk_reads),
            (refused, 1 + refused)
        );
        assert_eq!((after.hint_reads, after.disk_misses), (1, 0));
    }
    assert_eq!(host.node.role(), Role::Leader);
}

/// The hint takes the question and says nothing until long after the heartbeat gave up on it.
#[test]
fn a_silent_hint_costs_one_heartbeat_and_its_late_answer_nothing() {
    let (mut host, block) = solo_with_a_block();
    host.hold = Some(|e| matches!(e, Effect::ReadBlock { .. }));
    assert_eq!(host.get(1), []);
    let Some(Effect::ReadBlock { read, .. }) = host.held.pop() else {
        unreachable!()
    };
    let sent = host.timer(TIMER_HEARTBEAT);
    assert_eq!(replies(&sent), ok(1));
    let after = host.node.counters();
    assert_eq!((after.hint_absent, after.disk_reads), (2, 2));
    for result in [Ok(block), Ok(vec![1, 2, 3]), Err(IoError::IoFailed)] {
        assert_eq!(host.go(Event::BlockRead { read, result }), []);
    }
    assert_eq!(host.node.counters(), after);
}
