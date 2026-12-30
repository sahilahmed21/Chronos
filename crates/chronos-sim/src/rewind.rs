//! Runs a recorded live cluster again, all nodes together (ADR-0007).
//!
//! Every step is taken as it was recorded, until the code acts differently from the code that was
//! recorded, or until a message that is to come late. From there on the recording cannot say what
//! happens, so the rest is simulated: the clients, the crashes and the restarts come when they
//! came, and the network, the disks and the timers behave as they did at that moment.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};

use chronos_protocol::recording::{
    digest_of_bytes, digest_of_entry, read_framed, Header, Input, Notes, Step,
};
use chronos_protocol::{
    BaseError, BaseFiles, BaseOut, BlockSource, ClientError, ClientId, ClientReq, ClientResp, Cmd,
    Effect, Event, Hash, IoError, IoId, IoOp, Limits, LogPayload, Message, Mutant, Node, NodeId,
    PersistCookie, RequestId, Role, SessionId, Term, TimerId, TimerKind, Timestamp, TIMER_APPLY,
    TIMER_BASE_RETRY, TIMER_ELECTION, TIMER_HEARTBEAT,
};

use crate::bases::SimBases;
use crate::check::NodeSnap;
use crate::model::Model;
use crate::net::rpc_kind;
use crate::timeline::{answer, quote, Timeline};

const BUNDLE: &[u8; 4] = b"CRB1";
/// What the recording did longer ago than this says nothing about now. Microseconds, like all
/// times here.
const RELEVANT: u64 = 1_000_000;
const TIMERS: [TimerId; 4] = [
    TIMER_ELECTION,
    TIMER_HEARTBEAT,
    TIMER_BASE_RETRY,
    TIMER_APPLY,
];

/// Recordings of several processes in one file.
pub fn bundle(processes: &[Vec<u8>]) -> Vec<u8> {
    let mut out = BUNDLE.to_vec();
    for process in processes {
        out.extend((process.len() as u64).to_le_bytes());
        out.extend(process);
    }
    out
}

pub fn unbundle(bytes: &[u8]) -> Option<Vec<&[u8]>> {
    let mut rest = bytes.strip_prefix(BUNDLE)?;
    let mut processes = Vec::new();
    while !rest.is_empty() {
        let (len, after) = rest.split_first_chunk()?;
        let (process, after) =
            after.split_at_checked(usize::try_from(u64::from_le_bytes(*len)).ok()?)?;
        processes.push(process);
        rest = after;
    }
    Some(processes)
}

/// One step of one node, in the order of the whole cluster.
struct Taken {
    /// Since the first process started. Never before the step that sent what arrives here.
    at: u64,
    node: usize,
    life: usize,
    input: Input,
    notes: Notes,
    /// Its messages have the numbers from here on.
    first_sent: usize,
    /// The number of the message that arrives.
    message: Option<usize>,
    /// The process ended after this.
    last: bool,
}

/// What came of one piece of work: when it was asked for, and how long it took.
#[derive(Clone, Copy)]
struct Fate<E> {
    asked: u64,
    result: Result<u64, E>,
}

type Fates<E> = Vec<Fate<E>>;

fn nearest<E: Copy>(fates: Option<&Fates<E>>, at: u64) -> Option<Result<u64, E>> {
    let fates = fates?;
    let after = fates.partition_point(|f| f.asked <= at);
    let near = [after.checked_sub(1), Some(after)];
    let near = near.into_iter().flatten().filter_map(|i| fates.get(i));
    let best = near.min_by_key(|f| f.asked.abs_diff(at))?;
    (best.asked.abs_diff(at) <= RELEVANT).then_some(best.result)
}

pub struct Recording {
    headers: Vec<Header>,
    steps: Vec<Taken>,
    nodes: usize,
    end: u64,
    /// What the recording lacks, if it had to be cut short for that.
    pub gap: Option<String>,
    links: BTreeMap<(usize, usize), Fates<()>>,
    wal: BTreeMap<usize, Fates<IoError>>,
    bases: BTreeMap<usize, Fates<BaseError>>,
    hints: BTreeMap<usize, Fates<IoError>>,
    blocks: BTreeMap<usize, Fates<IoError>>,
    /// How long after it was armed each timer ran out, or for how long it did not until it was
    /// armed again or cancelled.
    timers: BTreeMap<(usize, TimerId), Fates<u64>>,
    /// Which messages arrived.
    arrived: Vec<bool>,
    /// Whose messages have the numbers from here on.
    senders: Vec<(usize, usize)>,
    sessions: BTreeMap<(usize, ClientId, RequestId), SessionId>,
    /// Numbers for the client connections of all processes.
    clients: BTreeMap<(usize, ClientId), u64>,
}

impl Recording {
    /// `processes` are whole recordings of one process each, in any order.
    pub fn read(processes: &[&[u8]]) -> Result<Self, String> {
        let mut lives = Vec::new();
        for bytes in processes {
            let mut pos = 0;
            // Killed before it did anything.
            let Some(header) = read_framed(bytes, &mut pos) else {
                continue;
            };
            let header = Header::decode(header).ok_or("not a recording of a Chronos node")?;
            let mut steps = Vec::new();
            while let Some(step) = read_framed(bytes, &mut pos) {
                let n = steps.len();
                let step = Step::decode(step)
                    .ok_or_else(|| format!("node {}: step {n} cannot be read", header.node.0))?;
                steps.push(step);
            }
            let starts = matches!(steps.first().map(|s| &s.input), Some(Input::Recover { .. }));
            if starts {
                lives.push((header, steps));
            }
        }
        if lives.is_empty() {
            return Err("there is no recording here".into());
        }
        lives.sort_by_key(|(header, _)| (header.node, header.started));
        let first = lives.iter().map(|(h, _)| h.started).min().unwrap_or(0);
        // Also those that were not recorded.
        let known = lives
            .iter()
            .flat_map(|(h, _)| h.peers.iter().chain([&h.node]));
        let nodes = known.map(|id| usize::from(id.0) + 1).max().unwrap_or(0);
        let mut headers = Vec::new();
        let mut lanes: Vec<VecDeque<Taken>> = (0..nodes).map(|_| VecDeque::new()).collect();
        let mut sent = Vec::new();
        let mut senders = Vec::new();
        let mut unmatched: BTreeMap<(usize, usize, u64), VecDeque<usize>> = BTreeMap::new();
        for (life, (header, steps)) in lives.into_iter().enumerate() {
            let node = usize::from(header.node.0);
            senders.push((sent.len(), node));
            for step in steps {
                let at = header.started - first + step.at;
                let first_sent = sent.len();
                for (to, digest) in &step.notes.sent {
                    let link = (node, usize::from(to.0), *digest);
                    unmatched.entry(link).or_default().push_back(sent.len());
                    sent.push(at);
                }
                let (input, notes) = (step.input, step.notes);
                let (message, last) = (None, false);
                lanes[node].push_back(Taken {
                    at,
                    node,
                    life,
                    input,
                    notes,
                    first_sent,
                    message,
                    last,
                });
            }
            headers.push(header);
        }

        // Which message is which. Those that are alike are the same to the node that gets one.
        let mut arrived = vec![false; sent.len()];
        for step in lanes.iter_mut().flatten() {
            if let Input::Message { from, digest } = &step.input {
                let link = (usize::from(from.0), step.node, *digest);
                step.message = unmatched.get_mut(&link).and_then(|alike| {
                    let before = alike.partition_point(|n| sent[*n] <= step.at);
                    alike.remove(before.saturating_sub(1))
                });
                if let Some(n) = step.message {
                    arrived[n] = true;
                }
            }
        }
        let mut recording = Self {
            headers,
            steps: Vec::new(),
            nodes,
            end: 0,
            gap: None,
            links: BTreeMap::new(),
            wal: BTreeMap::new(),
            bases: BTreeMap::new(),
            hints: BTreeMap::new(),
            blocks: BTreeMap::new(),
            timers: BTreeMap::new(),
            arrived,
            senders,
            sessions: BTreeMap::new(),
            clients: BTreeMap::new(),
        };
        recording.join(lanes, sent.len())?;
        recording.learn();
        Ok(recording)
    }

    /// Puts the steps of all nodes into one order: by the clocks, but nothing arrives before it was
    /// sent, whatever the clocks say.
    fn join(&mut self, mut lanes: Vec<VecDeque<Taken>>, messages: usize) -> Result<(), String> {
        let mut is_sent = vec![false; messages];
        let mut waiting: BTreeMap<usize, usize> = BTreeMap::new();
        let mut ready = BinaryHeap::new();
        for (node, lane) in lanes.iter().enumerate() {
            ready.extend(lane.front().map(|step| Reverse((step.at, node))));
        }
        while let Some(Reverse((at, node))) = ready.pop() {
            let Some(mut step) = lanes[node].pop_front() else {
                continue;
            };
            if let (Input::Message { from, .. }, None) = (&step.input, step.message) {
                self.gap = Some(format!(
                    "node {node} got a message at {} ms that no recording of node {} contains",
                    at / 1000,
                    from.0
                ));
                break;
            }
            step.at = at;
            let sends = step.first_sent..step.first_sent + step.notes.sent.len();
            is_sent[sends.clone()].fill(true);
            for n in sends {
                let to = waiting.remove(&n);
                ready.extend(to.map(|to| Reverse((at.max(lanes[to][0].at), to))));
            }
            if let Some(next) = lanes[node].front() {
                step.last = next.life != step.life;
                match next.message {
                    Some(n) if !is_sent[n] => {
                        waiting.insert(n, node);
                    }
                    _ => ready.push(Reverse((at.max(next.at), node))),
                }
            }
            self.steps.push(step);
        }
        if self.gap.is_none() && !waiting.is_empty() {
            return Err("the steps have no order: messages arrive before they are sent".into());
        }
        self.end = self.steps.last().map_or(0, |step| step.at);
        // Without a later process to show it, silence shows that a node was gone.
        for node in 0..self.nodes {
            let last = self.steps.iter_mut().rev().find(|step| step.node == node);
            if let Some(last) = last {
                last.last = last.at + 2 * self.headers[last.life].election < self.end;
            }
        }
        Ok(())
    }

    fn learn(&mut self) {
        let mut armed: BTreeMap<(usize, TimerId), u64> = BTreeMap::new();
        let mut sent = BTreeMap::new();
        for step in &self.steps {
            for (n, (to, _)) in (step.first_sent..).zip(&step.notes.sent) {
                let link = self
                    .links
                    .entry((step.node, usize::from(to.0)))
                    .or_default();
                sent.insert(n, link.len());
                link.push(Fate {
                    asked: step.at,
                    result: Err(()),
                });
            }
            for (client, request, session) in &step.notes.opened {
                self.sessions
                    .insert((step.life, *client, *request), *session);
            }
            let at = step.at;
            match &step.input {
                Input::Message { from, .. } => {
                    let link = self.links.get_mut(&(usize::from(from.0), step.node));
                    let n = step.message.and_then(|n| sent.get(&n));
                    if let Some(fate) = link.zip(n).and_then(|(link, n)| link.get_mut(*n)) {
                        fate.result = Ok(at - fate.asked);
                    }
                }
                Input::Io { took, result, .. } => {
                    let fate = Fate {
                        asked: at.saturating_sub(*took),
                        result: result.map(|()| *took),
                    };
                    self.wal.entry(step.node).or_default().push(fate);
                }
                Input::Base { took, result, .. } => {
                    let fate = Fate {
                        asked: at.saturating_sub(*took),
                        result: result.map(|()| *took),
                    };
                    self.bases.entry(step.node).or_default().push(fate);
                }
                Input::Block { took, result, .. } => {
                    let all = if *took == 0 {
                        &mut self.hints
                    } else {
                        &mut self.blocks
                    };
                    let fate = Fate {
                        asked: at.saturating_sub(*took),
                        result: result.map(|_| *took),
                    };
                    all.entry(step.node).or_default().push(fate);
                }
                Input::Timer(id) => {
                    if let Some(asked) = armed.remove(&(step.node, *id)) {
                        let fate = Fate {
                            asked,
                            result: Ok(at - asked),
                        };
                        self.timers.entry((step.node, *id)).or_default().push(fate);
                    }
                }
                Input::Request(req) => {
                    let n = self.clients.len() as u64 + 1;
                    self.clients.entry((step.life, req.client)).or_insert(n);
                }
                Input::Recover { .. } => {}
            }
            for id in TIMERS {
                let timer = (step.node, id);
                let (arms, cancels) = (step.notes.armed(id), step.notes.cancelled(id));
                if arms || cancels || step.last {
                    if let Some(asked) = armed.remove(&timer) {
                        let fate = Fate {
                            asked,
                            result: Err(at - asked),
                        };
                        self.timers.entry(timer).or_default().push(fate);
                    }
                }
                if arms && !step.last {
                    armed.insert(timer, at);
                }
            }
        }
        // Work is finished in the order in which it was asked for, except for reads.
        for fates in self.blocks.values_mut() {
            fates.sort_by_key(|f| f.asked);
        }
    }

    pub fn len(&self) -> usize {
        self.steps.len()
    }

    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    pub fn processes(&self) -> usize {
        self.headers.len()
    }

    pub fn end(&self) -> u64 {
        self.end
    }

    pub fn bug(&self) -> Option<&str> {
        self.headers.iter().find_map(|h| h.mutant.as_deref())
    }
}

#[derive(Clone, Debug, Default)]
pub struct Options {
    /// Runs without the planted bug.
    pub fix: bool,
    /// The message that arrives in this step arrives so much later, and so does everything behind
    /// it on the same connection.
    pub late: Option<(usize, u64)>,
    /// The part of the run to tell in detail.
    pub window: Option<(u64, u64)>,
}

/// One step told in words.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Told {
    pub step: usize,
    pub at: u64,
    pub node: usize,
    pub got: String,
    pub did: Vec<String>,
    /// A message arrived, so it can be made to come late.
    pub message: bool,
}

#[derive(Clone, Debug)]
struct Asked {
    client: u64,
    node: usize,
    what: &'static str,
    key: Vec<u8>,
    value: String,
    put: Option<(SessionId, RequestId)>,
    start: u64,
    /// Everything up to this index of the log was known to some client before.
    floor: u64,
    end: Option<(u64, ClientResp)>,
}

#[derive(Default)]
pub struct Outcome {
    /// Steps that were taken as recorded, and gave what they gave then.
    pub same: usize,
    /// Where the run left the recording. The step itself is the first that differs.
    pub changed: Option<Told>,
    /// Answers that no order of the requests can explain, and entries that differ between nodes.
    pub wrong: Vec<(u64, String)>,
    /// The cluster had a base file before the recording began, so answers could not be judged.
    pub unjudged: bool,
    pub told: Vec<Told>,
    asked: Vec<Asked>,
    /// The request each of `wrong` is about.
    wrong_op: Vec<Option<usize>>,
    timeline: Timeline,
    /// Every change of a role, a term, or of being up.
    marks: Vec<String>,
}

enum Next {
    /// A request or a start from the recording.
    Recorded(usize),
    Crash,
    Timer(TimerId, u64),
    Message {
        from: usize,
        msg: Message,
        sent: u64,
    },
    Io(IoId, Result<(), IoError>),
    Base(IoId),
    Block(IoId, Result<Vec<u8>, IoError>),
}

#[derive(Default)]
struct Machine {
    /// `None` while it is down.
    node: Option<Node>,
    life: usize,
    /// Changes at every start and crash, so that what belongs to an earlier process is ignored.
    epoch: u64,
    wal: Vec<u8>,
    writes: VecDeque<(IoId, IoOp)>,
    bases: SimBases,
    built: BTreeMap<IoId, Result<BaseOut, BaseError>>,
    reads: BTreeMap<IoId, (Hash, u64, u32)>,
    /// With the time each was armed, and which arming it was.
    timers: BTreeMap<TimerId, (TimerKind, u64, u64)>,
    committed: u64,
    shown: Option<(Role, Term, bool)>,
    wal_free: u64,
    bases_free: u64,
}

impl Machine {
    fn stop(&mut self) {
        self.node = None;
        self.epoch += 1;
        self.writes.clear();
        self.built.clear();
        self.reads.clear();
        self.timers.clear();
    }

    /// Everything up to this operation is in the file.
    fn wrote(&mut self, id: IoId) {
        while let Some((next, op)) = self.writes.pop_front() {
            match op {
                IoOp::Append { bytes } => self.wal.extend(bytes),
                IoOp::Fsync => {}
                IoOp::Replace { wal } => self.wal = wal.encode().unwrap_or_default(),
            }
            if next == id {
                break;
            }
        }
    }

    fn recorded_block(
        &mut self,
        id: IoId,
        result: Result<u32, IoError>,
    ) -> Result<Vec<u8>, IoError> {
        let wanted = self.reads.remove(&id);
        let digest = result?;
        let bytes = wanted.and_then(|wanted| self.block(wanted).ok());
        // Wrong bytes are all alike to the node: it only sees that they are wrong.
        let right = bytes.filter(|bytes| digest_of_bytes(bytes) as u32 == digest);
        Ok(right.unwrap_or_default())
    }

    fn block(&mut self, (root, offset, len): (Hash, u64, u32)) -> Result<Vec<u8>, IoError> {
        self.bases.read(root, offset, len as usize)
    }
}

struct World<'a> {
    recording: &'a Recording,
    options: &'a Options,
    now: u64,
    step: usize,
    machines: Vec<Machine>,
    /// Messages on their way that did arrive, by number.
    flying: BTreeMap<usize, (Message, u64)>,
    queue: BTreeMap<(u64, u64), (usize, u64, Next)>,
    queued: u64,
    armed: u64,
    /// When the last message on each link arrives.
    busy: BTreeMap<(usize, usize), u64>,
    /// Sessions that have another number now than they had in the recording.
    renamed: BTreeMap<SessionId, SessionId>,
    judge: Judge,
    open: BTreeMap<(usize, ClientId, RequestId), usize>,
    out: Outcome,
}

/// Tells answers that no order of the requests can explain from those that some order can. All
/// writes have an order, the log, so an answer is wrong exactly if it is older than something that
/// a client knew before it asked.
struct Judge {
    model: Model,
    /// Entries are missing, so answers cannot be judged.
    blind: bool,
    /// What each key was set to, with the index of the entry.
    versions: BTreeMap<Vec<u8>, Vec<(u64, u64)>>,
    entries: BTreeMap<u64, u64>,
    puts: BTreeMap<(SessionId, RequestId), u64>,
    floor: u64,
}

impl Judge {
    /// Learns what `node` has committed since `from`. An entry that differs from the one another
    /// node committed there is returned.
    fn commit(&mut self, node: &Node, from: u64) -> Option<u64> {
        let mut differs = None;
        for index in from + 1..=node.commit_index().0 {
            let Some(entry) = node.log().entry(chronos_protocol::Index(index)) else {
                continue;
            };
            let digest = digest_of_entry(entry);
            if let Some(known) = self.entries.get(&index) {
                if *known != digest {
                    differs.get_or_insert(index);
                }
                continue;
            }
            self.entries.insert(index, digest);
            if index != self.model.index + 1 {
                // It is in a base file from before the recording, so nobody knows what it did.
                self.blind = true;
                continue;
            }
            let took_effect = self.model.apply(entry);
            if let (
                LogPayload::Put {
                    session,
                    request,
                    key,
                    value,
                },
                true,
            ) = (&entry.payload, took_effect)
            {
                self.puts.insert((*session, *request), index);
                let version = (index, digest_of_bytes(value));
                self.versions.entry(key.clone()).or_default().push(version);
            }
        }
        differs
    }

    /// Whether the answer to `asked` can be right. Learns from it if so.
    fn allows(&mut self, asked: &Asked, resp: &ClientResp) -> bool {
        if self.blind {
            return true;
        }
        if let Some(put) = asked.put {
            if let (ClientResp::Ok { .. }, Some(index)) = (resp, self.puts.get(&put)) {
                self.floor = self.floor.max(*index);
            }
            return true;
        }
        if asked.what != "get" {
            return true;
        }
        let versions = self.versions.get(&asked.key).map_or(&[][..], Vec::as_slice);
        let known = versions.partition_point(|(index, _)| *index <= asked.floor);
        match resp {
            ClientResp::Ok { value } => {
                let digest = digest_of_bytes(value);
                let possible = &versions[known.saturating_sub(1)..];
                let found = possible.iter().find(|(_, version)| *version == digest);
                self.floor = self.floor.max(found.map_or(0, |(index, _)| *index));
                found.is_some()
            }
            ClientResp::Err(ClientError::NotFound) => known == 0,
            _ => true,
        }
    }
}

/// Runs the recording again.
pub fn rewind(recording: &Recording, options: &Options) -> Result<Outcome, String> {
    let mut world = World {
        recording,
        options,
        now: 0,
        step: 0,
        machines: (0..recording.nodes).map(|_| Machine::default()).collect(),
        flying: BTreeMap::new(),
        queue: BTreeMap::new(),
        queued: 0,
        armed: 0,
        busy: BTreeMap::new(),
        renamed: BTreeMap::new(),
        judge: Judge {
            model: Model::new(Limits::default().max_sessions),
            blind: false,
            versions: BTreeMap::new(),
            entries: BTreeMap::new(),
            puts: BTreeMap::new(),
            floor: 0,
        },
        open: BTreeMap::new(),
        out: Outcome::default(),
    };
    if let Some((step, _)) = options.late {
        if recording
            .steps
            .get(step)
            .is_none_or(|s| s.message.is_none())
        {
            return Err(format!("no message arrives in step {step}"));
        }
    }
    for (n, taken) in recording.steps.iter().enumerate() {
        world.now = taken.at;
        if let Some((late, by)) = options.late {
            if late == n {
                world.leave(n, Some(by));
                break;
            }
        }
        let event = world.recorded_event(taken)?;
        let differs = world.take(taken.node, event, Some(taken));
        if taken.last {
            world.crash(taken.node);
        }
        if differs {
            break;
        }
        world.out.same += 1;
    }
    if let Some((step, _)) = options.late {
        if step > world.out.same {
            // Steps are numbered as recorded, and that one did not happen as it was recorded.
            let left = world.out.same;
            return Err(format!(
                "the run leaves the recording at step {left}, before step {step}"
            ));
        }
    }
    world.simulate()?;
    world.out.unjudged = world.judge.blind;
    Ok(world.out)
}

impl World<'_> {
    fn shows(&self) -> bool {
        let inside = |(from, to)| (from..=to).contains(&self.now);
        self.options.window.is_some_and(inside)
    }

    fn at(&self) -> Timestamp {
        Timestamp(self.now * 1000)
    }

    fn start(&mut self, m: usize, life: usize) {
        let header = &self.recording.headers[life];
        let mut node = Node::new(header.node, header.peers.clone());
        node.set_limits(Limits {
            build_bytes: header.build_bytes as usize,
            ..Limits::default()
        });
        if !self.options.fix {
            node.set_mutant(header.mutant.as_deref().and_then(Mutant::from_name));
        }
        let machine = &mut self.machines[m];
        machine.stop();
        if let Some((root, file)) = &header.base {
            let named = machine.bases.write_new(0, file);
            let _ = named.and_then(|()| machine.bases.sync_new(*root));
        }
        machine.node = Some(node);
        machine.life = life;
        machine.committed = 0;
        machine.wal_free = self.now;
        machine.bases_free = self.now;
        if self.shows() {
            let at = self.at();
            self.out
                .timeline
                .push(at, "start", &format!(r#","node":{m}"#));
        }
    }

    fn crash(&mut self, m: usize) {
        if self.machines[m].node.is_none() {
            return;
        }
        self.machines[m].stop();
        if self.shows() {
            let at = self.at();
            self.out
                .timeline
                .push(at, "crash", &format!(r#","node":{m}"#));
        }
        self.mark(m);
        self.snapshot();
    }

    /// What the node was given then.
    fn recorded_event(&mut self, taken: &Taken) -> Result<Event, String> {
        let m = taken.node;
        Ok(match &taken.input {
            Input::Timer(timer) => {
                self.machines[m].timers.remove(timer);
                Event::TimerFired { timer: *timer }
            }
            Input::Message { from, .. } => {
                let flying = taken.message.and_then(|n| self.flying.remove(&n));
                let (msg, sent) = flying.ok_or("a message arrives that was not sent")?;
                self.show_message((sent, usize::from(from.0), m), &msg, "ok");
                Event::MessageReceived { from: *from, msg }
            }
            Input::Io { id, result, .. } => {
                if result.is_ok() {
                    self.machines[m].wrote(*id);
                }
                Event::IoComplete {
                    id: *id,
                    result: *result,
                }
            }
            Input::Base { id, result, .. } => {
                let built = self.machines[m].built.remove(id);
                let result = match (result, built) {
                    (Err(e), _) => Err(*e),
                    (Ok(()), Some(Ok(out))) => Ok(out),
                    (Ok(()), _) => {
                        return Err(format!(
                            "node {m} uses a base file that no recording contains. It ran without \
                             being recorded in between. Record into a new directory"
                        ))
                    }
                };
                Event::BaseDone { id: *id, result }
            }
            Input::Block { id, result, .. } => {
                let result = self.machines[m].recorded_block(*id, *result);
                Event::BlockRead { read: *id, result }
            }
            Input::Recover { durable } => {
                self.start(m, taken.life);
                self.machines[m].wal.clone_from(durable);
                Event::Recover {
                    durable: durable.clone(),
                }
            }
            Input::Request(req) => Event::ClientRequest { req: req.clone() },
        })
    }

    /// One step and everything that comes of it. True if it differs from what was recorded, which
    /// ends the recorded part of the run.
    fn take(&mut self, m: usize, event: Event, taken: Option<&Taken>) -> bool {
        let mut next = Some(event);
        let mut answered = VecDeque::new();
        // The number of the next message that is sent, while the run follows the recording.
        let mut follows = taken.map(|t| t.first_sent);
        while let Some(event) = next {
            if let Event::ClientRequest { req } = &event {
                self.ask(m, req);
            }
            let life = self.machines[m].life;
            let client = |client| self.recording.clients.get(&(life, client)).copied();
            let client = |id| client(id).unwrap_or(0);
            let got = tell_event(&event, client);
            let message = matches!(event, Event::MessageReceived { .. }) && taken.is_some();
            let Some(node) = self.machines[m].node.as_mut() else {
                break;
            };
            let before = (node.role(), node.current_term());
            let effects = node.step(event);
            let after = (node.role(), node.current_term());
            let differs =
                follows.is_some() && taken.is_some_and(|t| t.notes != Notes::of(&effects));
            if differs || self.shows() {
                let told = Told {
                    step: self.step,
                    at: self.now,
                    node: m,
                    got,
                    did: tell_effects(before, after, &effects, client),
                    message,
                };
                if differs {
                    self.out.changed = Some(told.clone());
                }
                if self.shows() {
                    self.out.told.push(told);
                }
            }
            if differs {
                follows = None;
                self.leave(self.step + 1, None);
            }
            self.learn_commits(m);
            for effect in effects {
                let is_send = matches!(effect, Effect::Send { .. });
                answered.extend(self.perform(m, effect, follows));
                follows = follows.map(|n| n + usize::from(is_send));
            }
            self.mark(m);
            self.snapshot();
            self.step += 1;
            next = answered.pop_front();
        }
        taken.is_some() && follows.is_none()
    }

    fn learn_commits(&mut self, m: usize) {
        let machine = &mut self.machines[m];
        let Some(node) = &machine.node else {
            return;
        };
        if node.commit_index().0 > machine.committed {
            let differs = self.judge.commit(node, machine.committed);
            machine.committed = node.commit_index().0;
            if let Some(index) = differs {
                let what = format!("node {m} committed another entry {index} than the others");
                self.out.wrong.push((self.now, what));
                self.out.wrong_op.push(None);
            }
        }
    }

    fn ask(&mut self, m: usize, req: &ClientReq) {
        let life = self.machines[m].life;
        let (what, key, value, put) = match &req.cmd {
            Cmd::OpenSession => ("open", &[][..], String::new(), None),
            Cmd::Get { key } => ("get", key.as_slice(), String::new(), None),
            Cmd::Put {
                session,
                key,
                value,
            } => (
                "put",
                key.as_slice(),
                label(value),
                Some((*session, req.request)),
            ),
        };
        let asked = Asked {
            client: self.client(life, req.client),
            node: m,
            what,
            key: key.to_vec(),
            value,
            put,
            start: self.now,
            floor: self.judge.floor,
            end: None,
        };
        let n = self.out.asked.len();
        self.open.insert((life, req.client, req.request), n);
        if self.shows() {
            let at = self.at();
            let fields = format!(r#","node":{m},"op":{n}"#);
            self.out.timeline.push(at, "ask", &fields);
        }
        self.out.asked.push(asked);
    }

    fn client(&self, life: usize, client: ClientId) -> u64 {
        self.recording
            .clients
            .get(&(life, client))
            .copied()
            .unwrap_or(0)
    }

    fn answer(&mut self, m: usize, client: ClientId, request: RequestId, resp: ClientResp) {
        let life = self.machines[m].life;
        if let ClientResp::Session { id } = resp {
            if let Some(then) = self.recording.sessions.get(&(life, client, request)) {
                self.renamed.insert(*then, id);
            }
        }
        let Some(n) = self.open.remove(&(life, client, request)) else {
            return;
        };
        let asked = &self.out.asked[n];
        if !self.judge.allows(asked, &resp) {
            let what = format!(
                "client {} read {} at node {m} and was told {}, but a newer value was known before it asked",
                asked.client,
                label(&asked.key),
                heard(&resp),
            );
            self.out.wrong.push((self.now, what));
            self.out.wrong_op.push(Some(n));
        }
        if self.shows() {
            let at = self.at();
            let fields = format!(r#","node":{m},"op":{n},"said":{}"#, said(&resp));
            self.out.timeline.push(at, "answer", &fields);
        }
        self.out.asked[n].end = Some((self.now, resp));
    }

    /// Does what the effect asks for. If the run `follows` the recording, that says what comes of
    /// it. Returns the answer of the hint.
    fn perform(&mut self, m: usize, effect: Effect, follows: Option<usize>) -> Option<Event> {
        let now = self.now;
        let table = |all: &BTreeMap<usize, Fates<IoError>>| nearest(all.get(&m), now);
        let machine = &mut self.machines[m];
        match effect {
            Effect::Send { to, msg } => self.send(m, usize::from(to.0), msg, follows),
            Effect::IoSubmit { id, op } => {
                machine.writes.push_back((id, op));
                if follows.is_none() {
                    // A disk that failed ended its process, and the end is in the recording.
                    let took = table(&self.recording.wal)
                        .and_then(Result::ok)
                        .unwrap_or(2_000);
                    machine.wal_free = machine.wal_free.max(now + took);
                    let at = machine.wal_free;
                    self.schedule(at, m, Next::Io(id, Ok(())));
                }
            }
            Effect::BaseSubmit { id, op } => {
                let mut result = machine.bases.run(&op);
                if follows.is_none() {
                    let fate = nearest(self.recording.bases.get(&m), now).unwrap_or(Ok(5_000));
                    if let (Err(e), Ok(_)) = (fate, &result) {
                        result = Err(e);
                    }
                    machine.bases_free = machine.bases_free.max(now + fate.unwrap_or(5_000));
                    let at = machine.bases_free;
                    self.schedule(at, m, Next::Base(id));
                }
                self.machines[m].built.insert(id, result);
            }
            Effect::ReadBlock {
                read,
                root,
                offset,
                len,
                source,
                ..
            } => {
                let wanted = (root, offset, len);
                if follows.is_some() {
                    machine.reads.insert(read, wanted);
                } else if source == BlockSource::Hint {
                    let knows = matches!(table(&self.recording.hints), Some(Ok(_)));
                    let result = if knows {
                        machine.block(wanted)
                    } else {
                        Err(IoError::IoFailed)
                    };
                    return Some(Event::BlockRead { read, result });
                } else {
                    let (took, result) = match table(&self.recording.blocks).unwrap_or(Ok(200)) {
                        Ok(took) => (took, machine.block(wanted)),
                        Err(e) => (200, Err(e)),
                    };
                    self.schedule(now + took, m, Next::Block(read, result));
                }
            }
            Effect::DropBases { keep } => machine.bases.drop_all_but(keep),
            Effect::OfferHint { .. } | Effect::Discard(_) => {}
            Effect::ArmTimer { id, kind } => {
                self.armed += 1;
                machine.timers.insert(id, (kind, now, self.armed));
                if follows.is_none() {
                    self.schedule_timer(m, id);
                }
            }
            Effect::CancelTimer { id } => {
                machine.timers.remove(&id);
            }
            Effect::Reply { to, request, resp } => self.answer(m, to, request, resp),
            Effect::Halt => {
                if follows.is_none() {
                    self.crash(m);
                }
            }
        }
        None
    }

    fn send(&mut self, from: usize, to: usize, msg: Message, follows: Option<usize>) {
        if let Some(n) = follows {
            if self.recording.arrived[n] {
                self.flying.insert(n, (msg, self.now));
            } else {
                self.lost(from, to);
            }
            return;
        }
        // The network treats it like the message that was sent at about this time.
        match nearest(self.recording.links.get(&(from, to)), self.now).unwrap_or(Ok(200)) {
            Ok(took) => self.deliver((from, to), msg, self.now, self.now + took),
            Err(()) => self.lost(from, to),
        }
    }

    /// Each link is one connection, so nothing overtakes.
    fn deliver(&mut self, (from, to): (usize, usize), msg: Message, sent: u64, at: u64) {
        let busy = self.busy.entry((from, to)).or_default();
        *busy = (*busy).max(at);
        let at = *busy;
        self.schedule(at, to, Next::Message { from, msg, sent });
    }

    fn lost(&mut self, from: usize, to: usize) {
        if self.shows() {
            let at = self.at();
            let fields = format!(r#","from":{from},"to":{to},"why":"cut""#);
            self.out.timeline.push(at, "lost", &fields);
        }
    }

    fn schedule(&mut self, at: u64, m: usize, next: Next) {
        self.queued += 1;
        let epoch = self.machines[m].epoch;
        self.queue.insert((at, self.queued), (m, epoch, next));
    }

    /// The timer takes as long as the one that was armed at about this time in the recording. If
    /// that never ran out, this one takes longer than that was seen to wait.
    fn schedule_timer(&mut self, m: usize, id: TimerId) {
        let machine = &self.machines[m];
        let Some(&(kind, armed, which)) = machine.timers.get(&id) else {
            return;
        };
        let election = self.recording.headers[machine.life].election;
        // As in `chronos-node`.
        let (least, spread) = match kind {
            TimerKind::Election => (election, election),
            TimerKind::Heartbeat => (election / 6, 0),
            TimerKind::BaseRetry => (2_000_000, 0),
            TimerKind::Apply => (1_000, 0),
        };
        let some = which.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
        let after = match nearest(self.recording.timers.get(&(m, id)), armed) {
            Some(Ok(took)) => took,
            survived => {
                let survived = survived.and_then(Result::err).unwrap_or(0);
                let (least, most) = (survived.clamp(least, least + spread), least + spread);
                least + some % (most - least + 1)
            }
        };
        let at = (armed + after).max(self.now);
        self.schedule(at, m, Next::Timer(id, which));
    }

    /// Ends the part that follows the recording, before its step `from`. What was under way
    /// finishes as it did. `late` delays the message that arrives in that step.
    fn leave(&mut self, from: usize, late: Option<u64>) {
        let recording = self.recording;
        let mut arrivals = BTreeMap::new();
        for (n, taken) in recording.steps.iter().enumerate().skip(from) {
            let (m, at) = (taken.node, taken.at);
            let machine = &mut self.machines[m];
            let same_process = machine.node.is_some() && machine.life == taken.life;
            match &taken.input {
                Input::Request(_) | Input::Recover { .. } => {
                    self.schedule(at, m, Next::Recorded(n))
                }
                Input::Message { .. } => {
                    if let Some(number) = taken.message.filter(|n| self.flying.contains_key(n)) {
                        let late = late.filter(|_| n == from).unwrap_or(0);
                        arrivals.insert(number, (at + late, m));
                    }
                }
                _ if !same_process => {}
                Input::Io { id, result, .. } => {
                    if machine.writes.iter().any(|(write, _)| write == id) {
                        machine.wal_free = at;
                        self.schedule(at, m, Next::Io(*id, *result));
                    }
                }
                Input::Base { id, result, .. } => {
                    if let Some(built) = machine.built.get_mut(id) {
                        if let Err(e) = result {
                            *built = Err(*e);
                        }
                        machine.bases_free = at;
                        self.schedule(at, m, Next::Base(*id));
                    }
                }
                Input::Block { id, result, .. } => {
                    if machine.reads.contains_key(id) {
                        let result = machine.recorded_block(*id, *result);
                        self.schedule(at, m, Next::Block(*id, result));
                    }
                }
                Input::Timer(_) => {}
            }
            if taken.last {
                self.schedule(at, m, Next::Crash);
            }
        }
        for (number, (msg, sent)) in std::mem::take(&mut self.flying) {
            if let (Some((at, to)), Some(from)) = (arrivals.get(&number), recording.sender(number))
            {
                self.deliver((from, *to), msg, sent, *at);
            }
        }
        for m in 0..self.machines.len() {
            let armed: Vec<TimerId> = self.machines[m].timers.keys().copied().collect();
            armed.into_iter().for_each(|id| self.schedule_timer(m, id));
        }
    }

    /// The rest of a run that has left the recording, until the recording ends.
    fn simulate(&mut self) -> Result<(), String> {
        // A cluster does about as much again. Far more means a damaged file, in which time may
        // stand still or the end may be years away.
        let mut left = 10 * self.recording.len() + 100_000;
        while let Some(((at, _), (m, epoch, next))) = self.queue.pop_first() {
            left = left
                .checked_sub(1)
                .ok_or("the run does not end, so the recording is damaged")?;
            if at > self.recording.end {
                break;
            }
            self.now = at;
            let is_up = self.machines[m].node.is_some();
            let current = is_up && self.machines[m].epoch == epoch;
            let event = match next {
                Next::Recorded(n) => match &self.recording.steps[n].input {
                    Input::Recover { .. } => {
                        self.start(m, self.recording.steps[n].life);
                        let durable = self.machines[m].wal.clone();
                        Event::Recover { durable }
                    }
                    Input::Request(req) if is_up => Event::ClientRequest {
                        req: self.rename(req),
                    },
                    _ => continue,
                },
                Next::Crash => {
                    self.crash(m);
                    continue;
                }
                Next::Message { from, msg, sent } => {
                    let fate = if is_up { "ok" } else { "down" };
                    self.show_message((sent, from, m), &msg, fate);
                    let from = NodeId(from as u8);
                    Event::MessageReceived { from, msg }
                }
                _ if !current => continue,
                Next::Timer(timer, which) => {
                    if self.machines[m]
                        .timers
                        .get(&timer)
                        .is_none_or(|t| t.2 != which)
                    {
                        continue;
                    }
                    self.machines[m].timers.remove(&timer);
                    Event::TimerFired { timer }
                }
                Next::Io(id, result) => {
                    if result.is_ok() {
                        self.machines[m].wrote(id);
                    }
                    Event::IoComplete { id, result }
                }
                Next::Base(id) => match self.machines[m].built.remove(&id) {
                    Some(result) => Event::BaseDone { id, result },
                    None => continue,
                },
                Next::Block(read, result) => Event::BlockRead { read, result },
            };
            self.take(m, event, None);
        }
        Ok(())
    }

    /// A session that has another number in this run is used under that one.
    fn rename(&self, req: &ClientReq) -> ClientReq {
        let mut req = req.clone();
        if let Cmd::Put { session, .. } = &mut req.cmd {
            *session = self.renamed.get(session).copied().unwrap_or(*session);
        }
        req
    }

    fn show_message(&mut self, (sent, from, to): (u64, usize, usize), msg: &Message, fate: &str) {
        if self.shows() {
            let times = (Timestamp(sent * 1000), self.at());
            let ends = (NodeId(from as u8), NodeId(to as u8));
            self.out.timeline.message(times, ends, msg, fate);
        }
    }

    fn mark(&mut self, m: usize) {
        let machine = &mut self.machines[m];
        let node = machine.node.as_ref();
        let state = node.map_or((Role::Follower, Term(0), false), |node| {
            (node.role(), node.current_term(), true)
        });
        if machine.shown != Some(state) {
            machine.shown = Some(state);
            let (role, term, up) = state;
            self.out.marks.push(format!(
                r#"{{"at":{},"node":{m},"up":{up},"role":"{}","term":{}}}"#,
                self.now * 1000,
                role_name(role),
                term.0
            ));
        }
    }

    fn snapshot(&mut self) {
        if !self.shows() {
            return;
        }
        let snaps: Vec<NodeSnap> = self
            .machines
            .iter()
            .enumerate()
            .map(|(m, machine)| {
                let node = machine.node.as_ref();
                let index =
                    |of: fn(&Node) -> chronos_protocol::Index| node.map(of).unwrap_or_default();
                NodeSnap {
                    id: NodeId(m as u8),
                    alive: node.is_some(),
                    life: machine.epoch,
                    role: node.map_or(Role::Follower, Node::role),
                    term: node.map(Node::current_term).unwrap_or_default(),
                    commit: index(Node::commit_index),
                    last_applied: index(Node::last_applied),
                    last_index: index(Node::last_log_index),
                    durable: node.map_or_else(PersistCookie::default, Node::durable),
                }
            })
            .collect();
        let at = self.at();
        self.out.timeline.nodes(at, &snaps);
    }
}

impl Recording {
    fn sender(&self, message: usize) -> Option<usize> {
        let after = self.senders.partition_point(|(first, _)| *first <= message);
        self.senders
            .get(after.checked_sub(1)?)
            .map(|(_, node)| *node)
    }
}

fn role_name(role: Role) -> &'static str {
    match role {
        Role::Follower => "follower",
        Role::Candidate => "candidate",
        Role::Leader => "leader",
    }
}

/// Short text as it is, anything else by its digest.
fn label(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) if text.len() <= 40 && !text.contains(char::is_control) => text.into(),
        _ => format!("#{:08x}", digest_of_bytes(bytes) as u32),
    }
}

fn said(resp: &ClientResp) -> String {
    match resp {
        ClientResp::Ok { value } => {
            let value = label(value).into_bytes();
            answer(&ClientResp::Ok { value })
        }
        other => answer(other),
    }
}

fn heard(resp: &ClientResp) -> String {
    match resp {
        ClientResp::Ok { value } => format!("\"{}\"", label(value)),
        ClientResp::Session { id } => format!("session {}", id.0),
        ClientResp::Err(ClientError::NotFound) => "\"not found\"".into(),
        ClientResp::Err(ClientError::NotLeader) => "\"I do not lead\"".into(),
        ClientResp::Err(ClientError::Busy) => "\"too busy\"".into(),
        ClientResp::Err(ClientError::Expired) => "\"too old, outcome unknown\"".into(),
        ClientResp::Err(ClientError::Io) => "\"disk error, outcome unknown\"".into(),
        ClientResp::Err(ClientError::Invalid) => "\"invalid request\"".into(),
    }
}

fn tell_message(msg: &Message) -> String {
    match msg {
        Message::AppendEntries { entries, round, .. } if entries.is_empty() => {
            format!("a heartbeat (round {round})")
        }
        Message::AppendEntries {
            entries,
            prev_index,
            ..
        } => {
            let (first, last) = (prev_index.0 + 1, prev_index.0 + entries.len() as u64);
            if first == last {
                format!("entry {first}")
            } else {
                format!("entries {first} to {last}")
            }
        }
        Message::AppendEntriesResp {
            success: true,
            match_index,
            round,
            ..
        } => {
            format!("\"I have entry {} on disk\" (round {round})", match_index.0)
        }
        Message::AppendEntriesResp { match_index, .. } => {
            format!("\"we agree up to entry {} at most\"", match_index.0)
        }
        Message::RequestVote { term, .. } => format!("a request to vote for it in term {}", term.0),
        Message::RequestVoteResp {
            granted: true,
            term,
        } => format!("its vote in term {}", term.0),
        Message::RequestVoteResp { term, .. } => format!("a refusal to vote in term {}", term.0),
        Message::InstallBase { offset, total, .. } => {
            format!("bytes of a base file, from {offset} of {total}")
        }
        Message::InstallBaseResp { received, .. } => {
            format!("\"I have {received} bytes of the base file\"")
        }
        Message::Ping => format!("a {:?}", rpc_kind(msg)),
    }
}

fn tell_event(event: &Event, client: impl Fn(ClientId) -> u64) -> String {
    match event {
        Event::TimerFired { timer } => match *timer {
            TIMER_ELECTION => "hears from no leader in time".into(),
            TIMER_HEARTBEAT => "is due to send a heartbeat".into(),
            TIMER_BASE_RETRY => "tries to build a base file again".into(),
            _ => "goes on applying entries".into(),
        },
        Event::MessageReceived { from, msg } => {
            format!("gets {} from node {}", tell_message(msg), from.0)
        }
        Event::IoComplete { id, result: Ok(()) } => {
            format!("learns that disk write {} is done", id.local)
        }
        Event::IoComplete { id, .. } => format!("learns that disk write {} failed", id.local),
        Event::BaseDone { result: Ok(_), .. } => "learns that work on a base file is done".into(),
        Event::BaseDone { result: Err(e), .. } => {
            format!("learns that work on a base file failed: {e:?}")
        }
        Event::BlockRead { result: Ok(_), .. } => "gets a block of its base file".into(),
        Event::BlockRead { .. } => "gets no block of its base file".into(),
        Event::Recover { durable } => format!("starts with {} bytes of log", durable.len()),
        Event::ClientRequest { req } => {
            let n = client(req.client);
            match &req.cmd {
                Cmd::OpenSession => format!("is asked for a session by client {n}"),
                Cmd::Get { key } => format!("is asked for \"{}\" by client {n}", label(key)),
                Cmd::Put { key, value, .. } => {
                    format!(
                        "is asked to set \"{}\" to \"{}\" by client {n}",
                        label(key),
                        label(value)
                    )
                }
            }
        }
    }
}

fn tell_effects(
    before: (Role, Term),
    after: (Role, Term),
    effects: &[Effect],
    client: impl Fn(ClientId) -> u64,
) -> Vec<String> {
    let mut did = Vec::new();
    if before != after {
        did.push(format!("is {} in term {}", role_name(after.0), after.1 .0));
    }
    let mut sends: Vec<(String, Vec<String>)> = Vec::new();
    let mut appended = 0;
    let mut quiet = Vec::new();
    for effect in effects {
        match effect {
            Effect::Send { to, msg } => {
                let (what, to) = (tell_message(msg), to.0.to_string());
                match sends.iter_mut().find(|(sent, _)| *sent == what) {
                    Some((_, all)) => all.push(to),
                    None => sends.push((what, vec![to])),
                }
            }
            Effect::IoSubmit {
                op: IoOp::Append { bytes },
                ..
            } => appended += bytes.len(),
            Effect::IoSubmit {
                op: IoOp::Fsync, ..
            } => {}
            Effect::IoSubmit {
                op: IoOp::Replace { wal },
                ..
            } => {
                did.push(format!("cuts its log up to entry {}", wal.base.index.0));
            }
            Effect::BaseSubmit { op, .. } => {
                use chronos_protocol::BaseOp;
                did.push(match op {
                    BaseOp::Open { .. } => "opens its base file".into(),
                    BaseOp::Build(job) => format!("builds a base file up to entry {}", job.index.0),
                    BaseOp::Receive { bytes, .. } => {
                        format!("writes {} bytes of a base file", bytes.len())
                    }
                    BaseOp::Sync { .. } => "syncs the new base file".into(),
                    BaseOp::Check { .. } => "reads the new base file back".into(),
                    BaseOp::Read { .. } => "reads its base file for another node".into(),
                });
            }
            Effect::ReadBlock { source, .. } => did.push(match source {
                BlockSource::Hint => "looks for a block in its cache".into(),
                BlockSource::Disk => "reads a block from its base file".into(),
            }),
            Effect::Reply { to, resp, .. } => {
                did.push(format!("tells client {} {}", client(*to), heard(resp)))
            }
            Effect::Halt => did.push("stops, because its disk failed".into()),
            Effect::DropBases { .. } => did.push("deletes old base files".into()),
            Effect::ArmTimer { kind, .. } => quiet.push(format!("sets its {kind:?} timer")),
            Effect::CancelTimer { .. } => quiet.push("stops a timer".into()),
            Effect::OfferHint { .. } => quiet.push("keeps the block in its cache".into()),
            Effect::Discard(_) => quiet.push("frees memory".into()),
        }
    }
    if appended > 0 {
        did.push(format!("writes {appended} bytes to its log"));
    }
    for (what, to) in sends {
        did.push(format!("sends {what} to node {}", to.join(" and ")));
    }
    if did.is_empty() {
        did = quiet;
    }
    did
}

impl Told {
    fn json(&self) -> String {
        let did: Vec<String> = self.did.iter().map(|d| quote(d)).collect();
        format!(
            r#"{{"step":{},"at":{},"node":{},"got":{},"did":[{}],"message":{}}}"#,
            self.step,
            self.at * 1000,
            self.node,
            quote(&self.got),
            did.join(","),
            self.message
        )
    }
}

impl std::fmt::Display for Told {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ms = self.at as f64 / 1000.0;
        write!(
            f,
            "step {} at {ms:.3} ms: node {} {}",
            self.step, self.node, self.got
        )?;
        self.did.iter().try_for_each(|did| write!(f, "\n    {did}"))
    }
}

impl Outcome {
    /// Everything the page in `web/` draws. Times are in nanoseconds, as in the timeline of a
    /// simulated run.
    pub fn json(&self, recording: &Recording, options: &Options) -> String {
        const MOST: usize = 100;
        let (from, to) = options.window.unwrap_or((1, 0));
        let in_window =
            |a: &Asked| a.start <= to && a.end.as_ref().is_none_or(|(at, _)| *at >= from);
        let ops = self
            .asked
            .iter()
            .enumerate()
            .filter(|(_, a)| from <= to && in_window(a));
        let ops: Vec<String> = ops.map(|(n, a)| {
            let value = if a.what == "put" { format!(r#","value":{}"#, quote(&a.value)) } else { String::new() };
            let end = a.end.as_ref().map_or_else(String::new, |(at, resp)| {
                format!(r#","end":{},"said":{}"#, at * 1000, said(resp))
            });
            format!(
                r#"{{"id":{n},"client":{},"node":{},"do":"{}","key":{}{value},"start":{}{end}}}"#,
                a.client, a.node, a.what, quote(&label(&a.key)), a.start * 1000
            )
        }).collect();
        let wrong = self
            .wrong
            .iter()
            .zip(&self.wrong_op)
            .take(MOST)
            .map(|((at, text), op)| {
                let op = op.map_or_else(|| "null".into(), |op| op.to_string());
                format!(r#"{{"at":{},"op":{op},"text":{}}}"#, at * 1000, quote(text))
            });
        let null = || "null".to_string();
        format!(
            r#"{{"bug":{},"fix":{},"nodes":{},"processes":{},"steps":{},"same":{},"end":{},"gap":{},
"changed":{},
"unjudged":{},"wrongs":{},"wrong":[{}],
"marks":[{}],
"ops":[{}],
"told":[{}],
"events":[{}]}}"#,
            recording.bug().map_or_else(null, quote),
            options.fix,
            recording.nodes,
            recording.processes(),
            recording.len(),
            self.same,
            recording.end * 1000,
            recording.gap.as_deref().map_or_else(null, quote),
            self.changed.as_ref().map_or_else(null, Told::json),
            self.unjudged,
            self.wrong.len(),
            wrong.collect::<Vec<_>>().join(",\n"),
            self.marks.join(",\n"),
            ops.join(",\n"),
            self.told
                .iter()
                .map(Told::json)
                .collect::<Vec<_>>()
                .join(",\n"),
            self.timeline.events(),
        )
    }
}
