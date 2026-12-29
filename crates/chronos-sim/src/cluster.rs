//! N nodes, dispatch `Event` to `step`, interpret `Effect`s in emission order.
//!
//! P1 `drive()` stays delay-0 VecDeque. P2 `Cluster` owns the `(time, seq)` heap.
//! Spec: `docs/02-architecture.md` § Simulated world.

use std::collections::{BTreeMap, VecDeque};

use chronos_protocol::{
    BaseFiles, BaseOp, BlockSource, ClientId, ClientReq, ClientResp, Cmd, Counters, Effect, Event,
    Hash, IoError, IoId, IoOp, Limits, Message, MsgId, Mutant, Node, NodeId, RequestId, Role,
    SessionId, Term, TimerId, TimerKind, Timestamp,
};

use crate::bases::BaseFault;
use crate::check::{majority_fully_connected, CheckFail, CheckName, CheckView, Checker, NodeSnap};
use crate::disk::SimDisk;
use crate::fuzz::FaultConfig;
use crate::hints::{SimHint, Truth, HINT_FAULTS};
use crate::history::History;
use crate::net::{Delivery, DropRule, SendOutcome, SimNet};
use crate::rng::Rng;
use crate::scheduler::{DropReason, Scheduler, WorldEvent};
use crate::timeline::{answer, Timeline};
use crate::trace::Trace;

/// Runs the given event and all resulting delay-0 completions until the disk queue is idle.
///
/// Dispatches the initial event to the node and loops to process all submitted I/O operations
/// synchronously. Collects and returns any client replies emitted during this process.
pub fn drive(node: &mut Node, disk: &mut SimDisk, event: Event) -> Vec<(ClientId, ClientResp)> {
    let mut replies = Vec::new();
    let mut q = VecDeque::new();
    q.push_back(event);
    while let Some(ev) = q.pop_front() {
        let effects = node.step(ev);
        disk.submit(&effects);
        for effect in &effects {
            if let Effect::Reply { to, resp, .. } = effect {
                replies.push((*to, resp.clone()));
            }
        }
        while let Some(complete) = disk.pop() {
            q.push_back(complete);
        }
    }
    replies
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimConfig {
    pub n: u8,
    pub election_min_ns: u64,
    pub election_max_ns: u64,
    pub heartbeat_ns: u64,
    pub io_delay_min_ns: u64,
    pub io_delay_max_ns: u64,
    pub net_delay_min_ns: u64,
    pub net_delay_max_ns: u64,
    pub jitter_max_ns: u64,
    pub max_ns: u64,
    pub drop_ppm: u32,
    pub dup_ppm: u32,
    pub torn_suffix: bool,
    pub fsync_ok_but_not_durable: bool,
    pub buggify_slow_fsync: bool,
    pub buggify_fsync_extra_ns: u64,
    pub buggify_election_edge_max: bool,
    /// Bit `i` set: node `i` nacks every matching AppendEntries. Set only a minority, or
    /// nothing can ever commit.
    pub buggify_reject_ok_ae: u8,
    /// Protocol limits of every node until `max_ns`. The quiet period uses the production ones.
    pub limits: Limits,
    /// Extra time that building a base and checking it take.
    pub slow_build_ns: u64,
    /// Bit `i` set: the hint of node `i` lies, in the quiet period too. The others are honest.
    pub hint_liars: u8,
    /// Bit `k` set: lying hints use `HintFault::ALL[k]`.
    pub hint_faults: u16,
    pub record_roles: bool,
    pub check_safety: bool,
    pub check_engineering: bool,
    pub check_liveness: bool,
    /// Length of the fault-free period after `max_ns`. 0 = none. See `run_quiet_period`.
    pub quiet_ns: u64,
}

impl Default for SimConfig {
    /// Provides a default simulation configuration.
    fn default() -> Self {
        Self {
            n: 3,
            election_min_ns: 150_000_000,
            election_max_ns: 300_000_000,
            heartbeat_ns: 50_000_000,
            io_delay_min_ns: 0,
            io_delay_max_ns: 0,
            net_delay_min_ns: 0,
            net_delay_max_ns: 0,
            jitter_max_ns: 0,
            max_ns: 10_000_000_000,
            drop_ppm: 0,
            dup_ppm: 0,
            torn_suffix: true,
            fsync_ok_but_not_durable: false,
            buggify_slow_fsync: false,
            buggify_fsync_extra_ns: 0,
            buggify_election_edge_max: false,
            buggify_reject_ok_ae: 0,
            limits: Limits::default(),
            slow_build_ns: 0,
            hint_liars: 0,
            hint_faults: 0,
            record_roles: false,
            check_safety: true,
            check_engineering: true,
            check_liveness: false,
            quiet_ns: 0,
        }
    }
}

impl SimConfig {
    /// Extracts the subset of configuration that pertains to injected faults.
    pub fn faults(&self) -> FaultConfig {
        FaultConfig {
            drop_ppm: self.drop_ppm,
            dup_ppm: self.dup_ppm,
            torn_suffix: self.torn_suffix,
            fsync_ok_but_not_durable: self.fsync_ok_but_not_durable,
            buggify_slow_fsync: self.buggify_slow_fsync,
            buggify_fsync_extra_ns: self.buggify_fsync_extra_ns,
            buggify_election_edge_max: self.buggify_election_edge_max,
            buggify_reject_ok_ae: self.buggify_reject_ok_ae,
        }
    }
}

/// Send delay for a schedule replay with no recorded value. Never 0: a leader resends on
/// every nack, so a zero-delay network would loop forever at one timestamp.
const SCHEDULE_MIN_SEND_NS: u64 = 1_000_000;

/// Time until a node tries a failed base build again.
const BASE_RETRY_NS: u64 = 200_000_000;
/// Longer than a real node waits, so that messages, reads and crashes come in between.
const APPLY_NS: u64 = 3_000_000;

/// Which queue of `ReplayBook::io_delay` an operation uses.
const IO_WAL: u8 = 0;
const IO_WAL_SYNC: u8 = 1;
const IO_BASE: u8 = 2;
const IO_BLOCK: u8 = 3;
const IO_HINT: u8 = 4;

/// Gap between the default election timeouts of neighbouring node ids.
const ELECTION_STAGGER_NS: u64 = 20_000_000;

/// Longest network, I/O and jitter delay in the quiet period. Far below the spread of election
/// timeouts, so split votes cannot last and be mistaken for a liveness bug.
const QUIET_DELAY_NS: u64 = 1_000_000;

/// Client id of the quiet period. The swarm's own clients are 1 and 2.
const QUIET_CLIENT: ClientId = ClientId(0);

/// Written in the quiet period. No other client uses it.
const QUIET_KEY: &[u8] = b"quiet";

/// Content-addressed send identity. Not `MsgId` (that is an enqueue ordinal).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SendKey {
    pub from: NodeId,
    pub to: NodeId,
    pub hash: [u8; 32],
}

/// One recorded loss or duplicate of an encoded RPC.
///
/// `nth` counts earlier sends with the same content. Heartbeats repeat byte for byte, so
/// without it a dropped fifth heartbeat would replay as a dropped first one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeliveryToken {
    pub from: NodeId,
    pub to: NodeId,
    pub hash: [u8; 32],
    pub nth: u32,
}

/// Delays captured from a probabilistic drain (send, I/O, election, heartbeat).
/// Read only under `DelayBind::Recorded`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReplayBook {
    pub send_delay: BTreeMap<SendKey, VecDeque<u64>>,
    pub io_delay: BTreeMap<(u8, u64, u8), VecDeque<u64>>,
    pub election: BTreeMap<(u8, u64), VecDeque<u64>>,
    pub heartbeat: BTreeMap<(u8, u64), VecDeque<u64>>,
    /// Torn bytes kept per crash `(time, node)`. Crashes after a `Halt` are not in the plan, so
    /// replay finds their torn length here.
    pub torn: BTreeMap<(u64, u8), u64>,
}

/// Whether schedule replay may consume `ReplayBook` FIFOs.
///
/// `Recorded` replays the full schedule exactly. On a subset, a send the full run never
/// made falls back to its default delay. `Defaults` ignores the book, so its result
/// replays from the atoms alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DelayBind {
    Recorded,
    Defaults,
}

#[derive(Clone, Debug)]
enum DrainPolicy {
    Swarm,
    Schedule {
        bind_delays: bool,
        book: ReplayBook,
        drops: Vec<DeliveryToken>,
        dups: Vec<DeliveryToken>,
    },
}

/// Extra choices observed during a swarm drain (torn, drops, dups, delays).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObservedSchedule {
    pub drops: Vec<DeliveryToken>,
    pub dups: Vec<DeliveryToken>,
    pub book: ReplayBook,
}

/// Computes a deterministic SHA-256 hash for a given message's encoded representation.
fn message_hash(msg: &Message) -> [u8; 32] {
    let bytes = msg.encode().unwrap_or_else(|| vec![255]);
    chronos_protocol::sha256::sha256(&bytes)
}

/// Generates a `SendKey` identity from a message and its source/destination.
fn send_key(from: NodeId, to: NodeId, msg: &Message) -> SendKey {
    SendKey {
        from,
        to,
        hash: message_hash(msg),
    }
}

/// Helper to push a delay value onto a specific FIFO queue in a map.
fn queue_push<K: Ord>(map: &mut BTreeMap<K, VecDeque<u64>>, key: K, delay: u64) {
    map.entry(key).or_default().push_back(delay);
}

/// Helper to pop the next delay value from a specific FIFO queue, removing empty queues.
fn queue_pop<K: Copy + Ord>(map: &mut BTreeMap<K, VecDeque<u64>>, key: K) -> Option<u64> {
    let delay = map.get_mut(&key)?.pop_front();
    if map.get(&key).is_some_and(|q| q.is_empty()) {
        map.remove(&key);
    }
    delay
}

/// Removes a specific delivery token from a list, returning true if it was found and removed.
fn take_token(tokens: &mut Vec<DeliveryToken>, token: DeliveryToken) -> bool {
    if let Some(i) = tokens.iter().position(|t| *t == token) {
        tokens.remove(i);
        true
    } else {
        false
    }
}

pub struct Cluster {
    cfg: SimConfig,
    rng: Rng,
    sched: Scheduler,
    nodes: Vec<Node>,
    disks: Vec<SimDisk>,
    hints: Vec<SimHint>,
    net: SimNet,
    trace: Trace,
    timer_gen: BTreeMap<(NodeId, TimerId), u64>,
    life: Vec<u64>,
    alive: Vec<bool>,
    delivered: Vec<(NodeId, NodeId, MsgId)>,
    messages: Vec<(NodeId, NodeId, Message)>,
    dropped: Vec<(NodeId, NodeId, MsgId, DropReason)>,
    replies: Vec<(ClientId, ClientResp)>,
    timers_stepped: Vec<(NodeId, TimerId)>,
    role_log: Vec<(Timestamp, NodeId, Role, Term)>,
    drop_rules: Vec<DropRule>,
    applied_io: Vec<(NodeId, IoId, Result<(), IoError>)>,
    checker: Checker,
    history: History,
    check_fail: Option<CheckFail>,
    mutants: Vec<Option<Mutant>>,
    last_fault_at: Timestamp,
    event_seq: u64,
    dup_sends: u64,
    torn_applied: bool,
    /// Sums over every life of every node.
    base_counters: Counters,
    /// How often hints lied, by fault.
    hint_lies: [u64; HINT_FAULTS],
    /// A `BaseFault` hit a base in use.
    base_damaged: bool,
    policy: DrainPolicy,
    observed: ObservedSchedule,
    /// Sends so far per content, for `DeliveryToken::nth`.
    send_seen: BTreeMap<SendKey, u32>,
    /// What every client has learned, by the request id of its `OpenSession`.
    sessions: BTreeMap<(ClientId, RequestId), SessionId>,
    /// Requests whose client is still waiting for its session.
    held: Vec<WorldEvent>,
    /// Set for the fault-free period after `max_ns`.
    quiet: bool,
    timeline: Option<Timeline>,
}

impl Cluster {
    /// Creates a new simulation cluster with the specified random seed and configuration.
    pub fn new(seed: u64, cfg: SimConfig) -> Self {
        let n = usize::from(cfg.n);
        let mut cluster = Self {
            net: SimNet::new(cfg.n),
            rng: Rng::new(seed),
            sched: Scheduler::new(),
            nodes: (0..cfg.n).map(|i| make_node(NodeId(i), cfg.n)).collect(),
            disks: (0..n).map(|_| SimDisk::new()).collect(),
            hints: (0..n).map(|_| SimHint::default()).collect(),
            trace: Trace::new(),
            timer_gen: BTreeMap::new(),
            life: vec![0; n],
            alive: vec![true; n],
            delivered: Vec::new(),
            messages: Vec::new(),
            dropped: Vec::new(),
            replies: Vec::new(),
            timers_stepped: Vec::new(),
            role_log: Vec::new(),
            drop_rules: Vec::new(),
            applied_io: Vec::new(),
            checker: Checker::with_max_sessions(cfg.limits.max_sessions),
            history: History::new(),
            check_fail: None,
            mutants: vec![None; n],
            last_fault_at: Timestamp(0),
            event_seq: 0,
            dup_sends: 0,
            torn_applied: false,
            base_counters: Counters::default(),
            hint_lies: [0; HINT_FAULTS],
            base_damaged: false,
            policy: DrainPolicy::Swarm,
            observed: ObservedSchedule::default(),
            send_seen: BTreeMap::new(),
            sessions: BTreeMap::new(),
            held: Vec::new(),
            quiet: false,
            timeline: None,
            cfg,
        };
        for disk in &mut cluster.disks {
            disk.fsync_ok_but_not_durable = cluster.cfg.fsync_ok_but_not_durable;
        }
        for i in 0..n {
            let nack = cluster.rejects(i);
            cluster.nodes[i].set_reject_ok_ae(nack);
            cluster.nodes[i].set_limits(cluster.cfg.limits);
        }
        cluster
    }

    /// Retrieves a reference to the `Node` corresponding to the given ID, if valid.
    pub fn node(&self, id: NodeId) -> Option<&Node> {
        self.idx(id).map(|i| &self.nodes[i])
    }

    /// Returns the configured number of nodes in the cluster.
    pub fn node_count(&self) -> u8 {
        self.cfg.n
    }

    /// Returns a list of all successfully delivered messages recorded so far.
    pub fn delivered(&self) -> &[(NodeId, NodeId, MsgId)] {
        &self.delivered
    }

    /// Returns a list of all messages sent by any node, regardless of delivery status.
    pub fn messages(&self) -> &[(NodeId, NodeId, Message)] {
        &self.messages
    }

    /// Returns a list of all messages dropped during the simulation run.
    pub fn dropped(&self) -> &[(NodeId, NodeId, MsgId, DropReason)] {
        &self.dropped
    }

    /// Returns the total number of duplicate message sends that have occurred.
    pub fn dup_sends(&self) -> u64 {
        self.dup_sends
    }

    /// Returns whether any node applied a torn suffix during recovery.
    pub fn torn_applied(&self) -> bool {
        self.torn_applied
    }

    /// What all nodes together did with bases.
    pub fn base_counters(&self) -> Counters {
        self.base_counters
    }

    /// How often hints lied, in the order of `HintFault::ALL`.
    pub fn hint_lies(&self) -> [u64; HINT_FAULTS] {
        self.hint_lies
    }

    /// Returns the recorded schedule choices (delays, drops, etc.) observed during execution.
    pub fn observed(&self) -> &ObservedSchedule {
        &self.observed
    }

    /// Schedule replay: ppm unused, world `Rng` unread.
    /// `DelayBind::Recorded` may pop `book` FIFOs; `Defaults` never does.
    pub fn use_schedule_replay(
        &mut self,
        book: ReplayBook,
        drops: Vec<DeliveryToken>,
        dups: Vec<DeliveryToken>,
        bind: DelayBind,
    ) {
        self.policy = DrainPolicy::Schedule {
            bind_delays: matches!(bind, DelayBind::Recorded),
            book,
            drops,
            dups,
        };
    }

    /// Returns the log of role transitions recorded for each node.
    pub fn role_log(&self) -> &[(Timestamp, NodeId, Role, Term)] {
        &self.role_log
    }

    /// Returns the current simulated time.
    pub fn now(&self) -> Timestamp {
        self.sched.now()
    }

    /// Peeks at the timestamp of the next pending event in the schedule.
    pub fn peek_time(&self) -> Option<Timestamp> {
        self.sched.peek_time()
    }

    /// Checks if the simulated network is connected between two nodes.
    pub fn connected(&self, from: NodeId, to: NodeId) -> bool {
        self.net.connected(from, to)
    }

    /// Checks if a node is currently simulated as alive (not crashed).
    pub fn alive(&self, id: NodeId) -> bool {
        self.idx(id).is_some_and(|i| self.alive[i])
    }

    /// Adds a dynamic message drop rule to the simulated network.
    pub fn add_drop_rule(&mut self, rule: DropRule) {
        self.drop_rules.push(rule);
    }

    /// Checks whether election safety properties hold globally.
    pub fn election_safety_ok(&self) -> bool {
        self.checker.election_safety_ok()
    }

    /// Returns any check failure that was recorded during the simulation run.
    pub fn check_fail(&self) -> Option<&CheckFail> {
        self.check_fail.as_ref()
    }

    /// Configures a node to skip waiting for vote persistence.
    pub fn set_skip_vote_persist(&mut self, node: NodeId, yes: bool) {
        self.set_mutant(node, yes.then_some(Mutant::SkipVotePersist));
    }

    /// Selects a deliberate protocol bug for one node (needs the `mutants` feature for `Some`).
    pub fn set_mutant(&mut self, node: NodeId, mutant: Option<Mutant>) {
        let Some(i) = self.idx(node) else {
            return;
        };
        self.mutants[i] = mutant;
        self.nodes[i].set_mutant(mutant);
    }

    /// Returns the log of all applied I/O operations and their outcomes.
    pub fn applied_io(&self) -> &[(NodeId, IoId, Result<(), IoError>)] {
        &self.applied_io
    }

    /// Pop and apply one heap event. Returns false if empty, past `max_ns`, or a check failed.
    pub fn step_once(&mut self) -> bool {
        if self.check_fail.is_some() {
            return false;
        }
        let Some(t) = self.sched.peek_time() else {
            return false;
        };
        let end = if self.quiet {
            self.cfg.max_ns.saturating_add(self.cfg.quiet_ns)
        } else {
            self.cfg.max_ns
        };
        if t.0 > end {
            return false;
        }
        let Some((time, seq, event)) = self.sched.pop() else {
            return false;
        };
        self.apply_world(time, seq, event);
        self.check_fail.is_none()
    }

    /// Directly injects a `WorldEvent` into the schedule at a specific time.
    pub fn inject_at(&mut self, time: Timestamp, event: WorldEvent) {
        self.sched.enqueue(time, event);
    }

    /// Enqueues a simulated failure for the next fsync operation on a given node.
    pub fn fail_next_fsync(&mut self, node: NodeId) {
        if self.idx(node).is_some() {
            self.sched
                .enqueue(self.sched.now(), WorldEvent::FailNextFsync { node });
        }
    }

    /// Enqueues a simulated failure for the next append operation on a given node.
    pub fn fail_next_append(&mut self, node: NodeId) {
        if self.idx(node).is_some() {
            self.sched
                .enqueue(self.sched.now(), WorldEvent::FailNextAppend { node });
        }
    }

    /// Returns a slice of the simulated disk bytes for a given node.
    pub fn disk_bytes(&self, node: NodeId) -> Option<&[u8]> {
        self.idx(node).map(|i| self.disks[i].bytes.as_slice())
    }

    /// Named base files on a node's disk, unused ones included.
    pub fn base_files(&self, node: NodeId) -> usize {
        self.idx(node).map_or(0, |i| self.disks[i].bases.len())
    }

    /// Returns the client replies gathered during the simulation.
    pub fn replies(&self) -> &[(ClientId, ClientResp)] {
        &self.replies
    }

    /// Returns the history of timers that have fired.
    pub fn timers_stepped(&self) -> &[(NodeId, TimerId)] {
        &self.timers_stepped
    }

    /// Returns a SHA-256 digest of the execution trace.
    pub fn digest(&self) -> [u8; 32] {
        self.trace.digest()
    }

    /// Returns the complete concatenated execution trace.
    pub fn encoded_trace(&self) -> Vec<u8> {
        self.trace.concat()
    }

    /// Returns the simulated durable length of the given node's disk.
    pub fn durable_len(&self, node: NodeId) -> Option<usize> {
        self.idx(node).map(|i| self.disks[i].durable_len)
    }

    /// Injects a recovery event for the specified node into the schedule.
    pub fn inject_recover(&mut self, node: NodeId) {
        if self.idx(node).is_none() {
            return;
        }
        self.sched
            .enqueue(self.sched.now(), WorldEvent::Recover { node });
    }

    /// Injects a client request event for the specified node into the schedule.
    pub fn inject_client(&mut self, node: NodeId, req: ClientReq) {
        if self.idx(node).is_none() {
            return;
        }
        self.sched
            .enqueue(self.sched.now(), WorldEvent::ClientInject { node, req });
    }

    /// Observers and dispatches a directly injected message send between nodes.
    pub fn inject_send(&mut self, from: NodeId, to: NodeId, msg: Message) {
        if self.idx(from).is_none() || self.idx(to).is_none() {
            return;
        }
        self.observe_outgoing(from, to, &msg);
        self.dispatch_send(from, to, msg);
    }

    /// Injects a raw timer expiration event directly without waiting for a delay.
    pub fn inject_timer(&mut self, node: NodeId, timer: TimerId) {
        if self.idx(node).is_none() {
            return;
        }
        let generation = self.bump_timer(node, timer);
        let at = Timestamp(self.sched.now().0.saturating_add(self.jitter()));
        self.sched.enqueue(
            at,
            WorldEvent::TimerFired {
                node,
                timer,
                generation,
            },
        );
    }

    /// Injects a crash event for a specific node into the schedule.
    pub fn inject_crash(&mut self, node: NodeId) {
        if self.idx(node).is_none() {
            return;
        }
        self.sched.enqueue(
            self.sched.now(),
            WorldEvent::Crash {
                node,
                torn_extra: None,
            },
        );
    }

    /// Injects a network partition (or connection) between two nodes symmetrically.
    pub fn inject_partition(&mut self, from: NodeId, to: NodeId, connected: bool) {
        self.inject_partition_ex(from, to, connected, false);
    }

    /// Injects a network partition with optional asymmetric connection properties.
    pub fn inject_partition_ex(
        &mut self,
        from: NodeId,
        to: NodeId,
        connected: bool,
        asymmetric: bool,
    ) {
        if self.idx(from).is_none() || self.idx(to).is_none() {
            return;
        }
        self.sched.enqueue(
            self.sched.now(),
            WorldEvent::Partition {
                from,
                to,
                connected,
                asymmetric,
            },
        );
    }

    /// Directly arms a new timer for the given node.
    pub fn inject_arm_timer(&mut self, node: NodeId, timer: TimerId, kind: TimerKind) {
        if self.idx(node).is_none() {
            return;
        }
        self.arm_timer(node, timer, kind);
    }

    /// Directly cancels an existing timer for the given node by bumping its generation.
    pub fn inject_cancel_timer(&mut self, node: NodeId, timer: TimerId) {
        if self.idx(node).is_none() {
            return;
        }
        self.bump_timer(node, timer);
    }

    /// Drains the schedule until idle or until a live leader is found and no non-timer events remain.
    pub fn drain(&mut self) {
        loop {
            if self.has_live_leader() && !self.sched.has_non_timer() {
                break;
            }
            if !self.step_once() {
                break;
            }
        }
        self.finish_checks();
    }

    /// Run until `max_ns` (or a check fail). Used by swarm/minify so extras
    /// behind heartbeats still fire.
    pub fn drain_horizon(&mut self) {
        while self.step_once() {}
        if self.cfg.quiet_ns > 0 && self.check_fail.is_none() {
            self.run_quiet_period();
        }
        self.finish_checks();
    }

    /// Stops every fault, brings every node back, waits for a leader, then writes once and reads
    /// every key the run touched. By then every node must have caught up as well. The write's answer proves the cluster still commits, because
    /// reads do not enter the log. A read's value shows whether an acknowledged write was lost.
    fn run_quiet_period(&mut self) {
        self.quiet = true;
        let start = Timestamp(self.cfg.max_ns);
        for i in 0..self.nodes.len() {
            self.disks[i].fail_next_fsync = false;
            self.disks[i].fail_next_append = false;
            self.disks[i].bases.disarm();
            self.nodes[i].set_reject_ok_ae(false);
            let limits = self.limits();
            self.nodes[i].set_limits(limits);
        }
        for a in 0..self.cfg.n {
            for b in (a + 1)..self.cfg.n {
                self.sched.enqueue(
                    start,
                    WorldEvent::Partition {
                        from: NodeId(a),
                        to: NodeId(b),
                        connected: true,
                        asymmetric: false,
                    },
                );
            }
            if !self.is_up(NodeId(a)) {
                self.sched
                    .enqueue(start, WorldEvent::Recover { node: NodeId(a) });
            }
        }
        let mut cmds = vec![
            Cmd::OpenSession,
            Cmd::Put {
                session: SessionId(0),
                key: QUIET_KEY.to_vec(),
                value: b"v".to_vec(),
            },
        ];
        cmds.extend(self.history.keys().into_iter().map(|key| Cmd::Get { key }));
        // A read can be the first to find that the leader's base is damaged. The leader steps down
        // then, so in such a run the client asks again. A swarm plan damages at most two nodes.
        let sixths: &[u64] = if self.base_damaged { &[1, 3, 5] } else { &[5] };
        for sixth in sixths {
            let ask_at = Timestamp(start.0.saturating_add(self.cfg.quiet_ns / 6 * sixth));
            for (i, cmd) in cmds.iter().enumerate() {
                self.sched.enqueue(
                    ask_at,
                    WorldEvent::ClientToLeader {
                        fallback: NodeId(0),
                        req: ClientReq {
                            client: QUIET_CLIENT,
                            request: RequestId(i as u64),
                            cmd: cmd.clone(),
                        },
                    },
                );
            }
        }
        while self.step_once() {}
        for (i, cmd) in cmds.iter().enumerate() {
            if !self.history.answered(QUIET_CLIENT, RequestId(i as u64)) {
                self.note_check(Err(CheckFail::new(
                    CheckName::Liveness,
                    format!(
                        "all nodes up and connected for {} ns, but {cmd:?} was not answered",
                        self.cfg.quiet_ns,
                    ),
                )));
            }
        }
        let commit = |n: &Node| n.commit_index();
        let furthest = self.nodes.iter().map(commit).max();
        for i in 0..self.nodes.len() {
            let node = &self.nodes[i];
            // Judged by the disk. Damage that no read has met yet is not held against the node.
            let bases = &self.disks[i].bases;
            let broken = node.base_ref().is_some_and(|b| bases.is_broken(b.root));
            let unhealed = broken && node.counters().disk_misses > 0;
            if Some(commit(node)) != furthest || unhealed {
                self.note_check(Err(CheckFail::new(
                    CheckName::Liveness,
                    format!(
                        "node {i} is left behind at {:?} of {furthest:?}, base still damaged: {unhealed}",
                        commit(node)
                    ),
                )));
            }
        }
    }

    /// Whether node `i` is configured to nack matching AppendEntries.
    fn rejects(&self, i: usize) -> bool {
        !self.quiet && self.cfg.buggify_reject_ok_ae >> i & 1 == 1
    }

    /// The limits every node runs with now. Low limits would refuse the requests of the quiet
    /// period, and a refused request looks like a cluster that makes no progress. The session
    /// limit stays, because it is part of the replicated state.
    fn limits(&self) -> Limits {
        if self.quiet {
            Limits {
                max_sessions: self.cfg.limits.max_sessions,
                ..Limits::default()
            }
        } else {
            self.cfg.limits
        }
    }

    /// Where a client that last talked to `known` ends up: `known` if it says it leads, else the
    /// live leader with the highest term. A deposed leader may not know it yet, and a client
    /// that stays with one is what a stale read needs.
    fn leader_for(&self, known: NodeId) -> NodeId {
        self.nodes
            .iter()
            .enumerate()
            .filter(|(i, n)| self.alive[*i] && n.role() == Role::Leader)
            .max_by_key(|(_, n)| (n.id() == known, n.current_term()))
            .map_or(known, |(_, n)| n.id())
    }

    /// Upper bound for a random delay: `max`, or almost nothing in the quiet period.
    fn delay_cap(&self, max: u64) -> u64 {
        if self.quiet {
            max.min(QUIET_DELAY_NS)
        } else {
            max
        }
    }

    /// Checks if any node in the cluster is currently an alive Leader.
    fn has_live_leader(&self) -> bool {
        self.nodes
            .iter()
            .enumerate()
            .any(|(i, n)| self.alive.get(i).copied().unwrap_or(false) && n.role() == Role::Leader)
    }

    /// Indicates whether the drain policy is using a recorded schedule replay.
    fn on_schedule(&self) -> bool {
        matches!(self.policy, DrainPolicy::Schedule { .. })
    }

    /// Election timeout for a schedule replay with no recorded value. Staggered by node: equal
    /// timeouts would split every vote forever.
    fn election_default(&self, node: NodeId) -> u64 {
        let base = if self.cfg.buggify_election_edge_max {
            self.cfg.election_max_ns
        } else {
            self.cfg.election_min_ns
        };
        base.saturating_add(u64::from(node.0).saturating_mul(ELECTION_STAGGER_NS))
    }

    /// Computes a random jitter delay to add to timer expirations (unless replaying a schedule).
    fn jitter(&mut self) -> u64 {
        if self.on_schedule() {
            return 0;
        }
        if self.cfg.jitter_max_ns == 0 {
            0
        } else {
            let max = self.delay_cap(self.cfg.jitter_max_ns);
            self.rng.delay_ns(0, max)
        }
    }

    /// Resolves a `NodeId` into its internal array index.
    fn idx(&self, id: NodeId) -> Option<usize> {
        let i = usize::from(id.0);
        if i < self.nodes.len() {
            Some(i)
        } else {
            None
        }
    }

    /// Increments the generation of a given timer for a node, invalidating previously scheduled events.
    fn bump_timer(&mut self, node: NodeId, timer: TimerId) -> u64 {
        let g = self.timer_gen.entry((node, timer)).or_insert(0);
        *g = g.saturating_add(1);
        *g
    }

    /// Verifies whether the specified timer generation matches the current generation.
    fn timer_is_current(&self, node: NodeId, timer: TimerId, generation: u64) -> bool {
        self.timer_gen.get(&(node, timer)).copied().unwrap_or(0) == generation
    }

    /// Arms a new timer of the given kind and enqueues its expiration event.
    fn arm_timer(&mut self, from: NodeId, id: TimerId, kind: TimerKind) {
        let generation = self.bump_timer(from, id);
        let now = self.sched.now();
        let life = self.idx(from).map(|i| self.life[i]).unwrap_or(0);
        let dur = match kind {
            TimerKind::Election => self.election_delay(from, life),
            TimerKind::Heartbeat => self.heartbeat_delay(from, life),
            TimerKind::BaseRetry => BASE_RETRY_NS,
            TimerKind::Apply => APPLY_NS,
        };
        let at = Timestamp(now.0.saturating_add(dur));
        self.sched.enqueue(
            at,
            WorldEvent::TimerFired {
                node: from,
                timer: id,
                generation,
            },
        );
    }

    /// Resolves the election timeout delay using the active policy (schedule or RNG).
    fn election_delay(&mut self, node: NodeId, life: u64) -> u64 {
        let key = (node.0, life);
        let fallback = self.election_default(node);
        match &mut self.policy {
            DrainPolicy::Schedule {
                bind_delays, book, ..
            } => {
                if *bind_delays {
                    queue_pop(&mut book.election, key).unwrap_or(fallback)
                } else {
                    fallback
                }
            }
            DrainPolicy::Swarm => {
                let dur = if self.cfg.buggify_election_edge_max && !self.quiet {
                    self.cfg.election_max_ns
                } else {
                    self.rng
                        .delay_ns(self.cfg.election_min_ns, self.cfg.election_max_ns)
                };
                let total = dur.saturating_add(self.jitter());
                queue_push(&mut self.observed.book.election, key, total);
                total
            }
        }
    }

    /// Resolves the heartbeat timeout delay using the active policy (schedule or RNG).
    fn heartbeat_delay(&mut self, node: NodeId, life: u64) -> u64 {
        let key = (node.0, life);
        let fallback = self.cfg.heartbeat_ns;
        match &mut self.policy {
            DrainPolicy::Schedule {
                bind_delays, book, ..
            } => {
                if *bind_delays {
                    queue_pop(&mut book.heartbeat, key).unwrap_or(fallback)
                } else {
                    fallback
                }
            }
            DrainPolicy::Swarm => {
                let total = fallback.saturating_add(self.jitter());
                queue_push(&mut self.observed.book.heartbeat, key, total);
                total
            }
        }
    }

    /// Resolves an I/O operation delay using the active policy (schedule or RNG).
    fn io_delay(&mut self, node: NodeId, queue: u8, extra: u64) -> u64 {
        let life = self.idx(node).map(|i| self.life[i]).unwrap_or(0);
        let key = (node.0, life, queue);
        let fallback = self.cfg.io_delay_min_ns.saturating_add(extra);
        match &mut self.policy {
            DrainPolicy::Schedule {
                bind_delays, book, ..
            } => {
                if *bind_delays {
                    queue_pop(&mut book.io_delay, key).unwrap_or(fallback)
                } else {
                    fallback
                }
            }
            DrainPolicy::Swarm => {
                let min = self.delay_cap(self.cfg.io_delay_min_ns);
                let max = self.delay_cap(self.cfg.io_delay_max_ns);
                let mut delay = self.rng.delay_ns(min, max).saturating_add(extra);
                if queue == IO_WAL_SYNC && self.cfg.buggify_slow_fsync && !self.quiet {
                    delay = delay.saturating_add(self.cfg.buggify_fsync_extra_ns);
                }
                let total = delay.saturating_add(self.jitter());
                queue_push(&mut self.observed.book.io_delay, key, total);
                total
            }
        }
    }

    /// Bumps generations for all timers belonging to a node (typically on crash/recovery).
    fn bump_all_timers(&mut self, node: NodeId) {
        let timers: Vec<TimerId> = self
            .timer_gen
            .keys()
            .filter_map(|(n, t)| (*n == node).then_some(*t))
            .collect();
        for timer in timers {
            self.bump_timer(node, timer);
        }
    }

    /// Re-initializes a node object in the internal nodes array (e.g., during recovery).
    fn reset_node(&mut self, i: usize, id: NodeId) {
        self.nodes[i] = make_node(id, self.cfg.n);
        let nack = self.rejects(i);
        self.nodes[i].set_reject_ok_ae(nack);
        let limits = self.limits();
        self.nodes[i].set_limits(limits);
        self.nodes[i].set_mutant(self.mutants[i]);
    }

    /// Checks if a node is currently simulated as alive (internal helper).
    fn is_up(&self, node: NodeId) -> bool {
        self.idx(node).is_some_and(|i| self.alive[i])
    }

    /// Records a role change for a given node if role logging is enabled.
    fn note_role(&mut self, node: NodeId) {
        if !self.cfg.record_roles {
            return;
        }
        let Some(n) = self.node(node) else {
            return;
        };
        let role = n.role();
        let term = n.current_term();
        let t = self.sched.now();
        self.role_log.push((t, node, role, term));
    }

    /// Sets the persistent `check_fail` error if a safety checker returns an `Err`.
    fn note_check(&mut self, r: Result<(), CheckFail>) {
        if self.check_fail.is_none() {
            if let Err(mut e) = r {
                if e.snapshots.is_empty() {
                    e.snapshots = self.node_snapshots();
                }
                self.check_fail = Some(e);
            }
        }
    }

    /// Captures a point-in-time snapshot of the state of all nodes.
    fn node_snapshots(&self) -> Vec<NodeSnap> {
        self.nodes
            .iter()
            .enumerate()
            .map(|(i, n)| NodeSnap {
                id: n.id(),
                alive: self.alive.get(i).copied().unwrap_or(false),
                life: self.life.get(i).copied().unwrap_or(0),
                role: n.role(),
                term: n.current_term(),
                commit: n.commit_index(),
                last_applied: n.last_applied(),
                last_index: n.last_log_index(),
                durable: n.durable(),
            })
            .collect()
    }

    /// Calls the checker's `observe_send` to ensure persist-before-send properties.
    fn observe_outgoing(&mut self, from: NodeId, to: NodeId, msg: &Message) {
        if !self.cfg.check_safety || !self.cfg.check_engineering {
            return;
        }
        let Some(i) = self.idx(from) else {
            return;
        };
        let mem = self.nodes[i].log();
        let r = self
            .checker
            .observe_send(from, to, msg, mem, &self.disks[i]);
        self.note_check(r);
    }

    /// Runs synchronous Raft invariants (e.g. log matching, commit monotonic) via `Checker`.
    fn run_checks(&mut self) {
        if !self.cfg.check_safety || self.check_fail.is_some() {
            return;
        }
        let engineering = self.cfg.check_engineering;
        let now = self.sched.now();
        let result = self.checker.after_event(
            CheckView {
                now,
                nodes: &self.nodes,
                alive: &self.alive,
                life: &self.life,
                disks: &self.disks,
            },
            engineering,
        );
        self.note_check(result);
    }

    /// Evaluates linearizability and liveness invariants after a simulation drain is complete.
    fn finish_checks(&mut self) {
        if self.cfg.check_safety && self.check_fail.is_none() {
            let r = self.history.linearizable();
            self.note_check(r);
        }
        if self.cfg.check_liveness && self.check_fail.is_none() {
            let now = self.sched.now();
            let last = self.last_fault_at;
            let election_max = self.cfg.election_max_ns;
            let n = self.cfg.n;
            let majority =
                majority_fully_connected(n, &self.alive, |a, b| self.net.connected(a, b));
            let result = self.checker.check_liveness(
                now,
                last,
                election_max,
                CheckView {
                    now,
                    nodes: &self.nodes,
                    alive: &self.alive,
                    life: &self.life,
                    disks: &self.disks,
                },
                majority,
            );
            self.note_check(result);
        }
    }

    /// Enqueues a message delivery event in the schedule at the calculated delivery time.
    fn enqueue_delivery(&mut self, d: Delivery) {
        let at = Timestamp(d.delivery_at.0.saturating_add(self.jitter()));
        self.sched.enqueue(
            at,
            WorldEvent::MessageDeliver {
                from: d.from,
                to: d.to,
                msg_id: d.msg_id,
                msg: d.msg,
            },
        );
    }

    /// Records a dropped message and enqueues a ghost event for tracing purposes.
    fn record_drop(&mut self, from: NodeId, to: NodeId, msg_id: MsgId, reason: DropReason) {
        self.dropped.push((from, to, msg_id, reason));
        self.sched.enqueue(
            self.sched.now(),
            WorldEvent::Dropped {
                from,
                to,
                msg_id,
                reason,
            },
        );
    }

    /// Identifies this send among all sends with the same content.
    fn next_token(&mut self, key: SendKey) -> DeliveryToken {
        let seen = self.send_seen.entry(key).or_insert(0);
        let nth = *seen;
        *seen = seen.saturating_add(1);
        DeliveryToken {
            from: key.from,
            to: key.to,
            hash: key.hash,
            nth,
        }
    }

    /// Claims a pre-recorded drop event from a replay schedule, if applicable.
    fn take_schedule_drop(&mut self, token: DeliveryToken) -> bool {
        match &mut self.policy {
            DrainPolicy::Schedule { drops, .. } => take_token(drops, token),
            DrainPolicy::Swarm => false,
        }
    }

    /// Claims a pre-recorded duplicate event from a replay schedule, if applicable.
    fn take_schedule_dup(&mut self, token: DeliveryToken) -> bool {
        match &mut self.policy {
            DrainPolicy::Schedule { dups, .. } => take_token(dups, token),
            DrainPolicy::Swarm => false,
        }
    }

    /// Retrieves the next recorded network delay for a specific message type.
    fn pop_send_delay(&mut self, key: SendKey, bind: bool, fallback: u64) -> u64 {
        if !bind {
            return fallback;
        }
        match &mut self.policy {
            DrainPolicy::Schedule { book, .. } => {
                queue_pop(&mut book.send_delay, key).unwrap_or(fallback)
            }
            DrainPolicy::Swarm => fallback,
        }
    }

    /// Dispatches an outgoing message to the network subsystem using either schedule or swarm rules.
    fn dispatch_send(&mut self, from: NodeId, to: NodeId, msg: Message) {
        if self.on_schedule() {
            self.dispatch_send_schedule(from, to, msg);
        } else {
            self.dispatch_send_swarm(from, to, msg);
        }
    }

    /// Dispatches a message according to a fixed replay schedule.
    fn dispatch_send_schedule(&mut self, from: NodeId, to: NodeId, msg: Message) {
        let now = self.sched.now();
        let key = send_key(from, to, &msg);
        let token = self.next_token(key);
        let targeted = self
            .drop_rules
            .iter()
            .any(|rule| rule.matches(from, to, &msg));
        let min_delay = self.cfg.net_delay_min_ns.max(SCHEDULE_MIN_SEND_NS);
        let bind = matches!(
            self.policy,
            DrainPolicy::Schedule {
                bind_delays: true,
                ..
            }
        );
        let loss = targeted || self.take_schedule_drop(token);
        // The swarm records no delay for a lost or partitioned send, so do not consume one.
        let delay = if loss || !self.net.connected(from, to) {
            0
        } else {
            self.pop_send_delay(key, bind, min_delay)
        };
        match self.net.send(from, to, msg.clone(), now, delay, loss) {
            SendOutcome::Deliver(d) => {
                self.enqueue_delivery(d);
                if self.take_schedule_dup(token) {
                    self.dup_sends = self.dup_sends.saturating_add(1);
                    let delay2 = self.pop_send_delay(key, bind, min_delay);
                    match self.net.send_duplicate(from, to, msg, now, delay2) {
                        SendOutcome::Deliver(d2) => self.enqueue_delivery(d2),
                        SendOutcome::Dropped {
                            msg_id,
                            from,
                            to,
                            reason,
                        } => self.record_drop(from, to, msg_id, reason),
                    }
                }
            }
            SendOutcome::Dropped {
                msg_id,
                from,
                to,
                reason,
            } => self.record_drop(from, to, msg_id, reason),
        }
    }

    /// Dispatches a message randomly simulating network delays, drops, and duplicates (swarm mode).
    fn dispatch_send_swarm(&mut self, from: NodeId, to: NodeId, msg: Message) {
        let now = self.sched.now();
        let key = send_key(from, to, &msg);
        let token = self.next_token(key);
        let targeted = self
            .drop_rules
            .iter()
            .any(|rule| rule.matches(from, to, &msg));
        let rolled_loss =
            !targeted && !self.quiet && self.cfg.drop_ppm != 0 && self.rng.bool(self.cfg.drop_ppm);
        let loss = targeted || rolled_loss;
        let min = self.delay_cap(self.cfg.net_delay_min_ns);
        let max = self.delay_cap(self.cfg.net_delay_max_ns);
        let delay = self.rng.delay_ns(min, max);
        match self.net.send(from, to, msg.clone(), now, delay, loss) {
            SendOutcome::Deliver(d) => {
                let jit = self.jitter();
                queue_push(
                    &mut self.observed.book.send_delay,
                    key,
                    delay.saturating_add(jit),
                );
                let at = Timestamp(d.delivery_at.0.saturating_add(jit));
                self.sched.enqueue(
                    at,
                    WorldEvent::MessageDeliver {
                        from: d.from,
                        to: d.to,
                        msg_id: d.msg_id,
                        msg: d.msg,
                    },
                );
                if !self.quiet && self.cfg.dup_ppm != 0 && self.rng.bool(self.cfg.dup_ppm) {
                    self.dup_sends = self.dup_sends.saturating_add(1);
                    self.observed.dups.push(token);
                    let delay2 = self.rng.delay_ns(min, max);
                    let jit2 = self.jitter();
                    queue_push(
                        &mut self.observed.book.send_delay,
                        key,
                        delay2.saturating_add(jit2),
                    );
                    match self.net.send_duplicate(from, to, msg, now, delay2) {
                        SendOutcome::Deliver(d2) => {
                            let at2 = Timestamp(d2.delivery_at.0.saturating_add(jit2));
                            self.sched.enqueue(
                                at2,
                                WorldEvent::MessageDeliver {
                                    from: d2.from,
                                    to: d2.to,
                                    msg_id: d2.msg_id,
                                    msg: d2.msg,
                                },
                            );
                        }
                        SendOutcome::Dropped {
                            msg_id,
                            from,
                            to,
                            reason,
                        } => self.record_drop(from, to, msg_id, reason),
                    }
                }
            }
            SendOutcome::Dropped {
                msg_id,
                from,
                to,
                reason,
            } => {
                if rolled_loss {
                    self.observed.drops.push(token);
                }
                self.record_drop(from, to, msg_id, reason);
            }
        }
    }

    /// Determines how many trailing un-fsynced bytes to discard upon a simulated crash.
    fn resolve_torn_extra(&mut self, node: NodeId, specified: Option<u64>) -> u64 {
        let extra = if let Some(extra) = specified {
            extra
        } else if let DrainPolicy::Schedule {
            bind_delays, book, ..
        } = &self.policy
        {
            let key = (self.sched.now().0, node.0);
            if *bind_delays {
                book.torn.get(&key).copied().unwrap_or(0)
            } else {
                0
            }
        } else {
            let Some(i) = self.idx(node) else {
                return 0;
            };
            if !self.cfg.torn_suffix {
                return 0;
            }
            let tail = self.disks[i]
                .bytes
                .len()
                .saturating_sub(self.disks[i].durable_len) as u64;
            if tail == 0 {
                0
            } else {
                self.rng.delay_ns(0, tail)
            }
        };
        if extra > 0 {
            self.torn_applied = true;
        }
        extra
    }

    /// Evaluates whether an enqueued event applies to an obsolete node incarnation and should be ignored.
    fn is_ghost(&self, event: &WorldEvent) -> bool {
        match event {
            WorldEvent::TimerFired {
                node,
                timer,
                generation,
            } => !self.is_up(*node) || !self.timer_is_current(*node, *timer, *generation),
            WorldEvent::MessageDeliver { to, .. } => !self.is_up(*to),
            WorldEvent::IoComplete { node, life, .. }
            | WorldEvent::BaseDone { node, life, .. }
            | WorldEvent::BlockRead { node, life, .. } => !self
                .idx(*node)
                .is_some_and(|i| self.life[i] == *life && self.alive[i]),
            WorldEvent::ClientInject { node, .. } => !self.is_up(*node),
            WorldEvent::Crash { node, .. } => !self.is_up(*node),
            WorldEvent::Recover { node } => self
                .idx(*node)
                .is_some_and(|i| self.alive[i] && self.life[i] > 0),
            _ => false,
        }
    }

    /// Cleans up resources (e.g. network queues) for an event that was deemed a ghost.
    fn dismiss_ghost(&mut self, event: &WorldEvent) {
        if let WorldEvent::MessageDeliver { msg_id, .. } = event {
            self.net.take(*msg_id);
        }
    }

    /// The event as its client can send it now, with a real session id. `None` if the client
    /// waits for its session, or asks for one that it already has.
    fn bind_session(&mut self, mut event: WorldEvent) -> Option<WorldEvent> {
        let (WorldEvent::ClientInject { req, .. } | WorldEvent::ClientToLeader { req, .. }) =
            &mut event
        else {
            return Some(event);
        };
        let client = req.client;
        match &mut req.cmd {
            Cmd::Get { .. } => Some(event),
            Cmd::OpenSession => {
                (!self.sessions.contains_key(&(client, req.request))).then_some(event)
            }
            Cmd::Put { session, .. } => match self.sessions.get(&(client, RequestId(session.0))) {
                Some(id) => {
                    *session = *id;
                    Some(event)
                }
                None => {
                    self.held.push(event);
                    None
                }
            },
        }
    }

    /// A client learned a session. It sends what waited for it now.
    fn learn_session(&mut self, client: ClientId, request: RequestId, id: SessionId) {
        self.sessions.entry((client, request)).or_insert(id);
        let now = self.sched.now();
        for event in std::mem::take(&mut self.held) {
            self.sched.enqueue(now, event);
        }
    }

    /// Processes a single `WorldEvent`, updating global state and optionally stepping the target node.
    fn apply_world(&mut self, time: Timestamp, seq: u64, event: WorldEvent) {
        let Some(event) = self.bind_session(event) else {
            return;
        };
        let event = match event {
            WorldEvent::ClientToLeader { fallback, req } => WorldEvent::ClientInject {
                node: self.leader_for(fallback),
                req,
            },
            other => other,
        };
        if self.is_ghost(&event) {
            self.show_event(time, &event, true);
            self.dismiss_ghost(&event);
            return;
        }
        let event = match event {
            WorldEvent::Crash { node, torn_extra } => {
                let torn = self.resolve_torn_extra(node, torn_extra);
                self.observed.book.torn.insert((time.0, node.0), torn);
                WorldEvent::Crash {
                    node,
                    torn_extra: Some(torn),
                }
            }
            other => other,
        };
        self.trace.record(time, seq, &event);
        self.show_event(time, &event, false);
        self.event_seq = seq;
        match event {
            WorldEvent::TimerFired { node, timer, .. } => {
                self.timers_stepped.push((node, timer));
                self.step_node(node, Event::TimerFired { timer });
            }
            WorldEvent::MessageDeliver {
                from,
                to,
                msg_id,
                msg,
            } => {
                self.net.take(msg_id);
                self.delivered.push((from, to, msg_id));
                self.messages.push((from, to, msg.clone()));
                self.step_node(to, Event::MessageReceived { from, msg });
            }
            WorldEvent::IoComplete {
                node,
                id,
                result,
                sync,
                ..
            } => {
                let Some(i) = self.idx(node) else {
                    return;
                };
                self.disks[i].complete(sync, result);
                self.applied_io.push((node, id, result));
                self.step_node(node, Event::IoComplete { id, result });
            }
            WorldEvent::BaseDone {
                node,
                id,
                synced,
                result,
                ..
            } => {
                if let (Some(i), Some(root)) = (self.idx(node), synced) {
                    self.disks[i].bases.complete(root);
                }
                self.step_node(node, Event::BaseDone { id, result });
            }
            WorldEvent::BlockRead {
                node, read, result, ..
            } => self.step_node(node, Event::BlockRead { read, result }),
            WorldEvent::BaseFault { node, fault } => {
                if let Some(i) = self.idx(node) {
                    let used = self.disks[i].named_base().map(|base| base.root);
                    self.disks[i].bases.inject(fault, used);
                    self.base_damaged |= used.is_some() && BaseFault::DAMAGE.contains(&fault);
                }
            }
            WorldEvent::Crash { node, torn_extra } => {
                let Some(i) = self.idx(node) else {
                    return;
                };
                let extra = torn_extra.unwrap_or(0) as usize;
                self.alive[i] = false;
                self.life[i] = self.life[i].saturating_add(1);
                self.bump_all_timers(node);
                // From the event itself, so that a replay needs no more than the torn length.
                let mut fate = Rng::new(time.0 ^ u64::from(node.0));
                self.disks[i].crash_with_fate(extra, &mut fate);
                self.hints[i] = SimHint::default();
                self.reset_node(i, node);
                self.last_fault_at = time;
            }
            WorldEvent::Partition {
                from,
                to,
                connected,
                asymmetric,
            } => {
                self.net.set_connected(from, to, connected, asymmetric);
                self.last_fault_at = time;
            }
            WorldEvent::ClientInject { node, req } => {
                self.history.invoke(time, seq, &req);
                if let Some(t) = &mut self.timeline {
                    let op = self.history.position(req.client, req.request);
                    t.push(time, "ask", &format!(r#","node":{},"op":{op}"#, node.0));
                }
                self.step_node(node, Event::ClientRequest { req });
            }
            WorldEvent::Recover { node } => {
                let Some(i) = self.idx(node) else {
                    return;
                };
                let durable = self.disks[i].recover_scan();
                self.alive[i] = true;
                self.reset_node(i, node);
                self.step_node(node, Event::Recover { durable });
            }
            // `ClientToLeader` became `ClientInject` above.
            WorldEvent::Dropped { .. } | WorldEvent::ClientToLeader { .. } => {}
            WorldEvent::FailNextFsync { node } => {
                if let Some(i) = self.idx(node) {
                    self.disks[i].fail_next_fsync = true;
                }
            }
            WorldEvent::FailNextAppend { node } => {
                if let Some(i) = self.idx(node) {
                    self.disks[i].fail_next_append = true;
                }
            }
        }
        self.run_checks();
        if self.timeline.is_some() {
            let snaps = self.node_snapshots();
            if let Some(t) = &mut self.timeline {
                t.nodes(time, &snaps);
            }
        }
    }

    /// Records what the run looks like from now on, for `timeline`.
    pub fn record_timeline(&mut self) {
        self.timeline = Some(Timeline::default());
    }

    /// The recorded timeline, with the messages that are still on their way.
    pub fn timeline(&self) -> Option<Timeline> {
        let mut t = self.timeline.clone()?;
        for (_, sent, from, to, msg) in self.net.in_flight() {
            t.message((sent, self.now()), (from, to), msg, "flying");
        }
        Some(t)
    }

    pub fn history(&self) -> &History {
        &self.history
    }

    /// Adds `event` to the timeline before it is applied. A `ghost` never will be.
    fn show_event(&mut self, at: Timestamp, event: &WorldEvent, ghost: bool) {
        let Some(t) = &mut self.timeline else {
            return;
        };
        match event {
            WorldEvent::MessageDeliver {
                from,
                to,
                msg_id,
                msg,
            } => {
                let sent = self.net.sent_at(*msg_id).unwrap_or(at);
                let fate = if ghost { "down" } else { "ok" };
                t.message((sent, at), (*from, *to), msg, fate);
            }
            _ if ghost => {}
            WorldEvent::Dropped {
                from, to, reason, ..
            } => {
                let why = match reason {
                    DropReason::Loss => "loss",
                    DropReason::Partition => "cut",
                };
                let fields = format!(r#","from":{},"to":{},"why":"{why}""#, from.0, to.0);
                t.push(at, "lost", &fields);
            }
            WorldEvent::Partition {
                from,
                to,
                connected,
                asymmetric,
            } => {
                for (a, b) in [(from, to), (to, from)] {
                    let applies = a == from || !asymmetric;
                    if applies && self.net.connected(*a, *b) != *connected {
                        let fields = format!(r#","from":{},"to":{},"up":{connected}"#, a.0, b.0);
                        t.push(at, "link", &fields);
                    }
                }
            }
            WorldEvent::Crash { node, .. } => {
                t.push(at, "crash", &format!(r#","node":{}"#, node.0))
            }
            WorldEvent::Recover { node } => t.push(at, "start", &format!(r#","node":{}"#, node.0)),
            WorldEvent::FailNextFsync { node } | WorldEvent::FailNextAppend { node } => {
                t.push(at, "bad-disk", &format!(r#","node":{}"#, node.0));
            }
            WorldEvent::BaseFault { node, fault } => {
                let fields = format!(r#","node":{},"fault":"{fault:?}""#, node.0);
                t.push(at, "bad-base", &fields);
            }
            WorldEvent::TimerFired { .. }
            | WorldEvent::IoComplete { .. }
            | WorldEvent::BaseDone { .. }
            | WorldEvent::BlockRead { .. }
            | WorldEvent::ClientInject { .. }
            | WorldEvent::ClientToLeader { .. } => {}
        }
    }

    /// Forwards an `Event` to a specific node's state machine, interpreting the resulting `Effect`s.
    fn step_node(&mut self, node: NodeId, event: Event) {
        let Some(i) = self.idx(node) else {
            return;
        };
        let before = self.nodes[i].counters();
        let effects = self.nodes[i].step(event);
        let after = self.nodes[i].counters();
        let sum = &mut self.base_counters;
        sum.bases_built += after.bases_built - before.bases_built;
        sum.bases_received += after.bases_received - before.bases_received;
        sum.base_failures += after.base_failures - before.base_failures;
        sum.disk_misses += after.disk_misses - before.disk_misses;
        sum.hint_reads += after.hint_reads - before.hint_reads;
        sum.disk_reads += after.disk_reads - before.disk_reads;
        sum.hint_absent += after.hint_absent - before.hint_absent;
        sum.hint_refused += after.hint_refused - before.hint_refused;
        self.interpret(node, effects);
        self.note_role(node);
    }

    /// What the hint of node `i` says about `name`, and when. `on_disk` is what it would have to be.
    fn ask_hint(
        &mut self,
        i: usize,
        name: Hash,
        read: IoId,
        root: Hash,
        on_disk: Result<Vec<u8>, IoError>,
    ) -> Vec<(u64, Result<Vec<u8>, IoError>)> {
        let bases = &self.disks[i].bases;
        let (Ok(block), Ok(file)) = (&on_disk, bases.file(root)) else {
            return self.hints[i].honest(name);
        };
        if self.cfg.hint_liars >> i & 1 == 0 {
            return self.hints[i].honest(name);
        }
        let truth = Truth {
            block,
            file,
            old_file: bases.last_deleted(),
        };
        // From the question itself, so that a replay needs no more than the event.
        let mut fate = Rng::new(self.sched.now().0 ^ read.local.rotate_left(40) ^ i as u64);
        let (fault, answers) = self.hints[i].lie(&truth, self.cfg.hint_faults, &mut fate);
        if let Some(fault) = fault {
            self.hint_lies[fault as usize] += 1;
        }
        answers
    }

    /// A halted node is a crashed process that a supervisor restarts.
    fn restart_halted(&mut self, node: NodeId, now: Timestamp) {
        self.sched.enqueue(
            now,
            WorldEvent::Crash {
                node,
                torn_extra: None,
            },
        );
        let up = Timestamp(now.0.saturating_add(self.cfg.election_max_ns));
        self.sched.enqueue(up, WorldEvent::Recover { node });
    }

    /// Evaluates and enqueues the `Effect`s produced by a node in response to an event.
    fn interpret(&mut self, from: NodeId, effects: Vec<Effect>) {
        let now = self.sched.now();
        for effect in effects {
            match effect {
                Effect::IoSubmit { id, op } => {
                    let Some(i) = self.idx(from) else {
                        continue;
                    };
                    let pending = self.disks[i].apply_op(id, &op);
                    let queue = match op {
                        IoOp::Append { .. } => IO_WAL,
                        IoOp::Fsync | IoOp::Replace { .. } => IO_WAL_SYNC,
                    };
                    let delay = self.io_delay(from, queue, 0);
                    let at = Timestamp(now.0.saturating_add(delay));
                    self.sched.enqueue(
                        at,
                        WorldEvent::IoComplete {
                            node: from,
                            id: pending.id,
                            result: pending.result,
                            sync: pending.sync,
                            life: self.life[i],
                        },
                    );
                }
                Effect::BaseSubmit { id, op } => {
                    let Some(i) = self.idx(from) else {
                        continue;
                    };
                    let result = self.disks[i].bases.run(&op);
                    let is_slow = matches!(op, BaseOp::Build(_) | BaseOp::Check { .. });
                    let extra = if is_slow && !self.quiet {
                        self.cfg.slow_build_ns
                    } else {
                        0
                    };
                    let delay = self.io_delay(from, IO_BASE, extra);
                    let synced = match op {
                        BaseOp::Sync { root } if result.is_ok() => Some(root),
                        _ => None,
                    };
                    self.sched.enqueue(
                        Timestamp(now.0.saturating_add(delay)),
                        WorldEvent::BaseDone {
                            node: from,
                            id,
                            synced,
                            result,
                            life: self.life[i],
                        },
                    );
                }
                Effect::ReadBlock {
                    read,
                    root,
                    name,
                    offset,
                    len,
                    source,
                } => {
                    let Some(i) = self.idx(from) else {
                        continue;
                    };
                    let on_disk = self.disks[i].bases.read(root, offset, len as usize);
                    let (queue, answers) = match source {
                        BlockSource::Disk => (IO_BLOCK, vec![(0, on_disk)]),
                        BlockSource::Hint => (IO_HINT, self.ask_hint(i, name, read, root, on_disk)),
                    };
                    for (extra, result) in answers {
                        let delay = self.io_delay(from, queue, extra);
                        self.sched.enqueue(
                            Timestamp(now.0.saturating_add(delay)),
                            WorldEvent::BlockRead {
                                node: from,
                                read,
                                result,
                                life: self.life[i],
                            },
                        );
                    }
                }
                Effect::OfferHint { name, bytes } => {
                    if let Some(i) = self.idx(from) {
                        self.hints[i].offer(name, bytes);
                    }
                }
                Effect::Discard(_) => {}
                Effect::DropBases { keep } => {
                    if let Some(i) = self.idx(from) {
                        self.disks[i].bases.drop_all_but(keep);
                    }
                }
                Effect::Send { to, msg } => {
                    self.observe_outgoing(from, to, &msg);
                    self.dispatch_send(from, to, msg);
                }
                Effect::ArmTimer { id, kind } => {
                    self.arm_timer(from, id, kind);
                }
                Effect::CancelTimer { id } => {
                    self.bump_timer(from, id);
                }
                Effect::Reply { to, request, resp } => {
                    if let Some(t) = &mut self.timeline {
                        let op = self.history.position(to, request);
                        let said = answer(&resp);
                        let fields = format!(r#","node":{},"op":{op},"said":{said}"#, from.0);
                        t.push(now, "answer", &fields);
                    }
                    let r = self
                        .history
                        .complete(now, self.event_seq, to, request, resp.clone());
                    self.note_check(r);
                    if let ClientResp::Session { id } = resp {
                        self.learn_session(to, request, id);
                    }
                    self.replies.push((to, resp));
                }
                Effect::Halt => self.restart_halted(from, now),
            }
        }
    }
}

/// Helper to instantiate a new `Node` with the appropriate peer set based on cluster size.
fn make_node(id: NodeId, n: u8) -> Node {
    let peers = (0..n).map(NodeId).filter(|&p| p != id).collect();
    Node::new(id, peers)
}

/// Executes a default simulated scenario on a cluster to generate a trace digest.
pub fn run(seed: u64, cfg: SimConfig) -> [u8; 32] {
    let n = cfg.n;
    let mut cluster = Cluster::new(seed, cfg);
    for i in 0..n {
        cluster.inject_recover(NodeId(i));
    }
    cluster.drain();
    cluster.inject_client(
        NodeId(0),
        ClientReq {
            client: ClientId(1),
            request: RequestId(0),
            cmd: Cmd::OpenSession,
        },
    );
    cluster.inject_client(
        NodeId(0),
        ClientReq {
            client: ClientId(1),
            request: RequestId(1),
            cmd: Cmd::Put {
                session: SessionId(0),
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
        },
    );
    cluster.drain();
    cluster.inject_client(
        NodeId(0),
        ClientReq {
            client: ClientId(1),
            request: RequestId(2),
            cmd: Cmd::Get { key: b"k".to_vec() },
        },
    );
    cluster.drain();
    if n >= 2 {
        cluster.inject_send(NodeId(0), NodeId(1), Message::Ping);
        cluster.drain();
    }
    cluster.inject_timer(NodeId(0), TimerId(1));
    cluster.drain();
    cluster.digest()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronos_protocol::{ClientReq, ClientResp, Cmd, RequestId, Role, TIMER_ELECTION};

    fn solo_node() -> Node {
        Node::new(NodeId(0), Vec::new())
    }

    fn become_leader(node: &mut Node, disk: &mut SimDisk) {
        drive(node, disk, Event::Recover { durable: vec![] });
        drive(
            node,
            disk,
            Event::TimerFired {
                timer: TIMER_ELECTION,
            },
        );
        assert_eq!(node.role(), Role::Leader);
        // The no-op is entry 1, so this session is 2.
        let session = SessionId(2);
        let open = Event::ClientRequest { req: open_req() };
        assert_eq!(
            drive(node, disk, open),
            vec![(ClientId(1), ClientResp::Session { id: session })]
        );
    }

    fn open_req() -> ClientReq {
        ClientReq {
            client: ClientId(1),
            request: RequestId(0),
            cmd: Cmd::OpenSession,
        }
    }

    fn put() -> Event {
        Event::ClientRequest {
            req: ClientReq {
                client: ClientId(1),
                request: RequestId(1),
                cmd: Cmd::Put {
                    session: SessionId(2),
                    key: b"k".to_vec(),
                    value: b"v".to_vec(),
                },
            },
        }
    }

    fn get_req(request: u64) -> Event {
        Event::ClientRequest {
            req: ClientReq {
                client: ClientId(1),
                request: RequestId(request),
                cmd: Cmd::Get { key: b"k".to_vec() },
            },
        }
    }

    fn get() -> Event {
        get_req(2)
    }

    fn quiet_cfg() -> SimConfig {
        SimConfig {
            n: 2,
            jitter_max_ns: 0,
            ..SimConfig::default()
        }
    }

    /// Uses the session of `open_req`.
    fn put_req() -> ClientReq {
        ClientReq {
            client: ClientId(1),
            request: RequestId(1),
            cmd: Cmd::Put {
                session: SessionId(0),
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
        }
    }

    fn get_client(request: u64) -> ClientReq {
        ClientReq {
            client: ClientId(1),
            request: RequestId(request),
            cmd: Cmd::Get { key: b"k".to_vec() },
        }
    }

    fn raft_cfg() -> SimConfig {
        SimConfig {
            n: 3,
            jitter_max_ns: 0,
            ..SimConfig::default()
        }
    }

    fn leader_of(cluster: &Cluster) -> Option<NodeId> {
        (0..cluster.nodes.len())
            .map(|i| NodeId(i as u8))
            .find(|&id| {
                cluster.alive(id) && cluster.node(id).is_some_and(|n| n.role() == Role::Leader)
            })
    }

    fn recover_all(cluster: &mut Cluster) {
        let n = cluster.nodes.len() as u8;
        for i in 0..n {
            cluster.inject_recover(NodeId(i));
        }
        cluster.drain();
    }

    #[test]
    fn put_get_via_sim_disk() {
        let mut node = solo_node();
        let mut disk = SimDisk::new();
        become_leader(&mut node, &mut disk);
        let put_replies = drive(&mut node, &mut disk, put());
        assert_eq!(
            put_replies,
            vec![(
                ClientId(1),
                ClientResp::Ok {
                    value: b"v".to_vec()
                }
            )]
        );
        let get_replies = drive(&mut node, &mut disk, get());
        assert_eq!(
            get_replies,
            vec![(
                ClientId(1),
                ClientResp::Ok {
                    value: b"v".to_vec()
                }
            )]
        );
    }

    #[test]
    fn fsync_err_stops_the_node_and_recover_drops_the_unsynced_put() {
        let mut node = solo_node();
        let mut disk = SimDisk::new();
        become_leader(&mut node, &mut disk);
        disk.fail_next_fsync = true;
        let put_replies = drive(&mut node, &mut disk, put());
        assert_eq!(
            put_replies,
            vec![(
                ClientId(1),
                ClientResp::Err(chronos_protocol::ClientError::Io)
            )]
        );
        assert!(drive(&mut node, &mut disk, get()).is_empty());

        disk.crash();
        let durable = disk.recover_scan();
        drive(&mut node, &mut disk, Event::Recover { durable });
        drive(
            &mut node,
            &mut disk,
            Event::TimerFired {
                timer: TIMER_ELECTION,
            },
        );
        assert_eq!(
            drive(&mut node, &mut disk, get_req(3)),
            vec![(
                ClientId(1),
                ClientResp::Err(chronos_protocol::ClientError::NotFound)
            )]
        );
    }

    #[test]
    fn crash_before_fsync_drops_put() {
        let mut node = solo_node();
        let mut disk = SimDisk::new();
        become_leader(&mut node, &mut disk);
        let durable_before = disk.durable_len;
        let effects = node.step(put());
        disk.submit(&effects);
        assert_eq!(disk.durable_len, durable_before);
        disk.crash();

        let mut restarted = solo_node();
        let durable = disk.durable_prefix().to_vec();
        drive(&mut restarted, &mut disk, Event::Recover { durable });
        drive(
            &mut restarted,
            &mut disk,
            Event::TimerFired {
                timer: TIMER_ELECTION,
            },
        );
        let get_replies = drive(&mut restarted, &mut disk, get());
        assert_eq!(
            get_replies,
            vec![(
                ClientId(1),
                ClientResp::Err(chronos_protocol::ClientError::NotFound)
            )]
        );
    }

    #[test]
    fn ping_from_0_to_1_delivered_once() {
        let mut cluster = Cluster::new(1, quiet_cfg());
        cluster.inject_recover(NodeId(0));
        cluster.inject_recover(NodeId(1));
        cluster.drain();
        cluster.inject_send(NodeId(0), NodeId(1), Message::Ping);
        cluster.drain();
        let ping = cluster.delivered().last().copied().expect("ping delivered");
        assert_eq!(ping.0, NodeId(0));
        assert_eq!(ping.1, NodeId(1));
    }

    #[test]
    fn heap_put_get_replies() {
        let mut cluster = Cluster::new(
            1,
            SimConfig {
                n: 1,
                jitter_max_ns: 0,
                ..SimConfig::default()
            },
        );
        cluster.inject_recover(NodeId(0));
        cluster.drain();
        cluster.inject_client(NodeId(0), open_req());
        cluster.inject_client(NodeId(0), put_req());
        cluster.drain();
        cluster.inject_client(NodeId(0), get_client(2));
        cluster.drain();
        assert_eq!(
            cluster.replies(),
            &[
                (ClientId(1), ClientResp::Session { id: SessionId(2) }),
                (
                    ClientId(1),
                    ClientResp::Ok {
                        value: b"v".to_vec()
                    }
                ),
                (
                    ClientId(1),
                    ClientResp::Ok {
                        value: b"v".to_vec()
                    }
                ),
            ]
        );
    }

    #[test]
    fn cancel_then_rearm_same_timer_does_not_deliver_stale_fire() {
        let mut cluster = Cluster::new(
            1,
            SimConfig {
                n: 1,
                jitter_max_ns: 0,
                ..SimConfig::default()
            },
        );
        cluster.inject_arm_timer(NodeId(0), TimerId(1), TimerKind::Heartbeat);
        cluster.inject_cancel_timer(NodeId(0), TimerId(1));
        cluster.inject_arm_timer(NodeId(0), TimerId(1), TimerKind::Heartbeat);
        cluster.drain();
        assert_eq!(cluster.timers_stepped(), &[(NodeId(0), TimerId(1))]);
    }

    #[test]
    fn heap_crash_before_fsync_drops_put_and_ignores_stale_complete() {
        let mut cluster = Cluster::new(
            1,
            SimConfig {
                n: 1,
                jitter_max_ns: 0,
                torn_suffix: false,
                ..SimConfig::default()
            },
        );
        cluster.inject_recover(NodeId(0));
        cluster.drain();
        cluster.inject_client(NodeId(0), open_req());
        cluster.drain();
        let durable = cluster.durable_len(NodeId(0));
        cluster.inject_client(NodeId(0), put_req());
        cluster.inject_crash(NodeId(0));
        cluster.drain();
        assert!(!cluster.alive(NodeId(0)));
        assert_eq!(cluster.durable_len(NodeId(0)), durable);
        cluster.inject_recover(NodeId(0));
        cluster.drain();
        cluster.inject_client(NodeId(0), get_client(2));
        cluster.drain();
        assert_eq!(
            cluster.replies().last(),
            Some(&(
                ClientId(1),
                ClientResp::Err(chronos_protocol::ClientError::NotFound)
            ))
        );
    }

    #[test]
    fn partition_drops_send() {
        let mut cluster = Cluster::new(1, quiet_cfg());
        cluster.inject_recover(NodeId(0));
        cluster.inject_recover(NodeId(1));
        cluster.drain();
        cluster.inject_partition(NodeId(0), NodeId(1), false);
        cluster.drain();
        let n = cluster.delivered().len();
        cluster.inject_send(NodeId(0), NodeId(1), Message::Ping);
        cluster.drain();
        assert_eq!(cluster.delivered().len(), n);
    }

    #[test]
    fn run_same_seed_same_digest() {
        let a = run(42, SimConfig::default());
        let b = run(42, SimConfig::default());
        assert_eq!(a, b);
    }

    #[test]
    fn run_different_seeds_different_digest() {
        let a = run(42, SimConfig::default());
        let b = run(43, SimConfig::default());
        assert_ne!(a, b);
    }

    #[test]
    fn three_nodes_elect_one_leader() {
        let mut cluster = Cluster::new(7, raft_cfg());
        recover_all(&mut cluster);
        assert_eq!(
            (0..3)
                .filter(|&i| cluster
                    .node(NodeId(i))
                    .is_some_and(|n| n.role() == Role::Leader))
                .count(),
            1
        );
        assert_eq!(
            (0..3)
                .filter(|&i| cluster
                    .node(NodeId(i))
                    .is_some_and(|n| n.role() == Role::Follower))
                .count(),
            2
        );
    }

    #[test]
    fn put_on_leader_applied_on_all() {
        let mut cluster = Cluster::new(11, raft_cfg());
        recover_all(&mut cluster);
        let leader = leader_of(&cluster).expect("leader");
        cluster.inject_client(leader, open_req());
        cluster.inject_client(leader, put_req());
        cluster.drain();
        for i in 0..3 {
            assert_eq!(
                cluster.node(NodeId(i)).and_then(|n| n.kv_get(b"k")),
                Some(b"v".as_slice()),
                "node {i} missing put"
            );
        }
        cluster.inject_client(leader, get_client(2));
        cluster.drain();
        assert!(cluster.replies().iter().any(|(_, r)| {
            matches!(
                r,
                ClientResp::Ok { value } if value == b"v"
            )
        }));
    }

    #[test]
    fn duplicate_put_mutates_once() {
        let mut cluster = Cluster::new(13, raft_cfg());
        recover_all(&mut cluster);
        let leader = leader_of(&cluster).expect("leader");
        cluster.inject_client(leader, open_req());
        cluster.inject_client(leader, put_req());
        cluster.inject_client(leader, put_req());
        cluster.drain();
        let oks = cluster
            .replies()
            .iter()
            .filter(|(_, r)| matches!(r, ClientResp::Ok { value } if value == b"v"))
            .count();
        assert_eq!(oks, 2);
        assert_eq!(
            cluster.node(leader).and_then(|n| n.kv_get(b"k")),
            Some(b"v".as_slice())
        );
    }

    #[test]
    fn crash_down_does_not_recover_until_inject_recover() {
        let mut cluster = Cluster::new(
            2,
            SimConfig {
                n: 1,
                jitter_max_ns: 0,
                torn_suffix: false,
                ..SimConfig::default()
            },
        );
        cluster.inject_recover(NodeId(0));
        cluster.drain();
        cluster.inject_crash(NodeId(0));
        cluster.drain();
        assert!(!cluster.alive(NodeId(0)));
        cluster.inject_client(NodeId(0), open_req());
        cluster.drain();
        assert!(cluster.replies().is_empty());
        cluster.inject_recover(NodeId(0));
        cluster.drain();
        assert!(cluster.alive(NodeId(0)));
    }

    #[test]
    fn crash_and_reelect_reapplies_durable_put() {
        let mut cluster = Cluster::new(
            17,
            SimConfig {
                n: 1,
                jitter_max_ns: 0,
                ..SimConfig::default()
            },
        );
        recover_all(&mut cluster);
        cluster.inject_client(NodeId(0), open_req());
        cluster.inject_client(NodeId(0), put_req());
        cluster.drain();
        assert_eq!(
            cluster.node(NodeId(0)).and_then(|n| n.kv_get(b"k")),
            Some(b"v".as_slice())
        );
        let log_index = cluster.node(NodeId(0)).unwrap().last_log_index();
        cluster.inject_crash(NodeId(0));
        cluster.inject_recover(NodeId(0));
        cluster.drain();
        let node = cluster.node(NodeId(0)).unwrap();
        assert!(node.last_log_index() >= log_index);
        assert_eq!(node.kv_get(b"k"), Some(b"v".as_slice()));
    }

    #[test]
    fn unused_dup_and_torn_counters_start_unfired() {
        let mut cluster = Cluster::new(
            1,
            SimConfig {
                n: 1,
                jitter_max_ns: 0,
                dup_ppm: 50_000,
                torn_suffix: true,
                ..SimConfig::default()
            },
        );
        cluster.inject_recover(NodeId(0));
        cluster.drain();
        assert_eq!(cluster.dup_sends(), 0);
        assert!(!cluster.torn_applied());
    }

    #[test]
    fn specified_torn_extra_marks_torn_applied() {
        let mut cluster = Cluster::new(
            1,
            SimConfig {
                n: 1,
                jitter_max_ns: 0,
                torn_suffix: true,
                ..SimConfig::default()
            },
        );
        cluster.inject_recover(NodeId(0));
        cluster.drain();
        cluster.inject_at(
            cluster.now(),
            WorldEvent::Crash {
                node: NodeId(0),
                torn_extra: Some(1),
            },
        );
        cluster.drain();
        assert!(cluster.torn_applied());
    }

    #[test]
    fn schedule_replay_ignores_drop_ppm() {
        let mut cluster = Cluster::new(
            1,
            SimConfig {
                n: 2,
                drop_ppm: 1_000_000,
                jitter_max_ns: 0,
                ..SimConfig::default()
            },
        );
        cluster.use_schedule_replay(
            ReplayBook::default(),
            Vec::new(),
            Vec::new(),
            DelayBind::Defaults,
        );
        cluster.inject_recover(NodeId(0));
        cluster.inject_recover(NodeId(1));
        cluster.drain();
        let messages_before = cluster.messages().len();
        let dropped_before = cluster.dropped().len();
        cluster.inject_send(NodeId(0), NodeId(1), Message::Ping);
        cluster.drain();
        assert!(
            cluster
                .messages()
                .iter()
                .skip(messages_before)
                .any(|(from, to, msg)| {
                    *from == NodeId(0) && *to == NodeId(1) && *msg == Message::Ping
                }),
            "schedule replay must deliver Ping, not roll drop_ppm: dropped={:?}",
            cluster.dropped()
        );
        assert!(
            cluster
                .dropped()
                .iter()
                .skip(dropped_before)
                .all(|d| d.3 != DropReason::Loss),
            "empty drop tokens must not invent Loss"
        );
    }

    #[test]
    fn recorded_drop_token_is_causal() {
        let cfg = SimConfig {
            n: 2,
            drop_ppm: 1_000_000,
            jitter_max_ns: 0,
            ..SimConfig::default()
        };
        let mut swarm = Cluster::new(1, cfg.clone());
        swarm.inject_recover(NodeId(0));
        swarm.inject_recover(NodeId(1));
        swarm.drain();
        swarm.inject_send(NodeId(0), NodeId(1), Message::Ping);
        swarm.drain();
        let ping = DeliveryToken {
            from: NodeId(0),
            to: NodeId(1),
            hash: message_hash(&Message::Ping),
            nth: 0,
        };
        let token = swarm
            .observed()
            .drops
            .iter()
            .copied()
            .find(|t| *t == ping)
            .expect("ppm=1e6 must record a Ping loss token");

        let mut with_drop = Cluster::new(1, cfg.clone());
        with_drop.use_schedule_replay(
            ReplayBook::default(),
            vec![token],
            Vec::new(),
            DelayBind::Defaults,
        );
        with_drop.inject_recover(NodeId(0));
        with_drop.inject_recover(NodeId(1));
        with_drop.drain();
        let messages_before = with_drop.messages().len();
        with_drop.inject_send(NodeId(0), NodeId(1), Message::Ping);
        with_drop.drain();
        assert!(
            with_drop
                .dropped()
                .iter()
                .any(|d| d.0 == NodeId(0) && d.1 == NodeId(1) && d.3 == DropReason::Loss),
            "token must drop Ping"
        );
        assert!(
            with_drop
                .messages()
                .iter()
                .skip(messages_before)
                .all(|(_, _, msg)| *msg != Message::Ping),
            "dropped Ping must not be delivered"
        );

        let mut without_drop = Cluster::new(1, cfg);
        without_drop.use_schedule_replay(
            ReplayBook::default(),
            Vec::new(),
            Vec::new(),
            DelayBind::Defaults,
        );
        without_drop.inject_recover(NodeId(0));
        without_drop.inject_recover(NodeId(1));
        without_drop.drain();
        let messages_before = without_drop.messages().len();
        without_drop.inject_send(NodeId(0), NodeId(1), Message::Ping);
        without_drop.drain();
        assert!(
            without_drop
                .messages()
                .iter()
                .skip(messages_before)
                .any(|(from, to, msg)| {
                    *from == NodeId(0) && *to == NodeId(1) && *msg == Message::Ping
                }),
            "removing the drop atom must deliver Ping"
        );
        assert!(without_drop
            .dropped()
            .iter()
            .all(|d| d.3 != DropReason::Loss));
    }
}
