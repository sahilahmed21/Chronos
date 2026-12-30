//! One node of a cluster: a single thread owns the `Node`, calls `step` and hands out its effects.
//!
//! Everything that can wait happens elsewhere and comes back as an `Input`: disk work
//! (`workers.rs`) and sockets (`net.rs`). A disk error ends the process with an error, and whoever
//! started it has to start it again (ADR-0003).

use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Write as _};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use chronos_protocol::recording::Header;
use chronos_protocol::wal::record::named_base;
use chronos_protocol::{
    BaseFiles, BlockSource, ClientError, ClientId, ClientReq, ClientResp, Counters, Effect, Event,
    IoError, IoOp, Limits, Message, Mutant, Node, NodeId, RequestId, Role, Term,
};

use crate::bases::BaseDir;
use crate::disk::{replace, sync_parent_dir, FileDisk};
use crate::hint::BlockCache;
use crate::net::{self, Outbox};
use crate::queue::Queue;
use crate::record::{was_recorded, Recorder};
use crate::timer::Timers;
use crate::wire::{encode_answer, frame, Request, MAX_PEER_FRAME};
use crate::workers::{self, BaseWork, BlockWork, Workers};

/// Bytes of messages and requests that wait for the event loop. Beyond that the sockets wait.
const INBOX: usize = 16 << 20;
/// WAL work under way, beyond which the event loop takes no messages or requests.
const MAX_WAL_OPS: usize = 4096;
const MAX_WAL_BYTES: usize = 64 << 20;

#[derive(Clone, Debug)]
pub struct Config {
    pub id: NodeId,
    /// Where the WAL and the bases are. Made if its parent exists. One process at a time may use it.
    pub data: PathBuf,
    pub listen: SocketAddr,
    pub clients: SocketAddr,
    /// The other nodes, and where to reach each.
    pub peers: BTreeMap<NodeId, SocketAddr>,
    pub build_bytes: usize,
    pub cache_bytes: usize,
    pub election: Duration,
    /// A planted bug. Refused by a build without the `mutants` feature.
    pub mutant: Option<Mutant>,
    /// Where to write down everything this node is given, to run it again (ADR-0007).
    pub record: Option<PathBuf>,
}

pub enum Input {
    Event(Event),
    Message {
        from: NodeId,
        msg: Message,
    },
    ClientCame {
        client: u64,
        answers: Outbox,
    },
    ClientLeft {
        client: u64,
    },
    Request {
        client: u64,
        number: RequestId,
        request: Request,
    },
}

/// Runs until the disk fails.
pub fn run(config: &Config) -> io::Result<()> {
    // Not its parents: a crash could take a directory that was made here and never synced, and the
    // vote and the log with it.
    match fs::create_dir(&config.data) {
        Err(e) if e.kind() != io::ErrorKind::AlreadyExists => return Err(e),
        _ => sync_parent_dir(&config.data)?,
    }
    let lock = File::create(config.data.join("lock"))?;
    lock.try_lock()
        .map_err(|_| io::Error::other("another process uses this data directory"))?;
    claim(config)?;
    let wal = config.data.join("wal");
    let (disk, durable) = FileDisk::open(&wal)?;
    let inbox = Arc::new(Queue::new(INBOX));
    let workers = workers::start(disk, &wal, &inbox)?;
    let recorder = match &config.record {
        Some(dir) => Some(start_recording(config, dir, &wal, &durable)?),
        None => None,
    };

    let ids: Vec<NodeId> = config.peers.keys().copied().collect();
    let peers = TcpListener::bind(config.listen)?;
    let clients = TcpListener::bind(config.clients)?;
    net::accept_peers(peers, config.id, ids.clone(), Arc::clone(&inbox))?;
    net::accept_clients(clients, Arc::clone(&inbox))?;
    let mut links = BTreeMap::new();
    for (peer, addr) in &config.peers {
        links.insert(*peer, net::link(config.id, *peer, *addr)?);
    }

    let mut node = Node::new(config.id, ids);
    node.set_limits(Limits {
        build_bytes: config.build_bytes,
        ..Limits::default()
    });
    node.set_mutant(config.mutant);
    let mut server = Server {
        node,
        recorder,
        inbox,
        workers,
        links,
        clients: BTreeMap::new(),
        timers: Timers::new(config.election),
        cache: BlockCache::new(config.cache_bytes),
        wal_in_flight: VecDeque::new(),
        wal_bytes: 0,
        reported: (Role::Follower, Counters::default()),
        base_is_bad: false,
        busy: 0,
        requests: 0,
        dropped: 0,
    };
    server.log(format_args!("event=start wal_bytes={}", durable.len()));
    server.handle(Event::Recover { durable })?;
    loop {
        server.turn()?;
    }
}

fn start_recording(
    config: &Config,
    dir: &PathBuf,
    wal: &Path,
    durable: &[u8],
) -> io::Result<Recorder> {
    // Running the node again rebuilds every base but the one it found, unless that one was built
    // by a process that was recorded too.
    let base = match named_base(durable) {
        Some(base) if !was_recorded(dir, config.id.0)? => {
            let mut files = BaseDir::beside(wal);
            let bytes = files
                .size(base.root)
                .and_then(|len| files.read(base.root, 0, len as usize));
            // Without its file, the node finds out by itself that it is gone.
            bytes.ok().map(|bytes| (base.root, bytes))
        }
        _ => None,
    };
    let header = Header {
        node: config.id,
        peers: config.peers.keys().copied().collect(),
        started: 0,
        election: config.election.as_micros() as u64,
        build_bytes: config.build_bytes as u64,
        mutant: config.mutant.map(|m| m.name().to_owned()),
        base,
    };
    Recorder::start(dir, header)
}

/// Ties the data directory to this node of this cluster. Its votes and entries are promises that one
/// node made to these others, so started as another node, or in another cluster, it would break them.
/// Without the others it would even lead alone.
fn claim(config: &Config) -> io::Result<()> {
    let mut members: Vec<u8> = config.peers.keys().map(|peer| peer.0).collect();
    members.push(config.id.0);
    members.sort_unstable();
    let owner = format!("node {} of {members:?}\n", config.id.0);
    let path = config.data.join("owner");
    match fs::read_to_string(&path) {
        Ok(found) if found == owner => Ok(()),
        Ok(found) => Err(io::Error::other(format!(
            "this data directory belongs to {}, not to {}",
            found.trim(),
            owner.trim()
        ))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => replace(&path, [Some(owner)]).map(drop),
        Err(e) => Err(e),
    }
}

struct Server {
    node: Node,
    recorder: Option<Recorder>,
    inbox: Arc<Queue<Input>>,
    workers: Workers,
    links: BTreeMap<NodeId, Outbox>,
    clients: BTreeMap<u64, Outbox>,
    timers: Timers,
    cache: BlockCache,
    /// Size of every WAL operation under way. They complete in this order.
    wal_in_flight: VecDeque<usize>,
    wal_bytes: usize,
    /// What the last event lines said.
    reported: (Role, Counters),
    /// The base turned out to be bad and no other one has taken its place yet.
    base_is_bad: bool,
    busy: u64,
    requests: u64,
    /// Messages to other nodes that found their queue full or gone.
    dropped: u64,
}

impl Server {
    fn turn(&mut self) -> io::Result<()> {
        // What happened first comes first. After a step that took long, the heartbeats that came in
        // the meantime are older than the end of the election timeout.
        let message_first = |due| self.inbox.apart_came_before(due);
        if !self.timers.next().is_some_and(message_first) {
            if let Some(timer) = self.timers.take_due() {
                return self.handle(Event::TimerFired { timer });
            }
        }
        let wal_is_behind =
            self.wal_in_flight.len() >= MAX_WAL_OPS || self.wal_bytes >= MAX_WAL_BYTES;
        match self.inbox.pop(self.timers.next(), wal_is_behind) {
            Some(Input::Event(event)) => {
                if matches!(event, Event::IoComplete { .. }) {
                    self.wal_bytes -= self.wal_in_flight.pop_front().unwrap_or(0);
                }
                self.handle(event)
            }
            Some(Input::Message { from, msg }) => self.handle(Event::MessageReceived { from, msg }),
            Some(Input::ClientCame { client, answers }) => {
                self.clients.insert(client, answers);
                Ok(())
            }
            Some(Input::ClientLeft { client }) => {
                if let Some(answers) = self.clients.remove(&client) {
                    answers.close();
                }
                Ok(())
            }
            Some(Input::Request {
                client,
                number,
                request: Request::Stats,
            }) => {
                let value = self.stats().into_bytes();
                self.answer(client, number, &ClientResp::Ok { value });
                Ok(())
            }
            Some(Input::Request {
                client,
                number,
                request: Request::Cmd(cmd),
            }) => {
                self.requests += 1;
                let req = ClientReq {
                    client: ClientId(client),
                    request: number,
                    cmd,
                };
                self.handle(Event::ClientRequest { req })
            }
            None => Ok(()),
        }
    }

    /// Steps the node and performs what it asks for, in order. The hint answers at once.
    fn handle(&mut self, event: Event) -> io::Result<()> {
        let mut next = Some(event);
        let mut answered = VecDeque::new();
        while let Some(event) = next {
            if let Some(recorder) = &mut self.recorder {
                recorder.event(&event);
            }
            let effects = self.node.step(event);
            if let Some(Err(e)) = self.recorder.as_mut().map(|r| r.effects(&effects)) {
                // The cluster matters more than its recording.
                self.recorder = None;
                self.log(format_args!("event=recording_stopped error={:?}", e.kind()));
            }
            for effect in effects {
                if let Some(event) = self.perform(effect)? {
                    answered.push_back(event);
                }
            }
            next = answered.pop_front();
        }
        self.report();
        Ok(())
    }

    fn perform(&mut self, effect: Effect) -> io::Result<Option<Event>> {
        let gone = || io::Error::other("a disk thread died");
        match effect {
            Effect::Send { to, msg } => {
                let bytes = msg.encode();
                let sent = bytes.zip(self.links.get(&to)).is_some_and(|(bytes, link)| {
                    let len = bytes.len();
                    len <= MAX_PEER_FRAME && link.try_push(bytes, len)
                });
                self.dropped += u64::from(!sent);
            }
            Effect::IoSubmit { id, op } => {
                let len = match &op {
                    IoOp::Append { bytes } => bytes.len(),
                    // It shares its entries with the log, so it takes no memory of its own.
                    IoOp::Fsync | IoOp::Replace { .. } => 0,
                };
                self.wal_in_flight.push_back(len);
                self.wal_bytes += len;
                self.workers.wal.send((id, op)).map_err(|_| gone())?;
            }
            Effect::BaseSubmit { id, op } => {
                let job = BaseWork::Run { id, op };
                self.workers.bases.send(job).map_err(|_| gone())?;
            }
            Effect::ReadBlock {
                read,
                name,
                source: BlockSource::Hint,
                ..
            } => {
                let result = self.cache.fetch(name).ok_or(IoError::IoFailed);
                return Ok(Some(Event::BlockRead { read, result }));
            }
            Effect::ReadBlock {
                read,
                root,
                offset,
                len,
                source: BlockSource::Disk,
                ..
            } => {
                let job = BlockWork::Read {
                    read,
                    root,
                    offset,
                    len,
                };
                self.workers.blocks.send(job).map_err(|_| gone())?;
            }
            Effect::OfferHint { name, bytes } => self.cache.offer(name, &bytes),
            Effect::DropBases { keep } => {
                let job = BaseWork::DropAllBut(keep);
                self.workers.bases.send(job).map_err(|_| gone())?;
                let job = BlockWork::CloseFile;
                self.workers.blocks.send(job).map_err(|_| gone())?;
            }
            Effect::Discard(discarded) => {
                let job = BaseWork::Free(discarded);
                self.workers.bases.send(job).map_err(|_| gone())?;
            }
            Effect::ArmTimer { id, kind } => self.timers.arm(id, kind),
            Effect::CancelTimer { id } => self.timers.cancel(id),
            Effect::Reply { to, request, resp } => {
                self.busy += u64::from(resp == ClientResp::Err(ClientError::Busy));
                self.answer(to.0, request, &resp);
            }
            Effect::Halt => {
                self.log(format_args!("event=halt reason=wal_error"));
                return Err(io::Error::other("WAL error: node halted, restart it"));
            }
        }
        Ok(None)
    }

    fn answer(&mut self, client: u64, number: RequestId, resp: &ClientResp) {
        let Some(answers) = self.clients.get(&client) else {
            return;
        };
        let bytes = frame(&encode_answer(number, resp), usize::MAX).unwrap_or_default();
        let len = bytes.len();
        if !answers.try_push(bytes, len) {
            answers.close();
            self.clients.remove(&client);
        }
    }

    fn log(&self, line: std::fmt::Arguments<'_>) {
        let (id, Term(term)) = (self.node.id().0, self.node.current_term());
        let _ = writeln!(io::stderr(), "{line} node={id} term={term}");
    }

    /// One line for every change that an operator would want to know of. Never keys or values.
    fn report(&mut self) {
        let now = (self.node.role(), self.node.counters());
        let (role, was) = std::mem::replace(&mut self.reported, now);
        let counters = now.1;
        if now.0 != role {
            self.log(format_args!("event=role role={}", role_name(now.0)));
        }
        let new_bases = |c: &Counters| c.bases_built + c.bases_received;
        if counters.disk_misses != was.disk_misses {
            self.base_is_bad = true;
        } else if new_bases(&counters) != new_bases(&was) {
            self.base_is_bad = false;
        }
        let base = self.node.base_ref().map_or(0, |b| b.index.0);
        let changes = [
            ("base_built", was.bases_built, counters.bases_built),
            (
                "base_installed",
                was.bases_received,
                counters.bases_received,
            ),
            ("base_failed", was.base_failures, counters.base_failures),
            ("base_damaged", was.disk_misses, counters.disk_misses),
            ("hint_refused", was.hint_refused, counters.hint_refused),
        ];
        for (what, before, after) in changes {
            if before != after {
                self.log(format_args!("event={what} count={after} base_index={base}"));
            }
        }
    }

    fn stats(&self) -> String {
        let node = &self.node;
        let c = node.counters();
        let wal = &self.workers.wal_stats;
        let mut out = String::new();
        let mut line = |name: &str, value: &dyn std::fmt::Display| {
            let _ = writeln!(out, "{name} {value}");
        };
        line("id", &node.id().0);
        line("role", &role_name(node.role()));
        line("term", &node.current_term().0);
        line("commit", &node.commit_index().0);
        line("applied", &node.last_applied().0);
        line("last_index", &node.last_log_index().0);
        line("base_index", &node.base_ref().map_or(0, |b| b.index.0));
        let usable = node.knows_state() && !self.base_is_bad;
        line("base_usable", &usable);
        line(
            "log_entries",
            &(node.last_log_index().0 - node.log().start().0),
        );
        line("wal_bytes", &wal.len.load(Ordering::Relaxed));
        line("tail_bytes", &node.tail_bytes());
        line("sessions", &node.sessions().len());
        line("requests", &self.requests);
        line("busy", &self.busy);
        line("reads_from_hint", &c.hint_reads);
        line("reads_from_disk", &c.disk_reads);
        line("hint_absent", &c.hint_absent);
        line("hint_refused", &c.hint_refused);
        line("cache_bytes", &self.cache.bytes());
        line("bases_built", &c.bases_built);
        line("bases_installed", &c.bases_received);
        line("bases_failed", &c.base_failures);
        line("bases_damaged", &c.disk_misses);
        line("wal_ops", &wal.ops.load(Ordering::Relaxed));
        line("wal_syncs", &wal.syncs.load(Ordering::Relaxed));
        line("messages_dropped", &self.dropped);
        line("clients", &self.clients.len());
        out
    }
}

fn role_name(role: Role) -> &'static str {
    match role {
        Role::Follower => "follower",
        Role::Candidate => "candidate",
        Role::Leader => "leader",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronos_protocol::Index;
    use std::thread;

    /// The event loop was busy when a heartbeat came, and still was when the election timeout ended.
    #[test]
    fn a_heartbeat_that_came_in_time_stops_the_election() {
        let dir = std::env::temp_dir().join(format!("chronos-turn-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let (disk, durable) = FileDisk::open(&dir.join("wal")).unwrap();
        let inbox = Arc::new(Queue::new(INBOX));
        let workers = workers::start(disk, &dir.join("wal"), &inbox).unwrap();
        let mut server = Server {
            node: Node::new(NodeId(0), vec![NodeId(1), NodeId(2)]),
            recorder: None,
            inbox,
            workers,
            links: BTreeMap::new(),
            clients: BTreeMap::new(),
            timers: Timers::new(Duration::from_millis(30)),
            cache: BlockCache::new(0),
            wal_in_flight: VecDeque::new(),
            wal_bytes: 0,
            reported: (Role::Follower, Counters::default()),
            base_is_bad: false,
            busy: 0,
            requests: 0,
            dropped: 0,
        };
        server.handle(Event::Recover { durable }).unwrap();
        let msg = Message::AppendEntries {
            term: Term(1),
            prev_index: Index(0),
            prev_term: Term(0),
            entries: vec![],
            leader_commit: Index(0),
            round: 1,
        };
        let from = NodeId(1);
        server.inbox.push_apart(Input::Message { from, msg }, 0);
        thread::sleep(Duration::from_millis(70));
        server.turn().unwrap();
        assert_eq!(server.node.role(), Role::Follower);
        assert_eq!(server.node.current_term(), Term(1));
        // With nobody to hear from, the next one goes ahead.
        thread::sleep(Duration::from_millis(70));
        while server.node.role() == Role::Follower {
            server.turn().unwrap();
        }
        assert_eq!(server.node.current_term(), Term(2));
        let _ = fs::remove_dir_all(&dir);
    }
}
