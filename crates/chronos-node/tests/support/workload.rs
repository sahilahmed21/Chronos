//! Clients that write and read as fast as they can, and remember every answer with its time.

use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use chronos_node::client::{Client, Error};

use crate::register::{check, Op, What, NEVER};

const KEYS: u64 = 400;
/// Clients that read and write, and clients that only read. The second kind never notices that it
/// talks to a leader that was replaced, unless the leader does.
const WRITERS: u64 = 8;
const READERS: u64 = 4;

pub struct Random(u64);

impl Random {
    pub fn new(seed: u64) -> Self {
        // Neighbouring seeds must not start alike, and the state must not be 0.
        Self((seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x5851_F42D_4C95_7F2D).max(1))
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// The value is all there is to tell a right answer from a wrong one: which write of which key it
/// is, and bytes that follow from both.
fn value(key: u64, write: u64) -> Vec<u8> {
    let mut random = Random::new(write ^ (key << 56));
    let len = 200 + random.below(1_600) as usize;
    let mut bytes = [write.to_le_bytes(), key.to_le_bytes()].concat();
    while bytes.len() < len {
        bytes.extend(random.below(u64::MAX).to_le_bytes());
    }
    bytes
}

fn write_of(key: u64, bytes: &[u8]) -> Option<u64> {
    let write = u64::from_le_bytes(bytes.first_chunk().copied()?);
    (value(key, write) == bytes).then_some(write)
}

fn name(key: u64) -> Vec<u8> {
    format!("key-{key:05}").into_bytes()
}

#[derive(Clone, Default)]
pub struct Report {
    keys: Vec<Vec<Op>>,
    /// What is wrong by itself, whatever the rest of the history says.
    wrong: Vec<String>,
    writes: u64,
    reads: u64,
    /// Writes that may or may not have happened.
    unknown: u64,
    not_done: u64,
}

impl fmt::Debug for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} writes, {} reads, {} writes of unknown outcome, {} requests not done, {} wrong",
            self.writes,
            self.reads,
            self.unknown,
            self.not_done,
            self.wrong.len()
        )
    }
}

impl Report {
    fn new() -> Self {
        Self {
            keys: vec![Vec::new(); KEYS as usize],
            ..Self::default()
        }
    }

    fn add(&mut self, other: Self) {
        for (all, more) in self.keys.iter_mut().zip(other.keys) {
            all.extend(more);
        }
        self.wrong.extend(other.wrong);
        self.writes += other.writes;
        self.reads += other.reads;
        self.unknown += other.unknown;
        self.not_done += other.not_done;
    }

    fn read(&mut self, client: &mut Client, key: u64, clock: &Clock) -> bool {
        let start = clock.now();
        let answer = client.get(&name(key));
        let end = clock.now();
        let write = match answer {
            Ok(None) => None,
            Ok(Some(bytes)) => match write_of(key, &bytes) {
                Some(write) => Some(write),
                None => {
                    let what = format!("key {key}: {} bytes nobody wrote", bytes.len());
                    self.wrong.push(what);
                    return true;
                }
            },
            Err(Error::NotDone) => {
                self.not_done += 1;
                return false;
            }
            Err(e) => {
                self.wrong.push(format!("read of key {key}: {e}"));
                return true;
            }
        };
        self.reads += 1;
        let what = What::Read(write);
        self.keys[key as usize].push(Op { what, start, end });
        true
    }

    fn write(&mut self, client: &mut Client, key: u64, write: u64, clock: &Clock) {
        let start = clock.now();
        let answer = client.put(&name(key), &value(key, write));
        let end = match answer {
            Ok(()) => {
                self.writes += 1;
                clock.now()
            }
            Err(Error::Unknown) => {
                self.unknown += 1;
                NEVER
            }
            // It will never happen, so whoever reads it sees a value that nobody wrote.
            Err(Error::NotDone) => {
                self.not_done += 1;
                return;
            }
            Err(e) => {
                self.wrong.push(format!("write of key {key}: {e}"));
                return;
            }
        };
        let what = What::Write(write);
        self.keys[key as usize].push(Op { what, start, end });
    }

    pub fn check(&self) -> Result<(), String> {
        if let Some(wrong) = self.wrong.first() {
            return Err(wrong.clone());
        }
        for (key, ops) in self.keys.iter().enumerate() {
            check(ops).map_err(|e| format!("key {key}: {e}"))?;
        }
        Ok(())
    }

    /// The same history, but the last read of some key returns the first value the key ever had.
    pub fn with_a_stale_read(&self) -> Self {
        let mut stale = self.clone();
        for ops in &mut stale.keys {
            let written = |op: &&Op| matches!(op.what, What::Write(_)) && op.end != NEVER;
            let first = ops.iter().filter(written).min_by_key(|op| op.end).copied();
            let last = ops
                .iter()
                .filter(written)
                .max_by_key(|op| op.start)
                .copied();
            let read = ops.iter_mut().filter(|op| matches!(op.what, What::Read(_)));
            let read = read.max_by_key(|op| op.start);
            if let (Some(first), Some(last), Some(read)) = (first, last, read) {
                if let What::Write(value) = first.what {
                    if first.end < last.start && last.end < read.start {
                        read.what = What::Read(Some(value));
                        return stale;
                    }
                }
            }
        }
        panic!("no key was written twice and then read");
    }
}

struct Clock(Instant);

impl Clock {
    /// Nanoseconds since the start, from 1.
    fn now(&self) -> u64 {
        self.0.elapsed().as_nanos() as u64 + 1
    }
}

pub struct Workload {
    nodes: Vec<SocketAddr>,
    clock: Arc<Clock>,
    stop: Arc<AtomicBool>,
    pub done: Arc<AtomicU64>,
    clients: Mutex<Vec<JoinHandle<Report>>>,
    report: Mutex<Report>,
}

impl Workload {
    pub fn start(nodes: Vec<SocketAddr>, seed: u64) -> Self {
        let workload = Self {
            nodes,
            clock: Arc::new(Clock(Instant::now())),
            stop: Arc::default(),
            done: Arc::default(),
            clients: Mutex::default(),
            report: Mutex::new(Report::new()),
        };
        for number in 0..WRITERS + READERS {
            let nodes = workload.nodes.clone();
            let clock = Arc::clone(&workload.clock);
            let stop = Arc::clone(&workload.stop);
            let done = Arc::clone(&workload.done);
            let mut random = Random::new(seed.wrapping_add(number + 1));
            let client = thread::spawn(move || {
                // Short enough that some give up in the middle of a fault.
                let timeout = Duration::from_millis(200 + 400 * number);
                let mut client = Client::new(nodes, timeout);
                let mut report = Report::new();
                let mut writes = 0;
                while !stop.load(Ordering::Relaxed) {
                    let key = random.below(KEYS);
                    if number < WRITERS && random.below(2) == 0 {
                        writes += 1;
                        let write = (number << 40) | writes;
                        report.write(&mut client, key, write, &clock);
                    } else {
                        report.read(&mut client, key, &clock);
                    }
                    done.fetch_add(1, Ordering::Relaxed);
                }
                report
            });
            workload.clients.lock().unwrap().push(client);
        }
        workload
    }

    /// Stops the clients and collects what they saw.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
        for client in self.clients.lock().unwrap().drain(..) {
            self.report.lock().unwrap().add(client.join().unwrap());
        }
    }

    /// Reads every key, and fails if one cannot be read.
    pub fn read_every_key(&self) {
        let mut client = Client::new(self.nodes.clone(), Duration::from_secs(30));
        let mut report = self.report.lock().unwrap();
        for key in 0..KEYS {
            let read = report.read(&mut client, key, &self.clock);
            assert!(read, "key {key} cannot be read");
        }
    }

    pub fn finish(self) -> Report {
        self.stop();
        self.report.into_inner().unwrap()
    }
}
