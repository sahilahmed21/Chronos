//! Three real processes on loopback, with a proxy in every link between them.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use chronos_node::client::Client;

pub const NODES: usize = 3;
const POLL: Duration = Duration::from_millis(20);

/// What a proxy does with the connections through it.
pub const OPEN: u8 = 0;
/// Closes them and refuses new ones.
pub const CUT: u8 = 1;
/// Keeps them, takes what is sent and passes nothing on until it is open again.
pub const STALL: u8 = 2;

struct Proxy {
    mode: Arc<AtomicU8>,
}

impl Proxy {
    fn start(listen: SocketAddr, target: SocketAddr) -> Self {
        let mode = Arc::new(AtomicU8::new(OPEN));
        let listener = TcpListener::bind(listen).unwrap();
        let shared = Arc::clone(&mode);
        thread::spawn(move || {
            for from in listener.incoming().flatten() {
                if shared.load(Ordering::Relaxed) == CUT {
                    continue;
                }
                let Ok(to) = TcpStream::connect_timeout(&target, Duration::from_secs(1)) else {
                    continue;
                };
                let (from2, to2) = (from.try_clone().unwrap(), to.try_clone().unwrap());
                let (mode, mode2) = (Arc::clone(&shared), Arc::clone(&shared));
                thread::spawn(move || copy(from, to, &mode));
                thread::spawn(move || copy(to2, from2, &mode2));
            }
        });
        Self { mode }
    }
}

fn copy(mut from: TcpStream, mut to: TcpStream, mode: &AtomicU8) {
    let _ = from.set_read_timeout(Some(POLL));
    let _ = to.set_nodelay(true);
    let mut buf = vec![0; 64 << 10];
    loop {
        let read = from.read(&mut buf);
        while mode.load(Ordering::Relaxed) == STALL {
            thread::sleep(POLL);
        }
        let sent = match read {
            _ if mode.load(Ordering::Relaxed) == CUT => break,
            Ok(0) => break,
            Ok(n) => to.write_all(&buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(()),
            Err(_) => break,
        };
        if sent.is_err() {
            break;
        }
    }
    let _ = from.shutdown(Shutdown::Both);
    let _ = to.shutdown(Shutdown::Both);
}

#[derive(Clone, Debug)]
pub struct Options {
    pub build_bytes: usize,
    pub cache_bytes: usize,
    pub election_ms: u64,
    /// Needs the `mutants` feature.
    pub mutant: Option<String>,
    /// A node with a disk of its own of so many bytes, which something else fills and frees again
    /// all the time. It is started again whenever it ends, and must not be killed: its disk goes
    /// with it. Runs in a container of the image `CHRONOS_E2E_IMAGE`.
    pub small_disk: Option<(usize, usize)>,
    /// Every node records what it is given, for `recording`.
    pub record: bool,
}

const ON_A_SMALL_DISK: &str = r#"
(while sleep 2; do cat /dev/zero > "$0/other"; sleep 2; rm "$0/other"; done) 2>/dev/null &
while :; do "$@"; echo "event=exit code=$?" >&2; sleep 0.2; done"#;

pub struct Cluster {
    dir: PathBuf,
    options: Options,
    /// Proxies by sender and receiver.
    links: BTreeMap<(usize, usize), Proxy>,
    /// Its first three bytes are used by nobody else.
    net: Ipv4Addr,
    running: Vec<Option<Child>>,
    /// Every line any process wrote to stderr, with its node.
    pub log: Arc<Mutex<Vec<(usize, String)>>>,
}

impl Cluster {
    /// `number` tells the clusters of one test process apart.
    pub fn start(number: u8, options: Options) -> Self {
        let pid = std::process::id();
        let name = format!("cluster-{pid}-{number}");
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        // All of 127.0.0.0/8 is loopback. With an address of its own, a port cannot be taken by
        // somebody else while its node is down.
        let [_, _, high, low] = pid.to_be_bytes();
        let net = Ipv4Addr::new(127, 1 + high % 200, low, number * 32);
        let mut cluster = Self {
            dir,
            options,
            links: BTreeMap::new(),
            net,
            running: (0..NODES).map(|_| None).collect(),
            log: Arc::default(),
        };
        for from in 0..NODES {
            for to in (0..NODES).filter(|to| *to != from) {
                let proxy = Proxy::start(cluster.link_addr(from, to), cluster.addr(to, 7100));
                cluster.links.insert((from, to), proxy);
            }
        }
        for node in 0..NODES {
            cluster.run(node, None);
        }
        cluster
    }

    fn host(&self, last: usize) -> Ipv4Addr {
        let [a, b, c, first] = self.net.octets();
        Ipv4Addr::new(a, b, c, first + last as u8 + 1)
    }

    pub fn addr(&self, node: usize, port: u16) -> SocketAddr {
        (self.host(node), port).into()
    }

    fn link_addr(&self, from: usize, to: usize) -> SocketAddr {
        (self.host(NODES + from * NODES + to), 7100).into()
    }

    pub fn clients(&self) -> Vec<SocketAddr> {
        (0..NODES).map(|node| self.addr(node, 7400)).collect()
    }

    pub fn data(&self, node: usize) -> PathBuf {
        self.dir.join(format!("node{node}"))
    }

    /// Starts a node. With `max_file`, no file of it can grow past that many bytes, which looks to
    /// it like a disk that is full.
    pub fn run(&mut self, node: usize, max_file: Option<u64>) {
        assert!(self.running[node].is_none());
        let blocks = max_file.map_or("unlimited".into(), |bytes| (bytes / 512).to_string());
        let mut command = Command::new("sh");
        match self.options.small_disk {
            Some((small, bytes)) if small == node => {
                let image = std::env::var("CHRONOS_E2E_IMAGE").expect("CHRONOS_E2E_IMAGE");
                let binary = Path::new(env!("CARGO_BIN_EXE_chronos-node"))
                    .parent()
                    .unwrap();
                let own = fs::metadata(&self.dir).unwrap();
                let disk = format!(
                    "{}:size={bytes},uid={},gid={}",
                    self.data(node).display(),
                    own.uid(),
                    own.gid()
                );
                command = Command::new("docker");
                command
                    .args(["run", "--rm", "--init", "--network", "host", "--name"])
                    .arg(self.container())
                    .args(["--user", &format!("{}:{}", own.uid(), own.gid())])
                    .args(["--tmpfs", &disk, "-v", "/usr:/usr:ro", "-v"])
                    .arg(format!("{0}:{0}:ro", binary.display()))
                    .args([&image, "sh", "-c", ON_A_SMALL_DISK])
                    .arg(self.data(node))
            }
            _ => command.args(["-c", "trap '' XFSZ; ulimit -f $0; exec \"$@\"", &blocks]),
        };
        command
            .args([env!("CARGO_BIN_EXE_chronos-node"), "serve"])
            .args(["--id", &node.to_string()])
            .arg("--data")
            .arg(self.data(node))
            .args(["--listen", &self.addr(node, 7100).to_string()])
            .args(["--clients", &self.addr(node, 7400).to_string()])
            .args(["--build-bytes", &self.options.build_bytes.to_string()])
            .args(["--cache-bytes", &self.options.cache_bytes.to_string()])
            .args(["--election-ms", &self.options.election_ms.to_string()]);
        for to in (0..NODES).filter(|to| *to != node) {
            let peer = format!("{to}={}", self.link_addr(node, to));
            command.args(["--peer", &peer]);
        }
        if self.options.record {
            command.arg("--record").arg(self.dir.join("recording"));
        }
        if let Some(mutant) = &self.options.mutant {
            command.args(["--mutant", mutant]);
        }
        let mut child = command.stderr(Stdio::piped()).spawn().unwrap();
        let lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let log = Arc::clone(&self.log);
        thread::spawn(move || {
            for line in lines.map_while(Result::ok) {
                log.lock().unwrap().push((node, line));
            }
        });
        self.running[node] = Some(child);
    }

    /// Like `max_file` of `run`, for a node that runs already.
    pub fn limit_files(&self, node: usize, max_file: u64) {
        let pid = self.pid(node).unwrap();
        let status = Command::new("prlimit")
            .args([format!("--pid={pid}"), format!("--fsize={max_file}")])
            .status()
            .unwrap();
        assert!(status.success(), "{status}");
    }

    fn container(&self) -> String {
        format!(
            "chronos-{}",
            self.dir.file_name().unwrap().to_string_lossy()
        )
    }

    pub fn pid(&self, node: usize) -> Option<u32> {
        self.running[node].as_ref().map(Child::id)
    }

    /// `kill -9`.
    pub fn kill(&mut self, node: usize) {
        if let Some(mut child) = self.running[node].take() {
            if self
                .options
                .small_disk
                .is_some_and(|(small, _)| small == node)
            {
                // The child is only the one who asked for the container.
                let mut kill = Command::new("docker");
                let _ = kill.args(["kill", &self.container()]).output();
            }
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// Waits for the process to end by itself.
    pub fn wait_for_exit(&mut self, node: usize, limit: Duration) -> Option<ExitStatus> {
        let until = Instant::now() + limit;
        while Instant::now() < until {
            let status = self.running[node].as_mut()?.try_wait().unwrap();
            if status.is_some() {
                self.running[node] = None;
                return status;
            }
            thread::sleep(POLL);
        }
        None
    }

    pub fn set_link(&self, from: usize, to: usize, mode: u8) {
        self.links[&(from, to)].mode.store(mode, Ordering::Relaxed);
    }

    /// Both directions of both links of a node.
    pub fn set_links_of(&self, node: usize, mode: u8) {
        for ((from, to), proxy) in &self.links {
            if *from == node || *to == node {
                proxy.mode.store(mode, Ordering::Relaxed);
            }
        }
    }

    /// What each process recorded so far, and how many bytes that is.
    pub fn recording(&self) -> Vec<Vec<u8>> {
        let files = fs::read_dir(self.dir.join("recording")).unwrap();
        let mut parts: Vec<PathBuf> = files.map(|f| f.unwrap().path()).collect();
        parts.sort();
        let mut processes: BTreeMap<PathBuf, Vec<u8>> = BTreeMap::new();
        for part in parts {
            let process = processes.entry(part.with_extension("")).or_default();
            process.extend(fs::read(part).unwrap());
        }
        processes.into_values().collect()
    }

    pub fn stats(&self, node: usize) -> Option<BTreeMap<String, String>> {
        let text = Client::stats(self.addr(node, 7400)).ok()?;
        let pairs = text.lines().filter_map(|line| line.split_once(' '));
        Some(pairs.map(|(k, v)| (k.into(), v.into())).collect())
    }

    /// The node that leads in the highest term.
    pub fn leader(&self) -> Option<usize> {
        let leading = (0..NODES).filter_map(|node| {
            let stats = self.stats(node)?;
            (stats["role"] == "leader").then(|| (number(&stats, "term"), node))
        });
        leading.max().map(|(_, node)| node)
    }

    pub fn wait_for_leader(&self) -> usize {
        let until = Instant::now() + Duration::from_secs(30);
        while Instant::now() < until {
            if let Some(leader) = self.leader() {
                return leader;
            }
            thread::sleep(POLL);
        }
        panic!("no leader within 30 s\n{}", self.last_lines());
    }

    /// Waits until every node runs, one of them leads, and the others have applied and can read
    /// all that it had committed.
    pub fn wait_until_whole(&mut self) {
        let until = Instant::now() + Duration::from_secs(30);
        while Instant::now() < until {
            for (node, running) in self.running.iter_mut().enumerate() {
                let status = running.as_mut().map(|child| child.try_wait().unwrap());
                assert!(matches!(status, Some(None)), "node {node}: {status:?}");
            }
            if self.is_whole() {
                return;
            }
            thread::sleep(POLL * 5);
        }
        panic!("not whole after 30 s: {}", self.describe());
    }

    fn is_whole(&self) -> bool {
        let Some(leader) = self.leader().and_then(|node| self.stats(node)) else {
            return false;
        };
        let (term, commit) = (&leader["term"], number(&leader, "commit"));
        let caught_up = |node| {
            self.stats(node).is_some_and(|stats| {
                stats["base_usable"] == "true"
                    && &stats["term"] == term
                    && number(&stats, "applied") >= commit
            })
        };
        // The others hear of a commit with the next message, which may be a heartbeat away.
        (0..NODES).all(|node| {
            (0..10).any(|_| {
                let done = caught_up(node);
                if !done {
                    thread::sleep(POLL);
                }
                done
            })
        })
    }

    fn base_files(&self, node: usize) -> Vec<PathBuf> {
        let files = fs::read_dir(self.data(node).join("wal.bases"));
        let paths = files.into_iter().flatten().flatten().map(|f| f.path());
        paths.filter(|path| !path.ends_with("new")).collect()
    }

    /// Deletes the base of a node that is down. False if it had none.
    pub fn wipe_base(&self, node: usize) -> bool {
        let files = self.base_files(node);
        files.iter().for_each(|file| fs::remove_file(file).unwrap());
        !files.is_empty()
    }

    /// Overwrites every row of the base of a running node where it is. False if there was none.
    pub fn spoil_base(&self, node: usize) -> bool {
        let spoil = |file: &PathBuf| -> std::io::Result<()> {
            let mut file = OpenOptions::new().write(true).open(file)?;
            let len = file.metadata()?.len();
            file.seek(SeekFrom::Start(0))?;
            file.write_all(&vec![0xAA; len as usize])
        };
        // It may be replaced by the next one in the meantime.
        self.base_files(node).iter().any(|file| spoil(file).is_ok())
    }

    /// How often each event was logged by all processes together.
    pub fn events(&self) -> BTreeMap<String, usize> {
        let mut events = BTreeMap::new();
        for (_, line) in self.log.lock().unwrap().iter() {
            let event = line
                .strip_prefix("event=")
                .and_then(|l| l.split(' ').next());
            *events
                .entry(event.unwrap_or("other").to_owned())
                .or_default() += 1;
        }
        events
    }

    pub fn describe(&self) -> String {
        let stats: Vec<_> = (0..NODES).map(|node| self.stats(node)).collect();
        format!("{stats:#?}\n{}", self.last_lines())
    }

    fn last_lines(&self) -> String {
        let log = self.log.lock().unwrap();
        let last = log.iter().skip(log.len().saturating_sub(60));
        last.map(|(node, line)| format!("{node}: {line}\n"))
            .collect()
    }

    /// Resident memory of a node in KiB.
    pub fn memory(&self, node: usize) -> Option<u64> {
        let status = fs::read_to_string(format!("/proc/{}/status", self.pid(node)?)).ok()?;
        let line = status.lines().find_map(|l| l.strip_prefix("VmRSS:"))?;
        line.trim().strip_suffix(" kB")?.parse().ok()
    }
}

pub fn number(stats: &BTreeMap<String, String>, name: &str) -> u64 {
    stats[name].parse().unwrap()
}

impl Drop for Cluster {
    fn drop(&mut self) {
        (0..NODES).for_each(|node| self.kill(node));
        // Kept for a look if the test failed.
        if !thread::panicking() {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
}
