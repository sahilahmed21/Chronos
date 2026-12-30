//! ```text
//! chronos-node serve --id N --data DIR [--listen ADDR] [--clients ADDR] [--peer ID=ADDR]...
//!                    [--build-bytes N] [--cache-bytes N] [--election-ms N] [--record DIR]
//! chronos-node client ADDR[,ADDR]... get KEY | put KEY VALUE | stats
//! chronos-node [WAL]      one node without a network, for a look at the effects
//! ```
//!
//! Spec: `docs/02-architecture.md` § Production node.

use std::collections::{BTreeMap, VecDeque};
use std::env;
use std::io::{self, Write};
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::ExitCode;
use std::str::FromStr;
use std::time::Duration;

use chronos_node::client::Client;
use chronos_node::disk::FileDisk;
use chronos_node::server::{self, Config};
use chronos_protocol::{
    ClientId, ClientReq, ClientResp, Cmd, Effect, Event, Limits, Mutant, Node, NodeId, RequestId,
    SessionId, TimerKind, TIMER_ELECTION,
};

const USAGE: &str = "usage:
  chronos-node serve --id N --data DIR [--listen ADDR] [--clients ADDR] [--peer ID=ADDR]...
                     [--build-bytes N] [--cache-bytes N] [--election-ms N] [--record DIR]
  chronos-node client ADDR[,ADDR]... get KEY | put KEY VALUE | stats
  chronos-node [WAL]
There is no authentication and no encryption: use a private network.
A recording holds every key and value that clients send.";

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("serve") => parse_config(&args[1..]).and_then(|config| server::run(&config)),
        Some("client") => client(&args[1..]),
        Some(flag) if flag.starts_with('-') => Err(usage("unknown command")),
        path => demo(PathBuf::from(path.unwrap_or("chronos.wal"))),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(io::stderr(), "{err}");
            ExitCode::FAILURE
        }
    }
}

fn usage(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, format!("{why}\n{USAGE}"))
}

fn parse<T: FromStr>(what: &str, text: &str) -> io::Result<T> {
    let bad = |_| usage(&format!("not a valid {what}: {text}"));
    text.parse().map_err(bad)
}

fn parse_config(args: &[String]) -> io::Result<Config> {
    let (mut id, mut data) = (None, None);
    let (mut listen, mut clients) = (None, None);
    let mut peers = BTreeMap::new();
    let mut build_bytes = Limits::default().build_bytes;
    let mut cache_bytes = 64 << 20;
    let mut election_ms = 1000;
    let mut mutant = None;
    let mut record = None;
    let (pairs, rest) = args.as_chunks();
    if let [flag] = rest {
        return Err(usage(&format!("{flag} needs a value")));
    }
    for [flag, value] in pairs {
        match flag.as_str() {
            "--id" => id = Some(parse("id", value)?),
            "--data" => data = Some(PathBuf::from(value)),
            "--listen" => listen = Some(parse("address", value)?),
            "--clients" => clients = Some(parse("address", value)?),
            "--peer" => {
                let (peer, addr) = value
                    .split_once('=')
                    .ok_or_else(|| usage("--peer needs ID=ADDR"))?;
                peers.insert(NodeId(parse("id", peer)?), parse("address", addr)?);
            }
            "--build-bytes" => build_bytes = parse("number", value)?,
            "--cache-bytes" => cache_bytes = parse("number", value)?,
            "--election-ms" => election_ms = parse("number", value)?,
            "--record" => record = Some(PathBuf::from(value)),
            "--mutant" if cfg!(feature = "mutants") => {
                mutant = Some(Mutant::from_name(value).ok_or_else(|| usage("unknown mutant"))?);
            }
            _ => return Err(usage(&format!("unknown option {flag}"))),
        }
    }
    let id: u8 = id.ok_or_else(|| usage("--id is missing"))?;
    if peers.contains_key(&NodeId(id)) {
        return Err(usage("--peer names this node itself"));
    }
    // A heartbeat must be more than nothing, and nobody waits a day for a leader.
    if !(60..=86_400_000).contains(&election_ms) {
        return Err(usage("--election-ms must be from 60 to 86400000"));
    }
    let loopback = |port| SocketAddr::from((Ipv4Addr::LOCALHOST, port + u16::from(id)));
    Ok(Config {
        id: NodeId(id),
        data: data.ok_or_else(|| usage("--data is missing"))?,
        listen: listen.unwrap_or(loopback(7100)),
        clients: clients.unwrap_or(loopback(7400)),
        peers,
        build_bytes,
        cache_bytes,
        election: Duration::from_millis(election_ms),
        mutant,
        record,
    })
}

fn client(args: &[String]) -> io::Result<()> {
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let Some((nodes, command)) = args.split_first() else {
        return Err(usage("no address"));
    };
    let nodes: Vec<SocketAddr> = nodes
        .split(',')
        .map(|addr| parse("address", addr))
        .collect::<io::Result<_>>()?;
    let mut client = Client::new(nodes.clone(), Duration::from_secs(10));
    let mut out = io::stdout();
    match command {
        ["get", key] => match client.get(key.as_bytes()).map_err(io::Error::other)? {
            Some(value) => {
                out.write_all(&value)?;
                writeln!(out)
            }
            None => Err(io::Error::other("no such key")),
        },
        ["put", key, value] => {
            let done = client.put(key.as_bytes(), value.as_bytes());
            done.map_err(io::Error::other)
        }
        ["stats"] => {
            for node in nodes {
                match Client::stats(node) {
                    Ok(stats) => writeln!(out, "{node}\n{stats}")?,
                    Err(e) => writeln!(out, "{node}\nunreachable: {e}\n")?,
                }
            }
            Ok(())
        }
        _ => Err(usage("unknown client command")),
    }
}

fn demo(path: PathBuf) -> io::Result<()> {
    let (mut disk, durable) = FileDisk::open(&path)?;
    let mut node = Node::new(NodeId(0), Vec::new());
    serve(&mut node, &mut disk, "recover", Event::Recover { durable })?;
    let election = Event::TimerFired {
        timer: TIMER_ELECTION,
    };
    serve(&mut node, &mut disk, "election", election)?;

    let replies = serve(
        &mut node,
        &mut disk,
        "session",
        request(0, Cmd::OpenSession),
    )?;
    let session = opened(&replies).ok_or_else(|| io::Error::other("no session was opened"))?;
    serve(&mut node, &mut disk, "put", request(1, put_k(session)))?;
    let get = Cmd::Get { key: b"k".to_vec() };
    serve(&mut node, &mut disk, "get", request(2, get))?;
    Ok(())
}

fn request(number: u64, cmd: Cmd) -> Event {
    Event::ClientRequest {
        req: ClientReq {
            client: ClientId(1),
            request: RequestId(number),
            cmd,
        },
    }
}

fn put_k(session: SessionId) -> Cmd {
    Cmd::Put {
        session,
        key: b"k".to_vec(),
        value: b"v".to_vec(),
    }
}

type Replies = Vec<(ClientId, ClientResp)>;

fn opened(replies: &Replies) -> Option<SessionId> {
    replies.iter().find_map(|(_, resp)| match resp {
        ClientResp::Session { id } => Some(*id),
        _ => None,
    })
}

/// Runs one event, prints its replies and returns them. A halted node is an error: the process must exit so a
/// restart can recover from what is really on disk.
fn serve(node: &mut Node, disk: &mut FileDisk, label: &str, event: Event) -> io::Result<Replies> {
    let (replies, halted) = drive(node, disk, event);
    if !replies.is_empty() {
        println!("{label}={replies:?}");
    }
    if halted {
        return Err(io::Error::other(format!(
            "disk error during {label}: node halted, restart it to recover"
        )));
    }
    Ok(replies)
}

/// Runs `event` and every completion it causes. Returns the replies and whether the node halted.
fn drive(node: &mut Node, disk: &mut FileDisk, event: Event) -> (Replies, bool) {
    let mut replies = Vec::new();
    let mut q = VecDeque::new();
    q.push_back(event);
    while let Some(ev) = q.pop_front() {
        let effects = node.step(ev);
        let completions = disk.submit(&effects);
        for effect in &effects {
            match effect {
                Effect::Reply { to, resp, .. } => replies.push((*to, resp.clone())),
                Effect::ArmTimer {
                    id: timer,
                    kind: TimerKind::Apply,
                } => q.push_back(Event::TimerFired { timer: *timer }),
                _ => {}
            }
        }
        if effects.contains(&Effect::Halt) {
            return (replies, true);
        }
        q.extend(completions);
    }
    (replies, false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronos_protocol::ClientResp;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_WAL: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn put_get_via_file_disk() {
        let n = TEST_WAL.fetch_add(1, Ordering::Relaxed);
        let path = env::temp_dir().join(format!("chronos-p1-{}-{n}.wal", std::process::id()));
        let _ = std::fs::remove_file(&path);

        let (mut disk, durable) = FileDisk::open(&path).expect("open wal");
        let mut node = Node::new(NodeId(0), Vec::new());
        drive(&mut node, &mut disk, Event::Recover { durable });
        drive(
            &mut node,
            &mut disk,
            Event::TimerFired {
                timer: TIMER_ELECTION,
            },
        );

        let (replies, _) = drive(&mut node, &mut disk, request(0, Cmd::OpenSession));
        let session = opened(&replies).expect("session");
        let (put_replies, _) = drive(&mut node, &mut disk, request(1, put_k(session)));

        assert_eq!(
            put_replies,
            vec![(
                ClientId(1),
                ClientResp::Ok {
                    value: b"v".to_vec()
                }
            )]
        );

        let (get_replies, _) = drive(
            &mut node,
            &mut disk,
            request(2, Cmd::Get { key: b"k".to_vec() }),
        );

        assert_eq!(
            get_replies,
            vec![(
                ClientId(1),
                ClientResp::Ok {
                    value: b"v".to_vec()
                }
            )]
        );

        let _ = std::fs::remove_file(&path);
    }

    /// Real files through every step: build, cut, read from the base, restart, and lose the base.
    #[test]
    fn bases_are_built_read_and_reopened_on_real_files() {
        let path = env::temp_dir().join(format!("chronos-base-{}.wal", std::process::id()));
        let dir = env::temp_dir().join(format!("chronos-base-{}.wal.bases", std::process::id()));
        let files = || std::fs::read_dir(&dir).unwrap().count();
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_file(&path);
        let elect = Event::TimerFired {
            timer: TIMER_ELECTION,
        };
        let start = || {
            let (mut disk, durable) = FileDisk::open(&path).unwrap();
            let mut node = Node::new(NodeId(0), Vec::new());
            node.set_limits(chronos_protocol::Limits {
                build_bytes: 2_000,
                block_bytes: 200,
                ..Default::default()
            });
            drive(&mut node, &mut disk, Event::Recover { durable });
            drive(&mut node, &mut disk, elect.clone());
            (node, disk)
        };
        let key = |i: u64| format!("key{:03}", i % 150).into_bytes();

        let (mut node, mut disk) = start();
        let (replies, _) = drive(&mut node, &mut disk, request(0, Cmd::OpenSession));
        let session = opened(&replies).unwrap();
        for i in 1..=600 {
            let (key, value) = (key(i), i.to_string().into_bytes());
            let put = Cmd::Put {
                session,
                key,
                value: value.clone(),
            };
            let (replies, _) = drive(&mut node, &mut disk, request(i, put));
            assert_eq!(replies[0].1, ClientResp::Ok { value });
        }
        assert!(node.counters().bases_built > 5, "{:?}", node.counters());
        assert_eq!(files(), 1);
        assert!(std::fs::metadata(&path).unwrap().len() < 10_000);

        drop((node, disk));
        std::fs::write(dir.join("new"), b"unfinished").unwrap();
        let (mut node, mut disk) = start();
        assert_eq!(files(), 1);
        for i in 451..=600 {
            let get = request(i, Cmd::Get { key: key(i) });
            let (replies, _) = drive(&mut node, &mut disk, get);
            let value = i.to_string().into_bytes();
            assert_eq!(replies[0].1, ClientResp::Ok { value });
        }

        drop((node, disk));
        std::fs::remove_dir_all(&dir).unwrap();
        let (mut node, mut disk) = start();
        let get = request(1, Cmd::Get { key: key(1) });
        let refused = ClientResp::Err(chronos_protocol::ClientError::NotLeader);
        assert_eq!(drive(&mut node, &mut disk, get).0[0].1, refused);
        assert_eq!(node.counters().disk_misses, 1);
        let _ = std::fs::remove_file(&path);
    }
}
