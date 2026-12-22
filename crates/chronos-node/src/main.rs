//! Production node. Same `Effect`s as sim, real files / SystemTime later.
//!
//! P1: single-node WAL KV. No TCP. Spec: `docs/02-architecture.md`.

mod disk;
mod net;
mod timer;

use std::collections::VecDeque;
use std::env;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use chronos_protocol::{
    ClientId, ClientReq, ClientResp, Cmd, Effect, Event, Node, NodeId, RequestId, TIMER_ELECTION,
};

use disk::FileDisk;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(io::stderr(), "{err}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> io::Result<()> {
    let path = env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("chronos.wal"));

    let (mut disk, durable) = FileDisk::open(&path)?;
    let mut node = Node::new(NodeId(0), Vec::new());
    serve(&mut node, &mut disk, "recover", Event::Recover { durable })?;
    let election = Event::TimerFired {
        timer: TIMER_ELECTION,
    };
    serve(&mut node, &mut disk, "election", election)?;

    let put = Event::ClientRequest {
        req: ClientReq {
            client: ClientId(1),
            request: RequestId(1),
            cmd: Cmd::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
        },
    };
    serve(&mut node, &mut disk, "put", put)?;
    let get = Event::ClientRequest {
        req: ClientReq {
            client: ClientId(1),
            request: RequestId(2),
            cmd: Cmd::Get { key: b"k".to_vec() },
        },
    };
    serve(&mut node, &mut disk, "get", get)
}

/// Runs one event and prints its replies. A halted node is an error: the process must exit so a
/// restart can recover from what is really on disk.
fn serve(node: &mut Node, disk: &mut FileDisk, label: &str, event: Event) -> io::Result<()> {
    let (replies, halted) = drive(node, disk, event);
    if !replies.is_empty() {
        println!("{label}={replies:?}");
    }
    if halted {
        return Err(io::Error::other(format!(
            "disk error during {label}: node halted, restart it to recover"
        )));
    }
    Ok(())
}

/// Runs `event` and every completion it causes. Returns the replies and whether the node halted.
fn drive(
    node: &mut Node,
    disk: &mut FileDisk,
    event: Event,
) -> (Vec<(ClientId, ClientResp)>, bool) {
    let mut replies = Vec::new();
    let mut q = VecDeque::new();
    q.push_back(event);
    while let Some(ev) = q.pop_front() {
        let effects = node.step(ev);
        let completions = disk.submit(&effects);
        for effect in &effects {
            if let Effect::Reply { to, resp, .. } = effect {
                replies.push((*to, resp.clone()));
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

        let (put_replies, _) = drive(
            &mut node,
            &mut disk,
            Event::ClientRequest {
                req: ClientReq {
                    client: ClientId(1),
                    request: RequestId(1),
                    cmd: Cmd::Put {
                        key: b"k".to_vec(),
                        value: b"v".to_vec(),
                    },
                },
            },
        );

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
            Event::ClientRequest {
                req: ClientReq {
                    client: ClientId(1),
                    request: RequestId(2),
                    cmd: Cmd::Get { key: b"k".to_vec() },
                },
            },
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
}
