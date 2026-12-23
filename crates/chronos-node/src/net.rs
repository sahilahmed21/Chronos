//! Real sockets: links between nodes, and client connections.
//!
//! Each node opens one connection to every other node and only sends on it, so a pair has two. A
//! link that stops working is dropped with everything queued for it, because Raft sends again.
//! There is no authentication and no encryption: use a private network.
//! Spec: `docs/02-architecture.md` § Production node.

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use chronos_protocol::{Message, NodeId};

use crate::queue::Queue;
use crate::server::Input;
use crate::timer::random_up_to;
use crate::wire::{decode_request, read_frame, write_frame, MAX_CLIENT_FRAME, MAX_PEER_FRAME};

/// Bytes queued for one other node, and for one client. A client that does not read its answers is
/// disconnected.
const PEER_QUEUE: usize = 8 << 20;
const CLIENT_QUEUE: usize = 4 << 20;
const MAX_CLIENTS: usize = 256;
const MAX_PEER_CONNECTIONS: usize = 64;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const FIRST_RETRY: Duration = Duration::from_millis(50);
const LAST_RETRY: Duration = Duration::from_secs(1);
/// A link is tried this often. A peer that does not answer within `PONG_TIMEOUT` is gone, even if
/// the kernel still takes what is written.
const PING_EVERY: Duration = Duration::from_millis(500);
const PONG_TIMEOUT: Duration = Duration::from_secs(1);
/// The other end pings, so silence means that it is gone.
const PEER_IDLE: Duration = Duration::from_secs(5);
/// A client whose machine is gone must not keep its place for ever.
const CLIENT_IDLE: Duration = Duration::from_secs(600);
const CLIENT_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

const MAGIC: &[u8; 4] = b"CHR1";
const PONG: [u8; 1] = [1];

pub type Outbox = Arc<Queue<Vec<u8>>>;

/// First frame on a link: who is talking, and to whom it thinks it talks.
pub fn hello(from: NodeId, to: NodeId) -> Vec<u8> {
    [&MAGIC[..], &[from.0, to.0]].concat()
}

pub fn decode_hello(bytes: &[u8]) -> Option<(NodeId, NodeId)> {
    match bytes.strip_prefix(MAGIC)? {
        [from, to] => Some((NodeId(*from), NodeId(*to))),
        _ => None,
    }
}

fn log(line: std::fmt::Arguments<'_>) {
    let _ = writeln!(io::stderr(), "{line}");
}

/// Keeps a link to `peer` up and sends what is put into the queue it returns.
pub fn link(me: NodeId, peer: NodeId, addr: SocketAddr) -> io::Result<Outbox> {
    let outbox: Outbox = Arc::new(Queue::new(PEER_QUEUE));
    let queue = Arc::clone(&outbox);
    let name = format!("to-{}", peer.0);
    thread::Builder::new().name(name).spawn(move || {
        let mut retry = FIRST_RETRY;
        let mut was_up = false;
        loop {
            let mut up = false;
            if let Ok(stream) = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) {
                let _ = pump(stream, &hello(me, peer), &queue, || {
                    up = true;
                    if !was_up {
                        log(format_args!("event=link_up peer={}", peer.0));
                    }
                    was_up = true;
                });
            }
            if was_up {
                was_up = false;
                log(format_args!("event=link_down peer={}", peer.0));
            }
            retry = if up {
                FIRST_RETRY
            } else {
                LAST_RETRY.min(retry * 2)
            };
            thread::sleep(retry / 2 + random_up_to(retry / 2));
            // Old news by now.
            queue.clear();
        }
    })?;
    Ok(outbox)
}

/// Sends until something fails. Calls `up` at every sign of life.
fn pump(
    mut stream: TcpStream,
    hello: &[u8],
    queue: &Queue<Vec<u8>>,
    mut up: impl FnMut(),
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_write_timeout(Some(PONG_TIMEOUT))?;
    stream.set_read_timeout(Some(PONG_TIMEOUT))?;
    write_frame(&mut stream, hello, MAX_PEER_FRAME)?;
    let ping = Message::Ping.encode().unwrap_or_default();
    let mut ping_at = Instant::now();
    loop {
        if Instant::now() >= ping_at {
            write_frame(&mut stream, &ping, MAX_PEER_FRAME)?;
            stream.read_exact(&mut [0; PONG.len()])?;
            up();
            ping_at = Instant::now() + PING_EVERY;
        }
        if let Some(message) = queue.pop(Some(ping_at), false) {
            write_frame(&mut stream, &message, MAX_PEER_FRAME)?;
        }
    }
}

/// Accepts connections and runs `serve` on a thread for each, at most `max` at a time.
fn accept(
    listener: TcpListener,
    name: &'static str,
    max: usize,
    serve: impl Fn(TcpStream) + Send + Sync + 'static,
) -> io::Result<()> {
    let serve = Arc::new(serve);
    let open = Arc::new(AtomicUsize::new(0));
    thread::Builder::new().name(name.into()).spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else {
                // Out of file descriptors, most likely. Some may be free later.
                thread::sleep(FIRST_RETRY);
                continue;
            };
            if open.fetch_add(1, Ordering::Relaxed) >= max {
                open.fetch_sub(1, Ordering::Relaxed);
                continue;
            }
            let (serve, done) = (Arc::clone(&serve), Arc::clone(&open));
            let spawned = thread::Builder::new().name(name.into()).spawn(move || {
                serve(stream);
                done.fetch_sub(1, Ordering::Relaxed);
            });
            if spawned.is_err() {
                open.fetch_sub(1, Ordering::Relaxed);
            }
        }
    })?;
    Ok(())
}

/// Takes messages from the other nodes.
pub fn accept_peers(
    listener: TcpListener,
    me: NodeId,
    peers: Vec<NodeId>,
    inbox: Arc<Queue<Input>>,
) -> io::Result<()> {
    accept(listener, "peer", MAX_PEER_CONNECTIONS, move |stream| {
        let _ = serve_peer(stream, me, &peers, &inbox);
    })
}

fn serve_peer(
    mut stream: TcpStream,
    me: NodeId,
    peers: &[NodeId],
    inbox: &Queue<Input>,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(PEER_IDLE))?;
    stream.set_write_timeout(Some(PONG_TIMEOUT))?;
    let first = read_frame(&mut stream, hello(me, me).len())?;
    let from = match decode_hello(&first) {
        Some((from, to)) if to == me && peers.contains(&from) => from,
        other => {
            log(format_args!("event=stranger said={other:?}"));
            return Ok(());
        }
    };
    loop {
        let bytes = read_frame(&mut stream, MAX_PEER_FRAME)?;
        match Message::decode(&bytes) {
            Some(Message::Ping) => stream.write_all(&PONG)?,
            Some(msg) => {
                inbox.push_apart(Input::Message { from, msg }, bytes.len());
            }
            None => {
                log(format_args!("event=bad_message peer={}", from.0));
                return Ok(());
            }
        }
    }
}

pub fn accept_clients(listener: TcpListener, inbox: Arc<Queue<Input>>) -> io::Result<()> {
    let next = AtomicU64::new(0);
    accept(listener, "client", MAX_CLIENTS, move |stream| {
        let client = next.fetch_add(1, Ordering::Relaxed);
        let _ = serve_client(&stream, client, &inbox);
        let _ = stream.shutdown(Shutdown::Both);
        inbox.push(Input::ClientLeft { client }, 0);
    })
}

/// Passes requests on until the client leaves or says something that is no request. The answers go
/// out on a second thread, in whatever order they are ready.
fn serve_client(stream: &TcpStream, client: u64, inbox: &Queue<Input>) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(CLIENT_IDLE))?;
    stream.set_write_timeout(Some(CLIENT_WRITE_TIMEOUT))?;
    let answers: Outbox = Arc::new(Queue::new(CLIENT_QUEUE));
    let mut out = stream.try_clone()?;
    let queue = Arc::clone(&answers);
    thread::Builder::new()
        .name("answers".into())
        .spawn(move || {
            while let Some(answer) = queue.pop(None, false) {
                if out.write_all(&answer).is_err() {
                    break;
                }
            }
            queue.close();
            let _ = out.shutdown(Shutdown::Both);
        })?;
    inbox.push(Input::ClientCame { client, answers }, 0);
    let mut stream = stream;
    loop {
        let bytes = read_frame(&mut stream, MAX_CLIENT_FRAME)?;
        let Some((number, request)) = decode_request(&bytes) else {
            return Ok(());
        };
        let input = Input::Request {
            client,
            number,
            request,
        };
        inbox.push(input, bytes.len());
    }
}
