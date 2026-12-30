//! What a live node was given, written down so that the node can be run again (ADR-0007).
//!
//! ```text
//! recording = ([var len][header]) ([var len][step])*          one process of one node
//! step      = [var at][input][u32 digest of the effects][u8 timers][messages sent][sessions opened]
//! ```
//!
//! A message is not stored, only its digest: running its sender again gives the message. Neither
//! are the bytes of a base file, because running the node again builds the same file.
//! `at` and `took` are microseconds. Everything that is read here may be anything.

use crate::base::{BaseError, BaseOp};
use crate::codec::{
    put_u32_le, put_u64_le, put_var, read_bytes, read_u32_le, read_u64_le, read_u8, read_var,
};
use crate::effect::{BlockSource, ClientResp, Effect, IoOp};
use crate::event::{ClientReq, Event, IoError, Message};
use crate::types::{ClientId, Cmd, Hash, IoId, NodeId, RequestId, SessionId, TimerId};
use crate::wal::record::{LogEntry, LogPayload};

const MAGIC: &[u8; 4] = b"CRR1";

/// A quick digest for telling whether two things are the same. Not for anything hostile.
struct Fold(u64);

impl Fold {
    fn num(&mut self, v: u64) {
        self.0 = (self.0.rotate_left(23) ^ v).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }

    fn bytes(&mut self, bytes: &[u8]) {
        self.num(bytes.len() as u64);
        let (words, rest) = bytes.as_chunks();
        words.iter().for_each(|w| self.num(u64::from_le_bytes(*w)));
        let mut last = [0; 8];
        last[..rest.len()].copy_from_slice(rest);
        self.num(u64::from_le_bytes(last));
    }

    fn entry(&mut self, entry: &LogEntry) {
        self.num(entry.term.0);
        match &entry.payload {
            LogPayload::NoOp => self.num(0),
            LogPayload::OpenSession => self.num(1),
            LogPayload::Put {
                session,
                request,
                key,
                value,
            } => {
                self.num(2);
                self.num(session.0);
                self.num(request.0);
                self.bytes(key);
                self.bytes(value);
            }
        }
    }

    fn io(&mut self, id: IoId) {
        self.num(id.incarnation);
        self.num(id.local);
    }

    fn done(self) -> u64 {
        let mixed = (self.0 ^ (self.0 >> 32)).wrapping_mul(0xD6E8_FEB8_6659_FD93);
        mixed ^ (mixed >> 32)
    }
}

pub fn digest_of_bytes(bytes: &[u8]) -> u64 {
    let mut fold = Fold(1);
    fold.bytes(bytes);
    fold.done()
}

pub fn digest_of_entry(entry: &LogEntry) -> u64 {
    let mut fold = Fold(2);
    fold.entry(entry);
    fold.done()
}

pub fn digest_of_message(msg: &Message) -> u64 {
    let mut fold = Fold(3);
    let mut nums = |nums: &[u64]| nums.iter().for_each(|n| fold.num(*n));
    match msg {
        Message::Ping => nums(&[0]),
        Message::RequestVote {
            term,
            last_log_index,
            last_log_term,
        } => {
            nums(&[1, term.0, last_log_index.0, last_log_term.0]);
        }
        Message::RequestVoteResp { term, granted } => nums(&[2, term.0, u64::from(*granted)]),
        Message::AppendEntries {
            term,
            prev_index,
            prev_term,
            entries,
            leader_commit,
            round,
        } => {
            nums(&[
                3,
                term.0,
                prev_index.0,
                prev_term.0,
                leader_commit.0,
                *round,
            ]);
            entries.iter().for_each(|e| fold.entry(e));
        }
        Message::AppendEntriesResp {
            term,
            success,
            match_index,
            round,
            needs_base,
        } => {
            nums(&[4, term.0, u64::from(*success), match_index.0, *round]);
            nums(&[needs_base.map_or(0, |i| i.0.wrapping_add(1))]);
        }
        Message::InstallBase {
            term,
            index,
            base_term,
            root,
            total,
            offset,
            bytes,
        } => {
            nums(&[5, term.0, index.0, base_term.0, *total, *offset]);
            fold.bytes(&root.0);
            fold.bytes(bytes);
        }
        Message::InstallBaseResp {
            term,
            root,
            received,
        } => {
            nums(&[6, term.0, *received]);
            fold.bytes(&root.0);
        }
    }
    fold.done()
}

/// What is kept of the effects of one step.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Notes {
    /// Of all effects. Differs if the node did anything else.
    pub digest: u32,
    /// Which timers were armed, one bit each, and in the upper half which were cancelled.
    pub timers: u8,
    /// Every `Send`, in order.
    pub sent: Vec<(NodeId, u64)>,
    /// Which session each client was given. Its later writes name it.
    pub opened: Vec<(ClientId, RequestId, SessionId)>,
}

fn timer_bit(id: TimerId) -> u8 {
    // The node has four.
    1 << id.0.min(3)
}

impl Notes {
    pub fn armed(&self, id: TimerId) -> bool {
        self.timers & timer_bit(id) != 0
    }

    pub fn cancelled(&self, id: TimerId) -> bool {
        self.timers & timer_bit(id) << 4 != 0
    }

    pub fn of(effects: &[Effect]) -> Self {
        let mut notes = Self::default();
        let mut fold = Fold(4);
        for effect in effects {
            match effect {
                Effect::Send { to, msg } => {
                    let digest = digest_of_message(msg);
                    fold.num(0);
                    fold.num(u64::from(to.0));
                    fold.num(digest);
                    notes.sent.push((*to, digest));
                }
                Effect::IoSubmit { id, op } => {
                    fold.num(1);
                    fold.io(*id);
                    match op {
                        IoOp::Append { bytes } => fold.bytes(bytes),
                        IoOp::Fsync => fold.num(0),
                        IoOp::Replace { wal } => {
                            fold.num(wal.term.0);
                            fold.bytes(&wal.base.root.0);
                            fold.num(wal.entries.len() as u64);
                        }
                    }
                }
                Effect::BaseSubmit { id, op } => {
                    fold.num(2);
                    fold.io(*id);
                    match op {
                        BaseOp::Open { root } => fold.bytes(&root.0),
                        // Its rows are what earlier steps wrote, and the root shows what came out.
                        BaseOp::Build(job) => {
                            fold.num(job.index.0);
                            fold.num(job.rows.len() as u64);
                        }
                        BaseOp::Receive { offset, bytes } => {
                            fold.num(*offset);
                            fold.bytes(bytes);
                        }
                        BaseOp::Sync { root } => fold.bytes(&root.0),
                        BaseOp::Check { root, built_from } => {
                            fold.bytes(&root.0);
                            fold.num(u64::from(built_from.is_some()));
                        }
                        BaseOp::Read { base, offset, len } => {
                            fold.bytes(&base.id().root.0);
                            fold.num(*offset);
                            fold.num(*len as u64);
                        }
                    }
                }
                Effect::ReadBlock {
                    read,
                    name,
                    offset,
                    len,
                    source,
                    ..
                } => {
                    fold.num(3 + u64::from(*source == BlockSource::Hint));
                    fold.io(*read);
                    fold.bytes(&name.0);
                    fold.num(*offset);
                    fold.num(u64::from(*len));
                }
                Effect::OfferHint { name, bytes } => {
                    fold.num(5);
                    fold.bytes(&name.0);
                    fold.num(bytes.len() as u64);
                }
                Effect::DropBases { keep } => {
                    fold.num(6);
                    fold.bytes(keep.as_ref().map_or(&[], |root| &root.0));
                }
                Effect::Discard(discarded) => {
                    fold.num(7);
                    fold.num(discarded.entries.len() as u64);
                    fold.num(discarded.rows.len() as u64);
                }
                Effect::ArmTimer { id, kind } => {
                    fold.num(8);
                    fold.num(id.0);
                    fold.num(*kind as u64);
                    notes.timers |= timer_bit(*id);
                }
                Effect::CancelTimer { id } => {
                    fold.num(9);
                    fold.num(id.0);
                    notes.timers |= timer_bit(*id) << 4;
                }
                Effect::Reply { to, request, resp } => {
                    fold.num(10);
                    fold.num(to.0);
                    fold.num(request.0);
                    match resp {
                        ClientResp::Ok { value } => fold.bytes(value),
                        ClientResp::Session { id } => {
                            fold.num(id.0);
                            notes.opened.push((*to, *request, *id));
                        }
                        ClientResp::Err(e) => fold.num(e.clone() as u64),
                    }
                }
                Effect::Halt => fold.num(11),
            }
        }
        notes.digest = fold.done() as u32;
        notes
    }
}

/// The start of one process.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Header {
    pub node: NodeId,
    pub peers: Vec<NodeId>,
    /// Microseconds since 1970, by the clock of its machine.
    pub started: u64,
    pub election: u64,
    pub build_bytes: u64,
    pub mutant: Option<String>,
    /// The base file it found, if no earlier recording can say what is in it.
    pub base: Option<(Hash, Vec<u8>)>,
}

impl Header {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = MAGIC.to_vec();
        buf.push(self.node.0);
        put_var(&mut buf, self.peers.len() as u64);
        buf.extend(self.peers.iter().map(|peer| peer.0));
        put_var(&mut buf, self.started);
        put_var(&mut buf, self.election);
        put_var(&mut buf, self.build_bytes);
        put_slice(&mut buf, self.mutant.as_deref().unwrap_or("").as_bytes());
        if let Some((root, file)) = &self.base {
            buf.extend_from_slice(&root.0);
            buf.extend_from_slice(file);
        }
        buf
    }

    pub fn decode(data: &[u8]) -> Option<Self> {
        let data = data.strip_prefix(MAGIC)?;
        let pos = &mut 0;
        let node = NodeId(read_u8(data, pos)?);
        let n = read_var(data, pos)? as usize;
        let peers = read_bytes(data, pos, n)?;
        let (started, election) = (read_var(data, pos)?, read_var(data, pos)?);
        let build_bytes = read_var(data, pos)?;
        let mutant = String::from_utf8(read_slice(data, pos)?.to_vec()).ok()?;
        let base = match read_bytes(data, pos, 32) {
            Some(root) => Some((Hash(root.try_into().ok()?), data[*pos..].to_vec())),
            None => None,
        };
        Some(Self {
            node,
            peers: peers.iter().map(|peer| NodeId(*peer)).collect(),
            started,
            election,
            build_bytes,
            mutant: Some(mutant).filter(|name| !name.is_empty()),
            base,
        })
    }
}

/// An `Event`, less what running the cluster again brings back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Input {
    Timer(TimerId),
    /// The message with this digest.
    Message {
        from: NodeId,
        digest: u64,
    },
    Io {
        id: IoId,
        took: u64,
        result: Result<(), IoError>,
    },
    Base {
        id: IoId,
        took: u64,
        result: Result<(), BaseError>,
    },
    /// The digest tells whether the bytes were the right ones. `took` is 0 if the hint was asked,
    /// which answers at once, and never 0 for the disk.
    Block {
        id: IoId,
        took: u64,
        result: Result<u32, IoError>,
    },
    Recover {
        durable: Vec<u8>,
    },
    Request(ClientReq),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    /// Since the process started.
    pub at: u64,
    pub input: Input,
    pub notes: Notes,
}

const IO_ERRORS: [Option<IoError>; 3] = [None, Some(IoError::FsyncFailed), Some(IoError::IoFailed)];
const BASE_ERRORS: [Option<BaseError>; 4] = [
    None,
    Some(BaseError::Io),
    Some(BaseError::Wrong),
    Some(BaseError::Damaged),
];

fn put_error<E: PartialEq + Copy>(buf: &mut Vec<u8>, all: &[Option<E>], error: Option<E>) {
    buf.push(all.iter().position(|e| *e == error).unwrap_or(0) as u8);
}

fn read_error<E: Copy>(data: &[u8], pos: &mut usize, all: &[Option<E>]) -> Option<Option<E>> {
    all.get(usize::from(read_u8(data, pos)?)).copied()
}

fn put_slice(buf: &mut Vec<u8>, bytes: &[u8]) {
    put_var(buf, bytes.len() as u64);
    buf.extend_from_slice(bytes);
}

fn read_slice<'a>(data: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let len = usize::try_from(read_var(data, pos)?).ok()?;
    read_bytes(data, pos, len)
}

fn put_io(buf: &mut Vec<u8>, tag: u8, id: IoId, took: u64) {
    buf.push(tag);
    put_var(buf, id.incarnation);
    put_var(buf, id.local);
    put_var(buf, took);
}

/// First part of a step. Written before the node takes the event. `took` is the time since the
/// effect that the event answers, if it answers one.
pub fn put_event(buf: &mut Vec<u8>, at: u64, event: &Event, took: u64) {
    put_var(buf, at);
    match event {
        Event::TimerFired { timer } => {
            buf.push(0);
            put_var(buf, timer.0);
        }
        Event::MessageReceived { from, msg } => {
            buf.extend([1, from.0]);
            put_u64_le(buf, digest_of_message(msg));
        }
        Event::IoComplete { id, result } => {
            put_io(buf, 2, *id, took);
            put_error(buf, &IO_ERRORS, result.err());
        }
        Event::BaseDone { id, result } => {
            put_io(buf, 3, *id, took);
            put_error(buf, &BASE_ERRORS, result.as_ref().err().copied());
        }
        Event::BlockRead { read, result } => {
            put_io(buf, 4, *read, took);
            put_error(buf, &IO_ERRORS, result.as_ref().err().copied());
            if let Ok(bytes) = result {
                put_u32_le(buf, digest_of_bytes(bytes) as u32);
            }
        }
        Event::Recover { durable } => {
            buf.push(5);
            put_slice(buf, durable);
        }
        Event::ClientRequest { req } => {
            let tag = match &req.cmd {
                Cmd::Get { .. } => 6,
                Cmd::OpenSession => 7,
                Cmd::Put { .. } => 8,
            };
            buf.push(tag);
            put_var(buf, req.client.0);
            // Clients set the highest bit of some numbers, which would take ten bytes.
            put_var(buf, req.request.0.rotate_left(1));
            match &req.cmd {
                Cmd::Get { key } => put_slice(buf, key),
                Cmd::OpenSession => {}
                Cmd::Put {
                    session,
                    key,
                    value,
                } => {
                    put_var(buf, session.0);
                    put_slice(buf, key);
                    put_slice(buf, value);
                }
            }
        }
    }
}

/// The rest of the step.
pub fn put_notes(buf: &mut Vec<u8>, notes: &Notes) {
    put_u32_le(buf, notes.digest);
    buf.push(notes.timers);
    put_var(buf, notes.sent.len() as u64);
    for (to, digest) in &notes.sent {
        buf.push(to.0);
        put_u64_le(buf, *digest);
    }
    put_var(buf, notes.opened.len() as u64);
    for (client, request, session) in &notes.opened {
        put_var(buf, client.0);
        put_var(buf, request.0.rotate_left(1));
        put_var(buf, session.0);
    }
}

impl Step {
    pub fn decode(data: &[u8]) -> Option<Self> {
        let pos = &mut 0;
        let at = read_var(data, pos)?;
        let input = Self::decode_input(data, pos)?;
        let mut notes = Notes {
            digest: read_u32_le(data, pos)?,
            timers: read_u8(data, pos)?,
            ..Notes::default()
        };
        for _ in 0..read_var(data, pos)? {
            let to = NodeId(read_u8(data, pos)?);
            notes.sent.push((to, read_u64_le(data, pos)?));
        }
        for _ in 0..read_var(data, pos)? {
            let client = ClientId(read_var(data, pos)?);
            let request = RequestId(read_var(data, pos)?.rotate_right(1));
            let session = SessionId(read_var(data, pos)?);
            notes.opened.push((client, request, session));
        }
        (*pos == data.len()).then_some(Self { at, input, notes })
    }

    fn decode_input(data: &[u8], pos: &mut usize) -> Option<Input> {
        let tag = read_u8(data, pos)?;
        Some(match tag {
            0 => Input::Timer(TimerId(read_var(data, pos)?)),
            1 => Input::Message {
                from: NodeId(read_u8(data, pos)?),
                digest: read_u64_le(data, pos)?,
            },
            2..=4 => {
                let id = IoId {
                    incarnation: read_var(data, pos)?,
                    local: read_var(data, pos)?,
                };
                let took = read_var(data, pos)?;
                match tag {
                    2 => {
                        let result = read_error(data, pos, &IO_ERRORS)?.map_or(Ok(()), Err);
                        Input::Io { id, took, result }
                    }
                    3 => {
                        let result = read_error(data, pos, &BASE_ERRORS)?.map_or(Ok(()), Err);
                        Input::Base { id, took, result }
                    }
                    _ => {
                        let result = match read_error(data, pos, &IO_ERRORS)? {
                            None => Ok(read_u32_le(data, pos)?),
                            Some(e) => Err(e),
                        };
                        Input::Block { id, took, result }
                    }
                }
            }
            5 => Input::Recover {
                durable: read_slice(data, pos)?.to_vec(),
            },
            6..=8 => {
                let client = ClientId(read_var(data, pos)?);
                let request = RequestId(read_var(data, pos)?.rotate_right(1));
                let cmd = match tag {
                    6 => Cmd::Get {
                        key: read_slice(data, pos)?.to_vec(),
                    },
                    7 => Cmd::OpenSession,
                    _ => Cmd::Put {
                        session: SessionId(read_var(data, pos)?),
                        key: read_slice(data, pos)?.to_vec(),
                        value: read_slice(data, pos)?.to_vec(),
                    },
                };
                Input::Request(ClientReq {
                    client,
                    request,
                    cmd,
                })
            }
            _ => return None,
        })
    }
}

/// Puts the length of `body` before it.
pub fn put_framed(buf: &mut Vec<u8>, body: &[u8]) {
    put_slice(buf, body);
}

/// The next header or step. `None` at the end, or where a process was killed while it wrote.
pub fn read_framed<'a>(data: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    read_slice(data, pos)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::base::BaseOut;
    use crate::types::{Index, Term};

    fn steps() -> Vec<(Event, Input)> {
        let id = IoId {
            incarnation: 1,
            local: 300,
        };
        let msg = Message::AppendEntries {
            term: Term(2),
            prev_index: Index(0),
            prev_term: Term(0),
            entries: vec![],
            leader_commit: Index(1),
            round: 9,
        };
        let from = NodeId(2);
        let digest = digest_of_message(&msg);
        let request = |request, cmd| ClientReq {
            client: ClientId(5),
            request,
            cmd,
        };
        let get = request(RequestId(1 << 63 | 4), Cmd::Get { key: b"k".to_vec() });
        let put = Cmd::Put {
            session: SessionId(7),
            key: vec![],
            value: vec![1; 200],
        };
        let (put, open) = (
            request(RequestId(1), put),
            request(RequestId(2), Cmd::OpenSession),
        );
        let (io, damaged) = (IoError::FsyncFailed, BaseError::Damaged);
        let bytes = digest_of_bytes(b"block") as u32;
        let durable = vec![3; 9];
        let of_request = |req: ClientReq| {
            (
                Event::ClientRequest { req: req.clone() },
                Input::Request(req),
            )
        };
        vec![
            (
                Event::TimerFired { timer: TimerId(3) },
                Input::Timer(TimerId(3)),
            ),
            (
                Event::MessageReceived { from, msg },
                Input::Message { from, digest },
            ),
            (
                Event::IoComplete {
                    id,
                    result: Err(io),
                },
                Input::Io {
                    id,
                    took: 8,
                    result: Err(io),
                },
            ),
            (
                Event::BaseDone {
                    id,
                    result: Ok(BaseOut::Done),
                },
                Input::Base {
                    id,
                    took: 8,
                    result: Ok(()),
                },
            ),
            (
                Event::BaseDone {
                    id,
                    result: Err(damaged),
                },
                Input::Base {
                    id,
                    took: 8,
                    result: Err(damaged),
                },
            ),
            (
                Event::BlockRead {
                    read: id,
                    result: Ok(b"block".to_vec()),
                },
                Input::Block {
                    id,
                    took: 8,
                    result: Ok(bytes),
                },
            ),
            (
                Event::BlockRead {
                    read: id,
                    result: Err(io),
                },
                Input::Block {
                    id,
                    took: 8,
                    result: Err(io),
                },
            ),
            (
                Event::Recover {
                    durable: durable.clone(),
                },
                Input::Recover { durable },
            ),
            of_request(get),
            of_request(put),
            of_request(open),
        ]
    }

    #[test]
    fn steps_and_headers_survive_and_a_cut_is_noticed() {
        let notes = Notes {
            digest: 77,
            timers: 0x21,
            sent: vec![(NodeId(1), u64::MAX), (NodeId(2), 5)],
            opened: vec![(ClientId(5), RequestId(1 << 63), SessionId(12))],
        };
        for (event, input) in steps() {
            let mut buf = Vec::new();
            put_event(&mut buf, 1_000, &event, 8);
            put_notes(&mut buf, &notes);
            let step = Step {
                at: 1_000,
                input,
                notes: notes.clone(),
            };
            assert_eq!(Step::decode(&buf), Some(step));
            for cut in 0..buf.len() {
                assert_eq!(Step::decode(&buf[..cut]), None, "{event:?} {cut}");
            }
        }
        for base in [None, Some((Hash([4; 32]), vec![1, 2, 3]))] {
            let mutant = base.is_some().then(|| "get-from-memory".to_owned());
            let peers = vec![NodeId(0), NodeId(2)];
            let (started, election, build_bytes) = (1 << 50, 300_000, 64 << 20);
            let header = Header {
                node: NodeId(1),
                peers,
                started,
                election,
                build_bytes,
                mutant,
                base,
            };
            assert_eq!(Header::decode(&header.encode()), Some(header));
        }
    }

    #[test]
    fn the_digest_sees_every_field_of_an_answer_and_a_message() {
        let reply = |client, request, resp| {
            let (to, request) = (ClientId(client), RequestId(request));
            Notes::of(&[Effect::Reply { to, request, resp }]).digest
        };
        let ok = |value: &[u8]| ClientResp::Ok {
            value: value.to_vec(),
        };
        let all = [
            reply(1, 1, ok(b"a")),
            reply(2, 1, ok(b"a")),
            reply(1, 2, ok(b"a")),
            reply(1, 1, ok(b"b")),
            reply(1, 1, ok(b"a\0")),
            reply(1, 1, ClientResp::Err(crate::effect::ClientError::Busy)),
        ];
        let distinct: std::collections::BTreeSet<u32> = all.into_iter().collect();
        assert_eq!(distinct.len(), all.len());
    }
}
