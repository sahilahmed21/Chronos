//! Frames on a TCP connection, and what clients and nodes say in them.
//!
//! ```text
//! frame   = [u32 le len][u32 le crc32 of len and payload][payload]     as in the WAL
//! request = [u64 number][u8 what] then  Get: key | OpenSession: - | Stats: -
//!                                       Put: [u64 session][u32 klen][key][value]
//! answer  = [u64 number][u8 what][rest]
//! ```
//!
//! Every byte may come from anywhere. Nothing here panics on it, and a length is checked before
//! memory is set aside for it.

use std::io::{self, Read, Write};

use chronos_protocol::codec::{
    crc32, put_u32_le, put_u64_le, read_bytes, read_u32_le, read_u64_le, read_u8,
};
use chronos_protocol::{ClientError, ClientResp, Cmd, RequestId, SessionId};

/// Longest frame of a client, so also the longest key and value.
pub const MAX_CLIENT_FRAME: usize = 1 << 20;
/// Longest frame of a node: one `AppendEntries` with a full batch, or with the largest entry.
pub const MAX_PEER_FRAME: usize = MAX_CLIENT_FRAME + 1024;

fn frame_sum(len: u32, payload: &[u8]) -> u32 {
    crc32(&[&len.to_le_bytes()[..], payload].concat())
}

/// `None` if the payload is longer than `max`, which the other side would refuse.
pub fn frame(payload: &[u8], max: usize) -> Option<Vec<u8>> {
    let len = u32::try_from(payload.len()).ok()?;
    if payload.len() > max {
        return None;
    }
    let mut out = Vec::with_capacity(8 + payload.len());
    put_u32_le(&mut out, len);
    put_u32_le(&mut out, frame_sum(len, payload));
    out.extend_from_slice(payload);
    Some(out)
}

pub fn read_frame(from: &mut impl Read, max: usize) -> io::Result<Vec<u8>> {
    let invalid = |why| io::Error::new(io::ErrorKind::InvalidData, why);
    let mut head = [0; 8];
    from.read_exact(&mut head)?;
    let mut pos = 0;
    let len = read_u32_le(&head, &mut pos).unwrap_or(u32::MAX);
    let sum = read_u32_le(&head, &mut pos).unwrap_or(0);
    if len as usize > max {
        return Err(invalid("frame too long"));
    }
    // Grows with what arrives, not with what was announced.
    let mut payload = Vec::new();
    from.take(u64::from(len)).read_to_end(&mut payload)?;
    if payload.len() != len as usize {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    if frame_sum(len, &payload) != sum {
        return Err(invalid("frame checksum"));
    }
    Ok(payload)
}

pub fn write_frame(to: &mut impl Write, payload: &[u8], max: usize) -> io::Result<()> {
    let bytes = frame(payload, max)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "frame too long"))?;
    to.write_all(&bytes)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    Cmd(Cmd),
    Stats,
}

const GET: u8 = 0;
const OPEN_SESSION: u8 = 1;
const PUT: u8 = 2;
const STATS: u8 = 3;

pub fn encode_request(number: RequestId, request: &Request) -> Vec<u8> {
    let mut buf = Vec::new();
    put_u64_le(&mut buf, number.0);
    match request {
        Request::Cmd(Cmd::Get { key }) => {
            buf.push(GET);
            buf.extend_from_slice(key);
        }
        Request::Cmd(Cmd::OpenSession) => buf.push(OPEN_SESSION),
        Request::Cmd(Cmd::Put {
            session,
            key,
            value,
        }) => {
            buf.push(PUT);
            put_u64_le(&mut buf, session.0);
            // A longer key makes a frame that is too long as well.
            put_u32_le(&mut buf, u32::try_from(key.len()).unwrap_or(u32::MAX));
            buf.extend_from_slice(key);
            buf.extend_from_slice(value);
        }
        Request::Stats => buf.push(STATS),
    }
    buf
}

pub fn decode_request(data: &[u8]) -> Option<(RequestId, Request)> {
    let mut pos = 0;
    let number = RequestId(read_u64_le(data, &mut pos)?);
    let what = read_u8(data, &mut pos)?;
    let request = match what {
        GET => Request::Cmd(Cmd::Get {
            key: data[pos..].to_vec(),
        }),
        OPEN_SESSION if pos == data.len() => Request::Cmd(Cmd::OpenSession),
        PUT => {
            let session = SessionId(read_u64_le(data, &mut pos)?);
            let len = read_u32_le(data, &mut pos)? as usize;
            Request::Cmd(Cmd::Put {
                session,
                key: read_bytes(data, &mut pos, len)?.to_vec(),
                value: data[pos..].to_vec(),
            })
        }
        STATS if pos == data.len() => Request::Stats,
        _ => return None,
    };
    Some((number, request))
}

const OK: u8 = 0;
const SESSION: u8 = 1;
const ERRORS: [(u8, ClientError); 6] = [
    (2, ClientError::NotFound),
    (3, ClientError::Io),
    (4, ClientError::Invalid),
    (5, ClientError::NotLeader),
    (6, ClientError::Busy),
    (7, ClientError::Expired),
];

pub fn encode_answer(number: RequestId, answer: &ClientResp) -> Vec<u8> {
    let mut buf = Vec::new();
    put_u64_le(&mut buf, number.0);
    match answer {
        ClientResp::Ok { value } => {
            buf.push(OK);
            buf.extend_from_slice(value);
        }
        ClientResp::Session { id } => {
            buf.push(SESSION);
            put_u64_le(&mut buf, id.0);
        }
        ClientResp::Err(error) => buf.extend(ERRORS.iter().find(|e| e.1 == *error).map(|e| e.0)),
    }
    buf
}

pub fn decode_answer(data: &[u8]) -> Option<(RequestId, ClientResp)> {
    let mut pos = 0;
    let number = RequestId(read_u64_le(data, &mut pos)?);
    let what = read_u8(data, &mut pos)?;
    let answer = match what {
        OK => {
            let value = data[pos..].to_vec();
            return Some((number, ClientResp::Ok { value }));
        }
        SESSION => ClientResp::Session {
            id: SessionId(read_u64_le(data, &mut pos)?),
        },
        _ => ClientResp::Err(ERRORS.iter().find(|e| e.0 == what)?.1.clone()),
    };
    (pos == data.len()).then_some((number, answer))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronos_protocol::{Hash, Index, LogEntry, LogPayload, Message, NodeId, Term};

    #[test]
    fn requests_and_answers_survive_the_wire() {
        let put = Cmd::Put {
            session: SessionId(7),
            key: b"key".to_vec(),
            value: vec![0; 300],
        };
        let get = Cmd::Get { key: vec![] };
        let cmds = [put, get, Cmd::OpenSession].map(Request::Cmd);
        for request in cmds.into_iter().chain([Request::Stats]) {
            let bytes = encode_request(RequestId(9), &request);
            assert_eq!(decode_request(&bytes), Some((RequestId(9), request)));
        }
        let errors = ERRORS.map(|e| ClientResp::Err(e.1));
        let id = SessionId(u64::MAX);
        let value = b"v".to_vec();
        let others = [ClientResp::Ok { value }, ClientResp::Session { id }];
        for answer in errors.into_iter().chain(others) {
            let bytes = encode_answer(RequestId(3), &answer);
            assert_eq!(decode_answer(&bytes), Some((RequestId(3), answer)));
        }
    }

    #[test]
    fn a_frame_is_refused_before_it_costs_memory() {
        let good = frame(b"hello", 5).unwrap();
        assert_eq!(read_frame(&mut &good[..], 5).unwrap(), b"hello");
        assert!(read_frame(&mut &good[..], 4).is_err());
        assert_eq!(frame(b"hello", 4), None);
        for at in 0..good.len() {
            let mut bad = good.clone();
            bad[at] ^= 1;
            assert!(read_frame(&mut &bad[..], MAX_PEER_FRAME).is_err(), "{at}");
            assert!(read_frame(&mut &good[..at], 5).is_err());
        }
        let huge = [0xFF; 8];
        assert!(read_frame(&mut &huge[..], MAX_PEER_FRAME).is_err());
    }

    /// Cut, stretched, changed and invented bytes for every decoder that a socket reaches.
    /// A write that is accepted but does not fit between nodes would stop replication for good.
    #[test]
    fn whatever_a_client_may_write_fits_between_nodes() {
        let append = |entries| {
            let msg = Message::AppendEntries {
                term: Term(1),
                prev_index: Index(1),
                prev_term: Term(1),
                entries,
                leader_commit: Index(1),
                round: 4,
            };
            msg.encode().unwrap().len()
        };
        let (session, request) = (SessionId(7), RequestId(1));
        let put = |value| Cmd::Put {
            session,
            key: vec![],
            value,
        };
        let around = encode_request(request, &Request::Cmd(put(vec![]))).len();
        let value = vec![0; MAX_CLIENT_FRAME - around];
        let largest = encode_request(request, &Request::Cmd(put(value.clone())));
        assert_eq!(largest.len(), MAX_CLIENT_FRAME);
        let payload = LogPayload::Put {
            session,
            request,
            key: vec![],
            value,
        };
        let entry = LogEntry {
            term: Term(1),
            payload,
        };
        assert!(append(vec![entry]) <= MAX_PEER_FRAME);
        let batch = chronos_protocol::Limits::default().max_batch_bytes;
        assert!(append(vec![]) + batch <= MAX_PEER_FRAME);
    }

    #[test]
    fn no_input_makes_a_decoder_panic_or_ask_for_much_memory() {
        let entry = LogEntry {
            term: Term(3),
            payload: LogPayload::Put {
                session: SessionId(1),
                request: RequestId(2),
                key: b"key".to_vec(),
                value: b"value".to_vec(),
            },
        };
        let mut inputs = vec![
            Message::AppendEntries {
                term: Term(3),
                prev_index: Index(1),
                prev_term: Term(1),
                entries: vec![entry; 3],
                leader_commit: Index(1),
                round: 4,
            },
            Message::InstallBase {
                term: Term(1),
                index: Index(1),
                base_term: Term(1),
                root: Hash([1; 32]),
                total: 9,
                offset: 0,
                bytes: vec![5; 9],
            },
            Message::RequestVote {
                term: Term(1),
                last_log_index: Index(1),
                last_log_term: Term(1),
            },
        ]
        .into_iter()
        .map(|m| m.encode().unwrap())
        .collect::<Vec<_>>();
        inputs.push(crate::net::hello(NodeId(0), NodeId(1)));
        let put = Cmd::Put {
            session: SessionId(7),
            key: b"key".to_vec(),
            value: vec![0; 30],
        };
        inputs.push(encode_request(RequestId(1), &Request::Cmd(put)));
        inputs.push(encode_answer(
            RequestId(1),
            &ClientResp::Ok { value: vec![1] },
        ));

        let mut state = 1u64;
        let mut random = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let decode = |bytes: &[u8]| {
            let _ = Message::decode(bytes);
            let _ = decode_request(bytes);
            let _ = decode_answer(bytes);
            let _ = crate::net::decode_hello(bytes);
        };
        for input in &inputs {
            (0..input.len()).for_each(|cut| decode(&input[..cut]));
            for _ in 0..20_000 {
                let mut bytes = input.clone();
                for _ in 0..=random() % 4 {
                    let at = random() as usize % bytes.len();
                    bytes[at] = [0, 1, 0x7F, 0xFF, random() as u8][random() as usize % 5];
                }
                decode(&bytes);
            }
        }
        for len in 0..200 {
            decode(&(0..len).map(|_| random() as u8).collect::<Vec<_>>());
        }
    }
}
