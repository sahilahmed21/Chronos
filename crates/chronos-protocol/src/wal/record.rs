//! Record layout: `[u32 le payload_len][u32 le crc32][payload]`.
//! CRC-32/ISO-HDLC of `len_le || payload`. `Meta`, `Entry`, `Truncate` and `BaseRef` records, never in-place.
//!
//! Spec: `docs/02-architecture.md` D9, D14, D17.

use std::sync::Arc;

use crate::codec::{crc32, put_u32_le, put_u64_le, read_bytes, read_u32_le, read_u64_le, read_u8};
use crate::types::{BaseRef, Hash, Index, NodeId, RequestId, SessionId, Term};

const TAG_META: u8 = 0;
const TAG_ENTRY: u8 = 1;
const TAG_TRUNCATE: u8 = 2;
const TAG_BASE_REF: u8 = 3;
const VOTED_NONE: u8 = 0;
const VOTED_SOME: u8 = 1;
const PAYLOAD_NOOP: u8 = 0;
// 1 was a client request of any kind, reads included. Not reused, so old bytes are never misread.
const PAYLOAD_PUT: u8 = 2;
const PAYLOAD_OPEN_SESSION: u8 = 3;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CodecError {
    Truncated,
    BadCrc,
    BadPayload,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogPayload {
    NoOp,
    OpenSession,
    Put {
        session: SessionId,
        request: RequestId,
        key: Vec<u8>,
        value: Vec<u8>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntry {
    pub term: Term,
    pub payload: LogPayload,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WalRecord {
    Meta {
        term: Term,
        voted_for: Option<NodeId>,
    },
    Entry(LogEntry),
    /// Raft suffix cut: after this record the log is indexes `0..=index`.
    Truncate {
        index: Index,
    },
    /// This base covers the log up to its index. The next entry comes after it. Written only when
    /// the whole WAL is replaced.
    BaseRef(BaseRef),
}

/// A whole WAL that starts at a base. Encoding it takes as long as the log is long, so whoever writes
/// the file does it, one record at a time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewWal {
    pub term: Term,
    pub voted_for: Option<NodeId>,
    pub base: BaseRef,
    /// What stays in the log: everything after the base.
    pub entries: Vec<Arc<LogEntry>>,
}

impl NewWal {
    /// The bytes of each record. `None` would be an entry that does not fit one, which no log has.
    pub fn records(&self) -> impl Iterator<Item = Option<Vec<u8>>> + '_ {
        let meta = WalRecord::Meta {
            term: self.term,
            voted_for: self.voted_for,
        };
        let head = [meta, WalRecord::BaseRef(self.base)];
        let head = head.into_iter().map(|record| encode_record(&record));
        head.chain(self.entries.iter().map(|entry| encode_entry(entry)))
    }

    /// The whole file.
    pub fn encode(&self) -> Option<Vec<u8>> {
        self.records().try_fold(Vec::new(), |mut wal, record| {
            wal.extend(record?);
            Some(wal)
        })
    }
}

/// Whether the entry fits one WAL record. Checked before any state changes, so persisting an
/// accepted entry cannot fail to encode.
pub(crate) fn fits_record(entry: &LogEntry) -> bool {
    // One more byte for the record tag.
    u32::try_from(log_entry_len(entry).saturating_add(1)).is_ok()
}

/// Length of `encode_log_entry` for this entry.
pub(crate) fn log_entry_len(entry: &LogEntry) -> usize {
    // Term and payload tag.
    const HEADER: usize = 9;
    HEADER.saturating_add(match &entry.payload {
        LogPayload::NoOp | LogPayload::OpenSession => 0,
        // Session, request and two lengths.
        LogPayload::Put { key, value, .. } => {
            key.len().saturating_add(value.len()).saturating_add(24)
        }
    })
}

pub fn encode_record(record: &WalRecord) -> Option<Vec<u8>> {
    frame(&encode_payload(record)?)
}

/// `encode_record(&WalRecord::Entry(entry))`, without a copy of the entry.
pub(crate) fn encode_entry(entry: &LogEntry) -> Option<Vec<u8>> {
    let mut payload = vec![TAG_ENTRY];
    encode_log_entry(entry, &mut payload)?;
    frame(&payload)
}

fn frame(payload: &[u8]) -> Option<Vec<u8>> {
    let len = u32::try_from(payload.len()).ok()?;
    let mut crc_input = Vec::with_capacity(4 + payload.len());
    crc_input.extend_from_slice(&len.to_le_bytes());
    crc_input.extend_from_slice(payload);
    let crc = crc32(&crc_input);

    let mut out = Vec::with_capacity(8 + payload.len());
    put_u32_le(&mut out, len);
    put_u32_le(&mut out, crc);
    out.extend_from_slice(payload);
    Some(out)
}

pub fn decode_record(bytes: &[u8]) -> Result<(WalRecord, usize), CodecError> {
    if bytes.len() < 8 {
        return Err(CodecError::Truncated);
    }
    let mut pos = 0;
    let len = read_u32_le(bytes, &mut pos).ok_or(CodecError::Truncated)?;
    let crc = read_u32_le(bytes, &mut pos).ok_or(CodecError::Truncated)?;
    let payload_len = len as usize;
    let total = 8usize
        .checked_add(payload_len)
        .ok_or(CodecError::Truncated)?;
    if bytes.len() < total {
        return Err(CodecError::Truncated);
    }
    let payload = &bytes[8..total];

    let mut crc_input = Vec::with_capacity(4 + payload.len());
    crc_input.extend_from_slice(&len.to_le_bytes());
    crc_input.extend_from_slice(payload);
    if crc32(&crc_input) != crc {
        return Err(CodecError::BadCrc);
    }

    let record = decode_payload(payload)?;
    Ok((record, total))
}

/// Walk `bytes`. Stop at the first header that does not fit or whose CRC fails.
/// `valid_len` is the truncation point (end of the last good record).
///
/// A record whose CRC is right but that cannot be decoded is an error, not a torn tail: it was
/// written on purpose, by a version that knew more or less than this one. The caller must not
/// start, and must not touch the file.
pub fn scan(bytes: &[u8]) -> Result<(Vec<WalRecord>, usize), CodecError> {
    let mut records = Vec::new();
    let mut offset = 0;
    loop {
        match decode_record(&bytes[offset..]) {
            Ok((record, consumed)) => {
                records.push(record);
                offset += consumed;
            }
            Err(CodecError::Truncated | CodecError::BadCrc) => return Ok((records, offset)),
            Err(e @ CodecError::BadPayload) => return Err(e),
        }
    }
}

/// The base that a WAL names. It is always the second record.
pub fn named_base(wal: &[u8]) -> Option<BaseRef> {
    let (_, meta_len) = decode_record(wal).ok()?;
    match decode_record(&wal[meta_len..]).ok()?.0 {
        WalRecord::BaseRef(base) => Some(base),
        _ => None,
    }
}

pub fn encode_log_entry(entry: &LogEntry, buf: &mut Vec<u8>) -> Option<()> {
    put_u64_le(buf, entry.term.0);
    match &entry.payload {
        LogPayload::NoOp => buf.push(PAYLOAD_NOOP),
        LogPayload::OpenSession => buf.push(PAYLOAD_OPEN_SESSION),
        LogPayload::Put {
            session,
            request,
            key,
            value,
        } => {
            buf.push(PAYLOAD_PUT);
            put_u64_le(buf, session.0);
            put_u64_le(buf, request.0);
            put_u32_le(buf, u32::try_from(key.len()).ok()?);
            buf.extend_from_slice(key);
            put_u32_le(buf, u32::try_from(value.len()).ok()?);
            buf.extend_from_slice(value);
        }
    }
    Some(())
}

pub fn decode_log_entry(data: &[u8], pos: &mut usize) -> Option<LogEntry> {
    let term = Term(read_u64_le(data, pos)?);
    let tag = read_u8(data, pos)?;
    let payload = match tag {
        PAYLOAD_NOOP => LogPayload::NoOp,
        PAYLOAD_OPEN_SESSION => LogPayload::OpenSession,
        PAYLOAD_PUT => {
            let session = SessionId(read_u64_le(data, pos)?);
            let request = RequestId(read_u64_le(data, pos)?);
            let klen = read_u32_le(data, pos)? as usize;
            let key = read_bytes(data, pos, klen)?.to_vec();
            let vlen = read_u32_le(data, pos)? as usize;
            let value = read_bytes(data, pos, vlen)?.to_vec();
            LogPayload::Put {
                session,
                request,
                key,
                value,
            }
        }
        _ => return None,
    };
    Some(LogEntry { term, payload })
}

fn encode_payload(record: &WalRecord) -> Option<Vec<u8>> {
    let mut p = Vec::new();
    match record {
        WalRecord::Meta { term, voted_for } => {
            p.push(TAG_META);
            put_u64_le(&mut p, term.0);
            match voted_for {
                None => p.push(VOTED_NONE),
                Some(id) => {
                    p.push(VOTED_SOME);
                    p.push(id.0);
                }
            }
        }
        WalRecord::Entry(entry) => {
            p.push(TAG_ENTRY);
            encode_log_entry(entry, &mut p)?;
        }
        WalRecord::Truncate { index } => {
            p.push(TAG_TRUNCATE);
            put_u64_le(&mut p, index.0);
        }
        WalRecord::BaseRef(base) => {
            p.push(TAG_BASE_REF);
            put_u64_le(&mut p, base.index.0);
            put_u64_le(&mut p, base.term.0);
            p.extend_from_slice(&base.root.0);
        }
    }
    Some(p)
}

fn decode_payload(payload: &[u8]) -> Result<WalRecord, CodecError> {
    let mut pos = 0;
    let tag = read_u8(payload, &mut pos).ok_or(CodecError::BadPayload)?;
    match tag {
        TAG_META => {
            let term = Term(read_u64_le(payload, &mut pos).ok_or(CodecError::BadPayload)?);
            let flag = read_u8(payload, &mut pos).ok_or(CodecError::BadPayload)?;
            let voted_for = match flag {
                VOTED_NONE => None,
                VOTED_SOME => Some(NodeId(
                    read_u8(payload, &mut pos).ok_or(CodecError::BadPayload)?,
                )),
                _ => return Err(CodecError::BadPayload),
            };
            if pos != payload.len() {
                return Err(CodecError::BadPayload);
            }
            Ok(WalRecord::Meta { term, voted_for })
        }
        TAG_ENTRY => {
            let entry = decode_log_entry(payload, &mut pos).ok_or(CodecError::BadPayload)?;
            if pos != payload.len() {
                return Err(CodecError::BadPayload);
            }
            Ok(WalRecord::Entry(entry))
        }
        TAG_TRUNCATE => {
            let index = Index(read_u64_le(payload, &mut pos).ok_or(CodecError::BadPayload)?);
            if pos != payload.len() {
                return Err(CodecError::BadPayload);
            }
            Ok(WalRecord::Truncate { index })
        }
        TAG_BASE_REF => {
            let base = decode_base_ref(payload, &mut pos).ok_or(CodecError::BadPayload)?;
            if pos != payload.len() {
                return Err(CodecError::BadPayload);
            }
            Ok(WalRecord::BaseRef(base))
        }
        _ => Err(CodecError::BadPayload),
    }
}

fn decode_base_ref(payload: &[u8], pos: &mut usize) -> Option<BaseRef> {
    Some(BaseRef {
        index: Index(read_u64_le(payload, pos)?),
        term: Term(read_u64_le(payload, pos)?),
        root: Hash(read_bytes(payload, pos, 32)?.try_into().ok()?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::put_u32_le;
    use crate::types::{Index, NodeId, RequestId, SessionId, Term};

    fn meta() -> WalRecord {
        WalRecord::Meta {
            term: Term(3),
            voted_for: Some(NodeId(2)),
        }
    }

    fn entry_put() -> WalRecord {
        WalRecord::Entry(LogEntry {
            term: Term(1),
            payload: LogPayload::Put {
                session: SessionId(1),
                request: RequestId(7),
                key: b"key".to_vec(),
                value: b"v".to_vec(),
            },
        })
    }

    fn entry_open() -> WalRecord {
        WalRecord::Entry(LogEntry {
            term: Term(4),
            payload: LogPayload::OpenSession,
        })
    }

    fn entry_noop() -> WalRecord {
        WalRecord::Entry(LogEntry {
            term: Term(4),
            payload: LogPayload::NoOp,
        })
    }

    #[test]
    fn scan_empty() {
        let (records, valid_len) = scan(&[]).unwrap();
        assert!(records.is_empty());
        assert_eq!(valid_len, 0);
    }

    #[test]
    fn scan_one_meta() {
        let bytes = encode_record(&meta()).unwrap();
        let (records, valid_len) = scan(&bytes).unwrap();
        assert_eq!(records, vec![meta()]);
        assert_eq!(valid_len, bytes.len());
    }

    #[test]
    fn scan_two_records() {
        let mut bytes = encode_record(&meta()).unwrap();
        bytes.extend_from_slice(&encode_record(&entry_put()).unwrap());
        let (records, valid_len) = scan(&bytes).unwrap();
        assert_eq!(records, vec![meta(), entry_put()]);
        assert_eq!(valid_len, bytes.len());
    }

    #[test]
    fn scan_torn_last_three_bytes() {
        let mut bytes = encode_record(&meta()).unwrap();
        let good = bytes.len();
        bytes.extend_from_slice(&[1, 2, 3]);
        let (records, valid_len) = scan(&bytes).unwrap();
        assert_eq!(records, vec![meta()]);
        assert_eq!(valid_len, good);
    }

    #[test]
    fn scan_flipped_crc() {
        let mut bytes = encode_record(&meta()).unwrap();
        bytes[4] ^= 0xFF;
        let (records, valid_len) = scan(&bytes).unwrap();
        assert!(records.is_empty());
        assert_eq!(valid_len, 0);
    }

    #[test]
    fn scan_huge_len_does_not_fit() {
        let mut bytes = Vec::new();
        put_u32_le(&mut bytes, u32::MAX);
        put_u32_le(&mut bytes, 0);
        bytes.extend_from_slice(&[0, 1, 2, 3]);
        let (records, valid_len) = scan(&bytes).unwrap();
        assert!(records.is_empty());
        assert_eq!(valid_len, 0);
    }

    #[test]
    fn roundtrip_meta_none() {
        let rec = WalRecord::Meta {
            term: Term(0),
            voted_for: None,
        };
        let bytes = encode_record(&rec).unwrap();
        let (got, n) = decode_record(&bytes).unwrap();
        assert_eq!(got, rec);
        assert_eq!(n, bytes.len());
    }

    #[test]
    fn log_entry_len_is_the_encoded_length() {
        for record in [entry_noop(), entry_open(), entry_put()] {
            let WalRecord::Entry(entry) = record else {
                unreachable!()
            };
            let mut buf = Vec::new();
            encode_log_entry(&entry, &mut buf).unwrap();
            assert_eq!(log_entry_len(&entry), buf.len());
        }
    }

    #[test]
    fn roundtrip_entry_noop() {
        let rec = entry_noop();
        let bytes = encode_record(&rec).unwrap();
        let (got, n) = decode_record(&bytes).unwrap();
        assert_eq!(got, rec);
        assert_eq!(n, bytes.len());
    }

    #[test]
    fn roundtrip_base_ref() {
        let rec = WalRecord::BaseRef(BaseRef {
            index: Index(9),
            term: Term(4),
            root: Hash([5; 32]),
        });
        let bytes = encode_record(&rec).unwrap();
        assert_eq!(decode_record(&bytes), Ok((rec, bytes.len())));
    }

    #[test]
    fn roundtrip_entry_open_session() {
        let bytes = encode_record(&entry_open()).unwrap();
        assert_eq!(decode_record(&bytes), Ok((entry_open(), bytes.len())));
    }

    #[test]
    fn scan_truncate_drops_suffix_on_recover_order() {
        let rec = WalRecord::Truncate { index: Index(0) };
        let bytes = encode_record(&rec).unwrap();
        let (got, n) = decode_record(&bytes).unwrap();
        assert_eq!(got, rec);
        assert_eq!(n, bytes.len());

        let mut wal = encode_record(&entry_put()).unwrap();
        wal.extend_from_slice(&encode_record(&WalRecord::Truncate { index: Index(0) }).unwrap());
        wal.extend_from_slice(&encode_record(&entry_noop()).unwrap());
        let (records, valid_len) = scan(&wal).unwrap();
        assert_eq!(valid_len, wal.len());
        assert_eq!(
            records,
            vec![
                entry_put(),
                WalRecord::Truncate { index: Index(0) },
                entry_noop(),
            ]
        );
    }
}
