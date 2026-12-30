//! What the state must be after a prefix of the log, worked out without the code under test
//! (ADR-0004): its own state machine and its own reader of base files. Only SHA-256 and the log
//! entry type come from the protocol.

use std::collections::{BTreeMap, BTreeSet};

use chronos_protocol::sha256::sha256;
use chronos_protocol::{BaseRef, Hash, Index, LogEntry, LogPayload, Term};

pub type Rows = BTreeMap<Vec<u8>, Vec<u8>>;
/// Session id, highest number, window, index of the last entry that named it.
pub type SessionRow = (u64, u64, u64, u64);

#[derive(Clone, Debug)]
struct ModelSession {
    /// Every number that ran and is not too old to be asked for again.
    ran: BTreeSet<u64>,
    last_used: u64,
}

/// The specification of ADR-0005 section 3 with sets in place of windows.
#[derive(Clone, Debug)]
pub struct Model {
    pub index: u64,
    pub rows: Rows,
    sessions: BTreeMap<u64, ModelSession>,
    max_sessions: usize,
}

impl Model {
    pub fn new(max_sessions: usize) -> Self {
        Self {
            index: 0,
            rows: Rows::new(),
            sessions: BTreeMap::new(),
            max_sessions,
        }
    }

    /// The state before any entry, with the same limit.
    pub fn restart(&self) -> Self {
        Self::new(self.max_sessions)
    }

    /// Applies the next entry. True if it was a write that took effect.
    pub fn apply(&mut self, entry: &LogEntry) -> bool {
        self.index += 1;
        match &entry.payload {
            LogPayload::NoOp => {}
            LogPayload::OpenSession => {
                if self.sessions.len() >= self.max_sessions {
                    let idle = self.sessions.iter().map(|(id, s)| (s.last_used, *id)).min();
                    self.sessions
                        .retain(|id, _| idle.is_none_or(|i| i.1 != *id));
                }
                let new = ModelSession {
                    ran: BTreeSet::from([0]),
                    last_used: self.index,
                };
                self.sessions.insert(self.index, new);
            }
            LogPayload::Put {
                session,
                request,
                key,
                value,
            } => {
                let Some(session) = self.sessions.get_mut(&session.0) else {
                    return false;
                };
                session.last_used = self.index;
                let oldest = session.oldest_allowed();
                if request.0 >= oldest && session.ran.insert(request.0) {
                    self.rows.insert(key.clone(), value.clone());
                    session.ran = session.ran.split_off(&session.oldest_allowed());
                    return true;
                }
            }
        }
        false
    }

    pub fn sessions(&self) -> Vec<SessionRow> {
        let row = |(id, s): (&u64, &ModelSession)| {
            let highest = s.highest();
            let window = s.ran.iter().map(|n| 1u64 << (highest - n)).sum();
            (*id, highest, window, s.last_used)
        };
        self.sessions.iter().map(row).collect()
    }
}

impl ModelSession {
    fn highest(&self) -> u64 {
        self.ran.last().copied().unwrap_or(0)
    }

    fn oldest_allowed(&self) -> u64 {
        self.highest().saturating_sub(63)
    }
}

/// Everything in a base file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BaseContents {
    pub id: BaseRef,
    pub sessions: Vec<SessionRow>,
    pub rows: Rows,
}

/// Reads a whole base file. `None` if any byte is not what the format allows.
pub fn read_base(file: &[u8]) -> Option<BaseContents> {
    let (rest, head_len) = file.split_at_checked(file.len().checked_sub(8)?)?;
    let head_len = u64::from_le_bytes(head_len.try_into().ok()?);
    let head_at = rest.len().checked_sub(usize::try_from(head_len).ok()?)?;
    let (data, head) = rest.split_at(head_at);
    let mut h = Reader(head);
    let (index, term) = (Index(h.u64()?), Term(h.u64()?));
    let mut sessions = Vec::new();
    for _ in 0..h.u32()? {
        sessions.push((h.u64()?, h.u64()?, h.u64()?, h.u64()?));
    }
    let mut rows = Rows::new();
    let mut read_to = 0;
    while !h.0.is_empty() {
        let first = h.bytes()?.to_vec();
        let (offset, len) = (usize::try_from(h.u64()?).ok()?, h.u32()? as usize);
        let name = h.take(32)?;
        let block = data.get(offset..offset.checked_add(len)?)?;
        if offset != read_to || sha256(block) != name {
            return None;
        }
        read_to += len;
        let mut b = Reader(block);
        let mut expect_first = Some(first);
        while !b.0.is_empty() {
            let (key, value) = (b.bytes()?.to_vec(), b.bytes()?.to_vec());
            let ascending = rows.last_key_value().is_none_or(|(last, _)| *last < key);
            if !ascending || expect_first.take().is_some_and(|first| first != key) {
                return None;
            }
            rows.insert(key, value);
        }
        if expect_first.is_some() {
            return None;
        }
    }
    let root = Hash(sha256(head));
    (read_to == data.len()).then_some(BaseContents {
        id: BaseRef { index, term, root },
        sessions,
        rows,
    })
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (out, rest) = self.0.split_at_checked(n)?;
        self.0 = rest;
        Some(out)
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = self.u32()? as usize;
        self.take(len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronos_protocol::{RequestId, SessionId};

    fn entry(payload: LogPayload) -> LogEntry {
        LogEntry {
            term: Term(1),
            payload,
        }
    }

    fn put(session: u64, request: u64, value: u8) -> LogEntry {
        entry(LogPayload::Put {
            session: SessionId(session),
            request: RequestId(request),
            key: b"k".to_vec(),
            value: vec![value],
        })
    }

    #[test]
    fn sessions_dedupe_expire_and_make_room() {
        let mut m = Model::new(1);
        m.apply(&entry(LogPayload::OpenSession));
        let steps = [(1, 1, 1), (3, 2, 2), (1, 3, 2), (2, 4, 4), (70, 5, 5)];
        for (request, value, want) in steps.into_iter().chain([(6, 6, 5), (7, 7, 7)]) {
            m.apply(&put(1, request, value));
            assert_eq!(m.rows[b"k".as_slice()], [want], "request {request}");
        }
        assert_eq!(m.sessions(), [(1, 70, 1 << 63 | 1, 8)]);
        m.apply(&entry(LogPayload::OpenSession));
        m.apply(&put(1, 71, 9));
        assert_eq!(m.rows[b"k".as_slice()], [7]);
        assert_eq!(m.sessions(), [(9, 0, 1, 9)]);
    }
}
