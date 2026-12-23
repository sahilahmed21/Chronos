//! `apply(entry) -> response`. Sessions are state-machine state: they depend on the log alone, so
//! every node agrees on what is a duplicate.
//!
//! Spec: `docs/02-architecture.md` D8, ADR-0005 section 3. Reads do not enter the log.

use std::collections::BTreeMap;

use crate::effect::{ClientError, ClientResp};
use crate::types::{Index, RequestId, SessionId};

pub type Sessions = BTreeMap<SessionId, Session>;

/// What the state machine remembers about the requests of one client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Session {
    pub highest: u64,
    /// Bit `i` set: number `highest - i` has been seen.
    pub window: u64,
    /// Last entry that named this session. Decides which session goes when the table is full.
    pub last_used: Index,
}

enum Seen {
    New,
    Before,
    TooOld,
}

impl Session {
    pub(crate) fn new(index: Index) -> Self {
        Self {
            highest: 0,
            // Numbers start at 1, so 0 counts as seen and never runs.
            window: 1,
            last_used: index,
        }
    }

    /// Records `number` and says whether it was seen before.
    fn note(&mut self, number: u64) -> Seen {
        if let Some(ahead @ 1..) = number.checked_sub(self.highest) {
            let shift = u32::try_from(ahead).unwrap_or(u32::MAX);
            self.window = self.window.checked_shl(shift).unwrap_or(0) | 1;
            self.highest = number;
            return Seen::New;
        }
        let behind = self.highest - number;
        if behind > 63 {
            return Seen::TooOld;
        }
        let bit = 1 << behind;
        if self.window & bit != 0 {
            return Seen::Before;
        }
        self.window |= bit;
        Seen::New
    }
}

/// Opens the session named after `index`, the log index of this entry. At most `max` stay open:
/// the least recently used one makes room.
pub fn open_session(sessions: &mut Sessions, max: usize, index: Index) -> ClientResp {
    while sessions.len() >= max.max(1) {
        // Each entry names at most one session, so no two share a `last_used`.
        let oldest = sessions.iter().min_by_key(|(_, s)| s.last_used);
        let Some(id) = oldest.map(|(id, _)| *id) else {
            break;
        };
        sessions.remove(&id);
    }
    let id = SessionId(index.0);
    sessions.insert(id, Session::new(index));
    ClientResp::Session { id }
}

/// Runs a `Put` unless its session has seen `number`, and answers it.
pub fn put(
    store: &mut BTreeMap<Vec<u8>, Vec<u8>>,
    sessions: &mut Sessions,
    index: Index,
    (session, number): (SessionId, RequestId),
    key: Vec<u8>,
    value: Vec<u8>,
) -> ClientResp {
    let Some(session) = sessions.get_mut(&session) else {
        return ClientResp::Err(ClientError::Expired);
    };
    session.last_used = index;
    match session.note(number.0) {
        Seen::New => {
            store.insert(key, value.clone());
            ClientResp::Ok { value }
        }
        // A `Put` answers with its own value, so the original result needs no memory.
        Seen::Before => ClientResp::Ok { value },
        Seen::TooOld => ClientResp::Err(ClientError::Expired),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    /// The specification, without a window: every number ever seen, per session.
    #[derive(Default)]
    struct Model {
        seen: BTreeMap<u64, BTreeSet<u64>>,
        /// Open sessions, least recently used first.
        order: Vec<u64>,
        key: Option<Vec<u8>>,
    }

    impl Model {
        fn open(&mut self, max: usize, index: u64) {
            if self.order.len() == max {
                let gone = self.order.remove(0);
                self.seen.remove(&gone);
            }
            self.order.push(index);
            self.seen.insert(index, BTreeSet::new());
        }

        fn put(&mut self, session: u64, number: u64, value: &[u8]) -> ClientResp {
            let Some(seen) = self.seen.get_mut(&session) else {
                return ClientResp::Err(ClientError::Expired);
            };
            self.order.retain(|s| *s != session);
            self.order.push(session);
            if seen.last().is_some_and(|high| number + 63 < *high) {
                return ClientResp::Err(ClientError::Expired);
            }
            if seen.insert(number) {
                self.key = Some(value.to_vec());
            }
            ClientResp::Ok {
                value: value.to_vec(),
            }
        }
    }

    #[test]
    fn random_requests_match_a_model_that_remembers_everything() {
        const MAX: usize = 4;
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut below = |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % n
        };
        let mut store = BTreeMap::new();
        let mut sessions = Sessions::new();
        let mut model = Model::default();
        let mut opened: Vec<u64> = vec![];
        let mut answers = [0u32; 2];
        for index in 1..=200_000u64 {
            if opened.is_empty() || below(50) == 0 {
                open_session(&mut sessions, MAX, Index(index));
                model.open(MAX, index);
                opened.push(index);
            } else {
                // Recent sessions, so that evicted ones are asked for too.
                let recent = opened.len().min(6) as u64;
                let session = opened[opened.len() - 1 - below(recent) as usize];
                let high = sessions.get(&SessionId(session)).map_or(0, |s| s.highest);
                let number = 1 + match below(10) {
                    0 => high + below(200),
                    1..=4 => high + below(3),
                    _ => high.saturating_sub(below(80)),
                };
                let value = index.to_le_bytes().to_vec();
                let got = put(
                    &mut store,
                    &mut sessions,
                    Index(index),
                    (SessionId(session), RequestId(number)),
                    b"k".to_vec(),
                    value.clone(),
                );
                assert_eq!(got, model.put(session, number, &value), "entry {index}");
                assert_eq!(store.get(b"k".as_slice()), model.key.as_ref(), "{index}");
                answers[usize::from(matches!(got, ClientResp::Err(_)))] += 1;
            }
            assert!(sessions.len() <= MAX);
            assert!(sessions.keys().map(|s| s.0).eq(model.seen.keys().copied()));
        }
        assert!(answers.iter().all(|n| *n > 1_000), "{answers:?}");
    }

    #[test]
    fn number_zero_never_runs() {
        let mut store = BTreeMap::new();
        let mut sessions = Sessions::new();
        open_session(&mut sessions, 1, Index(1));
        let id = (SessionId(1), RequestId(0));
        put(&mut store, &mut sessions, Index(2), id, vec![], vec![]);
        assert!(store.is_empty());
    }

    #[test]
    fn a_jump_past_every_shift_width_forgets_the_window() {
        for jump in [64, 65, 1 << 32, u64::MAX] {
            let mut s = Session::new(Index(1));
            s.note(jump);
            assert_eq!((s.highest, s.window), (jump, 1));
        }
    }
}
