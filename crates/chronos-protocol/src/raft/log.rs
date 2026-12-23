//! Append-only Raft log and log-matching.
//!
//! Starts after the base (ADR-0005), or after index 0. Spec: `docs/02-architecture.md` § Raft vs KV.

use std::sync::Arc;

use crate::types::{Index, Term};
use crate::wal::record::{log_entry_len, LogEntry, LogPayload};

#[derive(Clone, Debug)]
pub struct Log {
    start: Index,
    /// `entries[0]` is a dummy at `start`. Only its term means anything. Shared with whoever writes
    /// the entries to a new WAL.
    entries: Vec<Arc<LogEntry>>,
}

fn dummy(term: Term) -> Arc<LogEntry> {
    Arc::new(LogEntry {
        term,
        payload: LogPayload::NoOp,
    })
}

impl Log {
    pub fn new() -> Self {
        Self {
            start: Index(0),
            entries: vec![dummy(Term(0))],
        }
    }

    /// The log holds the entries after this index. The base covers the rest.
    pub fn start(&self) -> Index {
        self.start
    }

    pub fn last_index(&self) -> Index {
        Index(self.start.0 + self.entries.len() as u64 - 1)
    }

    fn position(&self, index: Index) -> Option<usize> {
        usize::try_from(index.0.checked_sub(self.start.0)?).ok()
    }

    pub fn last_term(&self) -> Term {
        self.entries.last().map(|e| e.term).unwrap_or(Term(0))
    }

    pub fn term_at(&self, index: Index) -> Option<Term> {
        self.entries.get(self.position(index)?).map(|e| e.term)
    }

    pub fn entry(&self, index: Index) -> Option<&LogEntry> {
        let position = self.position(index).filter(|p| *p > 0)?;
        self.entries.get(position).map(Arc::as_ref)
    }

    /// Every entry after `index`, which is in the log or where it starts.
    pub(crate) fn after(&self, index: Index) -> Vec<Arc<LogEntry>> {
        let from = self.position(index).map(|p| p.saturating_add(1));
        let entries = from.and_then(|from| self.entries.get(from..));
        entries.unwrap_or_default().to_vec()
    }

    pub fn matches(&self, prev_index: Index, prev_term: Term) -> bool {
        self.term_at(prev_index) == Some(prev_term)
    }

    pub fn append(&mut self, entry: LogEntry) -> Index {
        self.entries.push(Arc::new(entry));
        self.last_index()
    }

    /// Keep indexes up to `index`. Returns whether the log actually shrank.
    pub fn truncate_after(&mut self, index: Index) -> bool {
        let Some(position) = self.position(index) else {
            // Everything up to `start` is committed, so nothing may ask for this.
            debug_assert!(false, "cut into the base at {index:?}");
            return false;
        };
        let keep = position.saturating_add(1);
        let shrinks = keep < self.entries.len();
        self.entries.truncate(keep);
        shrinks
    }

    /// Takes out everything up to `index`, which a base covers now.
    pub fn cut(&mut self, index: Index) -> Vec<Arc<LogEntry>> {
        let Some(position) = self.position(index).filter(|p| *p < self.entries.len()) else {
            return Vec::new();
        };
        let kept = self.entries.split_off(position);
        let cut = std::mem::replace(&mut self.entries, kept);
        self.entries[0] = dummy(self.entries[0].term);
        self.start = index;
        cut
    }

    /// Takes out everything. The next entry comes after `index`.
    pub fn reset(&mut self, index: Index, term: Term) -> Vec<Arc<LogEntry>> {
        self.start = index;
        std::mem::replace(&mut self.entries, vec![dummy(term)])
    }

    /// Entries from `index` on, up to `max_bytes` encoded. At least one if there is any, however
    /// large, or an oversized entry could never be replicated.
    pub fn batch_from(&self, index: Index, max_bytes: usize) -> Vec<LogEntry> {
        let mut bytes = 0usize;
        self.entries
            .iter()
            .skip(self.position(index).unwrap_or(0).max(1))
            .enumerate()
            .take_while(|(i, entry)| {
                bytes = bytes.saturating_add(log_entry_len(entry));
                *i == 0 || bytes <= max_bytes
            })
            .map(|(_, entry)| entry.as_ref().clone())
            .collect()
    }
}

impl Default for Log {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{RequestId, SessionId};

    fn client_put(term: u64) -> LogEntry {
        LogEntry {
            term: Term(term),
            payload: LogPayload::Put {
                session: SessionId(1),
                request: RequestId(1),
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
        }
    }

    #[test]
    fn dummy_at_index_zero() {
        let log = Log::new();
        assert_eq!(log.last_index(), Index(0));
        assert_eq!(log.last_term(), Term(0));
        assert!(log.matches(Index(0), Term(0)));
        assert!(!log.matches(Index(0), Term(1)));
        assert!(!log.matches(Index(1), Term(0)));
    }

    #[test]
    fn append_increments_index() {
        let mut log = Log::new();
        let i = log.append(LogEntry {
            term: Term(1),
            payload: LogPayload::NoOp,
        });
        assert_eq!(i, Index(1));
        assert_eq!(log.last_term(), Term(1));
        assert!(log.matches(Index(1), Term(1)));
    }

    #[test]
    fn truncate_conflict_keeps_prefix() {
        let mut log = Log::new();
        log.append(client_put(1));
        log.append(LogEntry {
            term: Term(1),
            payload: LogPayload::NoOp,
        });
        log.truncate_after(Index(1));
        assert_eq!(log.last_index(), Index(1));
        assert_eq!(log.term_at(Index(1)), Some(Term(1)));
        assert!(log.entry(Index(2)).is_none());
    }

    #[test]
    fn a_cut_log_keeps_its_indexes_and_the_term_it_starts_at() {
        let mut log = Log::new();
        for term in [1, 1, 2, 3, 3] {
            log.append(client_put(term));
        }
        let whole = log.clone();
        log.cut(Index(3));
        assert_eq!((log.start(), log.last_index()), (Index(3), Index(5)));
        assert_eq!(log.term_at(Index(2)), None);
        assert!(log.matches(Index(3), Term(2)));
        assert_eq!(log.entry(Index(3)), None);
        for i in [4, 5, 6] {
            assert_eq!(log.entry(Index(i)), whole.entry(Index(i)));
        }
        assert_eq!(log.batch_from(Index(4), usize::MAX).len(), 2);
        assert!(!log.truncate_after(Index(5)));
        assert!(log.truncate_after(Index(3)));
        assert_eq!((log.last_index(), log.last_term()), (Index(3), Term(2)));
        assert_eq!(log.append(client_put(4)), Index(4));
        log.reset(Index(9), Term(7));
        assert_eq!((log.last_index(), log.last_term()), (Index(9), Term(7)));
        assert_eq!(log.append(client_put(8)), Index(10));
    }

    #[test]
    fn a_batch_stops_at_the_byte_limit_but_never_at_zero_entries() {
        let mut log = Log::new();
        for _ in 0..5 {
            log.append(client_put(1));
        }
        let one = log_entry_len(&client_put(1));
        let batch = |from, max| log.batch_from(Index(from), max).len();
        assert_eq!(batch(1, usize::MAX), 5);
        assert_eq!(batch(1, 2 * one), 2);
        assert_eq!(batch(1, 2 * one - 1), 1);
        assert_eq!(batch(1, 0), 1);
        assert_eq!(batch(5, usize::MAX), 1);
        assert_eq!(batch(6, usize::MAX), 0);
    }
}
