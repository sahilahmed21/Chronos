//! Simulated disk: `bytes` vs `durable_len`.
//!
//! P1 `submit`/`pop` stay delay-0 VecDeque for `drive()`. P2 Cluster uses
//! `apply_op` + `complete` and schedules completions on the heap.
//! Crash: keep durable prefix; optional torn suffix past `durable_len`.
//! Spec: `docs/02-architecture.md` § Disk.

use std::collections::VecDeque;

use chronos_protocol::{
    scan, Effect, Event, IoError, IoId, IoOp, LogEntry, NodeId, Term, WalRecord,
};

use crate::rng::Rng;

struct Queued {
    id: IoId,
    result: Result<(), IoError>,
    /// Set for Fsync: length-at-submit. Applied to `durable_len` when popped Ok.
    sync_len: Option<usize>,
}

#[derive(Clone, Copy, Debug)]
pub struct PendingIo {
    pub id: IoId,
    pub result: Result<(), IoError>,
    pub sync_len: Option<usize>,
}

/// What a node would recover if it crashed now and lost everything not yet durable.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiskView {
    pub term: Term,
    pub voted_for: Option<NodeId>,
    /// `log[0]` is index 1. No sentinel entry.
    pub log: Vec<LogEntry>,
}

#[derive(Default)]
pub struct SimDisk {
    pub bytes: Vec<u8>,
    pub durable_len: usize,
    pub fail_next_fsync: bool,
    pub fail_next_append: bool,
    /// The first error stops the disk until the node restarts. Mirrors `FileDisk`.
    stopped: bool,
    /// D10: Fsync completes Ok but `durable_len` does not move. Default off.
    pub fsync_ok_but_not_durable: bool,
    completions: VecDeque<Queued>,
}

impl SimDisk {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn durable_prefix(&self) -> &[u8] {
        let n = self.durable_len.min(self.bytes.len());
        &self.bytes[..n]
    }

    /// Replays the durable bytes. Deliberately not shared with the protocol's `recover`: an
    /// oracle that reuses the code under test cannot see that code's bugs.
    pub fn view(&self) -> DiskView {
        let mut view = DiskView::default();
        for record in scan(self.durable_prefix()).0 {
            match record {
                WalRecord::Meta { term, voted_for } => {
                    view.term = term;
                    view.voted_for = voted_for;
                }
                WalRecord::Entry(entry) => view.log.push(entry),
                WalRecord::Truncate { index } => view.log.truncate(index.0 as usize),
            }
        }
        view
    }

    /// Honest crash with no lucky tail: drop in-flight I/O, keep durable prefix.
    pub fn crash(&mut self) {
        self.tear(0);
    }

    /// Seed-chosen prefix of `bytes[durable_len..]`. Does not shrink `durable_len`.
    pub fn crash_torn(&mut self, rng: &mut Rng) {
        let tail = self.bytes.len().saturating_sub(self.durable_len);
        let extra = if tail == 0 {
            0
        } else {
            rng.delay_ns(0, tail as u64) as usize
        };
        self.tear(extra);
    }

    /// Deterministic torn suffix length for scripted tests.
    pub fn crash_torn_len(&mut self, extra: usize) {
        self.tear(extra);
    }

    fn tear(&mut self, extra: usize) {
        let cap = self.bytes.len().saturating_sub(self.durable_len);
        let keep = extra.min(cap);
        self.bytes.truncate(self.durable_len.saturating_add(keep));
        self.completions.clear();
        self.fail_next_fsync = false;
        self.fail_next_append = false;
        self.stopped = false;
    }

    /// CRC scan, truncate to last good record, set `durable_len = valid_len`.
    pub fn recover_scan(&mut self) -> Vec<u8> {
        let (_, valid_len) = scan(&self.bytes);
        self.bytes.truncate(valid_len);
        self.durable_len = valid_len;
        self.bytes.clone()
    }

    /// Append mutates `bytes` immediately. Fsync snapshots `bytes.len()`.
    ///
    /// After the first error every operation fails and changes nothing. Writing past a failed
    /// append would leave a hole in the WAL, and a later fsync that succeeds says nothing about
    /// the bytes of one that failed.
    pub fn apply_op(&mut self, id: IoId, op: &IoOp) -> PendingIo {
        let error = match op {
            _ if self.stopped => Some(IoError::IoFailed),
            IoOp::Append { .. } if self.fail_next_append => Some(IoError::IoFailed),
            IoOp::Fsync if self.fail_next_fsync => Some(IoError::FsyncFailed),
            _ => None,
        };
        if let Some(error) = error {
            self.stopped = true;
            return PendingIo {
                id,
                result: Err(error),
                sync_len: None,
            };
        }
        let sync_len = match op {
            IoOp::Append { bytes } => {
                self.bytes.extend_from_slice(bytes);
                None
            }
            IoOp::Fsync => Some(self.bytes.len()),
        };
        PendingIo {
            id,
            result: Ok(()),
            sync_len,
        }
    }

    pub fn complete(&mut self, sync_len: Option<usize>, result: Result<(), IoError>) {
        if let (Some(sync_len), Ok(())) = (sync_len, result) {
            if !self.fsync_ok_but_not_durable {
                self.durable_len = self.durable_len.max(sync_len);
            }
        }
    }

    /// Interpret effects in emission order. Completions queued at delay 0.
    pub fn submit(&mut self, effects: &[Effect]) {
        for effect in effects {
            match effect {
                Effect::IoSubmit { id, op } => {
                    let p = self.apply_op(*id, op);
                    self.completions.push_back(Queued {
                        id: p.id,
                        result: p.result,
                        sync_len: p.sync_len,
                    });
                }
                Effect::ArmTimer { .. } | Effect::CancelTimer { .. } | Effect::Send { .. } => {}
                Effect::Reply { .. } | Effect::Halt => {}
            }
        }
    }

    pub fn pop(&mut self) -> Option<Event> {
        let q = self.completions.pop_front()?;
        self.complete(q.sync_len, q.result);
        Some(Event::IoComplete {
            id: q.id,
            result: q.result,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::SimDisk;
    use chronos_protocol::{
        encode_record, scan, IoId, IoOp, LogEntry, LogPayload, Term, WalRecord,
    };

    fn id(local: u64) -> IoId {
        IoId {
            incarnation: 1,
            local,
        }
    }

    fn entry_bytes() -> Vec<u8> {
        encode_record(&WalRecord::Entry(LogEntry {
            term: Term(1),
            payload: LogPayload::NoOp,
        }))
        .unwrap()
    }

    #[test]
    fn crash_before_complete_loses_unsynced_tail() {
        let mut disk = SimDisk::new();
        disk.apply_op(
            id(0),
            &IoOp::Append {
                bytes: b"abc".to_vec(),
            },
        );
        assert_eq!(disk.bytes, b"abc");
        assert_eq!(disk.durable_len, 0);
        disk.crash();
        assert!(disk.bytes.is_empty());
        assert!(disk.durable_prefix().is_empty());
    }

    #[test]
    fn fsync_ok_complete_advances_durable_len() {
        let mut disk = SimDisk::new();
        disk.apply_op(
            id(0),
            &IoOp::Append {
                bytes: b"xyz".to_vec(),
            },
        );
        let fsync = disk.apply_op(id(1), &IoOp::Fsync);
        assert_eq!(disk.durable_len, 0);
        disk.complete(fsync.sync_len, fsync.result);
        assert_eq!(disk.durable_len, 3);
        assert_eq!(disk.durable_prefix(), b"xyz");
    }

    #[test]
    fn two_appends_keep_emission_order() {
        let mut disk = SimDisk::new();
        disk.apply_op(
            id(0),
            &IoOp::Append {
                bytes: b"ab".to_vec(),
            },
        );
        disk.apply_op(
            id(1),
            &IoOp::Append {
                bytes: b"cd".to_vec(),
            },
        );
        assert_eq!(disk.bytes, b"abcd");
    }

    #[test]
    fn torn_mid_record_does_not_shrink_durable_len() {
        let rec = entry_bytes();
        let mut disk = SimDisk::new();
        disk.apply_op(id(0), &IoOp::Append { bytes: rec.clone() });
        let fsync = disk.apply_op(id(1), &IoOp::Fsync);
        disk.complete(fsync.sync_len, Ok(()));
        let durable = disk.durable_len;
        assert!(durable > 0);
        disk.apply_op(id(2), &IoOp::Append { bytes: rec.clone() });
        disk.crash_torn_len(3);
        assert_eq!(disk.durable_len, durable);
        assert!(disk.bytes.len() > durable);
        let recovered = disk.recover_scan();
        assert_eq!(recovered.len(), durable);
        assert_eq!(disk.durable_len, durable);
        let (records, valid) = scan(&recovered);
        assert_eq!(valid, durable);
        assert_eq!(records.len(), 1);
    }

    #[test]
    fn fsync_lie_ok_does_not_advance_durable_len() {
        let mut disk = SimDisk::new();
        disk.fsync_ok_but_not_durable = true;
        disk.apply_op(
            id(0),
            &IoOp::Append {
                bytes: b"xyz".to_vec(),
            },
        );
        let fsync = disk.apply_op(id(1), &IoOp::Fsync);
        assert!(fsync.result.is_ok());
        disk.complete(fsync.sync_len, fsync.result);
        assert_eq!(disk.durable_len, 0);
        disk.crash();
        assert!(disk.bytes.is_empty());
    }

    #[test]
    fn crash_clears_fail_next_fsync() {
        let mut disk = SimDisk::new();
        disk.fail_next_fsync = true;
        disk.crash();
        assert!(
            !disk.fail_next_fsync,
            "fsync-err must not leak into the next incarnation"
        );
    }
}
