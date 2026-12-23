//! Simulated disk: `bytes` vs `durable_len`.
//!
//! P1 `submit`/`pop` stay delay-0 VecDeque for `drive()`. P2 Cluster uses
//! `apply_op` + `complete` and schedules completions on the heap.
//! Crash: keep durable prefix; optional torn suffix past `durable_len`.
//! Spec: `docs/02-architecture.md` § Disk.

use std::collections::VecDeque;

use chronos_protocol::{
    decode_record, scan, BaseFiles, BaseOp, BaseRef, BlockSource, Effect, Event, IoError, IoId,
    IoOp, LogEntry, NodeId, Term, WalRecord,
};

use crate::bases::SimBases;
use crate::rng::Rng;

struct Queued {
    event: Event,
    /// Set for a WAL operation that makes bytes durable. Applied when popped Ok.
    sync: Option<SyncPoint>,
}

/// Up to where a WAL operation makes the file durable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SyncPoint {
    /// Which file: the number of replacements before it.
    file: u64,
    len: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct PendingIo {
    pub id: IoId,
    pub result: Result<(), IoError>,
    pub sync: Option<SyncPoint>,
}

/// What a node would recover if it crashed now and lost everything not yet durable.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiskView {
    pub term: Term,
    pub voted_for: Option<NodeId>,
    pub base: Option<BaseRef>,
    /// The entries after `start()`.
    pub log: Vec<LogEntry>,
}

impl DiskView {
    /// The base covers everything up to this index.
    pub fn start(&self) -> u64 {
        self.base.map_or(0, |base| base.index.0)
    }

    pub fn entry(&self, index: u64) -> Option<&LogEntry> {
        let after_start = index.checked_sub(self.start())?;
        self.log
            .get(usize::try_from(after_start).ok()?.checked_sub(1)?)
    }
}

#[derive(Default)]
pub struct SimDisk {
    pub bytes: Vec<u8>,
    pub durable_len: usize,
    /// The WAL that `bytes` replaced and its durable length, until that rename is durable.
    replaced: Option<(Vec<u8>, usize)>,
    replacements: u64,
    pub fail_next_fsync: bool,
    pub fail_next_append: bool,
    /// The first error stops the disk until the node restarts. Mirrors `FileDisk`.
    stopped: bool,
    /// D10: Fsync completes Ok but `durable_len` does not move. Default off.
    pub fsync_ok_but_not_durable: bool,
    /// Base files. An error there does not stop the disk.
    pub bases: SimBases,
    completions: VecDeque<Queued>,
}

impl SimDisk {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn durable_prefix(&self) -> &[u8] {
        let (bytes, len) = match &self.replaced {
            Some((old, len)) => (old, *len),
            None => (&self.bytes, self.durable_len),
        };
        &bytes[..len.min(bytes.len())]
    }

    /// Replays the durable bytes. Deliberately not shared with the protocol's `recover`: an
    /// oracle that reuses the code under test cannot see that code's bugs.
    pub fn view(&self) -> DiskView {
        let mut view = DiskView::default();
        for record in scan(self.durable_prefix()).unwrap_or_default().0 {
            match record {
                WalRecord::Meta { term, voted_for } => {
                    view.term = term;
                    view.voted_for = voted_for;
                }
                WalRecord::Entry(entry) => view.log.push(entry),
                WalRecord::Truncate { index } => {
                    let keep = index.0.saturating_sub(view.start());
                    view.log.truncate(keep as usize);
                }
                WalRecord::BaseRef(base) => {
                    view.base = Some(base);
                    view.log.clear();
                }
            }
        }
        view
    }

    /// The base that the durable WAL names. It is always the second record.
    pub fn named_base(&self) -> Option<BaseRef> {
        let wal = self.durable_prefix();
        let (_, meta_len) = decode_record(wal).ok()?;
        match decode_record(&wal[meta_len..]).ok()?.0 {
            WalRecord::BaseRef(base) => Some(base),
            _ => None,
        }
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

    /// `crash_torn_len`, with `fate` deciding what became of files that were not durable yet.
    pub fn crash_with_fate(&mut self, extra: usize, fate: &mut Rng) {
        if fate.bool(500_000) {
            // The rename made it to disk. The new file was synced before it.
            self.replaced = None;
        }
        self.bases.crash(fate);
        self.tear(extra);
    }

    fn tear(&mut self, extra: usize) {
        if let Some((old, durable_len)) = self.replaced.take() {
            self.bytes = old;
            self.durable_len = durable_len;
        }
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
        // Undecodable bytes stay as they are, and the node refuses to start from them.
        if let Ok((_, valid_len)) = scan(&self.bytes) {
            self.bytes.truncate(valid_len);
            self.durable_len = valid_len;
        }
        self.bytes.clone()
    }

    /// Append mutates `bytes` immediately. Fsync snapshots `bytes.len()`. Replace changes the file
    /// at once, but the old one can come back until it completes.
    ///
    /// After the first error every operation fails and changes nothing. Writing past a failed
    /// append would leave a hole in the WAL, and a later fsync that succeeds says nothing about
    /// the bytes of one that failed.
    pub fn apply_op(&mut self, id: IoId, op: &IoOp) -> PendingIo {
        let error = match op {
            _ if self.stopped => Some(IoError::IoFailed),
            IoOp::Append { .. } if self.fail_next_append => Some(IoError::IoFailed),
            IoOp::Fsync if self.fail_next_fsync => Some(IoError::FsyncFailed),
            IoOp::Replace { .. } if self.fail_next_append || self.fail_next_fsync => {
                Some(IoError::IoFailed)
            }
            _ => None,
        };
        if let Some(error) = error {
            self.stopped = true;
            return PendingIo {
                id,
                result: Err(error),
                sync: None,
            };
        }
        match op {
            IoOp::Append { bytes } => self.bytes.extend_from_slice(bytes),
            IoOp::Fsync => {}
            IoOp::Replace { wal } => {
                let new = wal
                    .encode()
                    .expect("a log has only entries that fit a record");
                let old = std::mem::replace(&mut self.bytes, new);
                self.replaced.get_or_insert((old, self.durable_len));
                self.durable_len = self.bytes.len();
                self.replacements += 1;
            }
        }
        let sync = SyncPoint {
            file: self.replacements,
            len: self.bytes.len(),
        };
        PendingIo {
            id,
            result: Ok(()),
            sync: (!matches!(op, IoOp::Append { .. })).then_some(sync),
        }
    }

    pub fn complete(&mut self, sync: Option<SyncPoint>, result: Result<(), IoError>) {
        let (Some(sync), Ok(()), false) = (sync, result, self.fsync_ok_but_not_durable) else {
            return;
        };
        if sync.file == self.replacements {
            // Operations run in order, so whatever completes after a replacement proves it too.
            self.replaced = None;
            self.durable_len = self.durable_len.max(sync.len);
        } else if let Some((_, durable_len)) = &mut self.replaced {
            *durable_len = sync.len.max(*durable_len);
        }
    }

    /// Interpret effects in emission order. Completions queued at delay 0.
    pub fn submit(&mut self, effects: &[Effect]) {
        for effect in effects {
            let mut sync = None;
            let event = match effect {
                Effect::IoSubmit { id, op } => {
                    let p = self.apply_op(*id, op);
                    sync = p.sync;
                    Event::IoComplete {
                        id: p.id,
                        result: p.result,
                    }
                }
                Effect::BaseSubmit { id, op } => {
                    let result = self.bases.run(op);
                    if let (BaseOp::Sync { root }, Ok(_)) = (op, &result) {
                        self.bases.complete(*root);
                    }
                    Event::BaseDone { id: *id, result }
                }
                Effect::ReadBlock {
                    read,
                    source: BlockSource::Hint,
                    ..
                } => Event::BlockRead {
                    read: *read,
                    result: Err(IoError::IoFailed),
                },
                Effect::ReadBlock {
                    read,
                    root,
                    offset,
                    len,
                    ..
                } => Event::BlockRead {
                    read: *read,
                    result: self.bases.read(*root, *offset, *len as usize),
                },
                Effect::DropBases { keep } => {
                    self.bases.drop_all_but(*keep);
                    continue;
                }
                Effect::ArmTimer { .. } | Effect::CancelTimer { .. } | Effect::Send { .. } => {
                    continue
                }
                Effect::Reply { .. }
                | Effect::OfferHint { .. }
                | Effect::Discard(_)
                | Effect::Halt => continue,
            };
            self.completions.push_back(Queued { event, sync });
        }
    }

    pub fn pop(&mut self) -> Option<Event> {
        let q = self.completions.pop_front()?;
        if let Event::IoComplete { result, .. } = &q.event {
            self.complete(q.sync, *result);
        }
        Some(q.event)
    }
}

#[cfg(test)]
mod tests {
    use super::{Rng, SimDisk};
    use chronos_protocol::{
        encode_record, scan, BaseRef, Hash, Index, IoId, IoOp, LogEntry, LogPayload, NewWal, Term,
        WalRecord,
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
        disk.complete(fsync.sync, fsync.result);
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
        disk.complete(fsync.sync, Ok(()));
        let durable = disk.durable_len;
        assert!(durable > 0);
        disk.apply_op(id(2), &IoOp::Append { bytes: rec.clone() });
        disk.crash_torn_len(3);
        assert_eq!(disk.durable_len, durable);
        assert!(disk.bytes.len() > durable);
        let recovered = disk.recover_scan();
        assert_eq!(recovered.len(), durable);
        assert_eq!(disk.durable_len, durable);
        let (records, valid) = scan(&recovered).unwrap();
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
        disk.complete(fsync.sync, fsync.result);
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

    /// A crash before the replacement completes finds the old file or the new one, whole. An fsync
    /// of the old file that completes late says nothing about the new one.
    #[test]
    fn a_replaced_wal_is_the_old_one_or_the_new_one() {
        let wal = NewWal {
            term: Term(1),
            voted_for: None,
            base: BaseRef {
                index: Index(1),
                term: Term(1),
                root: Hash([0; 32]),
            },
            entries: vec![],
        };
        let new = wal.encode().unwrap();
        let run = |crash: &dyn Fn(&mut SimDisk)| {
            let mut disk = SimDisk::new();
            let append = |b: &[u8]| IoOp::Append { bytes: b.to_vec() };
            disk.apply_op(id(0), &append(b"abc"));
            let old_sync = disk.apply_op(id(1), &IoOp::Fsync);
            let replace = disk.apply_op(id(2), &IoOp::Replace { wal: wal.clone() });
            disk.apply_op(id(3), &append(b"tail"));
            disk.complete(old_sync.sync, Ok(()));
            assert_eq!(disk.durable_prefix(), b"abc");
            crash(&mut disk);
            (disk, replace)
        };
        assert_eq!(run(&|d| d.crash()).0.bytes, b"abc");
        let mut seen = std::collections::BTreeSet::new();
        for seed in 0..20 {
            let fate = &|d: &mut SimDisk| d.crash_with_fate(2, &mut Rng::new(seed));
            seen.insert(run(fate).0.bytes);
        }
        let torn = [&new, &b"ta"[..]].concat();
        assert_eq!(Vec::from_iter(seen), [torn, b"abc".to_vec()]);
        let (mut disk, replace) = run(&|_| {});
        disk.complete(replace.sync, Ok(()));
        assert_eq!(disk.durable_prefix(), new);
        disk.crash();
        assert_eq!(disk.bytes, new);
    }
}
