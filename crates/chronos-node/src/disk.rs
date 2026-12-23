//! Real WAL: append + `FlushFileBuffers` (Windows) / `fdatasync` (Linux).
//! Same record bytes as sim. Spec: `docs/02-architecture.md` § Production node.
//!
//! Fail-stop: the first error fails every later operation until the file is reopened. A later
//! fsync that succeeds would prove nothing, because the kernel may have dropped the failed
//! pages and marked them clean.

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

use chronos_protocol::{scan, BaseFiles, BlockSource, Effect, Event, IoError, IoId, IoOp};

use crate::bases::BaseDir;

type IoResult = Result<(), IoError>;

pub struct FileDisk {
    path: PathBuf,
    file: File,
    failed: bool,
    /// An error here does not stop the disk: the log is still whole.
    bases: BaseDir,
}

impl FileDisk {
    /// Opens the WAL and returns the CRC-valid prefix to recover from. Fails without touching the
    /// file if an intact record cannot be decoded.
    ///
    /// The prefix is copied to a new file, synced and renamed over the old one. Bytes read back
    /// after a crash may exist only in the page cache, and syncing the old file again cannot
    /// tell. The copy makes everything the node recovers durable before it is trusted.
    pub fn open(path: &Path) -> io::Result<(Self, Vec<u8>)> {
        let mut bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e),
        };
        let (_records, valid_len) = scan(&bytes).map_err(|_| {
            let why = "an intact WAL record cannot be decoded: written by another version?";
            io::Error::new(io::ErrorKind::InvalidData, why)
        })?;
        bytes.truncate(valid_len);

        let file = replace(path, [Some(&bytes)])?;
        Ok((
            Self {
                path: path.to_path_buf(),
                file,
                failed: false,
                bases: BaseDir::beside(path),
            },
            bytes,
        ))
    }

    /// Every `IoSubmit` becomes an `IoComplete`. Syscall failure is `Err`, not an aborted loop.
    pub fn submit(&mut self, effects: &[Effect]) -> Vec<Event> {
        let mut completions = Vec::new();
        for effect in effects {
            match effect {
                Effect::IoSubmit { id, op } => {
                    let result = self.apply(op);
                    completions.push(Event::IoComplete { id: *id, result });
                }
                Effect::BaseSubmit { id, op } => {
                    let result = op.run(&mut self.bases);
                    completions.push(Event::BaseDone { id: *id, result });
                }
                Effect::ReadBlock {
                    read,
                    source: BlockSource::Hint,
                    ..
                } => completions.push(Event::BlockRead {
                    read: *read,
                    result: Err(IoError::IoFailed),
                }),
                Effect::ReadBlock {
                    read,
                    root,
                    offset,
                    len,
                    ..
                } => {
                    let result = self.bases.read(*root, *offset, *len as usize);
                    completions.push(Event::BlockRead {
                        read: *read,
                        result,
                    });
                }
                Effect::DropBases { keep } => {
                    // Whatever stays is deleted next time.
                    if let Err(e) = self.bases.drop_all_but(*keep) {
                        let _ = writeln!(io::stderr(), "old base files stay: {e}");
                    }
                }
                Effect::ArmTimer { .. } | Effect::CancelTimer { .. } | Effect::Send { .. } => {}
                Effect::Reply { .. }
                | Effect::OfferHint { .. }
                | Effect::Discard(_)
                | Effect::Halt => {}
            }
        }
        completions
    }

    /// Performs WAL work in order, with one sync for all of it: an entry may wait for its sync as
    /// long as no completion is reported before it. Returns the completions and how many syncs it
    /// took, those of replacements included.
    pub fn run_batch(&mut self, batch: Vec<(IoId, IoOp)>) -> (Vec<Event>, u64) {
        let mut done = Vec::with_capacity(batch.len());
        // Syncs that were asked for and wait for the one that serves them all.
        let mut waiting = Vec::new();
        let mut syncs = 0;
        for (id, op) in batch {
            match op {
                IoOp::Fsync => {
                    waiting.push(done.len());
                    done.push((id, Ok(())));
                }
                IoOp::Append { .. } => done.push((id, self.apply(&op))),
                IoOp::Replace { .. } => {
                    syncs += self.sync_for(&mut waiting, &mut done) + 1;
                    done.push((id, self.apply(&op)));
                }
            }
        }
        syncs += self.sync_for(&mut waiting, &mut done);
        let events = done
            .into_iter()
            .map(|(id, result)| Event::IoComplete { id, result });
        (events.collect(), syncs)
    }

    fn sync_for(&mut self, waiting: &mut Vec<usize>, done: &mut [(IoId, IoResult)]) -> u64 {
        if waiting.is_empty() {
            return 0;
        }
        let result = self.apply(&IoOp::Fsync);
        for at in waiting.drain(..) {
            done[at].1 = result;
        }
        1
    }

    /// Bytes in the WAL.
    pub fn wal_bytes(&self) -> io::Result<u64> {
        self.file.metadata().map(|m| m.len())
    }

    fn apply(&mut self, op: &IoOp) -> IoResult {
        if self.failed {
            return Err(IoError::IoFailed);
        }
        let result = match op {
            IoOp::Append { bytes } => self.file.write_all(bytes).map_err(|_| IoError::IoFailed),
            IoOp::Fsync => fsync(&self.file).map_err(|_| IoError::FsyncFailed),
            IoOp::Replace { wal } => replace(&self.path, wal.records())
                .map(|file| self.file = file)
                .map_err(|_| IoError::IoFailed),
        };
        self.failed = result.is_err();
        result
    }
}

/// Replaces the file by one with these parts, atomically and durably. Opens it for appends. A part
/// that is `None` is an error.
pub fn replace<T: AsRef<[u8]>>(
    path: &Path,
    parts: impl IntoIterator<Item = Option<T>>,
) -> io::Result<File> {
    let mut tmp = OsString::from(path);
    tmp.push(".tmp");
    let copy = File::create(&tmp)?;
    if let Ok(old) = fs::metadata(path) {
        copy.set_permissions(old.permissions())?;
    }
    let mut copy = BufWriter::with_capacity(1 << 20, copy);
    for part in parts {
        copy.write_all(part.ok_or(io::ErrorKind::InvalidData)?.as_ref())?;
    }
    copy.into_inner()?.sync_all()?;
    fs::rename(&tmp, path)?;
    sync_parent_dir(path)?;
    OpenOptions::new().append(true).open(path)
}

/// Makes the rename itself durable.
#[cfg(unix)]
pub fn sync_parent_dir(path: &Path) -> io::Result<()> {
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
    File::open(parent.unwrap_or(Path::new(".")))?.sync_all()
}

/// Windows has no directory handle to sync through `std`.
#[cfg(not(unix))]
pub fn sync_parent_dir(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn fsync(file: &File) -> io::Result<()> {
    file.sync_data()
}

#[cfg(windows)]
fn fsync(file: &File) -> io::Result<()> {
    file.sync_all()
}

#[cfg(not(any(unix, windows)))]
fn fsync(file: &File) -> io::Result<()> {
    file.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronos_protocol::codec::crc32;
    use chronos_protocol::{encode_record, BaseRef, Hash, Index, NewWal, Term, WalRecord};

    fn temp(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("chronos-disk-{}-{name}.wal", std::process::id()))
    }

    fn io(local: u64, op: IoOp) -> Effect {
        Effect::IoSubmit {
            id: IoId {
                incarnation: 1,
                local,
            },
            op,
        }
    }

    fn results(events: &[Event]) -> Vec<bool> {
        events
            .iter()
            .map(|e| matches!(e, Event::IoComplete { result: Ok(()), .. }))
            .collect()
    }

    #[test]
    fn first_error_fails_everything_after_it() {
        let path = temp("fail-stop");
        fs::write(&path, b"").unwrap();
        // A read-only handle fails the append, but would let the fsync succeed.
        let mut disk = FileDisk {
            path: path.clone(),
            file: File::open(&path).unwrap(),
            failed: false,
            bases: BaseDir::beside(&path),
        };
        assert_eq!(results(&disk.submit(&[io(0, IoOp::Fsync)])), [true]);
        let append = IoOp::Append {
            bytes: b"x".to_vec(),
        };
        let events = disk.submit(&[io(1, append), io(2, IoOp::Fsync)]);
        assert_eq!(results(&events), [false, false]);
        assert_eq!(results(&disk.submit(&[io(3, IoOp::Fsync)])), [false]);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn a_batch_shares_one_sync_and_fails_from_the_first_error_on() {
        let path = temp("batch");
        let append = |bytes: &[u8]| IoOp::Append {
            bytes: bytes.to_vec(),
        };
        let batch = |ops: Vec<IoOp>| {
            let ops = ops.into_iter().enumerate();
            ops.map(|(local, op)| {
                let (incarnation, local) = (1, local as u64);
                (IoId { incarnation, local }, op)
            })
            .collect::<Vec<_>>()
        };
        let (mut disk, _) = FileDisk::open(&path).unwrap();
        let ops = vec![append(b"a"), IoOp::Fsync, append(b"b"), IoOp::Fsync];
        let (events, syncs) = disk.run_batch(batch(ops));
        assert_eq!((results(&events), syncs), (vec![true; 4], 1));
        assert_eq!(fs::read(&path).unwrap(), b"ab");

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
        let ops = vec![
            append(b"c"),
            IoOp::Fsync,
            IoOp::Replace { wal: wal.clone() },
            append(b"d"),
        ];
        let (events, syncs) = disk.run_batch(batch(ops));
        assert_eq!((results(&events), syncs), (vec![true; 4], 2));
        let new = [&new[..], b"d"].concat();
        assert_eq!(fs::read(&path).unwrap(), new);
        assert_eq!(disk.wal_bytes().unwrap(), new.len() as u64);

        // The sync in front of the failed append was still waiting, so it fails too.
        disk.file = File::open(&path).unwrap();
        let ops = vec![IoOp::Fsync, append(b"e"), IoOp::Fsync];
        let (events, _) = disk.run_batch(batch(ops));
        assert_eq!(results(&events), [false; 3]);
        let (events, _) = disk.run_batch(batch(vec![IoOp::Replace { wal }]));
        assert_eq!(results(&events), [false]);
        assert_eq!(fs::read(&path).unwrap(), new);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn open_keeps_the_valid_prefix_and_appends_after_it() {
        let path = temp("reopen");
        let record = |term| {
            encode_record(&WalRecord::Meta {
                term: Term(term),
                voted_for: None,
            })
            .unwrap()
        };
        let mut torn = record(1);
        torn.extend(&record(2)[..5]);
        fs::write(&path, torn).unwrap();

        let (mut disk, bytes) = FileDisk::open(&path).unwrap();
        assert_eq!(bytes, record(1));
        let append = IoOp::Append { bytes: record(3) };
        assert_eq!(
            results(&disk.submit(&[io(0, append), io(1, IoOp::Fsync)])),
            [true, true]
        );
        drop(disk);
        let (_disk, bytes) = FileDisk::open(&path).unwrap();
        assert_eq!(bytes, [record(1), record(3)].concat());
        let _ = fs::remove_file(&path);
    }

    /// Its checksum is right, so it is no torn write. Cutting it off would lose what this version
    /// cannot read, for example the client entries of an older one (payload tag 1).
    #[test]
    fn an_intact_record_that_cannot_be_decoded_is_refused_and_left_alone() {
        let path = temp("unknown");
        let good = encode_record(&WalRecord::Meta {
            term: Term(1),
            voted_for: None,
        })
        .unwrap();
        // An entry of term 0 with payload tag 1.
        let payload = [1, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        let sum = [&10u32.to_le_bytes()[..], &payload].concat();
        let mut old = good.clone();
        old.extend(10u32.to_le_bytes());
        old.extend(crc32(&sum).to_le_bytes());
        old.extend(payload);
        old.extend(good);
        fs::write(&path, &old).unwrap();
        let refused = FileDisk::open(&path);
        assert_eq!(fs::read(&path).unwrap(), old);
        assert!(refused.is_err());
        let _ = fs::remove_file(&path);
    }
}
