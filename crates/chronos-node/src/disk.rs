//! Real WAL: append + `FlushFileBuffers` (Windows) / `fdatasync` (Linux).
//! Same record bytes as sim. Spec: `docs/02-architecture.md` § Production node.
//!
//! Fail-stop: the first error fails every later operation until the file is reopened. A later
//! fsync that succeeds would prove nothing, because the kernel may have dropped the failed
//! pages and marked them clean.

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

use chronos_protocol::{scan, Effect, Event, IoError, IoOp};

pub struct FileDisk {
    file: File,
    failed: bool,
}

impl FileDisk {
    /// Opens the WAL and returns the CRC-valid prefix to recover from.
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
        let (_records, valid_len) = scan(&bytes);
        bytes.truncate(valid_len);

        let mut tmp = OsString::from(path);
        tmp.push(".tmp");
        let mut copy = File::create(&tmp)?;
        if let Ok(old) = fs::metadata(path) {
            copy.set_permissions(old.permissions())?;
        }
        copy.write_all(&bytes)?;
        copy.sync_all()?;
        drop(copy);
        fs::rename(&tmp, path)?;
        sync_parent_dir(path)?;

        let file = OpenOptions::new().append(true).open(path)?;
        Ok((
            Self {
                file,
                failed: false,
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
                Effect::ArmTimer { .. } | Effect::CancelTimer { .. } | Effect::Send { .. } => {}
                Effect::Reply { .. } | Effect::Halt => {}
            }
        }
        completions
    }

    fn apply(&mut self, op: &IoOp) -> Result<(), IoError> {
        if self.failed {
            return Err(IoError::IoFailed);
        }
        let result = match op {
            IoOp::Append { bytes } => self.file.write_all(bytes).map_err(|_| IoError::IoFailed),
            IoOp::Fsync => fsync(&self.file).map_err(|_| IoError::FsyncFailed),
        };
        self.failed = result.is_err();
        result
    }
}

/// Makes the rename itself durable.
#[cfg(unix)]
fn sync_parent_dir(path: &Path) -> io::Result<()> {
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
    File::open(parent.unwrap_or(Path::new(".")))?.sync_all()
}

/// Windows has no directory handle to sync through `std`.
#[cfg(not(unix))]
fn sync_parent_dir(_path: &Path) -> io::Result<()> {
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
    use chronos_protocol::{encode_record, IoId, Term, WalRecord};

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
            file: File::open(&path).unwrap(),
            failed: false,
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
}
