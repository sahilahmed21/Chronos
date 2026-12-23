//! Simulated base files of one node, and what can go wrong with them (ADR-0005 sections 4 to 7).

use std::collections::BTreeMap;
use std::sync::Arc;

use chronos_protocol::{BaseError, BaseFiles, BaseOp, BaseOut, Hash, IoError};

use crate::rng::Rng;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BaseFault {
    /// The next write to a new base file fails, as on a full disk.
    FailWrite,
    FailSync,
    /// The next build forgets its first new row, or writes a wrong session. Its names match.
    LoseRow,
    WrongSession,
    /// The base in use changes under the node, or disappears.
    DamageBlock,
    DamageHead,
    Missing,
}

impl BaseFault {
    /// The ones that leave the node without a usable base.
    pub const DAMAGE: [Self; 3] = [Self::DamageBlock, Self::DamageHead, Self::Missing];
    /// The ones that only spoil a new base.
    pub const SPOIL: [Self; 4] = [
        Self::FailWrite,
        Self::FailSync,
        Self::LoseRow,
        Self::WrongSession,
    ];
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct BaseFile {
    /// `None`: the harness made it disappear.
    bytes: Option<Vec<u8>>,
    /// The harness changed it, so no node is to blame for what is in it.
    broken: bool,
    durable: bool,
    /// The durable file that this one replaced under the same name.
    before: Option<Box<BaseFile>>,
}

#[derive(Default)]
pub struct SimBases {
    /// The file being written. It is not durable, and nothing refers to it.
    new: Option<Vec<u8>>,
    named: BTreeMap<Hash, BaseFile>,
    armed: Vec<BaseFault>,
    /// What the last named file that was deleted held. A hint may still know it.
    deleted: Option<Vec<u8>>,
}

impl SimBases {
    /// Runs the operation. What a sync makes durable counts only from `complete` on.
    pub fn run(&mut self, op: &BaseOp) -> Result<BaseOut, BaseError> {
        let mut op = op.clone();
        if let BaseOp::Build(job) = &mut op {
            if self.take(BaseFault::LoseRow) {
                Arc::make_mut(&mut job.rows).pop_first();
            }
            if self.take(BaseFault::WrongSession) {
                if let Some(session) = Arc::make_mut(&mut job.sessions).values_mut().next() {
                    session.highest += 1;
                }
            }
        }
        op.run(self)
    }

    /// The sync of this file completed.
    pub fn complete(&mut self, synced: Hash) {
        if let Some(file) = self.named.get_mut(&synced) {
            file.durable = true;
            file.before = None;
        }
    }

    pub fn drop_all_but(&mut self, keep: Option<Hash>) {
        self.new = None;
        for (root, file) in std::mem::take(&mut self.named) {
            if Some(root) == keep {
                self.named.insert(root, file);
            } else if file.bytes.is_some() {
                self.deleted = file.bytes;
            }
        }
    }

    pub fn last_deleted(&self) -> Option<&[u8]> {
        self.deleted.as_deref()
    }

    /// Files that were not durable are gone, whole or cut short, whichever `fate` picks. One that
    /// took the name of another is whole or not there yet, because a file is synced before its
    /// rename.
    pub fn crash(&mut self, fate: &mut Rng) {
        self.new = None;
        for (root, mut file) in std::mem::take(&mut self.named) {
            if !file.durable {
                match (fate.delay_ns(0, 2), file.before.take()) {
                    (0, Some(before)) => file = *before,
                    (0, None) => continue,
                    (1, _) | (_, Some(_)) => {}
                    (_, None) => {
                        if let Some(bytes) = &mut file.bytes {
                            let len = fate.delay_ns(0, bytes.len() as u64);
                            bytes.truncate(len as usize);
                        }
                    }
                }
                file.durable = true;
            }
            self.named.insert(root, file);
        }
    }

    /// `used`: the root of the base in use.
    pub fn inject(&mut self, fault: BaseFault, used: Option<Hash>) {
        if !BaseFault::DAMAGE.contains(&fault) {
            self.armed.push(fault);
            return;
        }
        let Some(file) = used.and_then(|root| self.named.get_mut(&root)) else {
            return;
        };
        file.broken = true;
        if fault == BaseFault::Missing {
            file.bytes = None;
        }
        let Some(bytes) = &mut file.bytes else {
            return;
        };
        // The first byte belongs to a block if there is one, and the ninth from the end to the head.
        let at = match fault {
            BaseFault::DamageBlock => 0,
            _ => bytes.len().saturating_sub(9),
        };
        if let Some(byte) = bytes.get_mut(at) {
            *byte ^= 1;
        }
    }

    pub fn disarm(&mut self) {
        self.armed.clear();
    }

    /// The file that a crash now would leave under this name at the least.
    fn durable(&self, root: Hash) -> Option<&BaseFile> {
        let file = self.named.get(&root)?;
        if file.durable {
            Some(file)
        } else {
            file.before.as_deref()
        }
    }

    pub fn durable_bytes(&self, root: Hash) -> Option<&[u8]> {
        self.durable(root)?.bytes.as_deref()
    }

    /// Whether the harness changed or removed the durable file.
    pub fn is_broken(&self, root: Hash) -> bool {
        self.durable(root).is_some_and(|file| file.broken)
    }

    pub fn len(&self) -> usize {
        self.named.len()
    }

    pub fn is_empty(&self) -> bool {
        self.named.is_empty()
    }

    fn take(&mut self, fault: BaseFault) -> bool {
        let at = self.armed.iter().position(|f| *f == fault);
        at.is_some_and(|i| self.armed.remove(i) == fault)
    }

    pub fn file(&self, root: Hash) -> Result<&[u8], IoError> {
        let file = self.named.get(&root).and_then(|f| f.bytes.as_deref());
        file.ok_or(IoError::IoFailed)
    }
}

impl BaseFiles for SimBases {
    fn size(&mut self, root: Hash) -> Result<u64, IoError> {
        self.file(root).map(|file| file.len() as u64)
    }

    fn read(&mut self, root: Hash, offset: u64, len: usize) -> Result<Vec<u8>, IoError> {
        let start = offset as usize;
        let bytes = self.file(root)?.get(start..start.saturating_add(len));
        bytes.map(<[u8]>::to_vec).ok_or(IoError::IoFailed)
    }

    fn write_new(&mut self, offset: u64, bytes: &[u8]) -> Result<(), IoError> {
        if self.take(BaseFault::FailWrite) {
            return Err(IoError::IoFailed);
        }
        if offset == 0 {
            self.new = Some(Vec::new());
        }
        let file = self.new.as_mut().ok_or(IoError::IoFailed)?;
        file.resize(offset as usize, 0);
        file.extend_from_slice(bytes);
        Ok(())
    }

    fn sync_new(&mut self, root: Hash) -> Result<(), IoError> {
        if self.take(BaseFault::FailSync) {
            return Err(IoError::FsyncFailed);
        }
        let bytes = self.new.take().ok_or(IoError::IoFailed)?;
        let before = self.named.remove(&root).map(|old| match old.before {
            Some(before) if !old.durable => before,
            _ => Box::new(old),
        });
        let file = BaseFile {
            bytes: Some(bytes),
            before,
            ..BaseFile::default()
        };
        self.named.insert(root, file);
        Ok(())
    }
}
