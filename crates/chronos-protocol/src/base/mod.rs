//! The base: one immutable file with the rows, sessions and block index of the state after one
//! log entry (ADR-0005 section 4). Pure code. Files are reached through [`BaseFiles`].
//!
//! ```text
//! file  = block* head [u64 head_len]
//! block = ([u32 klen][key][u32 vlen][value])*            rows sorted by key
//! head  = [u64 index][u64 term]
//!         [u32 n]([u64 id][u64 highest][u64 window][u64 last_used])*n
//!         ([u32 klen][first key][u64 offset][u32 len][32 bytes SHA-256 of the block])*
//! root  = SHA-256(head)
//! ```
//!
//! The same state with the same block size gives the same bytes, however it was built.

mod build;
mod check;

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::codec::{read_bytes, read_u32_le, read_u64_le};
use crate::event::IoError;
use crate::kv::machine::{Session, Sessions};
use crate::sha256::sha256;
use crate::types::{BaseRef, Hash, Index, SessionId, Term};

pub type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

const FOOTER: u64 = 8;
const SESSION_BYTES: usize = 32;

/// The files of one node. A finished base is named by its root. At most one new base is being
/// written at a time, and it has no name until `sync_new`.
pub trait BaseFiles {
    fn size(&mut self, root: Hash) -> Result<u64, IoError>;
    /// Exactly `len` bytes, or an error.
    fn read(&mut self, root: Hash, offset: u64, len: usize) -> Result<Vec<u8>, IoError>;
    /// Writes to the new file. `offset` 0 starts it from nothing, whatever was there before.
    fn write_new(&mut self, offset: u64, bytes: &[u8]) -> Result<(), IoError>;
    /// Makes the new file durable under the name `root`: syncs it, renames it, and syncs the
    /// directory. Replaces a file that already has the name.
    fn sync_new(&mut self, root: Hash) -> Result<(), IoError>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BaseError {
    /// The new file could not be written or synced. The bases that exist are not in doubt.
    Io,
    /// The new file is not what it should be.
    Wrong,
    /// The base in use cannot be read, or its bytes do not match their names.
    Damaged,
}

/// Everything a build needs. Cheap to clone: the interpreter may run it on another thread.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuildJob {
    pub old: Option<Arc<Base>>,
    /// Rows written since `old`.
    pub rows: Arc<Rows>,
    pub sessions: Arc<Sessions>,
    pub index: Index,
    pub term: Term,
    pub block_bytes: usize,
}

/// Work on base files. `run` does all of it, so an interpreter only supplies [`BaseFiles`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BaseOp {
    /// Reads and checks the head. Blocks are checked when they are read.
    Open {
        root: Hash,
    },
    /// Writes the new file from the old base and the rows since.
    Build(BuildJob),
    /// Writes one piece of another node's base to the new file.
    Receive {
        offset: u64,
        bytes: Vec<u8>,
    },
    Sync {
        root: Hash,
    },
    /// Reads all of `root` back. Compares it with the state it was built from, if that is known.
    Check {
        root: Hash,
        built_from: Option<BuildJob>,
    },
    /// Reads up to `len` bytes of the file for another node. The blocks they are in are checked.
    Read {
        base: Arc<Base>,
        offset: u64,
        len: usize,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BaseOut {
    Done,
    Base(Arc<Base>),
    Bytes(Vec<u8>),
}

impl BaseOp {
    pub fn run(&self, files: &mut dyn BaseFiles) -> Result<BaseOut, BaseError> {
        let base = |b| BaseOut::Base(Arc::new(b));
        match self {
            BaseOp::Open { root } => Base::open(files, *root).map(base),
            BaseOp::Build(job) => build::build(job, files).map(base),
            BaseOp::Receive { offset, bytes } => files
                .write_new(*offset, bytes)
                .map(|()| BaseOut::Done)
                .map_err(|_| BaseError::Io),
            BaseOp::Sync { root } => files
                .sync_new(*root)
                .map(|()| BaseOut::Done)
                .map_err(|_| BaseError::Io),
            BaseOp::Check { root, built_from } => match built_from {
                Some(job) => check::check_built(files, *root, job).map(base),
                None => check::check_blocks(files, *root).map(base),
            },
            BaseOp::Read { base, offset, len } => {
                base.read_range(files, *offset, *len).map(BaseOut::Bytes)
            }
        }
    }
}

/// The checked head of a base file. The rows stay on disk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Base {
    id: BaseRef,
    head: Vec<u8>,
    /// Where the index entry of each block starts in `head`.
    blocks: Vec<usize>,
    /// Bytes of all blocks together, which is where the head starts in the file.
    data_len: u64,
}

/// One entry of the block index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Block<'a> {
    pub first_key: &'a [u8],
    pub offset: u64,
    pub len: u32,
    pub name: Hash,
}

impl<'a> Block<'a> {
    fn decode(head: &'a [u8], pos: &mut usize) -> Option<Self> {
        let klen = read_u32_le(head, pos)? as usize;
        Some(Self {
            first_key: read_bytes(head, pos, klen)?,
            offset: read_u64_le(head, pos)?,
            len: read_u32_le(head, pos)?,
            name: Hash(read_bytes(head, pos, 32)?.try_into().ok()?),
        })
    }
}

impl Base {
    /// `None` if the bytes are not a well-formed head.
    pub fn decode(head: Vec<u8>) -> Option<Self> {
        let mut pos = 0;
        let index = Index(read_u64_le(&head, &mut pos)?);
        let term = Term(read_u64_le(&head, &mut pos)?);
        read_sessions(&head, &mut pos)?;
        let mut blocks = Vec::new();
        let mut data_len = 0u64;
        let mut last_key: Option<&[u8]> = None;
        while pos < head.len() {
            blocks.push(pos);
            let block = Block::decode(&head, &mut pos)?;
            let in_order = last_key.is_none_or(|k| k < block.first_key);
            if !in_order || block.offset != data_len || block.len == 0 {
                return None;
            }
            data_len = data_len.checked_add(u64::from(block.len))?;
            last_key = Some(block.first_key);
        }
        let root = Hash(sha256(&head));
        Some(Self {
            id: BaseRef { index, term, root },
            head,
            blocks,
            data_len,
        })
    }

    pub fn id(&self) -> BaseRef {
        self.id
    }

    pub fn sessions(&self) -> Sessions {
        let mut pos = 16;
        read_sessions(&self.head, &mut pos).unwrap_or_default()
    }

    pub fn file_len(&self) -> u64 {
        self.data_len + self.head.len() as u64 + FOOTER
    }

    /// The only block that can hold `key`.
    pub fn find(&self, key: &[u8]) -> Option<Block<'_>> {
        let after = self.blocks.partition_point(|&at| {
            Block::decode(&self.head, &mut { at }).is_some_and(|b| b.first_key <= key)
        });
        self.block(after.checked_sub(1)?)
    }

    fn block(&self, i: usize) -> Option<Block<'_>> {
        Block::decode(&self.head, &mut self.blocks.get(i).copied()?)
    }

    fn blocks(&self) -> impl Iterator<Item = Block<'_>> {
        (0..self.blocks.len()).filter_map(|i| self.block(i))
    }

    fn open(files: &mut dyn BaseFiles, root: Hash) -> Result<Self, BaseError> {
        let damaged = |_| BaseError::Damaged;
        let size = files.size(root).map_err(damaged)?;
        let footer_at = size.checked_sub(FOOTER).ok_or(BaseError::Damaged)?;
        let footer = files
            .read(root, footer_at, FOOTER as usize)
            .map_err(damaged)?;
        let head_len = read_u64_le(&footer, &mut 0).ok_or(BaseError::Damaged)?;
        let head_at = footer_at.checked_sub(head_len).ok_or(BaseError::Damaged)?;
        let head = files
            .read(root, head_at, head_len as usize)
            .map_err(damaged)?;
        Self::decode(head)
            .filter(|base| base.id.root == root && base.data_len == head_at)
            .ok_or(BaseError::Damaged)
    }

    /// Bytes `offset..offset + len` of the file, fewer at its end. Whole blocks are read and
    /// checked, so a node never passes on damage. The head comes from memory, where it was
    /// checked.
    fn read_range(
        &self,
        files: &mut dyn BaseFiles,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, BaseError> {
        let end = offset.saturating_add(len as u64).min(self.file_len());
        let mut out = Vec::new();
        let mut add = |at: u64, bytes: &[u8]| {
            let from = offset.saturating_sub(at).min(bytes.len() as u64) as usize;
            let to = end.saturating_sub(at).min(bytes.len() as u64) as usize;
            out.extend(bytes.get(from..to).unwrap_or_default());
        };
        let first = self.blocks.partition_point(|&at| {
            Block::decode(&self.head, &mut { at })
                .is_some_and(|b| b.offset + u64::from(b.len) <= offset)
        });
        for i in first..self.blocks.len() {
            let Some(block) = self.block(i).filter(|b| b.offset < end) else {
                break;
            };
            add(block.offset, &read_block(files, self.id.root, &block)?);
        }
        add(self.data_len, &self.head);
        let footer_at = self.data_len + self.head.len() as u64;
        add(footer_at, &(self.head.len() as u64).to_le_bytes());
        Ok(out)
    }
}

/// Reads one block and checks it against its name.
fn read_block(
    files: &mut dyn BaseFiles,
    root: Hash,
    block: &Block<'_>,
) -> Result<Vec<u8>, BaseError> {
    files
        .read(root, block.offset, block.len as usize)
        .ok()
        .filter(|bytes| Hash(sha256(bytes)) == block.name)
        .ok_or(BaseError::Damaged)
}

/// The rows of one block, or `None` if it is not a whole number of rows.
pub fn rows(block: &[u8]) -> Option<Vec<(&[u8], &[u8])>> {
    let mut pos = 0;
    let mut out = Vec::new();
    while pos < block.len() {
        let klen = read_u32_le(block, &mut pos)? as usize;
        let key = read_bytes(block, &mut pos, klen)?;
        let vlen = read_u32_le(block, &mut pos)? as usize;
        out.push((key, read_bytes(block, &mut pos, vlen)?));
    }
    Some(out)
}

fn read_sessions(head: &[u8], pos: &mut usize) -> Option<Sessions> {
    let n = read_u32_le(head, pos)? as usize;
    if n > head.len() / SESSION_BYTES {
        return None;
    }
    let mut sessions = Sessions::new();
    for _ in 0..n {
        let id = SessionId(read_u64_le(head, pos)?);
        let session = Session {
            highest: read_u64_le(head, pos)?,
            window: read_u64_le(head, pos)?,
            last_used: Index(read_u64_le(head, pos)?),
        };
        if sessions
            .last_key_value()
            .is_some_and(|(last, _)| *last >= id)
        {
            return None;
        }
        sessions.insert(id, session);
    }
    Some(sessions)
}

#[cfg(test)]
mod tests;
