//! Merges the old base with the rows written since into a new file.

use super::{read_block, rows, Base, BaseError, BaseFiles, BuildJob};
use crate::codec::{put_u32_le, put_u64_le};
use crate::kv::machine::Sessions;
use crate::sha256::sha256;
use crate::types::{Index, Term};

pub(super) fn build(job: &BuildJob, files: &mut dyn BaseFiles) -> Result<Base, BaseError> {
    let mut out = Writer::new(job.index, job.term, &job.sessions, job.block_bytes);
    let mut newer = job.rows.iter().peekable();
    if let Some(old) = &job.old {
        for block in old.blocks() {
            let bytes = read_block(files, old.id().root, &block)?;
            for (key, value) in rows(&bytes).ok_or(BaseError::Damaged)? {
                while let Some((k, v)) = newer.next_if(|(k, _)| k.as_slice() < key) {
                    out.row(files, k, v)?;
                }
                match newer.next_if(|(k, _)| k.as_slice() == key) {
                    Some((k, v)) => out.row(files, k, v)?,
                    None => out.row(files, key, value)?,
                }
            }
        }
    }
    for (k, v) in newer {
        out.row(files, k, v)?;
    }
    out.finish(files)
}

/// Writes whatever rows it is given, in that order, with names that match.
pub(super) struct Writer {
    head: Vec<u8>,
    block: Vec<u8>,
    first_key: Vec<u8>,
    block_bytes: usize,
    written: u64,
}

impl Writer {
    pub fn new(index: Index, term: Term, sessions: &Sessions, block_bytes: usize) -> Self {
        let mut head = Vec::new();
        put_u64_le(&mut head, index.0);
        put_u64_le(&mut head, term.0);
        put_u32_le(&mut head, sessions.len() as u32);
        for (id, s) in sessions {
            for field in [id.0, s.highest, s.window, s.last_used.0] {
                put_u64_le(&mut head, field);
            }
        }
        Self {
            head,
            block: Vec::new(),
            first_key: Vec::new(),
            block_bytes,
            written: 0,
        }
    }

    pub fn row(
        &mut self,
        files: &mut dyn BaseFiles,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), BaseError> {
        // A larger row gets a block of its own.
        let len = self.block.len() + 8 + key.len() + value.len();
        if len > self.block_bytes {
            self.end_block(files)?;
        }
        if self.block.is_empty() {
            self.first_key = key.to_vec();
        }
        for part in [key, value] {
            // `fits_record` bounds a whole entry by `u32::MAX`, and so every row and block.
            put_u32_le(&mut self.block, part.len() as u32);
            self.block.extend(part);
        }
        Ok(())
    }

    fn end_block(&mut self, files: &mut dyn BaseFiles) -> Result<(), BaseError> {
        if self.block.is_empty() {
            return Ok(());
        }
        put_u32_le(&mut self.head, self.first_key.len() as u32);
        self.head.extend(&self.first_key);
        put_u64_le(&mut self.head, self.written);
        put_u32_le(&mut self.head, self.block.len() as u32);
        self.head.extend(sha256(&self.block));
        let block = std::mem::take(&mut self.block);
        self.write(files, &block)
    }

    pub fn finish(mut self, files: &mut dyn BaseFiles) -> Result<Base, BaseError> {
        self.end_block(files)?;
        let mut tail = std::mem::take(&mut self.head);
        let head = tail.clone();
        let head_len = head.len() as u64;
        put_u64_le(&mut tail, head_len);
        self.write(files, &tail)?;
        // Rows out of order give an index that no reader accepts.
        Base::decode(head).ok_or(BaseError::Wrong)
    }

    fn write(&mut self, files: &mut dyn BaseFiles, bytes: &[u8]) -> Result<(), BaseError> {
        files
            .write_new(self.written, bytes)
            .map_err(|_| BaseError::Io)?;
        self.written += bytes.len() as u64;
        Ok(())
    }
}
