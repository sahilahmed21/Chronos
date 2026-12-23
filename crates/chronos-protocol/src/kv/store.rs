//! The rows of the state machine in three layers (ADR-0005 section 4). The newest wins: rows
//! written since the last freeze, rows a build is merging, and the base on disk.

use std::sync::Arc;

use crate::base::{rows, Base, Block, BuildJob, Rows};
use crate::kv::machine::Sessions;
use crate::types::{Index, Term};

#[derive(Clone, Debug, Default)]
pub struct Store {
    /// Rows written since the last freeze.
    pub(crate) tail: Rows,
    /// Encoded size of the entries applied since the last freeze.
    pub(crate) tail_bytes: usize,
    pub(crate) frozen: Option<Frozen>,
    pub(crate) base: Option<Arc<Base>>,
}

/// The rows that the next base adds to the current one. Kept until that base is in use, however
/// often the build fails.
#[derive(Clone, Debug)]
pub(crate) struct Frozen {
    pub job: BuildJob,
    pub bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Found<'a> {
    Value(&'a [u8]),
    Missing,
    /// Only this block of the base can tell.
    InBlock(Block<'a>),
}

impl Store {
    pub fn find(&self, key: &[u8]) -> Found<'_> {
        if let Some(value) = self.recent(key) {
            return Found::Value(value);
        }
        match self.base.as_ref().and_then(|base| base.find(key)) {
            Some(block) => Found::InBlock(block),
            None => Found::Missing,
        }
    }

    /// The value of a row written since the base.
    pub(crate) fn recent(&self, key: &[u8]) -> Option<&[u8]> {
        let frozen = || self.frozen.as_ref().and_then(|f| f.job.rows.get(key));
        self.tail.get(key).or_else(frozen).map(Vec::as_slice)
    }

    /// Encoded size of the entries applied since the base.
    pub fn bytes(&self) -> usize {
        let frozen = self.frozen.as_ref().map_or(0, |f| f.bytes);
        self.tail_bytes.saturating_add(frozen)
    }

    /// Sets the tail aside for a build of the state after `index`.
    pub fn freeze(&mut self, index: Index, term: Term, sessions: &Sessions, block_bytes: usize) {
        self.frozen = Some(Frozen {
            job: BuildJob {
                old: self.base.clone(),
                rows: Arc::new(std::mem::take(&mut self.tail)),
                sessions: Arc::new(sessions.clone()),
                index,
                term,
                block_bytes,
            },
            bytes: std::mem::take(&mut self.tail_bytes),
        });
    }

    /// Takes the base built from the frozen rows into use, and those rows out.
    pub fn built(&mut self, base: Arc<Base>) -> Option<Arc<Rows>> {
        self.base = Some(base);
        self.frozen.take().map(|f| f.job.rows)
    }

    /// Takes another node's base into use, and every row here out.
    pub fn received(&mut self, base: Arc<Base>) -> Vec<Arc<Rows>> {
        let old = std::mem::take(self);
        self.base = Some(base);
        let frozen = old.frozen.map(|f| f.job.rows);
        frozen.into_iter().chain([Arc::new(old.tail)]).collect()
    }
}

/// The value of `key` in a block that `Found::InBlock` named.
pub fn value_in<'a>(block: &'a [u8], key: &[u8]) -> Option<&'a [u8]> {
    let rows = rows(block)?;
    let at = rows.binary_search_by(|(k, _)| (*k).cmp(key)).ok()?;
    Some(rows[at].1)
}
