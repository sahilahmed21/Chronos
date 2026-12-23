//! Reads a new base back before it is trusted (ADR-0005 section 5, step 2).
//!
//! Shares no merge code with the builder. It never merges: it looks every row up in what the file
//! was built from and counts them, so a repeated builder bug is not repeated here.

use super::{read_block, rows, Base, BaseError, BaseFiles, BuildJob};
use crate::types::Hash;

/// Every block matches its name, and every key is larger than the one before.
pub(super) fn check_blocks(files: &mut dyn BaseFiles, root: Hash) -> Result<Base, BaseError> {
    walk(files, root, |_, _, _| Ok(()))
}

/// `check_blocks`, and the file holds exactly the state that `job` describes.
pub(super) fn check_built(
    files: &mut dyn BaseFiles,
    root: Hash,
    job: &BuildJob,
) -> Result<Base, BaseError> {
    let mut old = OldRows {
        job,
        next_block: 0,
        rows: Vec::new(),
        unchanged: 0,
    };
    let mut found = 0;
    let base = walk(files, root, |files, key, value| {
        found += 1;
        let same = match job.rows.get(key) {
            Some(newer) => newer == value,
            None => old.get(files, key)? == Some(value),
        };
        same.then_some(()).ok_or(BaseError::Wrong)
    })?;
    while old.load_block(files)? {}
    // Every row is right and none is there twice, so the counts agree only if none is missing.
    let complete = found == job.rows.len() + old.unchanged;
    let id = base.id();
    let same_state =
        id.index == job.index && id.term == job.term && base.sessions() == *job.sessions;
    if complete && same_state {
        Ok(base)
    } else {
        Err(BaseError::Wrong)
    }
}

/// Reads the whole file in order and shows each row to `row`.
fn walk(
    files: &mut dyn BaseFiles,
    root: Hash,
    mut row: impl FnMut(&mut dyn BaseFiles, &[u8], &[u8]) -> Result<(), BaseError>,
) -> Result<Base, BaseError> {
    // Here damage is in the new file, which nobody depends on yet.
    let wrong = |_| BaseError::Wrong;
    let base = Base::open(files, root).map_err(wrong)?;
    let mut last: Option<Vec<u8>> = None;
    for block in base.blocks() {
        let bytes = read_block(files, root, &block).map_err(wrong)?;
        let rows = rows(&bytes).ok_or(BaseError::Wrong)?;
        if rows.first().is_none_or(|(key, _)| *key != block.first_key) {
            return Err(BaseError::Wrong);
        }
        for (key, value) in rows {
            if last.as_ref().is_some_and(|last| last.as_slice() >= key) {
                return Err(BaseError::Wrong);
            }
            row(files, key, value)?;
            last = Some(key.to_vec());
        }
    }
    Ok(base)
}

/// Point lookups in the old base, for keys in ascending order. Counts the rows of every block it
/// passes that nothing newer replaces.
struct OldRows<'a> {
    job: &'a BuildJob,
    next_block: usize,
    rows: Vec<(Vec<u8>, Vec<u8>)>,
    unchanged: usize,
}

impl OldRows<'_> {
    fn get(&mut self, files: &mut dyn BaseFiles, key: &[u8]) -> Result<Option<&[u8]>, BaseError> {
        let old = self.job.old.as_ref();
        while old
            .and_then(|old| old.block(self.next_block))
            .is_some_and(|block| block.first_key <= key)
        {
            self.load_block(files)?;
        }
        let at = self.rows.binary_search_by(|(k, _)| k.as_slice().cmp(key));
        Ok(at.ok().map(|i| self.rows[i].1.as_slice()))
    }

    /// Returns false after the last block.
    fn load_block(&mut self, files: &mut dyn BaseFiles) -> Result<bool, BaseError> {
        let Some(old) = &self.job.old else {
            return Ok(false);
        };
        let Some(block) = old.block(self.next_block) else {
            return Ok(false);
        };
        let bytes = read_block(files, old.id().root, &block)?;
        let rows = rows(&bytes).ok_or(BaseError::Damaged)?;
        self.rows = rows
            .into_iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        self.unchanged += self
            .rows
            .iter()
            .filter(|(k, _)| !self.job.rows.contains_key(k))
            .count();
        self.next_block += 1;
        Ok(true)
    }
}
