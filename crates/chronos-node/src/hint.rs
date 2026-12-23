//! The hint of this node: blocks kept in RAM, by name (ADR-0005 section 8).
//!
//! The node checks what comes out, so nothing here has to be right. A block that no base uses any
//! more is never asked for again and falls out when the space is needed.

use std::collections::BTreeMap;
use std::sync::Arc;

use chronos_protocol::Hash;

/// Bookkeeping of one block, roughly.
const BLOCK_COST: usize = 160;

pub struct BlockCache {
    max_bytes: usize,
    bytes: usize,
    /// Each block with the time of its last use.
    blocks: BTreeMap<Hash, (Arc<[u8]>, u64)>,
    by_use: BTreeMap<u64, Hash>,
    clock: u64,
}

impl BlockCache {
    /// `max_bytes` 0 keeps nothing.
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            bytes: 0,
            blocks: BTreeMap::new(),
            by_use: BTreeMap::new(),
            clock: 0,
        }
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn fetch(&mut self, name: Hash) -> Option<Vec<u8>> {
        let (block, used) = self.blocks.get_mut(&name)?;
        self.clock += 1;
        self.by_use.remove(used);
        self.by_use.insert(self.clock, name);
        *used = self.clock;
        Some(block.to_vec())
    }

    pub fn offer(&mut self, name: Hash, block: &[u8]) {
        let cost = block.len() + BLOCK_COST;
        if cost > self.max_bytes || self.blocks.contains_key(&name) {
            return;
        }
        while self.bytes + cost > self.max_bytes {
            let Some((_, oldest)) = self.by_use.pop_first() else {
                return;
            };
            if let Some((block, _)) = self.blocks.remove(&oldest) {
                self.bytes -= block.len() + BLOCK_COST;
            }
        }
        self.clock += 1;
        self.bytes += cost;
        self.by_use.insert(self.clock, name);
        self.blocks.insert(name, (block.into(), self.clock));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_block_unused_for_longest_goes_first() {
        let name = |n| Hash([n; 32]);
        let mut cache = BlockCache::new(2 * (BLOCK_COST + 100));
        cache.offer(name(1), &[1; 100]);
        cache.offer(name(2), &[2; 100]);
        assert_eq!(cache.fetch(name(1)), Some(vec![1; 100]));
        cache.offer(name(3), &[3; 100]);
        assert_eq!(cache.fetch(name(2)), None);
        assert_eq!(cache.fetch(name(1)), Some(vec![1; 100]));
        assert_eq!(cache.fetch(name(3)), Some(vec![3; 100]));
        assert_eq!(cache.bytes(), 2 * (BLOCK_COST + 100));
        cache.offer(name(4), &[4; 1_000]);
        assert_eq!(cache.fetch(name(4)), None);
        assert!(cache.fetch(name(1)).is_some());

        let mut off = BlockCache::new(0);
        off.offer(name(1), &[]);
        assert_eq!(off.fetch(name(1)), None);
    }
}
