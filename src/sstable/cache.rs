//! Shared block cache with CLOCK (second-chance) eviction.
//!
//! Keyed by `(table file number, block offset)`. File numbers are never reused, so entries of
//! deleted tables can never be returned for a new file; they simply age out.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use super::block::Block;

type Key = (u64, u64);

pub struct BlockCache {
    capacity: usize,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    map: HashMap<Key, (Arc<Block>, bool)>,
    queue: VecDeque<Key>,
    used: usize,
}

impl BlockCache {
    pub fn new(capacity: usize) -> Self {
        BlockCache { capacity, inner: Mutex::new(Inner::default()) }
    }

    pub fn get(&self, key: Key) -> Option<Arc<Block>> {
        if self.capacity == 0 {
            return None;
        }
        let mut inner = self.inner.lock().expect("cache lock");
        inner.map.get_mut(&key).map(|(b, referenced)| {
            *referenced = true;
            b.clone()
        })
    }

    pub fn insert(&self, key: Key, block: Arc<Block>) {
        if self.capacity == 0 || block.size() > self.capacity {
            return;
        }
        let mut inner = self.inner.lock().expect("cache lock");
        if inner.map.contains_key(&key) {
            return;
        }
        inner.used += block.size();
        inner.map.insert(key, (block, false));
        inner.queue.push_back(key);
        while inner.used > self.capacity {
            let Some(victim) = inner.queue.pop_front() else { break };
            let entry = inner.map.get_mut(&victim).expect("queued key is cached");
            if entry.1 {
                entry.1 = false; // second chance
                inner.queue.push_back(victim);
            } else {
                let (b, _) = inner.map.remove(&victim).expect("present");
                inner.used -= b.size();
            }
        }
    }

    pub fn used(&self) -> usize {
        self.inner.lock().expect("cache lock").used
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sstable::block::BlockBuilder;

    fn block(n: usize) -> Arc<Block> {
        let mut b = BlockBuilder::new(16);
        b.add(&crate::key::make_internal_key(b"k", 1, 1), &vec![0; n]);
        Arc::new(Block::new(b.finish()).unwrap())
    }

    #[test]
    fn evicts_unreferenced_first() {
        let one = block(100).size();
        let c = BlockCache::new(one * 3);
        c.insert((1, 0), block(100));
        c.insert((1, 1), block(100));
        c.insert((1, 2), block(100));
        assert!(c.get((1, 0)).is_some()); // referenced: survives the next eviction
        c.insert((1, 3), block(100));
        assert!(c.get((1, 0)).is_some());
        assert!(c.get((1, 1)).is_none());
        assert!(c.used() <= one * 3);
    }
}
