//! The memtable: an ordered in-memory map from internal key to value.
//!
//! Backed by `crossbeam_skiplist::SkipMap` rather than `BTreeMap` behind a lock. The engine has a
//! single writer at a time (writes are serialized by the WAL anyway) but many concurrent readers
//! and long-lived scan iterators. A lock-free skiplist lets readers and iterators traverse the
//! map while the writer inserts, with no reader/writer lock on the hot path and no need to copy
//! the memtable for a scan. Because every key carries a sequence number, an iterator simply
//! ignores entries newer than its snapshot, so concurrent inserts never break consistency.
//! (`benches/memtable.rs` measures both structures under a concurrent reader.)

use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crossbeam_skiplist::SkipMap;

use crate::error::Result;
use crate::iter::InternalIterator;
use crate::key::{self, IKey, SeqNo, ValueKind};

/// Rough per-entry overhead of a skiplist node (tower pointers, refcount, allocations).
const ENTRY_OVERHEAD: usize = 48;

pub struct Memtable {
    map: SkipMap<IKey, Box<[u8]>>,
    approximate_size: AtomicUsize,
    max_seq: AtomicU64,
}

/// Outcome of a point lookup in one layer of the tree.
#[derive(Debug, PartialEq, Eq)]
pub enum Lookup {
    Value(Vec<u8>),
    Deleted,
}

impl Default for Memtable {
    fn default() -> Self {
        Self::new()
    }
}

impl Memtable {
    pub fn new() -> Self {
        Memtable { map: SkipMap::new(), approximate_size: AtomicUsize::new(0), max_seq: AtomicU64::new(0) }
    }

    pub fn insert(&self, seq: SeqNo, kind: ValueKind, user_key: &[u8], value: &[u8]) {
        let ikey = key::make_internal_key(user_key, seq, kind as u8);
        let size = ikey.len() + value.len() + ENTRY_OVERHEAD;
        self.map.insert(IKey(ikey.into_boxed_slice()), value.into());
        self.approximate_size.fetch_add(size, Ordering::Relaxed);
        self.max_seq.fetch_max(seq, Ordering::Relaxed);
    }

    /// Newest version of `user_key` with sequence number `<= seq`.
    pub fn get(&self, user_key: &[u8], seq: SeqNo) -> Option<Lookup> {
        let target = IKey(key::seek_key(user_key, seq).into_boxed_slice());
        let entry = self.map.lower_bound(Bound::Included(&target))?;
        let (ukey, _, kind) = key::parse(&entry.key().0);
        if ukey != user_key {
            return None;
        }
        Some(if kind == ValueKind::Delete as u8 {
            Lookup::Deleted
        } else {
            Lookup::Value(entry.value().to_vec())
        })
    }

    pub fn approximate_size(&self) -> usize {
        self.approximate_size.load(Ordering::Relaxed)
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn max_seq(&self) -> SeqNo {
        self.max_seq.load(Ordering::Relaxed)
    }

    /// Visits every entry in internal-key order (used by flush).
    pub fn for_each(&self, mut f: impl FnMut(&[u8], &[u8]) -> Result<()>) -> Result<()> {
        for e in self.map.iter() {
            f(&e.key().0, e.value())?;
        }
        Ok(())
    }
}

/// Owning iterator over a memtable.
///
/// Skiplist entry handles borrow the map, so an iterator that must own an `Arc<Memtable>` cannot
/// hold one. Instead it copies the next `CHUNK` entries into a buffer and re-seeks past the last
/// buffered key when the buffer runs dry: one `O(log n)` seek per chunk, amortized away.
/// A copied `(internal key, value)` pair.
type Entry = (Box<[u8]>, Box<[u8]>);

pub struct MemIter {
    mem: Arc<Memtable>,
    buf: Vec<Entry>,
    pos: usize,
    exhausted: bool,
}

const CHUNK: usize = 128;

impl MemIter {
    pub fn new(mem: Arc<Memtable>) -> Self {
        MemIter { mem, buf: Vec::new(), pos: 0, exhausted: true }
    }

    fn fill(&mut self, from: Bound<&IKey>) {
        self.buf.clear();
        self.pos = 0;
        for e in self.mem.map.range((from, Bound::Unbounded)).take(CHUNK) {
            self.buf.push((e.key().0.clone(), e.value().clone()));
        }
        self.exhausted = self.buf.len() < CHUNK;
    }
}

impl InternalIterator for MemIter {
    fn valid(&self) -> bool {
        self.pos < self.buf.len()
    }

    fn seek_to_first(&mut self) -> Result<()> {
        self.fill(Bound::Unbounded);
        Ok(())
    }

    fn seek(&mut self, target: &[u8]) -> Result<()> {
        let t = IKey(target.into());
        self.fill(Bound::Included(&t));
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        self.pos += 1;
        if self.pos >= self.buf.len() && !self.exhausted {
            let last = IKey(self.buf[self.buf.len() - 1].0.clone());
            self.fill(Bound::Excluded(&last));
        }
        Ok(())
    }

    fn key(&self) -> &[u8] {
        &self.buf[self.pos].0
    }

    fn value(&self) -> &[u8] {
        &self.buf[self.pos].1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_and_snapshots() {
        let m = Memtable::new();
        m.insert(1, ValueKind::Put, b"k", b"v1");
        m.insert(2, ValueKind::Put, b"k", b"v2");
        m.insert(3, ValueKind::Delete, b"k", b"");
        assert_eq!(m.get(b"k", 1), Some(Lookup::Value(b"v1".to_vec())));
        assert_eq!(m.get(b"k", 2), Some(Lookup::Value(b"v2".to_vec())));
        assert_eq!(m.get(b"k", 9), Some(Lookup::Deleted));
        assert_eq!(m.get(b"k", 0), None);
        assert_eq!(m.get(b"j", 9), None);
        assert_eq!(m.get(b"kk", 9), None);
    }

    #[test]
    fn iterator_crosses_chunks() {
        let m = Arc::new(Memtable::new());
        for i in 0..1000u32 {
            m.insert(u64::from(i) + 1, ValueKind::Put, format!("{i:05}").as_bytes(), b"x");
        }
        let mut it = MemIter::new(m.clone());
        it.seek_to_first().unwrap();
        let mut n = 0;
        while it.valid() {
            assert_eq!(key::user_key(it.key()), format!("{n:05}").as_bytes());
            n += 1;
            it.next().unwrap();
        }
        assert_eq!(n, 1000);
        it.seek(&key::seek_key(b"00500", u64::MAX >> 8)).unwrap();
        assert_eq!(key::user_key(it.key()), b"00500");
    }
}
