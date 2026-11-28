//! Internal iterators over internal keys, the k-way merge, and the user-facing [`DbIterator`].

use std::ops::Bound;
use std::sync::Arc;

use crate::error::Result;
use crate::key::{self, MAX_SEQ, SeqNo, ValueKind};
use crate::memtable::Memtable;
use crate::version::Version;

/// A forward iterator over `(internal key, value)` pairs in internal-key order.
///
/// `key()`/`value()` may only be called while `valid()`.
pub trait InternalIterator: Send {
    fn valid(&self) -> bool;
    fn seek_to_first(&mut self) -> Result<()>;
    /// Positions at the first entry `>= target` (an internal key).
    fn seek(&mut self, target: &[u8]) -> Result<()>;
    fn next(&mut self) -> Result<()>;
    fn key(&self) -> &[u8];
    fn value(&self) -> &[u8];
}

/// Merges sorted children into one sorted stream.
///
/// A tree has few sources (active + sealed memtables, a handful of L0 files and one concatenating
/// iterator per deeper level), typically fewer than 16, so a linear scan for the minimum is as
/// fast as a binary heap and much simpler. Ties go to the lower child index (newer source).
pub struct MergingIterator {
    children: Vec<Box<dyn InternalIterator>>,
    current: Option<usize>,
}

impl MergingIterator {
    pub fn new(children: Vec<Box<dyn InternalIterator>>) -> Self {
        MergingIterator { children, current: None }
    }

    fn find_smallest(&mut self) {
        let mut best: Option<usize> = None;
        for (i, c) in self.children.iter().enumerate() {
            if !c.valid() {
                continue;
            }
            best = match best {
                Some(b) if key::compare(self.children[b].key(), c.key()).is_le() => Some(b),
                _ => Some(i),
            };
        }
        self.current = best;
    }
}

impl InternalIterator for MergingIterator {
    fn valid(&self) -> bool {
        self.current.is_some()
    }

    fn seek_to_first(&mut self) -> Result<()> {
        for c in &mut self.children {
            c.seek_to_first()?;
        }
        self.find_smallest();
        Ok(())
    }

    fn seek(&mut self, target: &[u8]) -> Result<()> {
        for c in &mut self.children {
            c.seek(target)?;
        }
        self.find_smallest();
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        if let Some(i) = self.current {
            self.children[i].next()?;
            self.find_smallest();
        }
        Ok(())
    }

    fn key(&self) -> &[u8] {
        self.children[self.current.expect("valid")].key()
    }

    fn value(&self) -> &[u8] {
        self.children[self.current.expect("valid")].value()
    }
}

/// Forward iterator over user keys in `[start, end)` as of a snapshot, produced by
/// [`Db::scan`](crate::Db::scan).
///
/// It pins the memtables and the version it was created from, so files that compaction replaces
/// in the meantime stay readable until the iterator is dropped: the view never changes.
pub struct DbIterator {
    inner: MergingIterator,
    snapshot: SeqNo,
    end: Bound<Vec<u8>>,
    /// User key whose remaining (older) versions must be skipped.
    skip: Option<Vec<u8>>,
    done: bool,
    _mems: Vec<Arc<Memtable>>,
    _version: Arc<Version>,
}

impl DbIterator {
    pub(crate) fn new(
        inner: MergingIterator,
        snapshot: SeqNo,
        start: Bound<Vec<u8>>,
        end: Bound<Vec<u8>>,
        mems: Vec<Arc<Memtable>>,
        version: Arc<Version>,
    ) -> Result<Self> {
        let mut it =
            DbIterator { inner, snapshot, end, skip: None, done: false, _mems: mems, _version: version };
        match start {
            Bound::Unbounded => it.inner.seek_to_first()?,
            Bound::Included(k) => it.inner.seek(&key::seek_key(&k, MAX_SEQ))?,
            Bound::Excluded(k) => {
                it.inner.seek(&key::seek_key(&k, MAX_SEQ))?;
                it.skip = Some(k);
            }
        }
        Ok(it)
    }

    fn past_end(&self, user_key: &[u8]) -> bool {
        match &self.end {
            Bound::Unbounded => false,
            Bound::Included(e) => user_key > e.as_slice(),
            Bound::Excluded(e) => user_key >= e.as_slice(),
        }
    }

    fn step(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        loop {
            if !self.inner.valid() {
                return Ok(None);
            }
            let (ukey, seq, kind) = key::parse(self.inner.key());
            if self.past_end(ukey) {
                return Ok(None);
            }
            if seq > self.snapshot || self.skip.as_deref() == Some(ukey) {
                self.inner.next()?;
                continue;
            }
            // First (newest) visible version of this user key decides its fate.
            self.skip = Some(ukey.to_vec());
            if kind == ValueKind::Delete as u8 {
                self.inner.next()?;
                continue;
            }
            let item = (ukey.to_vec(), self.inner.value().to_vec());
            self.inner.next()?;
            return Ok(Some(item));
        }
    }
}

impl Iterator for DbIterator {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        match self.step() {
            Ok(Some(kv)) => Some(Ok(kv)),
            Ok(None) => {
                self.done = true;
                None
            }
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A vector-backed iterator for tests.
    pub struct VecIter {
        items: Vec<(Vec<u8>, Vec<u8>)>,
        pos: usize,
    }

    impl VecIter {
        pub fn new(mut items: Vec<(Vec<u8>, Vec<u8>)>) -> Self {
            items.sort_by(|a, b| key::compare(&a.0, &b.0));
            VecIter { items, pos: usize::MAX }
        }
    }

    impl InternalIterator for VecIter {
        fn valid(&self) -> bool {
            self.pos < self.items.len()
        }
        fn seek_to_first(&mut self) -> Result<()> {
            self.pos = 0;
            Ok(())
        }
        fn seek(&mut self, target: &[u8]) -> Result<()> {
            self.pos = self.items.partition_point(|(k, _)| key::compare(k, target).is_lt());
            Ok(())
        }
        fn next(&mut self) -> Result<()> {
            self.pos += 1;
            Ok(())
        }
        fn key(&self) -> &[u8] {
            &self.items[self.pos].0
        }
        fn value(&self) -> &[u8] {
            &self.items[self.pos].1
        }
    }

    fn ik(k: &str, seq: u64, kind: ValueKind) -> Vec<u8> {
        key::make_internal_key(k.as_bytes(), seq, kind as u8)
    }

    #[test]
    fn merge_interleaves_sources() {
        let a = VecIter::new(vec![
            (ik("a", 3, ValueKind::Put), b"a3".to_vec()),
            (ik("c", 1, ValueKind::Put), b"c1".to_vec()),
        ]);
        let b = VecIter::new(vec![
            (ik("a", 1, ValueKind::Put), b"a1".to_vec()),
            (ik("b", 2, ValueKind::Put), b"b2".to_vec()),
        ]);
        let mut m = MergingIterator::new(vec![Box::new(a), Box::new(b)]);
        m.seek_to_first().unwrap();
        let mut out = Vec::new();
        while m.valid() {
            out.push(m.value().to_vec());
            m.next().unwrap();
        }
        assert_eq!(out, vec![b"a3".to_vec(), b"a1".to_vec(), b"b2".to_vec(), b"c1".to_vec()]);
    }
}
