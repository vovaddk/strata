//! Versions: the immutable set of live SSTables per level, and the edits between versions.
//!
//! A `Version` is shared through `Arc`: readers and iterators clone the current one and keep
//! using it while compaction installs newer versions. A table file that a committed edit removed
//! is marked obsolete and physically deleted when the last version referencing it is dropped.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::coding::{Decoder, put_length_prefixed, put_varint};
use crate::error::{Error, Result};
use crate::iter::InternalIterator;
use crate::key::{self, SeqNo, ValueKind};
use crate::memtable::Lookup;
use crate::sstable::{Table, TableIter, TableSummary};
use crate::stats::LevelStats;

pub const NUM_LEVELS: usize = 7;

/// Manifest-level description of one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMeta {
    pub number: u64,
    pub size: u64,
    pub entries: u64,
    /// Smallest and largest internal keys in the file.
    pub smallest: Vec<u8>,
    pub largest: Vec<u8>,
}

impl FileMeta {
    pub fn new(number: u64, s: TableSummary) -> Self {
        FileMeta { number, size: s.size, entries: s.entries, smallest: s.smallest, largest: s.largest }
    }

    pub fn smallest_user(&self) -> &[u8] {
        key::user_key(&self.smallest)
    }

    pub fn largest_user(&self) -> &[u8] {
        key::user_key(&self.largest)
    }

    pub fn contains_user(&self, k: &[u8]) -> bool {
        self.smallest_user() <= k && k <= self.largest_user()
    }

    pub fn overlaps(&self, lo: &[u8], hi: &[u8]) -> bool {
        self.smallest_user() <= hi && lo <= self.largest_user()
    }
}

/// A live table: metadata plus the open reader. Deletes its file on drop once obsolete.
pub struct TableFile {
    pub meta: FileMeta,
    pub table: Arc<Table>,
    path: PathBuf,
    obsolete: AtomicBool,
}

impl TableFile {
    pub fn new(meta: FileMeta, table: Table, path: PathBuf) -> Self {
        TableFile { meta, table: Arc::new(table), path, obsolete: AtomicBool::new(false) }
    }

    fn mark_obsolete(&self) {
        self.obsolete.store(true, Ordering::Release);
    }
}

impl Drop for TableFile {
    fn drop(&mut self) {
        if self.obsolete.load(Ordering::Acquire) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// A change to the version set, persisted as one manifest record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VersionEdit {
    /// WALs numbered below this are fully reflected in tables and can be discarded.
    pub log_number: Option<u64>,
    pub next_file_number: Option<u64>,
    pub last_sequence: Option<SeqNo>,
    pub deleted: Vec<(usize, u64)>,
    pub added: Vec<(usize, FileMeta)>,
}

const TAG_LOG_NUMBER: u8 = 1;
const TAG_NEXT_FILE: u8 = 2;
const TAG_LAST_SEQ: u8 = 3;
const TAG_DELETED: u8 = 4;
const TAG_ADDED: u8 = 5;

impl VersionEdit {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        if let Some(n) = self.log_number {
            b.push(TAG_LOG_NUMBER);
            put_varint(&mut b, n);
        }
        if let Some(n) = self.next_file_number {
            b.push(TAG_NEXT_FILE);
            put_varint(&mut b, n);
        }
        if let Some(n) = self.last_sequence {
            b.push(TAG_LAST_SEQ);
            put_varint(&mut b, n);
        }
        for (level, number) in &self.deleted {
            b.push(TAG_DELETED);
            put_varint(&mut b, *level as u64);
            put_varint(&mut b, *number);
        }
        for (level, f) in &self.added {
            b.push(TAG_ADDED);
            put_varint(&mut b, *level as u64);
            put_varint(&mut b, f.number);
            put_varint(&mut b, f.size);
            put_varint(&mut b, f.entries);
            put_length_prefixed(&mut b, &f.smallest);
            put_length_prefixed(&mut b, &f.largest);
        }
        b
    }

    pub fn decode(buf: &[u8]) -> Result<Self> {
        let mut d = Decoder::new(buf, "version edit");
        let mut e = VersionEdit::default();
        let level = |d: &mut Decoder| -> Result<usize> {
            let l = d.varint()? as usize;
            if l >= NUM_LEVELS {
                return Err(Error::corruption(format!("version edit: level {l} out of range")));
            }
            Ok(l)
        };
        let ikey = |d: &mut Decoder| -> Result<Vec<u8>> {
            let k = d.length_prefixed()?;
            if k.len() < key::TRAILER_LEN {
                return Err(Error::corruption("version edit: short internal key"));
            }
            Ok(k.to_vec())
        };
        while !d.is_empty() {
            match d.u8()? {
                TAG_LOG_NUMBER => e.log_number = Some(d.varint()?),
                TAG_NEXT_FILE => e.next_file_number = Some(d.varint()?),
                TAG_LAST_SEQ => e.last_sequence = Some(d.varint()?),
                TAG_DELETED => {
                    let l = level(&mut d)?;
                    e.deleted.push((l, d.varint()?));
                }
                TAG_ADDED => {
                    let l = level(&mut d)?;
                    let number = d.varint()?;
                    let size = d.varint()?;
                    let entries = d.varint()?;
                    let smallest = ikey(&mut d)?;
                    let largest = ikey(&mut d)?;
                    e.added.push((l, FileMeta { number, size, entries, smallest, largest }));
                }
                t => return Err(Error::corruption(format!("version edit: unknown tag {t}"))),
            }
        }
        Ok(e)
    }
}

/// Metadata-only levels, used while replaying the manifest (no files opened yet).
pub type LevelsMeta = Vec<Vec<FileMeta>>;

pub fn apply_meta(levels: &mut LevelsMeta, edit: &VersionEdit) -> Result<()> {
    for (l, n) in &edit.deleted {
        let before = levels[*l].len();
        levels[*l].retain(|f| f.number != *n);
        if levels[*l].len() == before {
            return Err(Error::corruption(format!("manifest deletes unknown file {n} at L{l}")));
        }
    }
    for (l, f) in &edit.added {
        levels[*l].push(f.clone());
    }
    Ok(())
}

fn sort_level(level: usize, files: &mut [Arc<TableFile>]) {
    if level == 0 {
        // Newest first: a later flush holds newer data for overlapping keys.
        files.sort_by_key(|f| std::cmp::Reverse(f.meta.number));
    } else {
        files.sort_by(|a, b| key::compare(&a.meta.smallest, &b.meta.smallest));
    }
}

#[derive(Default)]
pub struct Version {
    pub levels: [Vec<Arc<TableFile>>; NUM_LEVELS],
}

impl Version {
    /// Builds a version from manifest metadata, opening (and validating) every table.
    pub fn open(
        meta: &LevelsMeta,
        mut open: impl FnMut(&FileMeta) -> Result<Arc<TableFile>>,
    ) -> Result<Version> {
        let mut v = Version::default();
        for (l, files) in meta.iter().enumerate() {
            for f in files {
                v.levels[l].push(open(f)?);
            }
            sort_level(l, &mut v.levels[l]);
        }
        Ok(v)
    }

    /// Returns the version that results from applying `edit`. Tables it adds must be supplied in
    /// `opened`, except files that merely move between levels. Removed files are marked obsolete:
    /// call this only once the edit is durable in the manifest.
    pub fn apply(&self, edit: &VersionEdit, opened: &HashMap<u64, Arc<TableFile>>) -> Result<Version> {
        let mut levels = self.levels.clone();
        let mut removed: HashMap<u64, Arc<TableFile>> = HashMap::new();
        for (l, n) in &edit.deleted {
            let pos = levels[*l]
                .iter()
                .position(|f| f.meta.number == *n)
                .ok_or_else(|| Error::corruption(format!("edit deletes unknown file {n} at L{l}")))?;
            removed.insert(*n, levels[*l].remove(pos));
        }
        for (l, meta) in &edit.added {
            let file = removed
                .remove(&meta.number)
                .or_else(|| opened.get(&meta.number).cloned())
                .ok_or_else(|| Error::corruption(format!("edit adds unopened file {}", meta.number)))?;
            levels[*l].push(file);
        }
        for (l, files) in levels.iter_mut().enumerate() {
            sort_level(l, files);
        }
        for f in removed.values() {
            f.mark_obsolete();
        }
        Ok(Version { levels })
    }

    /// Full description of this version, used as the first record of a new manifest.
    pub fn snapshot_edit(&self) -> VersionEdit {
        let mut e = VersionEdit::default();
        for (l, files) in self.levels.iter().enumerate() {
            for f in files {
                e.added.push((l, f.meta.clone()));
            }
        }
        e
    }

    /// Newest version of `user_key` visible at `seq`, searching L0 newest-first and then one
    /// candidate file per deeper level (their files do not overlap).
    pub fn get(&self, user_key: &[u8], seq: SeqNo) -> Result<Option<Lookup>> {
        let target = key::seek_key(user_key, seq);
        let found = |hit: Option<(Vec<u8>, Vec<u8>)>| {
            hit.map(|(k, v)| {
                if key::parse(&k).2 == ValueKind::Delete as u8 { Lookup::Deleted } else { Lookup::Value(v) }
            })
        };
        for f in &self.levels[0] {
            if f.meta.contains_user(user_key)
                && let Some(l) = found(f.table.get(&target)?)
            {
                return Ok(Some(l));
            }
        }
        for files in &self.levels[1..] {
            let i = files.partition_point(|f| f.meta.largest_user() < user_key);
            if let Some(f) = files.get(i)
                && f.meta.smallest_user() <= user_key
                && let Some(l) = found(f.table.get(&target)?)
            {
                return Ok(Some(l));
            }
        }
        Ok(None)
    }

    /// One iterator per L0 file plus one concatenating iterator per deeper level.
    pub fn iterators(&self) -> Vec<Box<dyn InternalIterator>> {
        let mut v: Vec<Box<dyn InternalIterator>> = Vec::new();
        for f in &self.levels[0] {
            v.push(Box::new(f.table.iter()));
        }
        for files in &self.levels[1..] {
            if !files.is_empty() {
                v.push(Box::new(LevelIter::new(files.clone())));
            }
        }
        v
    }

    pub fn overlapping(&self, level: usize, lo: &[u8], hi: &[u8]) -> Vec<Arc<TableFile>> {
        self.levels[level].iter().filter(|f| f.meta.overlaps(lo, hi)).cloned().collect()
    }

    /// `true` if no level deeper than `level` can contain `user_key`, so a tombstone for it
    /// written to `level` has nothing left to shadow.
    pub fn is_base_level_for_key(&self, level: usize, user_key: &[u8]) -> bool {
        self.levels[level + 1..].iter().all(|files| {
            let i = files.partition_point(|f| f.meta.largest_user() < user_key);
            files.get(i).is_none_or(|f| f.meta.smallest_user() > user_key)
        })
    }

    pub fn level_bytes(&self, level: usize) -> u64 {
        self.levels[level].iter().map(|f| f.meta.size).sum()
    }

    pub fn level_stats(&self) -> Vec<LevelStats> {
        self.levels
            .iter()
            .enumerate()
            .map(|(l, files)| LevelStats { files: files.len(), bytes: self.level_bytes(l) })
            .collect()
    }
}

/// Concatenates the non-overlapping, sorted files of one level, opening one table at a time.
pub struct LevelIter {
    files: Vec<Arc<TableFile>>,
    idx: usize,
    cur: Option<TableIter>,
}

impl LevelIter {
    pub fn new(files: Vec<Arc<TableFile>>) -> Self {
        LevelIter { files, idx: 0, cur: None }
    }

    fn open(&mut self) {
        self.cur = self.files.get(self.idx).map(|f| f.table.iter());
    }

    fn skip_exhausted(&mut self) -> Result<()> {
        while self.cur.as_ref().is_some_and(|c| !c.valid()) {
            self.idx += 1;
            self.open();
            if let Some(c) = &mut self.cur {
                c.seek_to_first()?;
            }
        }
        Ok(())
    }
}

impl InternalIterator for LevelIter {
    fn valid(&self) -> bool {
        self.cur.as_ref().is_some_and(|c| c.valid())
    }

    fn seek_to_first(&mut self) -> Result<()> {
        self.idx = 0;
        self.open();
        if let Some(c) = &mut self.cur {
            c.seek_to_first()?;
        }
        self.skip_exhausted()
    }

    fn seek(&mut self, target: &[u8]) -> Result<()> {
        self.idx = self.files.partition_point(|f| key::compare(&f.meta.largest, target).is_lt());
        self.open();
        if let Some(c) = &mut self.cur {
            c.seek(target)?;
        }
        self.skip_exhausted()
    }

    fn next(&mut self) -> Result<()> {
        if let Some(c) = &mut self.cur {
            c.next()?;
        }
        self.skip_exhausted()
    }

    fn key(&self) -> &[u8] {
        self.cur.as_ref().expect("valid").key()
    }

    fn value(&self) -> &[u8] {
        self.cur.as_ref().expect("valid").value()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edit_roundtrip() {
        let e = VersionEdit {
            log_number: Some(7),
            next_file_number: Some(12),
            last_sequence: Some(99),
            deleted: vec![(1, 4), (2, 5)],
            added: vec![(
                2,
                FileMeta {
                    number: 11,
                    size: 1234,
                    entries: 10,
                    smallest: key::make_internal_key(b"a", 1, 1),
                    largest: key::make_internal_key(b"z", 2, 0),
                },
            )],
        };
        assert_eq!(VersionEdit::decode(&e.encode()).unwrap(), e);
        assert!(VersionEdit::decode(&[9]).is_err());
        assert!(VersionEdit::decode(&[TAG_DELETED, 50, 1]).is_err());
    }
}
