//! Immutable sorted string tables.
//!
//! ```text
//! table  := data_block* | filter_block | index_block | footer
//! block  := contents | crc32(contents): u32 LE           (every block carries its own checksum)
//! index  := block whose entries map last_key_of_data_block -> varint offset | varint size
//! footer := filter_off u64 | filter_len u64 | index_off u64 | index_len u64
//!         | entries u64 | format_version u32 | crc32(previous 44 bytes) u32 | magic u64
//! ```
//!
//! The footer is fixed-size (56 bytes) so a reader finds it at `file_len - 56`, verifies the magic
//! and checksum, then loads the index and bloom filter into memory. Data blocks are read on
//! demand through the shared block cache.

pub mod block;
pub mod bloom;
pub mod cache;

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::coding::{Decoder, put_u32, put_u64, put_varint, read_u32, read_u64};
use crate::error::{Error, Result};
use crate::files;
use crate::iter::InternalIterator;
use crate::key;
use crate::options::{FaultPoint, Options};
use crate::stats::{self, Stats};
use block::{Block, BlockBuilder, BlockIter};
use cache::BlockCache;

pub const FOOTER_LEN: usize = 56;
pub const MAGIC: u64 = u64::from_le_bytes(*b"STRATA01");
pub const FORMAT_VERSION: u32 = 1;
const BLOCK_TRAILER: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockHandle {
    pub offset: u64,
    pub size: u64,
}

impl BlockHandle {
    fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(10);
        put_varint(&mut v, self.offset);
        put_varint(&mut v, self.size);
        v
    }

    fn decode(buf: &[u8]) -> Result<Self> {
        let mut d = Decoder::new(buf, "block handle");
        Ok(BlockHandle { offset: d.varint()?, size: d.varint()? })
    }
}

/// What a finished table contains; recorded in the manifest.
#[derive(Debug, Clone)]
pub struct TableSummary {
    pub size: u64,
    pub entries: u64,
    pub smallest: Vec<u8>,
    pub largest: Vec<u8>,
}

/// Streams sorted entries into a new table file.
pub struct TableBuilder {
    file: BufWriter<File>,
    path: PathBuf,
    offset: u64,
    data: BlockBuilder,
    index: BlockBuilder,
    hashes: Vec<u64>,
    last_user_key: Vec<u8>,
    smallest: Option<Vec<u8>>,
    entries: u64,
    block_size: usize,
    bits_per_key: usize,
    opts: Options,
    blocks_written: u64,
}

impl TableBuilder {
    pub fn create(path: &Path, opts: &Options) -> Result<Self> {
        let file = std::fs::OpenOptions::new().write(true).create_new(true).open(path)?;
        Ok(TableBuilder {
            file: BufWriter::with_capacity(64 << 10, file),
            path: path.to_path_buf(),
            offset: 0,
            data: BlockBuilder::new(opts.block_restart_interval),
            index: BlockBuilder::new(1),
            hashes: Vec::new(),
            last_user_key: Vec::new(),
            smallest: None,
            entries: 0,
            block_size: opts.block_size,
            bits_per_key: opts.bloom_bits_per_key,
            opts: opts.clone(),
            blocks_written: 0,
        })
    }

    /// Entries must arrive in strictly increasing internal-key order.
    pub fn add(&mut self, ikey: &[u8], value: &[u8]) -> Result<()> {
        if self.smallest.is_none() {
            self.smallest = Some(ikey.to_vec());
        }
        let ukey = key::user_key(ikey);
        if self.entries == 0 || ukey != self.last_user_key.as_slice() {
            self.hashes.push(bloom::hash(ukey));
            self.last_user_key.clear();
            self.last_user_key.extend_from_slice(ukey);
        }
        self.data.add(ikey, value);
        self.entries += 1;
        if self.data.estimated_size() >= self.block_size {
            self.flush_data_block()?;
        }
        Ok(())
    }

    /// Bytes written so far plus the pending block.
    pub fn estimated_size(&self) -> u64 {
        self.offset + self.data.estimated_size() as u64
    }

    fn write_block(&mut self, contents: &[u8]) -> Result<BlockHandle> {
        let handle = BlockHandle { offset: self.offset, size: contents.len() as u64 };
        self.file.write_all(contents)?;
        self.file.write_all(&crc32fast::hash(contents).to_le_bytes())?;
        self.offset += (contents.len() + BLOCK_TRAILER) as u64;
        Ok(handle)
    }

    fn flush_data_block(&mut self) -> Result<()> {
        if self.data.is_empty() {
            return Ok(());
        }
        let last_key = self.data.last_key().to_vec();
        let contents = self.data.finish();
        let handle = self.write_block(&contents)?;
        self.index.add(&last_key, &handle.encode());
        self.blocks_written += 1;
        if self.blocks_written == 1 {
            self.file.flush()?;
            self.opts.fault(FaultPoint::TableWrite)?;
        }
        Ok(())
    }

    /// Writes filter, index and footer, then fsyncs the file.
    pub fn finish(mut self) -> Result<TableSummary> {
        let largest = self.data.last_key().to_vec();
        self.flush_data_block()?;
        let largest = if largest.is_empty() { self.last_index_key() } else { largest };
        let filter =
            if self.bits_per_key > 0 { bloom::build(&self.hashes, self.bits_per_key) } else { Vec::new() };
        let filter_handle = self.write_block(&filter)?;
        let index = self.index.finish();
        let index_handle = self.write_block(&index)?;

        let mut footer = Vec::with_capacity(FOOTER_LEN);
        put_u64(&mut footer, filter_handle.offset);
        put_u64(&mut footer, filter_handle.size);
        put_u64(&mut footer, index_handle.offset);
        put_u64(&mut footer, index_handle.size);
        put_u64(&mut footer, self.entries);
        put_u32(&mut footer, FORMAT_VERSION);
        let footer_crc = crc32fast::hash(&footer);
        put_u32(&mut footer, footer_crc);
        put_u64(&mut footer, MAGIC);
        self.file.write_all(&footer)?;
        self.offset += FOOTER_LEN as u64;
        self.file.flush()?;
        self.file.get_ref().sync_all()?;
        Ok(TableSummary {
            size: self.offset,
            entries: self.entries,
            smallest: self.smallest.unwrap_or_default(),
            largest,
        })
    }

    fn last_index_key(&self) -> Vec<u8> {
        self.index.last_key().to_vec()
    }

    /// Abandons the table and removes the partial file.
    pub fn abandon(self) {
        let path = self.path.clone();
        drop(self);
        let _ = std::fs::remove_file(path);
    }
}

/// An open, validated table.
pub struct Table {
    number: u64,
    file: File,
    file_size: u64,
    index: Arc<Block>,
    filter: Box<[u8]>,
    cache: Arc<BlockCache>,
    stats: Arc<Stats>,
}

impl Table {
    pub(crate) fn open(dir: &Path, number: u64, cache: Arc<BlockCache>, stats: Arc<Stats>) -> Result<Self> {
        let path = files::table_path(dir, number);
        let file = File::open(&path)?;
        let file_size = file.metadata()?.len();
        let ctx = |m: &str| Error::corruption(format!("table {number}: {m}"));
        if file_size < FOOTER_LEN as u64 {
            return Err(ctx("file shorter than footer"));
        }
        let mut footer = [0u8; FOOTER_LEN];
        files::read_exact_at(&file, &mut footer, file_size - FOOTER_LEN as u64)?;
        if read_u64(&footer[48..]) != MAGIC {
            return Err(ctx("bad magic (truncated or not a table)"));
        }
        if crc32fast::hash(&footer[..44]) != read_u32(&footer[44..]) {
            return Err(ctx("footer checksum mismatch"));
        }
        if read_u32(&footer[40..]) != FORMAT_VERSION {
            return Err(ctx("unsupported format version"));
        }
        let filter_h = BlockHandle { offset: read_u64(&footer), size: read_u64(&footer[8..]) };
        let index_h = BlockHandle { offset: read_u64(&footer[16..]), size: read_u64(&footer[24..]) };
        let filter = read_block(&file, file_size, number, filter_h)?.into_boxed_slice();
        let index = Arc::new(Block::new(read_block(&file, file_size, number, index_h)?)?);
        Ok(Table { number, file, file_size, index, filter, cache, stats })
    }

    fn data_block(&self, h: BlockHandle) -> Result<Arc<Block>> {
        if let Some(b) = self.cache.get((self.number, h.offset)) {
            stats::add(&self.stats.block_cache_hits, 1);
            return Ok(b);
        }
        stats::add(&self.stats.block_reads, 1);
        let raw = read_block(&self.file, self.file_size, self.number, h)?;
        let block = Arc::new(Block::new(raw)?);
        self.cache.insert((self.number, h.offset), block.clone());
        Ok(block)
    }

    pub fn may_contain(&self, user_key: &[u8]) -> bool {
        bloom::may_contain(&self.filter, bloom::hash(user_key))
    }

    /// First entry `>= target` if it has the same user key as `target`.
    pub fn get(&self, target: &[u8]) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let ukey = key::user_key(target);
        stats::add(&self.stats.tables_probed, 1);
        if !self.may_contain(ukey) {
            stats::add(&self.stats.bloom_negatives, 1);
            return Ok(None);
        }
        let mut index = BlockIter::new(self.index.clone());
        index.seek(target)?;
        if !index.valid() {
            return Ok(None);
        }
        let block = self.data_block(BlockHandle::decode(index.value())?)?;
        let mut it = BlockIter::new(block);
        it.seek(target)?;
        if it.valid() && key::user_key(it.key()) == ukey {
            return Ok(Some((it.key().to_vec(), it.value().to_vec())));
        }
        Ok(None)
    }

    pub fn iter(self: &Arc<Self>) -> TableIter {
        TableIter { table: self.clone(), index: BlockIter::new(self.index.clone()), data: None }
    }
}

/// Reads one block and verifies its checksum.
fn read_block(file: &File, file_size: u64, number: u64, h: BlockHandle) -> Result<Vec<u8>> {
    let end = h.offset.checked_add(h.size).and_then(|e| e.checked_add(BLOCK_TRAILER as u64));
    if end.is_none_or(|e| e > file_size - FOOTER_LEN as u64) {
        return Err(Error::corruption(format!("table {number}: block handle {h:?} out of bounds")));
    }
    let mut buf = vec![0u8; (h.size as usize) + BLOCK_TRAILER];
    files::read_exact_at(file, &mut buf, h.offset)?;
    let stored = read_u32(&buf[h.size as usize..]);
    buf.truncate(h.size as usize);
    if crc32fast::hash(&buf) != stored {
        return Err(Error::corruption(format!(
            "table {number}: checksum mismatch in block at offset {}",
            h.offset
        )));
    }
    Ok(buf)
}

/// Two-level iterator: index block → data block.
pub struct TableIter {
    table: Arc<Table>,
    index: BlockIter,
    data: Option<BlockIter>,
}

impl TableIter {
    fn load_block(&mut self) -> Result<()> {
        self.data = if self.index.valid() {
            let h = BlockHandle::decode(self.index.value())?;
            Some(BlockIter::new(self.table.data_block(h)?))
        } else {
            None
        };
        Ok(())
    }

    fn skip_exhausted_blocks(&mut self) -> Result<()> {
        while self.data.as_ref().is_some_and(|d| !d.valid()) {
            self.index.next()?;
            self.load_block()?;
            if let Some(d) = &mut self.data {
                d.seek_to_first()?;
            }
        }
        Ok(())
    }
}

impl InternalIterator for TableIter {
    fn valid(&self) -> bool {
        self.data.as_ref().is_some_and(|d| d.valid())
    }

    fn seek_to_first(&mut self) -> Result<()> {
        self.index.seek_to_first()?;
        self.load_block()?;
        if let Some(d) = &mut self.data {
            d.seek_to_first()?;
        }
        self.skip_exhausted_blocks()
    }

    fn seek(&mut self, target: &[u8]) -> Result<()> {
        self.index.seek(target)?;
        self.load_block()?;
        if let Some(d) = &mut self.data {
            d.seek(target)?;
        }
        self.skip_exhausted_blocks()
    }

    fn next(&mut self) -> Result<()> {
        if let Some(d) = &mut self.data {
            d.next()?;
        }
        self.skip_exhausted_blocks()
    }

    fn key(&self) -> &[u8] {
        self.data.as_ref().expect("valid").key()
    }

    fn value(&self) -> &[u8] {
        self.data.as_ref().expect("valid").value()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::{ValueKind, make_internal_key, seek_key};

    fn write_table(dir: &Path, n: u32) -> TableSummary {
        let opts = Options { block_size: 128, ..Options::default() };
        let mut b = TableBuilder::create(&files::table_path(dir, 1), &opts).unwrap();
        for i in 0..n {
            let k = make_internal_key(format!("key{i:05}").as_bytes(), 10, ValueKind::Put as u8);
            b.add(&k, format!("value{i}").as_bytes()).unwrap();
        }
        b.finish().unwrap()
    }

    fn open(dir: &Path) -> Result<Arc<Table>> {
        Table::open(dir, 1, Arc::new(BlockCache::new(1 << 20)), Arc::default()).map(Arc::new)
    }

    #[test]
    fn write_read_iterate() {
        let dir = tempfile::tempdir().unwrap();
        let s = write_table(dir.path(), 2000);
        assert_eq!(s.entries, 2000);
        assert_eq!(key::user_key(&s.largest), b"key01999");
        let t = open(dir.path()).unwrap();
        let (k, v) = t.get(&seek_key(b"key01234", 99)).unwrap().unwrap();
        assert_eq!((key::user_key(&k), v.as_slice()), (&b"key01234"[..], &b"value1234"[..]));
        assert!(t.get(&seek_key(b"key01234", 5)).unwrap().is_none(), "seq 10 not visible at 5");
        assert!(t.get(&seek_key(b"nope", 99)).unwrap().is_none());
        let mut it = t.iter();
        it.seek_to_first().unwrap();
        let mut n = 0;
        while it.valid() {
            n += 1;
            it.next().unwrap();
        }
        assert_eq!(n, 2000);
        it.seek(&seek_key(b"key00500", 99)).unwrap();
        assert_eq!(it.value(), b"value500");
    }

    #[test]
    fn truncated_or_corrupt_tables_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        write_table(dir.path(), 500);
        let path = files::table_path(dir.path(), 1);
        let pristine = std::fs::read(&path).unwrap();

        std::fs::write(&path, &pristine[..pristine.len() - 1]).unwrap();
        assert!(open(dir.path()).err().expect("truncated table must not open").is_corruption());

        let mut bad = pristine.clone();
        bad[10] ^= 0xff; // inside the first data block
        std::fs::write(&path, &bad).unwrap();
        let t = open(dir.path()).unwrap();
        assert!(t.get(&seek_key(b"key00000", 99)).unwrap_err().is_corruption());
        let mut it = t.iter();
        assert!(it.seek_to_first().unwrap_err().is_corruption());
    }
}
