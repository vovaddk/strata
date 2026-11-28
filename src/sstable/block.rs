//! Data/index block format (prefix-compressed, LevelDB style).
//!
//! ```text
//! block   := entry* | restart: u32 LE * num_restarts | num_restarts: u32 LE
//! entry   := varint shared | varint unshared | varint value_len | key[shared..] | value
//! ```
//!
//! Each key is stored as the number of bytes it shares with the previous key plus the differing
//! suffix. Every `restart_interval` entries the sharing resets (`shared == 0`) and the entry's
//! offset is recorded in the restart array, so a seek can binary-search restart points and then
//! scan at most `restart_interval` entries linearly.

use std::sync::Arc;

use crate::coding::{common_prefix_len, get_varint, put_u32, put_varint, read_u32};
use crate::error::{Error, Result};
use crate::key::{self, TRAILER_LEN};

pub struct BlockBuilder {
    buf: Vec<u8>,
    restarts: Vec<u32>,
    counter: usize,
    restart_interval: usize,
    last_key: Vec<u8>,
    entries: usize,
}

impl BlockBuilder {
    pub fn new(restart_interval: usize) -> Self {
        BlockBuilder {
            buf: Vec::new(),
            restarts: vec![0],
            counter: 0,
            restart_interval,
            last_key: Vec::new(),
            entries: 0,
        }
    }

    /// Keys must be added in strictly increasing internal-key order.
    pub fn add(&mut self, key: &[u8], value: &[u8]) {
        debug_assert!(self.entries == 0 || key::compare(&self.last_key, key).is_lt());
        let shared = if self.counter < self.restart_interval {
            common_prefix_len(&self.last_key, key)
        } else {
            self.restarts.push(self.buf.len() as u32);
            self.counter = 0;
            0
        };
        put_varint(&mut self.buf, shared as u64);
        put_varint(&mut self.buf, (key.len() - shared) as u64);
        put_varint(&mut self.buf, value.len() as u64);
        self.buf.extend_from_slice(&key[shared..]);
        self.buf.extend_from_slice(value);
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        self.counter += 1;
        self.entries += 1;
    }

    pub fn estimated_size(&self) -> usize {
        self.buf.len() + self.restarts.len() * 4 + 4
    }

    pub fn is_empty(&self) -> bool {
        self.entries == 0
    }

    pub fn last_key(&self) -> &[u8] {
        &self.last_key
    }

    /// Returns the encoded block and resets the builder.
    pub fn finish(&mut self) -> Vec<u8> {
        let mut out = std::mem::take(&mut self.buf);
        for r in &self.restarts {
            put_u32(&mut out, *r);
        }
        put_u32(&mut out, self.restarts.len() as u32);
        self.restarts = vec![0];
        self.counter = 0;
        self.last_key.clear();
        self.entries = 0;
        out
    }
}

/// A decoded (validated header) block.
pub struct Block {
    data: Box<[u8]>,
    restarts_offset: usize,
    num_restarts: usize,
}

impl Block {
    pub fn new(data: Vec<u8>) -> Result<Self> {
        let bad = || Error::corruption("block: bad restart array");
        if data.len() < 4 {
            return Err(bad());
        }
        let num_restarts = read_u32(&data[data.len() - 4..]) as usize;
        let restarts_offset =
            num_restarts.checked_mul(4).and_then(|n| data.len().checked_sub(4 + n)).ok_or_else(bad)?;
        if num_restarts == 0 {
            return Err(bad());
        }
        Ok(Block { data: data.into_boxed_slice(), restarts_offset, num_restarts })
    }

    pub fn size(&self) -> usize {
        self.data.len()
    }

    fn restart(&self, i: usize) -> usize {
        read_u32(&self.data[self.restarts_offset + 4 * i..]) as usize
    }
}

/// Decoded entry header: `(shared, unshared, value_len, offset of key suffix)`.
fn decode_entry(data: &[u8], offset: usize, limit: usize) -> Result<(usize, usize, usize, usize)> {
    let bad = || Error::corruption(format!("block: bad entry at offset {offset}"));
    let mut p = offset;
    let mut field = || -> Result<usize> {
        let (v, n) = get_varint(data.get(p..limit).ok_or_else(bad)?).ok_or_else(bad)?;
        p += n;
        usize::try_from(v).map_err(|_| bad())
    };
    let shared = field()?;
    let unshared = field()?;
    let vlen = field()?;
    let end = p.checked_add(unshared).and_then(|e| e.checked_add(vlen)).ok_or_else(bad)?;
    if end > limit {
        return Err(bad());
    }
    Ok((shared, unshared, vlen, p))
}

/// Iterator over one block.
pub struct BlockIter {
    block: Arc<Block>,
    next_offset: usize,
    key: Vec<u8>,
    value: (usize, usize),
    valid: bool,
}

impl BlockIter {
    pub fn new(block: Arc<Block>) -> Self {
        BlockIter { block, next_offset: 0, key: Vec::new(), value: (0, 0), valid: false }
    }

    pub fn valid(&self) -> bool {
        self.valid
    }

    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub fn value(&self) -> &[u8] {
        &self.block.data[self.value.0..self.value.1]
    }

    /// Decodes the entry at `next_offset` on top of the current key.
    pub fn next(&mut self) -> Result<()> {
        let limit = self.block.restarts_offset;
        if self.next_offset >= limit {
            self.valid = false;
            return Ok(());
        }
        let (shared, unshared, vlen, p) = decode_entry(&self.block.data, self.next_offset, limit)?;
        if shared > self.key.len() || shared + unshared < TRAILER_LEN {
            self.valid = false;
            return Err(Error::corruption(format!("block: bad key at offset {}", self.next_offset)));
        }
        self.key.truncate(shared);
        self.key.extend_from_slice(&self.block.data[p..p + unshared]);
        self.value = (p + unshared, p + unshared + vlen);
        self.next_offset = p + unshared + vlen;
        self.valid = true;
        Ok(())
    }

    fn seek_to_restart(&mut self, i: usize) {
        self.key.clear();
        self.next_offset = self.block.restart(i);
        self.valid = false;
    }

    pub fn seek_to_first(&mut self) -> Result<()> {
        self.seek_to_restart(0);
        self.next()
    }

    /// Positions at the first entry `>= target` (internal-key order).
    pub fn seek(&mut self, target: &[u8]) -> Result<()> {
        // Find the last restart point whose key is < target.
        let (mut lo, mut hi) = (0usize, self.block.num_restarts - 1);
        while lo < hi {
            let mid = (lo + hi).div_ceil(2);
            self.seek_to_restart(mid);
            self.next()?;
            if !self.valid {
                return Err(Error::corruption("block: restart point past end"));
            }
            if key::compare(&self.key, target).is_lt() {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        self.seek_to_restart(lo);
        loop {
            self.next()?;
            if !self.valid || key::compare(&self.key, target).is_ge() {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::make_internal_key;

    fn build(n: usize, interval: usize) -> Arc<Block> {
        let mut b = BlockBuilder::new(interval);
        for i in 0..n {
            b.add(&make_internal_key(format!("key{i:04}").as_bytes(), 1, 1), format!("v{i}").as_bytes());
        }
        Arc::new(Block::new(b.finish()).unwrap())
    }

    #[test]
    fn iterate_and_seek() {
        for interval in [1, 3, 16] {
            let block = build(100, interval);
            let mut it = BlockIter::new(block.clone());
            it.seek_to_first().unwrap();
            let mut n = 0;
            while it.valid() {
                assert_eq!(it.value(), format!("v{n}").as_bytes());
                it.next().unwrap();
                n += 1;
            }
            assert_eq!(n, 100);
            for i in [0usize, 1, 2, 15, 16, 17, 50, 99] {
                it.seek(&key::seek_key(format!("key{i:04}").as_bytes(), 9)).unwrap();
                assert!(it.valid());
                assert_eq!(it.value(), format!("v{i}").as_bytes());
            }
            // Between keys and past the end.
            it.seek(&key::seek_key(b"key0050a", 9)).unwrap();
            assert_eq!(it.value(), b"v51");
            it.seek(&key::seek_key(b"zzz", 9)).unwrap();
            assert!(!it.valid());
            it.seek(&key::seek_key(b"", 9)).unwrap();
            assert_eq!(it.value(), b"v0");
        }
    }

    #[test]
    fn garbage_is_rejected_not_panicking() {
        assert!(Block::new(vec![1, 2]).is_err());
        assert!(Block::new(vec![0xff, 0xff, 0xff, 0x0f]).is_err());
        let mut raw = BlockBuilder::new(4);
        raw.add(&make_internal_key(b"abc", 1, 1), b"v");
        let mut data = raw.finish();
        data[1] = 200; // unshared length far beyond the block
        let mut it = BlockIter::new(Arc::new(Block::new(data).unwrap()));
        assert!(it.seek_to_first().is_err());
    }
}
