//! Atomic write batches. A batch is also exactly the payload of one WAL record:
//!
//! ```text
//! batch := first_seq: u64 LE | count: u32 LE | op*
//! op    := kind: u8 | varint key_len | key | (kind == Put: varint value_len | value)
//! ```
//!
//! The ops of a batch get consecutive sequence numbers starting at `first_seq`. Because the whole
//! batch is a single checksummed WAL record, recovery applies either all of it or none of it.

use crate::coding::{Decoder, put_length_prefixed, read_u32, read_u64};
use crate::error::{Error, Result};
use crate::key::{SeqNo, ValueKind};

const HEADER: usize = 12;

/// A group of puts and deletes applied atomically by [`Db::write`](crate::Db::write).
#[derive(Clone)]
pub struct WriteBatch {
    rep: Vec<u8>,
    count: u32,
}

impl Default for WriteBatch {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for WriteBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteBatch").field("ops", &self.count).field("bytes", &self.rep.len()).finish()
    }
}

impl WriteBatch {
    pub fn new() -> Self {
        WriteBatch { rep: vec![0; HEADER], count: 0 }
    }

    /// Sets `key` to `value`. Later ops on the same key in the same batch win.
    pub fn put(&mut self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> &mut Self {
        self.rep.push(ValueKind::Put as u8);
        put_length_prefixed(&mut self.rep, key.as_ref());
        put_length_prefixed(&mut self.rep, value.as_ref());
        self.count += 1;
        self
    }

    /// Deletes `key` (writes a tombstone).
    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> &mut Self {
        self.rep.push(ValueKind::Delete as u8);
        put_length_prefixed(&mut self.rep, key.as_ref());
        self.count += 1;
        self
    }

    /// Number of operations.
    pub fn len(&self) -> usize {
        self.count as usize
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn clear(&mut self) {
        self.rep.truncate(HEADER);
        self.count = 0;
    }

    /// Encoded size in bytes (what the WAL record payload will be).
    pub fn encoded_len(&self) -> usize {
        self.rep.len()
    }

    /// Stamps the first sequence number and returns the encoded record payload.
    pub(crate) fn encode_with_seq(&mut self, first_seq: SeqNo) -> &[u8] {
        self.rep[..8].copy_from_slice(&first_seq.to_le_bytes());
        self.rep[8..12].copy_from_slice(&self.count.to_le_bytes());
        &self.rep
    }

    /// Iterates the ops of this (unencoded) batch.
    pub(crate) fn ops(&self) -> BatchOps<'_> {
        BatchOps { d: Decoder::new(&self.rep[HEADER..], "write batch"), left: self.count }
    }
}

/// One decoded batch operation.
pub(crate) struct BatchOp<'a> {
    pub kind: ValueKind,
    pub key: &'a [u8],
    pub value: &'a [u8],
}

pub(crate) struct BatchOps<'a> {
    d: Decoder<'a>,
    left: u32,
}

impl<'a> Iterator for BatchOps<'a> {
    type Item = Result<BatchOp<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        Some(decode_op(&mut self.d))
    }
}

fn decode_op<'a>(d: &mut Decoder<'a>) -> Result<BatchOp<'a>> {
    let kind =
        ValueKind::from_u8(d.u8()?).ok_or_else(|| Error::corruption("write batch: unknown op kind"))?;
    let key = d.length_prefixed()?;
    let value = match kind {
        ValueKind::Put => d.length_prefixed()?,
        ValueKind::Delete => &[],
    };
    Ok(BatchOp { kind, key, value })
}

/// Decodes a WAL record payload into `(first_seq, ops)`, validating it completely before
/// returning so that a malformed record is rejected as a whole.
pub(crate) fn decode_record(payload: &[u8]) -> Result<(SeqNo, Vec<BatchOp<'_>>)> {
    if payload.len() < HEADER {
        return Err(Error::corruption("write batch: short header"));
    }
    let first_seq = read_u64(payload);
    let count = read_u32(&payload[8..]);
    let mut d = Decoder::new(&payload[HEADER..], "write batch");
    let mut ops = Vec::with_capacity(count.min(1 << 16) as usize);
    for _ in 0..count {
        ops.push(decode_op(&mut d)?);
    }
    if !d.is_empty() {
        return Err(Error::corruption("write batch: trailing bytes"));
    }
    Ok((first_seq, ops))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_decode() {
        let mut b = WriteBatch::new();
        b.put("a", "1").delete("b").put("", "");
        let payload = b.encode_with_seq(42).to_vec();
        let (seq, ops) = decode_record(&payload).unwrap();
        assert_eq!(seq, 42);
        let got: Vec<_> = ops.iter().map(|o| (o.kind, o.key, o.value)).collect();
        assert_eq!(
            got,
            vec![
                (ValueKind::Put, &b"a"[..], &b"1"[..]),
                (ValueKind::Delete, b"b", b""),
                (ValueKind::Put, b"", b""),
            ]
        );
        assert!(decode_record(&payload[..payload.len() - 1]).is_err());
    }
}
