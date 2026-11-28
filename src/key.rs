//! Internal keys.
//!
//! Every entry stored anywhere in the engine (memtable, SSTable) is keyed by an *internal key*:
//!
//! ```text
//! user_key bytes || trailer: u64 little-endian, trailer = (seqno << 8) | kind
//! ```
//!
//! Internal keys sort by user key ascending, then by trailer **descending**, so the newest
//! version of a user key comes first. A lookup "as of sequence S" seeks to
//! `user_key || (S << 8 | 0xff)` and the first entry it lands on with the same user key is the
//! newest version visible at S.

use std::cmp::Ordering;

/// Monotonic sequence number assigned to every write. 56 bits are usable.
pub type SeqNo = u64;

/// Largest representable sequence number.
pub const MAX_SEQ: SeqNo = (1 << 56) - 1;

pub const TRAILER_LEN: usize = 8;

/// Kind of an entry. Stored in the low byte of the trailer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ValueKind {
    /// A tombstone: the key is deleted as of this sequence number.
    Delete = 0,
    /// A regular value.
    Put = 1,
}

impl ValueKind {
    pub fn from_u8(b: u8) -> Option<Self> {
        match b {
            0 => Some(ValueKind::Delete),
            1 => Some(ValueKind::Put),
            _ => None,
        }
    }
}

/// Kind byte used in seek targets: larger than every real kind, so with the descending trailer
/// order a seek target sorts *before* all real entries of the same user key and sequence.
pub const SEEK_KIND: u8 = 0xff;

pub fn pack_trailer(seq: SeqNo, kind: u8) -> u64 {
    debug_assert!(seq <= MAX_SEQ);
    (seq << 8) | u64::from(kind)
}

pub fn make_internal_key(user_key: &[u8], seq: SeqNo, kind: u8) -> Vec<u8> {
    let mut k = Vec::with_capacity(user_key.len() + TRAILER_LEN);
    k.extend_from_slice(user_key);
    k.extend_from_slice(&pack_trailer(seq, kind).to_le_bytes());
    k
}

/// Seek target for "newest version of `user_key` visible at `seq`".
pub fn seek_key(user_key: &[u8], seq: SeqNo) -> Vec<u8> {
    make_internal_key(user_key, seq, SEEK_KIND)
}

/// Callers must only pass validated internal keys (length >= 8).
pub fn user_key(ikey: &[u8]) -> &[u8] {
    &ikey[..ikey.len() - TRAILER_LEN]
}

pub fn trailer(ikey: &[u8]) -> u64 {
    crate::coding::read_u64(&ikey[ikey.len() - TRAILER_LEN..])
}

/// Splits an internal key into `(user_key, seq, kind_byte)`.
pub fn parse(ikey: &[u8]) -> (&[u8], SeqNo, u8) {
    let t = trailer(ikey);
    (user_key(ikey), t >> 8, t as u8)
}

/// Total order over internal keys.
pub fn compare(a: &[u8], b: &[u8]) -> Ordering {
    user_key(a).cmp(user_key(b)).then_with(|| trailer(b).cmp(&trailer(a)))
}

/// Owned internal key with the internal-key ordering; used as the memtable's map key.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct IKey(pub Box<[u8]>);

impl Ord for IKey {
    fn cmp(&self, other: &Self) -> Ordering {
        compare(&self.0, &other.0)
    }
}

impl PartialOrd for IKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn newer_versions_sort_first() {
        let a5 = make_internal_key(b"a", 5, ValueKind::Put as u8);
        let a3 = make_internal_key(b"a", 3, ValueKind::Delete as u8);
        let b1 = make_internal_key(b"b", 1, ValueKind::Put as u8);
        assert_eq!(compare(&a5, &a3), Ordering::Less);
        assert_eq!(compare(&a3, &b1), Ordering::Less);
        // A seek target at seq 4 lands between a5 and a3.
        let t = seek_key(b"a", 4);
        assert_eq!(compare(&a5, &t), Ordering::Less);
        assert_eq!(compare(&t, &a3), Ordering::Less);
        // A seek target at the entry's own seq sorts before it.
        assert_eq!(compare(&seek_key(b"a", 5), &a5), Ordering::Less);
        assert_eq!(parse(&a3), (&b"a"[..], 3, 0));
    }

    #[test]
    fn prefix_user_keys_order_correctly() {
        // "a" < "ab" must hold even though the trailer bytes follow the user key.
        let a = make_internal_key(b"a", 1, 1);
        let ab = make_internal_key(b"ab", 1, 1);
        assert_eq!(compare(&a, &ab), Ordering::Less);
    }
}
