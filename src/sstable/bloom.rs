//! Whole-table bloom filter over user keys.
//!
//! ```text
//! filter := bit array (ceil(n * bits_per_key / 8) bytes, at least 8) | k: u8
//! ```
//!
//! Probes use double hashing (`h1 + i * h2`) derived from one 64-bit hash, the
//! Kirsch-Mitzenmacher construction, so each key is hashed once.

/// 64-bit hash: FNV-1a followed by the MurmurHash3 `fmix64` finalizer for avalanche.
pub fn hash(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

pub fn build(hashes: &[u64], bits_per_key: usize) -> Vec<u8> {
    // k = ln(2) * bits_per_key minimizes the false-positive rate.
    let k = ((bits_per_key as f64) * 0.69).round().clamp(1.0, 30.0) as u8;
    let nbits = (hashes.len() * bits_per_key).max(64);
    let nbytes = nbits.div_ceil(8);
    let nbits = (nbytes * 8) as u64;
    let mut filter = vec![0u8; nbytes + 1];
    for &h in hashes {
        let (mut x, delta) = (h, h.rotate_right(33) | 1);
        for _ in 0..k {
            let bit = x % nbits;
            filter[(bit / 8) as usize] |= 1 << (bit % 8);
            x = x.wrapping_add(delta);
        }
    }
    filter[nbytes] = k;
    filter
}

/// `false` means the key is definitely absent.
pub fn may_contain(filter: &[u8], h: u64) -> bool {
    if filter.len() < 2 {
        return true; // no filter
    }
    let nbytes = filter.len() - 1;
    let k = filter[nbytes];
    if k == 0 || k > 30 {
        return true; // unknown encoding: never produce a false negative
    }
    let nbits = (nbytes * 8) as u64;
    let (mut x, delta) = (h, h.rotate_right(33) | 1);
    for _ in 0..k {
        let bit = x % nbits;
        if filter[(bit / 8) as usize] & (1 << (bit % 8)) == 0 {
            return false;
        }
        x = x.wrapping_add(delta);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_false_negatives_and_low_false_positives() {
        let keys: Vec<Vec<u8>> = (0..10_000u32).map(|i| format!("key{i}").into_bytes()).collect();
        let hashes: Vec<u64> = keys.iter().map(|k| hash(k)).collect();
        let f = build(&hashes, 10);
        assert!(keys.iter().all(|k| may_contain(&f, hash(k))));
        let fp = (0..10_000u32).filter(|i| may_contain(&f, hash(format!("other{i}").as_bytes()))).count();
        assert!(fp < 200, "false positive rate too high: {fp}/10000");
    }
}
