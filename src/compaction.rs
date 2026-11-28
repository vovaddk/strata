//! Leveled compaction: choosing what to compact.
//!
//! L0 holds flushed memtables and its files may overlap. Every deeper level is a sorted run of
//! non-overlapping files whose target size grows by `level_size_multiplier` per level. The level
//! with the highest score (L0: file count / trigger, Ln: bytes / target) above 1.0 is compacted:
//!
//! * L0 → L1: all L0 files plus every L1 file overlapping their combined key range.
//! * Ln → Ln+1: one Ln file, chosen round-robin by key so the whole level gets rewritten over
//!   time, plus the Ln+1 files it overlaps.
//!
//! A single input file with nothing to merge against is moved down by a manifest edit alone
//! (a *trivial move*), which makes sequential loads cheap.

use std::sync::Arc;

use crate::key;
use crate::options::Options;
use crate::version::{NUM_LEVELS, TableFile, Version};

pub struct Compaction {
    /// Input level; outputs go to `level + 1`.
    pub level: usize,
    pub inputs: [Vec<Arc<TableFile>>; 2],
    pub version: Arc<Version>,
}

impl Compaction {
    pub fn is_trivial_move(&self) -> bool {
        self.inputs[0].len() == 1 && self.inputs[1].is_empty()
    }

    pub fn input_bytes(&self) -> u64 {
        self.inputs.iter().flatten().map(|f| f.meta.size).sum()
    }
}

pub fn max_bytes_for_level(opts: &Options, level: usize) -> u64 {
    debug_assert!(level >= 1);
    let mut bytes = opts.base_level_size;
    for _ in 1..level {
        bytes = bytes.saturating_mul(opts.level_size_multiplier);
    }
    bytes
}

/// Compaction priority of each level (index = level; the last level is never compacted).
pub fn scores(version: &Version, opts: &Options) -> Vec<f64> {
    (0..NUM_LEVELS - 1)
        .map(|l| {
            if l == 0 {
                version.levels[0].len() as f64 / opts.l0_compaction_trigger as f64
            } else {
                version.level_bytes(l) as f64 / max_bytes_for_level(opts, l) as f64
            }
        })
        .collect()
}

/// Picks the most urgent compaction, if any level is over its target.
/// `pointers[l]` is the largest internal key compacted from level `l` last time.
pub fn pick(version: &Arc<Version>, opts: &Options, pointers: &[Vec<u8>]) -> Option<Compaction> {
    let (level, score) = scores(version, opts).into_iter().enumerate().max_by(|a, b| a.1.total_cmp(&b.1))?;
    if score < 1.0 {
        return None;
    }
    let inputs0: Vec<Arc<TableFile>> = if level == 0 {
        version.levels[0].clone()
    } else {
        let files = &version.levels[level];
        let ptr = &pointers[level];
        let f = files
            .iter()
            .find(|f| ptr.is_empty() || key::compare(&f.meta.largest, ptr).is_gt())
            .unwrap_or(&files[0]);
        vec![f.clone()]
    };
    let lo = inputs0.iter().map(|f| f.meta.smallest_user()).min()?.to_vec();
    let hi = inputs0.iter().map(|f| f.meta.largest_user()).max()?.to_vec();
    let inputs1 = version.overlapping(level + 1, &lo, &hi);
    Some(Compaction { level, inputs: [inputs0, inputs1], version: version.clone() })
}
