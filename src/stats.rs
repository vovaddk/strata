//! Engine counters used for amplification measurements and the `stats` command.

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub(crate) struct Stats {
    pub user_bytes_written: AtomicU64,
    pub wal_bytes_written: AtomicU64,
    pub flush_bytes_written: AtomicU64,
    pub compaction_bytes_read: AtomicU64,
    pub compaction_bytes_written: AtomicU64,
    pub flushes: AtomicU64,
    pub compactions: AtomicU64,
    pub trivial_moves: AtomicU64,
    pub write_stalls: AtomicU64,
    pub gets: AtomicU64,
    pub tables_probed: AtomicU64,
    pub bloom_negatives: AtomicU64,
    pub block_reads: AtomicU64,
    pub block_cache_hits: AtomicU64,
}

pub(crate) fn add(c: &AtomicU64, n: u64) {
    c.fetch_add(n, Ordering::Relaxed);
}

impl Stats {
    pub fn snapshot(&self, levels: Vec<LevelStats>) -> StatsSnapshot {
        let g = |c: &AtomicU64| c.load(Ordering::Relaxed);
        StatsSnapshot {
            user_bytes_written: g(&self.user_bytes_written),
            wal_bytes_written: g(&self.wal_bytes_written),
            flush_bytes_written: g(&self.flush_bytes_written),
            compaction_bytes_read: g(&self.compaction_bytes_read),
            compaction_bytes_written: g(&self.compaction_bytes_written),
            flushes: g(&self.flushes),
            compactions: g(&self.compactions),
            trivial_moves: g(&self.trivial_moves),
            write_stalls: g(&self.write_stalls),
            gets: g(&self.gets),
            tables_probed: g(&self.tables_probed),
            bloom_negatives: g(&self.bloom_negatives),
            block_reads: g(&self.block_reads),
            block_cache_hits: g(&self.block_cache_hits),
            levels,
        }
    }
}

/// Files and bytes in one level.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LevelStats {
    pub files: usize,
    pub bytes: u64,
}

/// Point-in-time copy of the engine counters.
#[derive(Debug, Clone, Default)]
pub struct StatsSnapshot {
    /// Key + value bytes submitted by callers.
    pub user_bytes_written: u64,
    pub wal_bytes_written: u64,
    pub flush_bytes_written: u64,
    pub compaction_bytes_read: u64,
    pub compaction_bytes_written: u64,
    pub flushes: u64,
    pub compactions: u64,
    /// Compactions that moved a file down a level without rewriting it.
    pub trivial_moves: u64,
    pub write_stalls: u64,
    pub gets: u64,
    /// SSTables whose key range covered a looked-up key.
    pub tables_probed: u64,
    /// Probes answered "absent" by the bloom filter without reading a block.
    pub bloom_negatives: u64,
    /// Data blocks read from disk (block cache misses).
    pub block_reads: u64,
    pub block_cache_hits: u64,
    pub levels: Vec<LevelStats>,
}

impl StatsSnapshot {
    /// Bytes written to disk by the engine (WAL + flushes + compactions) per user byte.
    pub fn write_amplification(&self) -> f64 {
        if self.user_bytes_written == 0 {
            return 0.0;
        }
        (self.wal_bytes_written + self.flush_bytes_written + self.compaction_bytes_written) as f64
            / self.user_bytes_written as f64
    }

    /// Total bytes held in SSTables.
    pub fn table_bytes(&self) -> u64 {
        self.levels.iter().map(|l| l.bytes).sum()
    }
}

impl std::fmt::Display for StatsSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "levels:")?;
        for (i, l) in self.levels.iter().enumerate() {
            writeln!(f, "  L{i}: {:>4} files {:>12} bytes", l.files, l.bytes)?;
        }
        writeln!(f, "user bytes written:       {}", self.user_bytes_written)?;
        writeln!(f, "wal bytes written:        {}", self.wal_bytes_written)?;
        writeln!(f, "flush bytes written:      {}", self.flush_bytes_written)?;
        writeln!(f, "compaction bytes read:    {}", self.compaction_bytes_read)?;
        writeln!(f, "compaction bytes written: {}", self.compaction_bytes_written)?;
        writeln!(f, "write amplification:      {:.2}", self.write_amplification())?;
        writeln!(
            f,
            "flushes/compactions/trivial moves: {}/{}/{}",
            self.flushes, self.compactions, self.trivial_moves
        )?;
        writeln!(f, "write stalls:             {}", self.write_stalls)?;
        writeln!(
            f,
            "gets: {}  tables probed: {}  bloom negatives: {}  block reads: {}  cache hits: {}",
            self.gets, self.tables_probed, self.bloom_negatives, self.block_reads, self.block_cache_hits
        )
    }
}
