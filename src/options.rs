use std::fmt;
use std::io;
use std::sync::Arc;
use std::time::Duration;

/// When the write-ahead log is forced to stable storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncPolicy {
    /// `fsync` the WAL before every write returns. An acknowledged write survives power loss.
    Always,
    /// `fsync` at most once per interval, piggy-backed on writes. A crash can lose up to one
    /// interval of acknowledged writes, never a partial batch.
    Interval(Duration),
    /// Never `fsync` on the write path (only on memtable rotation and close). Acknowledged writes
    /// survive a process crash (they are in the OS page cache) but not an OS crash or power loss.
    Never,
}

/// Identifies a spot in a background operation where a fault can be injected. Test-only hook.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultPoint {
    /// While writing an SSTable, after its first data block hit the file.
    TableWrite,
    /// Flush: SSTable written and synced, manifest edit not yet written.
    FlushBeforeManifest,
    /// Flush: manifest edit durable, obsolete WAL not yet deleted.
    FlushBeforeWalDelete,
    /// Compaction: outputs written and synced, manifest edit not yet written.
    CompactionBeforeManifest,
    /// Compaction: manifest edit durable, new version not yet installed.
    CompactionAfterManifest,
    /// Open: new manifest written, `CURRENT` not yet switched to it.
    ManifestBeforeCurrentSwap,
}

/// Test-only fault hook: returning `Err` aborts the operation at that point, as a crash would.
#[doc(hidden)]
pub type FaultHook = Arc<dyn Fn(FaultPoint) -> io::Result<()> + Send + Sync>;

/// Tuning knobs. `Options::default()` is a reasonable general-purpose configuration.
#[derive(Clone)]
pub struct Options {
    /// Create the directory and an empty database if it does not exist.
    pub create_if_missing: bool,
    /// WAL durability policy.
    pub sync: SyncPolicy,
    /// Refuse to open when the WAL is damaged anywhere other than its final record (default:
    /// drop everything from the first bad record and report it).
    pub paranoid_checks: bool,
    /// Rotate the memtable once it holds roughly this many bytes.
    pub memtable_size: usize,
    /// Writers stall while this many sealed memtables are waiting to be flushed.
    pub max_immutable_memtables: usize,
    /// Uncompressed data block size target.
    pub block_size: usize,
    /// Keys between restart points inside a block (prefix compression resets at each).
    pub block_restart_interval: usize,
    /// Bloom filter bits per key (0 disables filters). 10 gives a ~1% false-positive rate.
    pub bloom_bits_per_key: usize,
    /// Capacity of the shared block cache in bytes (0 disables it).
    pub block_cache_size: usize,
    /// Number of L0 files that triggers an L0 → L1 compaction.
    pub l0_compaction_trigger: usize,
    /// Number of L0 files at which each write is delayed by 1 ms.
    pub l0_slowdown_trigger: usize,
    /// Number of L0 files at which writes stop until compaction catches up.
    pub l0_stop_trigger: usize,
    /// Target size of L1. Level N (N >= 1) targets `base_level_size * multiplier^(N-1)`.
    pub base_level_size: u64,
    /// Size ratio between adjacent levels.
    pub level_size_multiplier: u64,
    /// Compaction output files are cut at roughly this size (always at a user-key boundary).
    pub target_file_size: u64,
    #[doc(hidden)]
    pub fault_hook: Option<FaultHook>,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            create_if_missing: true,
            sync: SyncPolicy::Always,
            paranoid_checks: false,
            memtable_size: 4 << 20,
            max_immutable_memtables: 2,
            block_size: 4 << 10,
            block_restart_interval: 16,
            bloom_bits_per_key: 10,
            block_cache_size: 32 << 20,
            l0_compaction_trigger: 4,
            l0_slowdown_trigger: 8,
            l0_stop_trigger: 12,
            base_level_size: 32 << 20,
            level_size_multiplier: 10,
            target_file_size: 4 << 20,
            fault_hook: None,
        }
    }
}

impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("create_if_missing", &self.create_if_missing)
            .field("sync", &self.sync)
            .field("paranoid_checks", &self.paranoid_checks)
            .field("memtable_size", &self.memtable_size)
            .field("max_immutable_memtables", &self.max_immutable_memtables)
            .field("block_size", &self.block_size)
            .field("block_restart_interval", &self.block_restart_interval)
            .field("bloom_bits_per_key", &self.bloom_bits_per_key)
            .field("block_cache_size", &self.block_cache_size)
            .field("l0_compaction_trigger", &self.l0_compaction_trigger)
            .field("l0_slowdown_trigger", &self.l0_slowdown_trigger)
            .field("l0_stop_trigger", &self.l0_stop_trigger)
            .field("base_level_size", &self.base_level_size)
            .field("level_size_multiplier", &self.level_size_multiplier)
            .field("target_file_size", &self.target_file_size)
            .field("fault_hook", &self.fault_hook.as_ref().map(|_| "<hook>"))
            .finish()
    }
}

impl Options {
    /// A configuration with tiny buffers and levels so that flushes and multi-level
    /// compactions happen after a few kilobytes of writes. Meant for tests and demos.
    pub fn small_for_testing() -> Self {
        Options {
            memtable_size: 4 << 10,
            block_size: 256,
            block_restart_interval: 4,
            block_cache_size: 64 << 10,
            l0_compaction_trigger: 2,
            l0_slowdown_trigger: 6,
            l0_stop_trigger: 10,
            base_level_size: 16 << 10,
            level_size_multiplier: 4,
            target_file_size: 8 << 10,
            ..Options::default()
        }
    }

    pub(crate) fn validate(&self) -> crate::Result<()> {
        let bad = |m: &str| Err(crate::Error::InvalidArgument(m.to_string()));
        if self.memtable_size == 0 || self.block_size == 0 || self.target_file_size == 0 {
            return bad("sizes must be non-zero");
        }
        if self.block_restart_interval == 0 {
            return bad("block_restart_interval must be >= 1");
        }
        if self.l0_compaction_trigger == 0
            || self.l0_slowdown_trigger < self.l0_compaction_trigger
            || self.l0_stop_trigger < self.l0_slowdown_trigger
        {
            return bad("need 0 < l0_compaction_trigger <= l0_slowdown_trigger <= l0_stop_trigger");
        }
        if self.level_size_multiplier < 2 || self.base_level_size == 0 {
            return bad("level_size_multiplier must be >= 2 and base_level_size > 0");
        }
        if self.max_immutable_memtables == 0 {
            return bad("max_immutable_memtables must be >= 1");
        }
        Ok(())
    }

    pub(crate) fn fault(&self, point: FaultPoint) -> io::Result<()> {
        match &self.fault_hook {
            Some(h) => h(point),
            None => Ok(()),
        }
    }
}
