//! # strata
//!
//! An embeddable LSM-tree key-value storage engine.
//!
//! * **Write path:** every write (or atomic [`WriteBatch`]) is appended to a checksummed
//!   write-ahead log, optionally fsynced ([`SyncPolicy`]), then inserted into a lock-free skiplist
//!   memtable.
//! * **Flush:** a full memtable is sealed and written by a background thread as an immutable
//!   SSTable (prefix-compressed data blocks, block index, bloom filter, checksummed footer).
//! * **Compaction:** leveled. L0 holds flushed tables; L1..L6 are sorted non-overlapping runs, each
//!   ~10x the previous. A manifest log records every change crash-safely.
//! * **Reads:** point lookups and range scans merge memtables and levels; [`Snapshot`]s give
//!   consistent reads through MVCC sequence numbers.
//!
//! ```
//! # fn main() -> strata::Result<()> {
//! let dir = tempfile::tempdir()?;
//! let db = strata::Db::open(dir.path(), strata::Options::default())?;
//! db.put("apple", "red")?;
//! db.put("banana", "yellow")?;
//! let snap = db.snapshot();
//! db.delete("apple")?;
//!
//! assert_eq!(db.get("apple")?, None);
//! assert_eq!(snap.get("apple")?, Some(b"red".to_vec()));
//!
//! let mut batch = strata::WriteBatch::new();
//! batch.put("cherry", "dark red").delete("banana");
//! db.write(batch)?; // all or nothing
//!
//! let keys: Vec<Vec<u8>> = db.iter()?.map(|kv| kv.map(|(k, _)| k)).collect::<Result<_, _>>()?;
//! assert_eq!(keys, vec![b"cherry".to_vec()]);
//! # Ok(()) }
//! ```

mod batch;
mod coding;
mod compaction;
mod db;
mod error;
mod files;
mod iter;
mod key;
mod log;
mod manifest;
mod memtable;
mod options;
pub mod server;
mod sstable;
mod stats;
mod version;

pub use batch::WriteBatch;
pub use db::{Db, RecoveryReport, Snapshot};
pub use error::{Error, Result};
pub use iter::DbIterator;
pub use key::SeqNo;
#[doc(hidden)]
pub use options::{FaultHook, FaultPoint};
pub use options::{Options, SyncPolicy};
pub use stats::{LevelStats, StatsSnapshot};

/// Internals exposed for benchmarks; not a stable API.
#[doc(hidden)]
pub mod internals {
    pub use crate::key::ValueKind;
    pub use crate::memtable::Memtable;
}
