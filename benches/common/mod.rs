//! Engine adapters shared by `benches/engines.rs` and `examples/amplification.rs`.
//!
//! Every engine is used through its native single-operation API: one `put` is one strata write,
//! one sled `insert`, one redb write transaction with one insert.
#![allow(dead_code)]

use std::path::Path;

use redb::{Durability, ReadableDatabase, ReadableTable, TableDefinition};

pub const VALUE_LEN: usize = 100;
const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv");

pub fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// 16-byte keys that arrive in sorted order.
pub fn seq_key(i: u64) -> Vec<u8> {
    format!("{i:016}").into_bytes()
}

/// 16-byte keys in pseudo-random order (a bijection of `i`, so no duplicates).
pub fn rand_key(i: u64) -> Vec<u8> {
    format!("{:016x}", splitmix(i)).into_bytes()
}

pub fn value(i: u64) -> Vec<u8> {
    let mut v = vec![b'v'; VALUE_LEN];
    v[..8].copy_from_slice(&i.to_le_bytes());
    v
}

pub trait Engine: Sized {
    const NAME: &'static str;
    /// `durable`: every write is fsynced before it returns.
    fn open(dir: &Path, durable: bool) -> Self;
    fn put(&self, k: &[u8], v: &[u8]);
    fn get(&self, k: &[u8]) -> bool;
    /// Reads up to `n` entries starting at `start`; returns how many were read.
    fn scan(&self, start: &[u8], n: usize) -> usize;
    /// Persist everything and finish background work (flush + compaction where applicable).
    fn settle(&self);
}

pub struct Strata(pub strata::Db);

impl Engine for Strata {
    const NAME: &'static str = "strata";
    fn open(dir: &Path, durable: bool) -> Self {
        let sync = if durable { strata::SyncPolicy::Always } else { strata::SyncPolicy::Never };
        Strata(strata::Db::open(dir, strata::Options { sync, ..Default::default() }).unwrap())
    }
    fn put(&self, k: &[u8], v: &[u8]) {
        self.0.put(k, v).unwrap();
    }
    fn get(&self, k: &[u8]) -> bool {
        self.0.get(k).unwrap().is_some()
    }
    fn scan(&self, start: &[u8], n: usize) -> usize {
        self.0.scan(start..).unwrap().take(n).fold(0, |n, r| {
            r.unwrap();
            n + 1
        })
    }
    fn settle(&self) {
        self.0.compact().unwrap();
    }
}

pub struct Sled(pub sled::Db, bool);

impl Engine for Sled {
    const NAME: &'static str = "sled";
    fn open(dir: &Path, durable: bool) -> Self {
        Sled(sled::Config::new().path(dir).open().unwrap(), durable)
    }
    fn put(&self, k: &[u8], v: &[u8]) {
        self.0.insert(k, v).unwrap();
        if self.1 {
            self.0.flush().unwrap();
        }
    }
    fn get(&self, k: &[u8]) -> bool {
        self.0.get(k).unwrap().is_some()
    }
    fn scan(&self, start: &[u8], n: usize) -> usize {
        self.0.range(start..).take(n).fold(0, |n, r| {
            r.unwrap();
            n + 1
        })
    }
    fn settle(&self) {
        self.0.flush().unwrap();
    }
}

pub struct Redb(pub redb::Database, Durability);

impl Engine for Redb {
    const NAME: &'static str = "redb";
    fn open(dir: &Path, durable: bool) -> Self {
        let db = redb::Database::create(dir.join("data.redb")).unwrap();
        let txn = db.begin_write().unwrap();
        txn.open_table(TABLE).unwrap();
        txn.commit().unwrap();
        Redb(db, if durable { Durability::Immediate } else { Durability::None })
    }
    fn put(&self, k: &[u8], v: &[u8]) {
        let mut txn = self.0.begin_write().unwrap();
        txn.set_durability(self.1).unwrap();
        {
            let mut t = txn.open_table(TABLE).unwrap();
            t.insert(k, v).unwrap();
        }
        txn.commit().unwrap();
    }
    fn get(&self, k: &[u8]) -> bool {
        let txn = self.0.begin_read().unwrap();
        let t = txn.open_table(TABLE).unwrap();
        t.get(k).unwrap().is_some()
    }
    fn scan(&self, start: &[u8], n: usize) -> usize {
        let txn = self.0.begin_read().unwrap();
        let t = txn.open_table(TABLE).unwrap();
        t.range(start..).unwrap().take(n).fold(0, |n, r| {
            r.unwrap();
            n + 1
        })
    }
    fn settle(&self) {
        // A durable commit persists all earlier non-durable commits.
        let mut txn = self.0.begin_write().unwrap();
        txn.set_durability(Durability::Immediate).unwrap();
        txn.commit().unwrap();
    }
}

/// Total size of all files under `dir`.
pub fn dir_size(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            let m = e.metadata().unwrap();
            if m.is_dir() { dir_size(&e.path()) } else { m.len() }
        })
        .sum()
}
