//! Memtable structure choice: lock-free skiplist (what strata uses) vs `RwLock<BTreeMap>`.
//!
//! Four situations from an LSM tree's life, 20k entries with 100-byte values:
//! * `memtable_insert`: inserts alone.
//! * `memtable_insert_with_lookups`: inserts while another thread does point lookups.
//! * `memtable_insert_with_scan`: inserts while another thread keeps iterating the whole map
//!   (a range-scan iterator; with `RwLock` it must hold the read lock while it iterates).
//! * `memtable_lookup_with_writer`: point-lookup throughput while another thread inserts.

use std::collections::BTreeMap;
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use strata::internals::{Memtable, ValueKind};

const N: u64 = 20_000;

trait Map: Send + Sync + 'static {
    fn new() -> Self;
    fn insert(&self, seq: u64, k: &[u8], v: &[u8]);
    fn lookup(&self, k: &[u8]) -> bool;
    fn scan_all(&self) -> usize;
}

impl Map for Memtable {
    fn new() -> Self {
        Memtable::new()
    }
    fn insert(&self, seq: u64, k: &[u8], v: &[u8]) {
        Memtable::insert(self, seq, ValueKind::Put, k, v);
    }
    fn lookup(&self, k: &[u8]) -> bool {
        self.get(k, u64::MAX >> 8).is_some()
    }
    fn scan_all(&self) -> usize {
        let mut n = 0;
        self.for_each(|k, _| {
            n += k.len();
            Ok(())
        })
        .unwrap();
        n
    }
}

struct Locked(RwLock<BTreeMap<Vec<u8>, Vec<u8>>>);

impl Map for Locked {
    fn new() -> Self {
        Locked(RwLock::new(BTreeMap::new()))
    }
    fn insert(&self, _seq: u64, k: &[u8], v: &[u8]) {
        self.0.write().unwrap().insert(k.to_vec(), v.to_vec());
    }
    fn lookup(&self, k: &[u8]) -> bool {
        self.0.read().unwrap().contains_key(k)
    }
    fn scan_all(&self) -> usize {
        self.0.read().unwrap().keys().map(Vec::len).sum()
    }
}

fn key(i: u64) -> Vec<u8> {
    format!("{:016x}", i.wrapping_mul(0x9E37_79B9_7F4A_7C15)).into_bytes()
}

#[derive(Clone, Copy)]
enum Reader {
    None,
    Lookups,
    Scans,
}

/// Times `N` inserts into a fresh map while an optional reader thread runs.
fn inserts<M: Map>(iters: u64, reader: Reader) -> Duration {
    let mut total = Duration::ZERO;
    for _ in 0..iters {
        let m = Arc::new(M::new());
        let stop = Arc::new(AtomicBool::new(false));
        let handle = (!matches!(reader, Reader::None)).then(|| {
            let (m, stop) = (m.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut i = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    match reader {
                        Reader::Lookups => black_box(m.lookup(&key(i % N))),
                        _ => black_box(m.scan_all() > 0),
                    };
                    i += 1;
                }
            })
        });
        let v = [7u8; 100];
        let start = Instant::now();
        for i in 0..N {
            m.insert(i + 1, &key(i), &v);
        }
        total += start.elapsed();
        stop.store(true, Ordering::Relaxed);
        if let Some(h) = handle {
            h.join().unwrap();
        }
    }
    total
}

/// Times `N` lookups into a pre-filled map while a writer thread keeps inserting new keys.
fn lookups_with_writer<M: Map>(iters: u64) -> Duration {
    let m = Arc::new(M::new());
    let v = [7u8; 100];
    for i in 0..N {
        m.insert(i + 1, &key(i), &v);
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (m, stop) = (m.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut i = N;
            while !stop.load(Ordering::Relaxed) {
                m.insert(i + 1, &key(i), &v);
                i += 1;
            }
        })
    };
    let start = Instant::now();
    for it in 0..iters {
        for i in 0..N {
            black_box(m.lookup(&key((i + it) % N)));
        }
    }
    let elapsed = start.elapsed();
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    elapsed
}

fn memtable(c: &mut Criterion) {
    for (name, reader) in [
        ("memtable_insert", Reader::None),
        ("memtable_insert_with_lookups", Reader::Lookups),
        ("memtable_insert_with_scan", Reader::Scans),
    ] {
        let mut g = c.benchmark_group(name);
        g.throughput(Throughput::Elements(N));
        g.bench_function("skiplist", |b| b.iter_custom(|n| inserts::<Memtable>(n, reader)));
        g.bench_function("rwlock_btreemap", |b| b.iter_custom(|n| inserts::<Locked>(n, reader)));
        g.finish();
    }
    let mut g = c.benchmark_group("memtable_lookup_with_writer");
    g.throughput(Throughput::Elements(N));
    g.bench_function("skiplist", |b| b.iter_custom(lookups_with_writer::<Memtable>));
    g.bench_function("rwlock_btreemap", |b| b.iter_custom(lookups_with_writer::<Locked>));
    g.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(20).measurement_time(Duration::from_secs(4));
    targets = memtable
}
criterion_main!(benches);
