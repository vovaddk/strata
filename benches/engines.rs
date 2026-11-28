//! strata vs sled vs redb: writes, point reads, scans.
//!
//! Keys are 16 bytes, values 100 bytes. Read benchmarks run against 200k preloaded keys after
//! each engine has persisted and settled (strata: flushed + compacted).
//!
//! Durability: the `write_*` groups use each engine's non-fsync mode (strata
//! `SyncPolicy::Never`, sled's default background flush, redb `Durability::None`); `write_durable`
//! fsyncs every write in all three.

use std::cell::Cell;
use std::hint::black_box;
use std::time::Duration;

use criterion::{
    BenchmarkGroup, Criterion, Throughput, criterion_group, criterion_main, measurement::WallTime,
};

mod common;
use common::{Engine, Redb, Sled, Strata, rand_key, seq_key, value};

const PRELOAD: u64 = 200_000;

fn bench_writes<E: Engine>(g: &mut BenchmarkGroup<WallTime>, durable: bool, key: fn(u64) -> Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let e = E::open(dir.path(), durable);
    let i = Cell::new(0u64);
    let v = value(0);
    g.bench_function(E::NAME, |b| {
        b.iter(|| {
            let n = i.get();
            i.set(n + 1);
            e.put(&key(n), &v);
        })
    });
}

fn writes(c: &mut Criterion) {
    for (name, key) in [("write_seq", seq_key as fn(u64) -> Vec<u8>), ("write_random", rand_key)] {
        let mut g = c.benchmark_group(name);
        g.throughput(Throughput::Elements(1));
        bench_writes::<Strata>(&mut g, false, key);
        bench_writes::<Sled>(&mut g, false, key);
        bench_writes::<Redb>(&mut g, false, key);
        g.finish();
    }
    let mut g = c.benchmark_group("write_durable");
    g.throughput(Throughput::Elements(1)).sample_size(10).measurement_time(Duration::from_secs(4));
    bench_writes::<Strata>(&mut g, true, rand_key);
    bench_writes::<Sled>(&mut g, true, rand_key);
    bench_writes::<Redb>(&mut g, true, rand_key);
    g.finish();
}

fn reads_for<E: Engine>(c: &mut Criterion) {
    let dir = tempfile::tempdir().unwrap();
    let e = E::open(dir.path(), false);
    for i in 0..PRELOAD {
        e.put(&rand_key(i), &value(i));
    }
    e.settle();
    let i = Cell::new(0u64);
    let next = || {
        let n = i.get();
        i.set(n + 1);
        common::splitmix(n ^ 0xABCD)
    };

    let mut g = c.benchmark_group("read_hit");
    g.throughput(Throughput::Elements(1));
    g.bench_function(E::NAME, |b| b.iter(|| assert!(e.get(&rand_key(next() % PRELOAD)))));
    g.finish();

    let mut g = c.benchmark_group("read_miss");
    g.throughput(Throughput::Elements(1));
    g.bench_function(E::NAME, |b| b.iter(|| assert!(!e.get(&rand_key(PRELOAD + next() % PRELOAD)))));
    g.finish();

    let mut g = c.benchmark_group("scan_100");
    g.throughput(Throughput::Elements(100));
    g.bench_function(E::NAME, |b| {
        b.iter(|| {
            // Random start; hex keys are uniformly spread, so 100 entries almost always follow.
            let start = format!("{:016x}", next());
            black_box(e.scan(start.as_bytes(), 100))
        })
    });
    g.finish();
}

fn reads(c: &mut Criterion) {
    reads_for::<Strata>(c);
    reads_for::<Sled>(c);
    reads_for::<Redb>(c);
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(30)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(4));
    targets = writes, reads
}
criterion_main!(benches);
