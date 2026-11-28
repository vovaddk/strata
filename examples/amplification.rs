//! Write, space and read amplification of strata, sled and redb on the same workload.
//!
//! ```text
//! cargo run --release --example amplification              # all engines, each in its own process
//! cargo run --release --example amplification -- strata    # one engine
//! ```
//!
//! Workload: insert `KEYS` random 16-byte keys with 100-byte values, then overwrite `KEYS` random
//! existing keys, then settle (persist + finish compaction). Non-fsync durability modes.
//!
//! * write amplification = bytes the process handed to the OS for writing (Windows
//!   `GetProcessIoCounters().WriteTransferCount`, Linux `/proc/self/io` `wchar`) / user bytes
//!   (key + value of every operation). Each engine runs in a fresh process so the counters are
//!   its own.
//! * space amplification = size of the database directory / live logical bytes.
//! * read amplification (strata only, from engine counters): tables probed and blocks read from
//!   disk per point lookup, with the block cache disabled.

#[path = "../benches/common/mod.rs"]
mod common;

use std::time::Instant;

use common::{Engine, Redb, Sled, Strata, VALUE_LEN, dir_size, rand_key, value};

const KEYS: u64 = 500_000;
const KEY_LEN: u64 = 16;

#[cfg(windows)]
fn process_write_bytes() -> Option<u64> {
    #[repr(C)]
    #[derive(Default)]
    struct IoCounters {
        read_ops: u64,
        write_ops: u64,
        other_ops: u64,
        read_bytes: u64,
        write_bytes: u64,
        other_bytes: u64,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut std::ffi::c_void;
        fn GetProcessIoCounters(process: *mut std::ffi::c_void, counters: *mut IoCounters) -> i32;
    }
    let mut c = IoCounters::default();
    // SAFETY: GetCurrentProcess returns a pseudo-handle that needs no closing, and `c` is a
    // properly sized and aligned IO_COUNTERS struct the call writes into.
    let ok = unsafe { GetProcessIoCounters(GetCurrentProcess(), &mut c) };
    (ok != 0).then_some(c.write_bytes)
}

#[cfg(target_os = "linux")]
fn process_write_bytes() -> Option<u64> {
    let io = std::fs::read_to_string("/proc/self/io").ok()?;
    io.lines().find_map(|l| l.strip_prefix("wchar: ")).and_then(|v| v.trim().parse().ok())
}

#[cfg(not(any(windows, target_os = "linux")))]
fn process_write_bytes() -> Option<u64> {
    None
}

fn run<E: Engine>() {
    let dir = tempfile::tempdir().unwrap();
    let e = E::open(dir.path(), false);
    let start_bytes = process_write_bytes();
    let t = Instant::now();
    for i in 0..KEYS {
        e.put(&rand_key(i), &value(i));
    }
    for i in 0..KEYS {
        let k = common::splitmix(i ^ 0x5555) % KEYS;
        e.put(&rand_key(k), &value(i));
    }
    e.settle();
    let secs = t.elapsed().as_secs_f64();
    let written = process_write_bytes().zip(start_bytes).map(|(a, b)| a - b);
    let user = 2 * KEYS * (KEY_LEN + VALUE_LEN as u64);
    let live = KEYS * (KEY_LEN + VALUE_LEN as u64);
    let size = dir_size(dir.path());
    println!(
        "RESULT engine={} secs={secs:.1} ops_per_sec={:.0} user_mb={:.1} written_mb={} write_amp={} disk_mb={:.1} space_amp={:.2}",
        E::NAME,
        (2 * KEYS) as f64 / secs,
        user as f64 / 1e6,
        written.map_or("n/a".into(), |w| format!("{:.1}", w as f64 / 1e6)),
        written.map_or("n/a".into(), |w| format!("{:.2}", w as f64 / user as f64)),
        size as f64 / 1e6,
        size as f64 / live as f64,
    );
}

/// strata's own view: per-component write amplification and read amplification.
fn strata_internals() {
    let dir = tempfile::tempdir().unwrap();
    let opts = strata::Options { sync: strata::SyncPolicy::Never, block_cache_size: 0, ..Default::default() };
    let db = strata::Db::open(dir.path(), opts).unwrap();
    for i in 0..KEYS {
        db.put(rand_key(i), value(i)).unwrap();
    }
    for i in 0..KEYS {
        db.put(rand_key(common::splitmix(i ^ 0x5555) % KEYS), value(i)).unwrap();
    }
    db.compact().unwrap();
    let s = db.stats();
    let u = s.user_bytes_written as f64;
    println!(
        "STRATA wal={:.2} flush={:.2} compaction={:.2} total={:.2} levels={:?}",
        s.wal_bytes_written as f64 / u,
        s.flush_bytes_written as f64 / u,
        s.compaction_bytes_written as f64 / u,
        s.write_amplification(),
        s.levels.iter().map(|l| l.files).collect::<Vec<_>>()
    );
    for (name, offset) in [("hit", 0), ("miss", KEYS)] {
        let before = db.stats();
        let n = 20_000u64;
        for i in 0..n {
            let found = db.get(rand_key(offset + common::splitmix(i) % KEYS)).unwrap().is_some();
            assert_eq!(found, offset == 0);
        }
        let after = db.stats();
        println!(
            "STRATA read_{name}: tables_probed/get={:.2} bloom_rejects/get={:.2} blocks_read/get={:.2}",
            (after.tables_probed - before.tables_probed) as f64 / n as f64,
            (after.bloom_negatives - before.bloom_negatives) as f64 / n as f64,
            (after.block_reads - before.block_reads) as f64 / n as f64,
        );
    }
}

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("strata") => {
            run::<Strata>();
            strata_internals();
        }
        Some("sled") => run::<Sled>(),
        Some("redb") => run::<Redb>(),
        Some(other) => panic!("unknown engine {other}"),
        None => {
            let exe = std::env::current_exe().unwrap();
            for engine in ["strata", "sled", "redb"] {
                let status = std::process::Command::new(&exe).arg(engine).status().unwrap();
                assert!(status.success(), "{engine} run failed");
            }
        }
    }
}
