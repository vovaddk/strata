//! Crash recovery with fault injection.
//!
//! * WAL tails are truncated at every byte offset and corrupted; recovery must yield exactly the
//!   batches that were completely written, never a partial batch.
//! * Damaged SSTables are reported as corruption, never silently returned as missing data.
//! * Flush, compaction and manifest switching are interrupted at every commit step; after
//!   "restarting" (dropping the in-memory state and reopening) every acknowledged write is there,
//!   nothing else is, and no leftover files remain.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use strata::{Db, FaultPoint, Options, SyncPolicy, WriteBatch};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn files_with_ext(dir: &Path, ext: &str) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == ext))
        .collect();
    v.sort();
    v
}

fn copy_dir(src: &Path, dst: &Path) {
    for e in std::fs::read_dir(src).unwrap() {
        let e = e.unwrap();
        if e.file_name() != "LOCK" {
            std::fs::copy(e.path(), dst.join(e.file_name())).unwrap();
        }
    }
}

fn contents(db: &Db) -> Model {
    db.iter().unwrap().collect::<strata::Result<Model>>().unwrap()
}

/// Deterministic xorshift so failures are reproducible without a rand dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// Writes `n` random batches; returns the model after each batch and the WAL length after each.
fn write_batches(db: &Db, wal: &Path, n: usize) -> (Vec<Model>, Vec<u64>) {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut model = Model::new();
    let mut models = vec![model.clone()];
    let mut lens = vec![std::fs::metadata(wal).unwrap().len()];
    for _ in 0..n {
        let mut b = WriteBatch::new();
        for _ in 0..1 + rng.next() % 4 {
            let k = format!("key{}", rng.next() % 12).into_bytes();
            if rng.next().is_multiple_of(4) {
                b.delete(&k);
                model.remove(&k);
            } else {
                let v = vec![b'a' + (rng.next() % 26) as u8; (rng.next() % 30) as usize];
                b.put(&k, &v);
                model.insert(k, v);
            }
        }
        db.write(b).unwrap();
        models.push(model.clone());
        lens.push(std::fs::metadata(wal).unwrap().len());
    }
    (models, lens)
}

fn fresh_db_with_batches(n: usize) -> (tempfile::TempDir, PathBuf, Vec<Model>, Vec<u64>) {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::default()).unwrap();
    let wal = files_with_ext(dir.path(), "wal").pop().unwrap();
    let (models, lens) = write_batches(&db, &wal, n);
    drop(db);
    (dir, wal, models, lens)
}

#[test]
fn wal_truncated_at_every_offset_recovers_exact_prefix_of_batches() {
    let (dir, wal, models, lens) = fresh_db_with_batches(12);
    let wal_name = wal.file_name().unwrap().to_owned();
    let total = *lens.last().unwrap();
    for cut in 0..=total {
        let work = tempfile::tempdir().unwrap();
        copy_dir(dir.path(), work.path());
        let f = std::fs::OpenOptions::new().write(true).open(work.path().join(&wal_name)).unwrap();
        f.set_len(cut).unwrap();
        drop(f);
        let db = Db::open(work.path(), Options::default()).unwrap();
        let complete = lens.iter().filter(|&&l| l <= cut).count() - 1;
        assert_eq!(contents(&db), models[complete], "cut at byte {cut}");
        assert_eq!(db.recovery_report().wal_records_replayed, complete as u64);
        assert_eq!(db.recovery_report().wal_bytes_dropped, cut - lens[complete], "cut at byte {cut}");
    }
}

#[test]
fn wal_corruption_drops_suffix_or_fails_in_paranoid_mode() {
    let (dir, wal, models, lens) = fresh_db_with_batches(12);
    let wal_name = wal.file_name().unwrap().to_owned();
    for damaged in [0usize, 5, 11] {
        let work = tempfile::tempdir().unwrap();
        copy_dir(dir.path(), work.path());
        let path = work.path().join(&wal_name);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[lens[damaged] as usize + 9] ^= 0x20; // inside the payload of record `damaged`
        std::fs::write(&path, &bytes).unwrap();

        let paranoid = Options { paranoid_checks: true, ..Options::default() };
        let res = Db::open(work.path(), paranoid);
        if damaged == 11 {
            // Damage in the final record is indistinguishable from a torn write: tolerated.
            assert_eq!(contents(&res.unwrap()), models[11]);
        } else {
            assert!(res.err().expect("paranoid open must fail").is_corruption());
            let db = Db::open(work.path(), Options::default()).unwrap();
            assert_eq!(contents(&db), models[damaged], "damage in record {damaged}");
            assert_eq!(db.recovery_report().wal_tail_errors.len(), 1);
        }
    }
}

fn db_with_tables(dir: &Path) {
    let db = Db::open(dir, Options { block_size: 512, ..Options::default() }).unwrap();
    for i in 0..2000u32 {
        db.put(format!("key{i:05}"), format!("value{i}")).unwrap();
    }
    db.flush().unwrap();
}

#[test]
fn truncated_sstable_is_reported_not_ignored() {
    for cut in [1u64, 30, 57, 1000] {
        let dir = tempfile::tempdir().unwrap();
        db_with_tables(dir.path());
        let sst = files_with_ext(dir.path(), "sst").pop().unwrap();
        let len = std::fs::metadata(&sst).unwrap().len();
        std::fs::OpenOptions::new().write(true).open(&sst).unwrap().set_len(len - cut).unwrap();
        let err = Db::open(dir.path(), Options::default()).err().expect("must not open");
        assert!(err.is_corruption(), "cut {cut}: {err}");
    }
}

#[test]
fn flipped_bit_in_data_block_is_detected_on_read() {
    let dir = tempfile::tempdir().unwrap();
    db_with_tables(dir.path());
    let sst = files_with_ext(dir.path(), "sst").pop().unwrap();
    let mut bytes = std::fs::read(&sst).unwrap();
    bytes[100] ^= 0x01; // first data block
    std::fs::write(&sst, &bytes).unwrap();
    let db = Db::open(dir.path(), Options::default()).unwrap();
    assert!(db.get("key00000").expect_err("checksum must fail").is_corruption());
    // A scan reports it too: either when it seeks to the first block or while iterating.
    let scan_failed = match db.iter() {
        Err(e) => e.is_corruption(),
        Ok(mut it) => it.any(|r| r.is_err_and(|e| e.is_corruption())),
    };
    assert!(scan_failed);
    // Keys in other blocks are still readable.
    assert_eq!(db.get("key01999").unwrap(), Some(b"value1999".to_vec()));
}

/// Fault hook that fails once `armed`, at `point` only, counting how often it fired.
fn hook(point: FaultPoint, armed: Arc<AtomicBool>, fired: Arc<AtomicUsize>) -> strata::FaultHook {
    Arc::new(move |p| {
        if p == point && armed.load(Ordering::SeqCst) {
            fired.fetch_add(1, Ordering::SeqCst);
            return Err(std::io::Error::other(format!("injected crash at {p:?}")));
        }
        Ok(())
    })
}

/// Runs a write workload until the injected fault stops the database, then "restarts" and checks
/// that the recovered state is exactly the set of acknowledged writes.
fn crash_during_background_work(point: FaultPoint) {
    let dir = tempfile::tempdir().unwrap();
    let armed = Arc::new(AtomicBool::new(false));
    let fired = Arc::new(AtomicUsize::new(0));
    let opts = Options {
        sync: SyncPolicy::Always,
        fault_hook: Some(hook(point, armed.clone(), fired.clone())),
        ..Options::small_for_testing()
    };
    let mut acked = Model::new();
    {
        let db = Db::open(dir.path(), opts).unwrap();
        armed.store(true, Ordering::SeqCst);
        let mut rng = Rng(42);
        for i in 0..20_000u32 {
            let k = format!("key{:04}", rng.next() % 600).into_bytes();
            let res = if i % 5 == 0 {
                db.delete(&k).map(|()| acked.remove(&k)).map(drop)
            } else {
                let v = format!("v{i}").into_bytes();
                db.put(&k, &v).map(|()| acked.insert(k, v)).map(drop)
            };
            if let Err(e) = res {
                assert!(matches!(e, strata::Error::Background(_)), "{e}");
                break;
            }
            if fired.load(Ordering::SeqCst) > 0 && i % 64 == 0 {
                // Let the error propagate; later writes must start failing.
                let _ = db.flush();
            }
        }
        assert!(fired.load(Ordering::SeqCst) > 0, "fault point {point:?} was never reached");
        assert!(db.flush().is_err(), "database must refuse work after a background failure");
    } // <- "crash": all in-memory state is discarded

    let opts = Options { sync: SyncPolicy::Always, ..Options::small_for_testing() };
    let db = Db::open(dir.path(), opts.clone()).unwrap();
    assert_eq!(contents(&db), acked, "after crash at {point:?}");
    // No leftovers: every table on disk is live, and only the fresh WAL exists.
    let live: usize = db.stats().levels.iter().map(|l| l.files).sum();
    assert_eq!(files_with_ext(dir.path(), "sst").len(), live, "orphan tables after {point:?}");
    assert_eq!(files_with_ext(dir.path(), "wal").len(), 1);
    // The recovered database keeps working and survives another restart.
    db.put("after", "crash").unwrap();
    db.compact().unwrap();
    drop(db);
    let db = Db::open(dir.path(), opts).unwrap();
    acked.insert(b"after".to_vec(), b"crash".to_vec());
    assert_eq!(contents(&db), acked);
}

#[test]
fn crash_while_writing_sstable() {
    crash_during_background_work(FaultPoint::TableWrite);
}

#[test]
fn crash_after_flush_before_manifest() {
    crash_during_background_work(FaultPoint::FlushBeforeManifest);
}

#[test]
fn crash_after_flush_manifest_before_wal_delete() {
    crash_during_background_work(FaultPoint::FlushBeforeWalDelete);
}

#[test]
fn crash_during_compaction_before_manifest() {
    crash_during_background_work(FaultPoint::CompactionBeforeManifest);
}

#[test]
fn crash_during_compaction_after_manifest() {
    crash_during_background_work(FaultPoint::CompactionAfterManifest);
}

#[test]
fn crash_while_switching_manifest_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let mut model = Model::new();
    {
        let db = Db::open(dir.path(), Options::small_for_testing()).unwrap();
        for i in 0..3000u32 {
            let (k, v) = (format!("k{:04}", i % 700), format!("v{i}"));
            db.put(&k, &v).unwrap();
            model.insert(k.into_bytes(), v.into_bytes());
        }
    }
    let armed = Arc::new(AtomicBool::new(true));
    let fired = Arc::new(AtomicUsize::new(0));
    let opts = Options {
        fault_hook: Some(hook(FaultPoint::ManifestBeforeCurrentSwap, armed, fired.clone())),
        ..Options::small_for_testing()
    };
    assert!(Db::open(dir.path(), opts).is_err());
    assert_eq!(fired.load(Ordering::SeqCst), 1);
    let db = Db::open(dir.path(), Options::small_for_testing()).unwrap();
    assert!(db.recovery_report().orphan_files_removed >= 2, "{:?}", db.recovery_report());
    assert_eq!(contents(&db), model);
}

#[test]
fn torn_manifest_tail_is_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let mut model = Model::new();
    {
        let db = Db::open(dir.path(), Options::small_for_testing()).unwrap();
        for i in 0..2000u32 {
            let (k, v) = (format!("k{i:04}"), format!("v{i}"));
            db.put(&k, &v).unwrap();
            model.insert(k.into_bytes(), v.into_bytes());
        }
        db.compact().unwrap();
    }
    // Append half of a record, as if the process died while appending a manifest edit.
    let current = std::fs::read_to_string(dir.path().join("CURRENT")).unwrap();
    let manifest = dir.path().join(current.trim());
    let mut bytes = std::fs::read(&manifest).unwrap();
    bytes.extend_from_slice(&[0x12, 0x34, 0x56, 0x78, 200, 0, 0, 0, 1, 2, 3]);
    std::fs::write(&manifest, &bytes).unwrap();
    let db = Db::open(dir.path(), Options::small_for_testing()).unwrap();
    assert_eq!(contents(&db), model);
}
