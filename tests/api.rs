//! End-to-end behaviour of the public API.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use strata::{Db, Options, SyncPolicy, WriteBatch};

fn small() -> Options {
    Options { sync: SyncPolicy::Never, ..Options::small_for_testing() }
}

fn collect(it: strata::DbIterator) -> Vec<(Vec<u8>, Vec<u8>)> {
    it.collect::<strata::Result<Vec<_>>>().unwrap()
}

#[test]
fn put_get_delete_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), Options::default()).unwrap();
        assert!(db.recovery_report().created);
        db.put("a", "1").unwrap();
        db.put("b", "2").unwrap();
        db.delete("a").unwrap();
        db.put("", "empty key is fine").unwrap();
        assert_eq!(db.get("a").unwrap(), None);
        assert_eq!(db.get("b").unwrap(), Some(b"2".to_vec()));
    }
    let db = Db::open(dir.path(), Options::default()).unwrap();
    assert!(!db.recovery_report().created);
    assert_eq!(db.recovery_report().wal_records_replayed, 4);
    assert_eq!(db.get("a").unwrap(), None);
    assert_eq!(db.get("b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(db.get("").unwrap(), Some(b"empty key is fine".to_vec()));
}

#[test]
fn second_open_of_same_directory_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let _db = Db::open(dir.path(), Options::default()).unwrap();
    assert!(matches!(Db::open(dir.path(), Options::default()), Err(strata::Error::Locked(_))));
}

#[test]
fn many_writes_flush_and_compact_across_levels() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), small()).unwrap();
    let mut model = BTreeMap::new();
    for round in 0..3u32 {
        for i in 0..3000u32 {
            let k = format!("key{:05}", (i * 7919) % 3000);
            if (i + round) % 11 == 0 {
                db.delete(&k).unwrap();
                model.remove(k.as_bytes());
            } else {
                let v = format!("v{round}-{i}");
                db.put(&k, &v).unwrap();
                model.insert(k.into_bytes(), v.into_bytes());
            }
        }
    }
    db.compact().unwrap();
    let stats = db.stats();
    assert!(stats.flushes > 10, "{stats}");
    assert!(stats.compactions > 0, "{stats}");
    assert!(stats.levels.iter().skip(2).any(|l| l.files > 0), "expected data below L1: {stats}");
    let expect: Vec<_> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    assert_eq!(collect(db.iter().unwrap()), expect);
    for (k, v) in model.iter().take(200) {
        assert_eq!(db.get(k).unwrap().as_ref(), Some(v));
    }
    drop(db);
    let db = Db::open(dir.path(), small()).unwrap();
    assert_eq!(collect(db.iter().unwrap()), expect);
}

#[test]
fn range_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), small()).unwrap();
    for k in ["a", "b", "ba", "bb", "c", "d"] {
        db.put(k, k).unwrap();
    }
    let keys = |it| collect(it).into_iter().map(|(k, _)| String::from_utf8(k).unwrap()).collect::<Vec<_>>();
    assert_eq!(keys(db.scan("b".."c").unwrap()), ["b", "ba", "bb"]);
    assert_eq!(keys(db.scan("b"..="c").unwrap()), ["b", "ba", "bb", "c"]);
    assert_eq!(keys(db.scan("ba"..).unwrap()), ["ba", "bb", "c", "d"]);
    assert_eq!(keys(db.scan(.."b").unwrap()), ["a"]);
    use std::ops::Bound::*;
    assert_eq!(keys(db.scan::<&str, _>((Excluded("b"), Included("c"))).unwrap()), ["ba", "bb", "c"]);
    assert_eq!(keys(db.scan("x".."y").unwrap()), Vec::<String>::new());
}

#[test]
fn snapshot_is_stable_across_writes_flushes_and_compactions() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), small()).unwrap();
    for i in 0..500u32 {
        db.put(format!("k{i:04}"), "old").unwrap();
    }
    let snap = db.snapshot();
    let iter_before = db.scan("k0100".."k0200").unwrap();
    for i in 0..500u32 {
        if i % 2 == 0 {
            db.delete(format!("k{i:04}")).unwrap();
        } else {
            db.put(format!("k{i:04}"), "new").unwrap();
        }
    }
    for i in 500..3000u32 {
        db.put(format!("k{i:04}"), "filler-to-force-compactions").unwrap();
    }
    db.compact().unwrap();
    assert!(db.stats().compactions > 0);

    assert_eq!(snap.get("k0002").unwrap(), Some(b"old".to_vec()));
    assert_eq!(db.get("k0002").unwrap(), None);
    assert_eq!(db.get("k0003").unwrap(), Some(b"new".to_vec()));
    let at_snap = collect(snap.iter().unwrap());
    assert_eq!(at_snap.len(), 500);
    assert!(at_snap.iter().all(|(_, v)| v == b"old"));
    // An iterator created before the churn sees the old state too.
    let before = collect(iter_before);
    assert_eq!(before.len(), 100);
    assert!(before.iter().all(|(_, v)| v == b"old"));
    drop(snap);
    // Once the snapshot is gone, a later compaction may drop the old versions.
    db.compact().unwrap();
    assert_eq!(collect(db.scan("k0000".."k0500").unwrap()).len(), 250);
}

#[test]
fn write_batch_is_atomic_for_concurrent_readers() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(dir.path(), small()).unwrap());
    // Invariant maintained by every batch: the values of a, b, c sum to 300.
    let mut b = WriteBatch::new();
    b.put("a", "100").put("b", "100").put("c", "100");
    db.write(b).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let reader = {
        let (db, stop) = (db.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut checks = 0;
            while !stop.load(Ordering::Relaxed) {
                let sum: i64 = collect(db.iter().unwrap())
                    .iter()
                    .filter(|(k, _)| k.len() == 1)
                    .map(|(_, v)| std::str::from_utf8(v).unwrap().parse::<i64>().unwrap())
                    .sum();
                assert_eq!(sum, 300, "observed a partial batch");
                checks += 1;
            }
            checks
        })
    };
    for i in 0..2000i64 {
        let x = i % 100;
        let mut b = WriteBatch::new();
        b.put("a", x.to_string()).put("b", (200 - x).to_string()).put("c", "100");
        b.put(format!("filler{i:05}"), "f");
        db.write(b).unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    assert!(reader.join().unwrap() > 0);
}

#[test]
fn concurrent_writers_and_readers() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(dir.path(), small()).unwrap());
    let writers: Vec<_> = (0..4)
        .map(|t| {
            let db = db.clone();
            std::thread::spawn(move || {
                for i in 0..1500u32 {
                    db.put(format!("t{t}-{i:05}"), format!("{i}")).unwrap();
                    if i % 3 == 0 {
                        assert_eq!(
                            db.get(format!("t{t}-{i:05}")).unwrap(),
                            Some(format!("{i}").into_bytes())
                        );
                    }
                }
            })
        })
        .collect();
    for w in writers {
        w.join().unwrap();
    }
    db.compact().unwrap();
    assert_eq!(collect(db.iter().unwrap()).len(), 6000);
}

#[test]
fn large_values_and_keys() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), small()).unwrap();
    let big = vec![7u8; 300_000];
    let long_key = vec![b'k'; 10_000];
    db.put(&long_key, &big).unwrap();
    db.put("small", "x").unwrap();
    db.compact().unwrap();
    drop(db);
    let db = Db::open(dir.path(), small()).unwrap();
    assert_eq!(db.get(&long_key).unwrap(), Some(big));
    assert_eq!(db.get("small").unwrap(), Some(b"x".to_vec()));
}

#[test]
fn read_counters_show_bloom_filter_at_work() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), small()).unwrap();
    for i in 0..5000u32 {
        db.put(format!("key{i:06}"), "v").unwrap();
    }
    db.compact().unwrap();
    let before = db.stats();
    for i in 0..1000u32 {
        // Misses that fall inside table key ranges, so only the bloom filter can reject them.
        assert_eq!(db.get(format!("key{i:06}x")).unwrap(), None);
    }
    let after = db.stats();
    let probed = after.tables_probed - before.tables_probed;
    let rejected = after.bloom_negatives - before.bloom_negatives;
    // A miss that falls in the gap between two files' key ranges probes no table at all.
    assert!(probed >= 900, "only {probed} probes");
    assert!(rejected * 100 >= probed * 95, "bloom rejected only {rejected}/{probed}");
}
