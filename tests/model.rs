//! Property test: strata must behave exactly like a `BTreeMap` under any sequence of puts,
//! deletes, batches, reads, range scans, snapshots, flushes, compactions and reopens.
//!
//! Tiny memtables and levels make every few operations trigger a flush, and compactions run in
//! the background concurrently with the operations, so the interleavings differ run to run.
//! Set `PROPTEST_CASES` to run more cases (default 64).

use std::collections::BTreeMap;
use std::ops::Bound;

use proptest::prelude::*;
use strata::{Db, Options, Snapshot, SyncPolicy, WriteBatch};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Debug, Clone)]
enum Op {
    Put(u8, Vec<u8>),
    Delete(u8),
    Batch(Vec<(u8, Option<Vec<u8>>)>),
    Get(u8),
    Scan(u8, u8, bool),
    TakeSnapshot,
    CheckSnapshots,
    Flush,
    Compact,
    Reopen,
}

/// Keys `k0`..`k79`: varying lengths with shared prefixes (`k1`, `k10`, `k11`, ...) to exercise
/// prefix compression and restart points.
fn key(i: u8) -> Vec<u8> {
    format!("k{i}").into_bytes()
}

fn value() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..48)
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        30 => (0..80u8, value()).prop_map(|(k, v)| Op::Put(k, v)),
        10 => (0..80u8).prop_map(Op::Delete),
        6 => prop::collection::vec((0..80u8, prop::option::of(value())), 1..8).prop_map(Op::Batch),
        10 => (0..80u8).prop_map(Op::Get),
        5 => (0..80u8, 0..80u8, any::<bool>()).prop_map(|(a, b, inc)| Op::Scan(a, b, inc)),
        2 => Just(Op::TakeSnapshot),
        3 => Just(Op::CheckSnapshots),
        2 => Just(Op::Flush),
        1 => Just(Op::Compact),
        2 => Just(Op::Reopen),
    ]
}

fn opts() -> Options {
    Options {
        sync: SyncPolicy::Never,
        memtable_size: 2 << 10,
        target_file_size: 2 << 10,
        base_level_size: 4 << 10,
        ..Options::small_for_testing()
    }
}

fn scan_model(m: &Model, lo: &[u8], hi: &[u8], inclusive: bool) -> Vec<(Vec<u8>, Vec<u8>)> {
    let end = if inclusive { Bound::Included(hi.to_vec()) } else { Bound::Excluded(hi.to_vec()) };
    if lo > hi || (lo == hi && !inclusive) {
        return Vec::new();
    }
    m.range((Bound::Included(lo.to_vec()), end)).map(|(k, v)| (k.clone(), v.clone())).collect()
}

fn all(it: strata::Result<strata::DbIterator>) -> Vec<(Vec<u8>, Vec<u8>)> {
    it.unwrap().collect::<strata::Result<Vec<_>>>().unwrap()
}

fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Db::open(dir.path(), opts()).unwrap();
    let mut model = Model::new();
    let mut snaps: Vec<(Snapshot, Model)> = Vec::new();

    for (step, op) in ops.into_iter().enumerate() {
        match op {
            Op::Put(k, v) => {
                db.put(key(k), &v).unwrap();
                model.insert(key(k), v);
            }
            Op::Delete(k) => {
                db.delete(key(k)).unwrap();
                model.remove(&key(k));
            }
            Op::Batch(ops) => {
                let mut b = WriteBatch::new();
                for (k, v) in ops {
                    match v {
                        Some(v) => {
                            b.put(key(k), &v);
                            model.insert(key(k), v);
                        }
                        None => {
                            b.delete(key(k));
                            model.remove(&key(k));
                        }
                    }
                }
                db.write(b).unwrap();
            }
            Op::Get(k) => {
                prop_assert_eq!(
                    db.get(key(k)).unwrap(),
                    model.get(&key(k)).cloned(),
                    "step {} get k{}",
                    step,
                    k
                );
            }
            Op::Scan(a, b, inclusive) => {
                let (lo, hi) = (key(a), key(b));
                let got = if inclusive {
                    all(db.scan(lo.as_slice()..=hi.as_slice()))
                } else {
                    all(db.scan(lo.as_slice()..hi.as_slice()))
                };
                prop_assert_eq!(got, scan_model(&model, &lo, &hi, inclusive), "step {} scan", step);
            }
            Op::TakeSnapshot => {
                if snaps.len() == 4 {
                    snaps.remove(0);
                }
                snaps.push((db.snapshot(), model.clone()));
            }
            Op::CheckSnapshots => {
                for (i, (s, m)) in snaps.iter().enumerate() {
                    let expect: Vec<_> = m.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                    prop_assert_eq!(all(s.iter()), expect, "step {} snapshot {}", step, i);
                    for k in [0u8, 7, 42, 79] {
                        prop_assert_eq!(s.get(key(k)).unwrap(), m.get(&key(k)).cloned());
                    }
                }
            }
            Op::Flush => db.flush().unwrap(),
            Op::Compact => db.compact().unwrap(),
            Op::Reopen => {
                snaps.clear(); // snapshots are in-memory only
                drop(db);
                db = Db::open(dir.path(), opts()).unwrap();
            }
        }
    }
    let expect: Vec<_> = model.into_iter().collect();
    prop_assert_eq!(all(db.iter()), expect.clone(), "final state");
    snaps.clear();
    drop(db);
    let db = Db::open(dir.path(), opts()).unwrap();
    prop_assert_eq!(all(db.iter()), expect, "final state after reopen");
    Ok(())
}

fn cases() -> u32 {
    std::env::var("PROPTEST_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(64)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: cases(), ..ProptestConfig::default() })]

    #[test]
    fn behaves_like_btreemap(ops in prop::collection::vec(op(), 1..400)) {
        run(ops)?;
    }
}
