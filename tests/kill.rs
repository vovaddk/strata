//! Kills a real writer process at random moments and checks recovery.
//!
//! The child (`strata torture`) runs with `SyncPolicy::Always` and tiny memtables/levels, so it is
//! flushing and compacting almost constantly, and it prints `i` after write `i` is acknowledged.
//! The parent kills it (TerminateProcess / SIGKILL) after reading a random number of acks, then
//! reopens the directory. The recovered data must equal *exactly* the result of the first `m`
//! operations for some `m` >= the last ack the parent saw: no acknowledged write lost, no partial
//! batch, no holes, no resurrected deletes. Rounds reuse the directory, so each round also
//! recovers from the previous round's crash.
//!
//! A process kill leaves the OS page cache intact; power-loss durability is covered by
//! `tests/crash.rs` (lost unsynced WAL tails are modeled as truncation).

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

use strata::{Db, Options};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn key(prefix: &str, i: u64) -> Vec<u8> {
    format!("{prefix}{i:08}").into_bytes()
}

/// Mirror of the torture workload: the state after operations `0..=m`.
fn apply_op(model: &mut Model, prefix: &str, i: u64) {
    model.insert(key(prefix, i), vec![b'x'; 100]);
    if i % 10 == 9 {
        model.insert(key(prefix, i - 5), format!("updated-{i}").into_bytes());
        model.remove(&key(prefix, i - 9));
    }
}

#[test]
fn kill_writer_process_repeatedly() {
    let dir = tempfile::tempdir().unwrap();
    let exe = env!("CARGO_BIN_EXE_strata");
    let mut expected_rounds: Vec<(String, Model)> = Vec::new();
    // Kill points spread from "during the first flush" to "deep into compactions".
    // The delay after the last ack read lets the writer (and its background thread) run on, so
    // the kill lands at an arbitrary point rather than right after an acknowledgement.
    let kill_after = [
        (37u64, 0u64),
        (400, 0),
        (1234, 3),
        (90, 7),
        (2500, 1),
        (777, 11),
        (1500, 5),
        (300, 2),
        (2000, 9),
        (650, 4),
    ];
    let (mut mid_flush, mut mid_table_write) = (0, 0);

    for (round, &(acks_to_read, delay_ms)) in kill_after.iter().enumerate() {
        let prefix = format!("r{round}-");
        let mut child = Command::new(exe)
            .args(["--dir", dir.path().to_str().unwrap(), "--sync", "always", "torture", "--prefix", &prefix])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut last_ack = None;
        for _ in 0..acks_to_read {
            match lines.next() {
                Some(Ok(l)) => last_ack = Some(l.trim().parse::<u64>().unwrap()),
                other => panic!("writer died early: {other:?}"),
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(delay_ms));
        child.kill().unwrap();
        child.wait().unwrap();
        let last_ack = last_ack.unwrap();

        let db = Db::open(dir.path(), Options::small_for_testing()).unwrap();
        let all: Model = db.iter().unwrap().collect::<strata::Result<_>>().unwrap();

        // Every earlier round must be intact.
        for (p, m) in &expected_rounds {
            let got: Model = all
                .iter()
                .filter(|(k, _)| k.starts_with(p.as_bytes()))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            assert_eq!(&got, m, "round {p} changed after a later crash");
        }

        // This round: find the operation prefix the database reflects. Key `i` is written by
        // operation `i` and only deleted 9 operations later, so the largest key present is `m`.
        let this: Model = all
            .iter()
            .filter(|(k, _)| k.starts_with(prefix.as_bytes()))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let m = this
            .keys()
            .map(|k| std::str::from_utf8(&k[prefix.len()..]).unwrap().parse::<u64>().unwrap())
            .max()
            .expect("round wrote nothing");
        assert!(m >= last_ack, "round {round}: acknowledged write {last_ack} lost (recovered up to {m})");
        let mut model = Model::new();
        for i in 0..=m {
            apply_op(&mut model, &prefix, i);
        }
        assert_eq!(this, model, "round {round}: recovered state is not a prefix of the operations");
        let stats = db.stats();
        let report = db.recovery_report();
        mid_flush += usize::from(report.wal_files_replayed > 1);
        mid_table_write += usize::from(report.orphan_files_removed > 0);
        eprintln!(
            "round {round}: acked {last_ack}, recovered {m}, report {:?}, tables {:?}",
            db.recovery_report(),
            stats.levels.iter().map(|l| l.files).collect::<Vec<_>>()
        );
        expected_rounds.push((prefix, model));
    }
    eprintln!(
        "{} kills: {mid_flush} with a sealed memtable awaiting flush, {mid_table_write} with a half-written table",
        kill_after.len()
    );
}
