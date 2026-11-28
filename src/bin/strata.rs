//! Command-line interface for strata.

use std::io::Write;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};
use strata::{Db, Options, SyncPolicy};

#[derive(Parser)]
#[command(name = "strata", version, about = "Embeddable LSM-tree key-value store")]
struct Cli {
    /// Database directory (created if missing).
    #[arg(short, long, default_value = "strata-data", global = true)]
    dir: PathBuf,

    /// WAL fsync policy.
    #[arg(long, value_enum, default_value_t = Sync::Always, global = true)]
    sync: Sync,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Clone, Copy, ValueEnum)]
enum Sync {
    Always,
    /// fsync at most every 100 ms.
    Interval,
    Never,
}

#[derive(Subcommand)]
enum Cmd {
    /// Set a key.
    Put { key: String, value: String },
    /// Print a key's value.
    Get { key: String },
    /// Delete a key.
    Delete { key: String },
    /// Print key/value pairs in [from, to).
    Scan {
        #[arg(long)]
        from: Option<String>,
        #[arg(long)]
        to: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    /// Print engine statistics and level layout.
    Stats,
    /// Flush the memtable and compact until all levels are within target.
    Compact,
    /// Serve the RESP-like protocol over TCP (works with redis-cli).
    Serve {
        #[arg(long, default_value = "127.0.0.1:6380")]
        addr: String,
    },
    /// Crash-test helper: writes keys `{prefix}{i}` forever and prints `i` after each
    /// acknowledged write. Used by the process-kill test.
    #[command(hide = true)]
    Torture {
        #[arg(long)]
        prefix: String,
    },
}

fn main() {
    let cli = Cli::parse();
    if let Err(e) = run(cli) {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

fn run(cli: Cli) -> strata::Result<()> {
    let sync = match cli.sync {
        Sync::Always => SyncPolicy::Always,
        Sync::Interval => SyncPolicy::Interval(Duration::from_millis(100)),
        Sync::Never => SyncPolicy::Never,
    };
    let opts = match cli.cmd {
        // Tiny buffers so flushes and compactions happen constantly while being killed.
        Cmd::Torture { .. } => Options { sync, ..Options::small_for_testing() },
        _ => Options { sync, ..Options::default() },
    };
    let db = Db::open(&cli.dir, opts)?;
    let report = db.recovery_report();
    if !report.wal_tail_errors.is_empty() {
        eprintln!("recovery: {:?}", report.wal_tail_errors);
    }
    let mut out = std::io::stdout().lock();
    match cli.cmd {
        Cmd::Put { key, value } => db.put(key, value)?,
        Cmd::Get { key } => match db.get(key)? {
            Some(v) => writeln!(out, "{}", String::from_utf8_lossy(&v))?,
            None => {
                eprintln!("(not found)");
                std::process::exit(2);
            }
        },
        Cmd::Delete { key } => db.delete(key)?,
        Cmd::Scan { from, to, limit } => {
            use std::ops::Bound::*;
            let start = from.map_or(Unbounded, Included);
            let end = to.map_or(Unbounded, Excluded);
            for kv in db.scan((start, end))?.take(limit) {
                let (k, v) = kv?;
                writeln!(out, "{}\t{}", String::from_utf8_lossy(&k), String::from_utf8_lossy(&v))?;
            }
        }
        Cmd::Stats => write!(out, "{}", db.stats())?,
        Cmd::Compact => {
            db.compact()?;
            write!(out, "{}", db.stats())?;
        }
        Cmd::Serve { addr } => {
            let listener = TcpListener::bind(&addr)?;
            eprintln!("strata listening on {addr} (dir {})", cli.dir.display());
            strata::server::serve(Arc::new(db), listener)?;
        }
        Cmd::Torture { prefix } => {
            let value = vec![b'x'; 100];
            for i in 0u64.. {
                let mut batch = strata::WriteBatch::new();
                batch.put(format!("{prefix}{i:08}"), &value);
                if i % 10 == 9 {
                    // Overwrite and delete older keys too, so compaction has work to drop.
                    batch.put(format!("{prefix}{:08}", i - 5), format!("updated-{i}"));
                    batch.delete(format!("{prefix}{:08}", i - 9));
                }
                db.write(batch)?;
                writeln!(out, "{i}")?;
                out.flush()?;
            }
        }
    }
    Ok(())
}
