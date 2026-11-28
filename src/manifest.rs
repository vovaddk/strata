//! The manifest: a log of [`VersionEdit`]s describing which tables are live.
//!
//! `CURRENT` names the active manifest file. Every metadata change (flush, compaction) is a
//! single checksummed manifest record that is fsynced *before* the change takes effect in memory,
//! so after a crash the manifest describes exactly the last committed set of tables. Each open
//! starts a fresh manifest whose first record is a snapshot of the whole version, and switches
//! `CURRENT` to it with an atomic rename; this bounds manifest growth to one session.

use std::path::Path;

use crate::error::{Error, Result};
use crate::files::{self, CURRENT};
use crate::key::SeqNo;
use crate::log::{LogWriter, read_log};
use crate::options::{FaultPoint, Options};
use crate::version::{LevelsMeta, NUM_LEVELS, VersionEdit, apply_meta};

pub struct Manifest {
    writer: LogWriter,
}

impl Manifest {
    /// Writes a new manifest containing `snapshot` and makes it current.
    pub fn create(dir: &Path, number: u64, snapshot: &VersionEdit, opts: &Options) -> Result<Self> {
        let name = files::manifest_name(number);
        let mut writer = LogWriter::create(&dir.join(&name))?;
        writer.append(&snapshot.encode())?;
        writer.sync()?;
        opts.fault(FaultPoint::ManifestBeforeCurrentSwap)?;
        files::set_current(dir, &name)?;
        Ok(Manifest { writer })
    }

    /// Appends `edit` and fsyncs. Once this returns, the edit survives a crash.
    pub fn append(&mut self, edit: &VersionEdit) -> Result<()> {
        self.writer.append(&edit.encode())?;
        self.writer.sync()?;
        Ok(())
    }
}

/// State reconstructed from the manifest named by `CURRENT`.
#[derive(Debug)]
pub struct Recovered {
    pub levels: LevelsMeta,
    pub log_number: u64,
    pub next_file: u64,
    pub last_seq: SeqNo,
    pub manifest_number: u64,
}

/// Replays the current manifest. Returns `None` for a directory without `CURRENT`.
pub fn recover(dir: &Path) -> Result<Option<Recovered>> {
    let current = match std::fs::read_to_string(dir.join(CURRENT)) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let name = current.trim_end();
    let Some(files::FileKind::Manifest(number)) = files::parse_file_name(name) else {
        return Err(Error::corruption(format!("CURRENT names {name:?}, not a manifest")));
    };
    let data = std::fs::read(dir.join(name))
        .map_err(|e| Error::corruption(format!("cannot read {name} named by CURRENT: {e}")))?;
    let contents = read_log(&data);
    // A damaged final record is an edit whose fsync never completed, so it was never
    // acknowledged and nothing depends on it. Damage followed by more records is corruption.
    if contents.mid_log {
        return Err(Error::corruption(format!("{name}: damaged record before end of log")));
    }
    if contents.records.is_empty() {
        return Err(Error::corruption(format!("{name}: no valid records")));
    }
    let mut r = Recovered {
        levels: vec![Vec::new(); NUM_LEVELS],
        log_number: 0,
        next_file: 0,
        last_seq: 0,
        manifest_number: number,
    };
    for rec in contents.records {
        let edit = VersionEdit::decode(rec)?;
        apply_meta(&mut r.levels, &edit)?;
        if let Some(n) = edit.log_number {
            r.log_number = n;
        }
        if let Some(n) = edit.next_file_number {
            r.next_file = n;
        }
        if let Some(s) = edit.last_sequence {
            r.last_seq = r.last_seq.max(s);
        }
    }
    r.next_file = r.next_file.max(number + 1);
    Ok(Some(r))
}
