//! The database: open/recovery, the write path, reads, snapshots and the background worker.
//!
//! Concurrency model:
//! * `writer` mutex serializes writes. A write appends one WAL record, inserts into the active
//!   memtable, then publishes its sequence numbers by bumping `visible_seq`. Readers never look
//!   past `visible_seq`, so a batch becomes visible atomically.
//! * `state` mutex guards the memtable list and the current `Version`. Readers hold it only long
//!   enough to clone a few `Arc`s.
//! * One background thread flushes sealed memtables (priority) and runs compactions. It is the
//!   only code that changes the version, so compactions never race with each other.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::batch::{self, WriteBatch};
use crate::compaction::{self, Compaction};
use crate::error::{Error, Result};
use crate::files::{self, FileKind};
use crate::iter::{DbIterator, InternalIterator, MergingIterator};
use crate::key::{self, MAX_SEQ, SeqNo, ValueKind};
use crate::log::{LogWriter, read_log};
use crate::manifest::{self, Manifest};
use crate::memtable::{Lookup, MemIter, Memtable};
use crate::options::{FaultPoint, Options, SyncPolicy};
use crate::sstable::cache::BlockCache;
use crate::sstable::{Table, TableBuilder, TableSummary};
use crate::stats::{self, Stats, StatsSnapshot};
use crate::version::{FileMeta, NUM_LEVELS, TableFile, Version, VersionEdit};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// What `Db::open` found and repaired while recovering.
#[derive(Debug, Clone, Default)]
pub struct RecoveryReport {
    /// `true` if the directory held no database and a new one was created.
    pub created: bool,
    pub wal_files_replayed: usize,
    pub wal_records_replayed: u64,
    /// Bytes discarded from WAL tails that were torn or failed their checksum.
    pub wal_bytes_dropped: u64,
    /// One line per damaged WAL tail.
    pub wal_tail_errors: Vec<String>,
    /// Leftover files from interrupted flushes/compactions/opens that were deleted.
    pub orphan_files_removed: usize,
}

struct Writer {
    wal: LogWriter,
    last_sync: Instant,
}

struct Sealed {
    mem: Arc<Memtable>,
    wal: u64,
}

struct State {
    mem: Arc<Memtable>,
    mem_wal: u64,
    /// Sealed memtables waiting for flush, oldest first.
    imm: VecDeque<Sealed>,
    version: Arc<Version>,
    bg_error: Option<String>,
    bg_busy: bool,
    compact_pointers: Vec<Vec<u8>>,
}

pub(crate) struct DbInner {
    dir: PathBuf,
    opts: Options,
    writer: Mutex<Writer>,
    state: Mutex<State>,
    cv: Condvar,
    visible_seq: AtomicU64,
    snapshots: Mutex<BTreeMap<SeqNo, usize>>,
    next_file: AtomicU64,
    manifest: Mutex<Manifest>,
    cache: Arc<BlockCache>,
    stats: Arc<Stats>,
    shutdown: AtomicBool,
    recovery: RecoveryReport,
    _lock: File,
}

/// An open database. All methods take `&self`; share it between threads with `Arc<Db>`.
pub struct Db {
    inner: Arc<DbInner>,
    bg: Option<JoinHandle<()>>,
}

/// A consistent read view. Reads through a snapshot see exactly the writes that were visible
/// when it was taken, regardless of later writes, flushes or compactions.
pub struct Snapshot {
    inner: Arc<DbInner>,
    seq: SeqNo,
}

enum Work {
    Flush(Arc<Memtable>, u64),
    Compact(Compaction),
}

fn open_table_file(
    dir: &Path,
    meta: &FileMeta,
    cache: &Arc<BlockCache>,
    stats: &Arc<Stats>,
) -> Result<Arc<TableFile>> {
    let table = Table::open(dir, meta.number, cache.clone(), stats.clone())?;
    Ok(Arc::new(TableFile::new(meta.clone(), table, files::table_path(dir, meta.number))))
}

/// Writes a memtable out as one SSTable. Returns `None` for an empty memtable.
fn write_memtable(dir: &Path, number: u64, mem: &Memtable, opts: &Options) -> Result<Option<TableSummary>> {
    if mem.is_empty() {
        return Ok(None);
    }
    let mut b = TableBuilder::create(&files::table_path(dir, number), opts)?;
    mem.for_each(|k, v| b.add(k, v))?;
    Ok(Some(b.finish()?))
}

fn to_owned_bound<K: AsRef<[u8]>>(b: Bound<&K>) -> Bound<Vec<u8>> {
    match b {
        Bound::Included(k) => Bound::Included(k.as_ref().to_vec()),
        Bound::Excluded(k) => Bound::Excluded(k.as_ref().to_vec()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

impl Db {
    /// Opens (or creates) the database in `path`, recovering from the WAL and manifest.
    pub fn open(path: impl AsRef<Path>, opts: Options) -> Result<Db> {
        opts.validate()?;
        let dir = path.as_ref().to_path_buf();
        if !dir.exists() {
            if !opts.create_if_missing {
                return Err(Error::InvalidArgument(format!("{} does not exist", dir.display())));
            }
            std::fs::create_dir_all(&dir)?;
        }
        let lock_file =
            OpenOptions::new().create(true).truncate(false).write(true).open(dir.join(files::LOCK))?;
        if lock_file.try_lock().is_err() {
            return Err(Error::Locked(dir));
        }

        let stats = Arc::new(Stats::default());
        let cache = Arc::new(BlockCache::new(opts.block_cache_size));
        let mut report = RecoveryReport::default();

        let recovered = manifest::recover(&dir)?;
        report.created = recovered.is_none();
        let (levels_meta, log_number, mut next_file, mut last_seq, old_manifest) = match recovered {
            Some(r) => (r.levels, r.log_number, r.next_file, r.last_seq, Some(r.manifest_number)),
            None => (vec![Vec::new(); NUM_LEVELS], 0, 1, 0, None),
        };

        // Inventory the directory.
        let mut wals = Vec::new();
        let mut tables = Vec::new();
        let mut stale = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(kind) = name.to_str().and_then(files::parse_file_name) else { continue };
            match kind {
                FileKind::Wal(n) => {
                    next_file = next_file.max(n + 1);
                    wals.push(n);
                }
                FileKind::Table(n) => {
                    next_file = next_file.max(n + 1);
                    tables.push(n);
                }
                FileKind::Manifest(n) => {
                    next_file = next_file.max(n + 1);
                    if Some(n) != old_manifest {
                        stale.push(entry.path());
                    }
                }
                FileKind::Temp => stale.push(entry.path()),
                FileKind::Current | FileKind::Lock => {}
            }
        }
        wals.sort_unstable();

        // Replay every WAL not yet reflected in tables into one memtable.
        let mem = Memtable::new();
        for &n in wals.iter().filter(|&&n| n >= log_number) {
            replay_wal(&files::wal_path(&dir, n), &mem, &mut last_seq, &opts, &mut report)?;
            report.wal_files_replayed += 1;
        }

        // Tables not referenced by the manifest are leftovers of interrupted work.
        let live: std::collections::HashSet<u64> = levels_meta.iter().flatten().map(|f| f.number).collect();
        for n in tables.iter().filter(|n| !live.contains(n)) {
            stale.push(files::table_path(&dir, *n));
        }
        for p in &stale {
            if std::fs::remove_file(p).is_ok() {
                report.orphan_files_removed += 1;
            }
        }

        let mut version = Version::open(&levels_meta, |m| open_table_file(&dir, m, &cache, &stats))?;

        // Persist the recovered memtable as an L0 table so the old WALs can go.
        let mut edit = VersionEdit::default();
        let mut opened = HashMap::new();
        if let Some(s) = write_memtable(&dir, next_file, &mem, &opts)? {
            let meta = FileMeta::new(next_file, s);
            opened.insert(next_file, open_table_file(&dir, &meta, &cache, &stats)?);
            edit.added.push((0, meta));
            next_file += 1;
        }
        version = version.apply(&edit, &opened)?;
        drop(mem);

        let wal_number = next_file;
        let wal = LogWriter::create(&files::wal_path(&dir, wal_number))?;
        let manifest_number = wal_number + 1;
        next_file = manifest_number + 1;
        files::sync_dir(&dir)?;
        let mut snapshot = version.snapshot_edit();
        snapshot.log_number = Some(wal_number);
        snapshot.next_file_number = Some(next_file);
        snapshot.last_sequence = Some(last_seq);
        let manifest = Manifest::create(&dir, manifest_number, &snapshot, &opts)?;

        // The new manifest is current: the old one and every replayed WAL are now garbage.
        if let Some(n) = old_manifest {
            let _ = std::fs::remove_file(dir.join(files::manifest_name(n)));
        }
        for &n in &wals {
            let _ = std::fs::remove_file(files::wal_path(&dir, n));
        }

        let inner = Arc::new(DbInner {
            dir,
            writer: Mutex::new(Writer { wal, last_sync: Instant::now() }),
            state: Mutex::new(State {
                mem: Arc::new(Memtable::new()),
                mem_wal: wal_number,
                imm: VecDeque::new(),
                version: Arc::new(version),
                bg_error: None,
                bg_busy: false,
                compact_pointers: vec![Vec::new(); NUM_LEVELS],
            }),
            cv: Condvar::new(),
            visible_seq: AtomicU64::new(last_seq),
            snapshots: Mutex::new(BTreeMap::new()),
            next_file: AtomicU64::new(next_file),
            manifest: Mutex::new(manifest),
            cache,
            stats,
            shutdown: AtomicBool::new(false),
            recovery: report,
            opts,
            _lock: lock_file,
        });
        let bg_inner = inner.clone();
        let bg =
            std::thread::Builder::new().name("strata-bg".into()).spawn(move || bg_inner.background_loop())?;
        Ok(Db { inner, bg: Some(bg) })
    }

    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<()> {
        let mut b = WriteBatch::new();
        b.put(key, value);
        self.write(b)
    }

    pub fn delete(&self, key: impl AsRef<[u8]>) -> Result<()> {
        let mut b = WriteBatch::new();
        b.delete(key);
        self.write(b)
    }

    /// Applies all operations of `batch` atomically: after a crash either all of them or none
    /// are present, and concurrent readers never observe a partial batch.
    pub fn write(&self, mut batch: WriteBatch) -> Result<()> {
        self.inner.write(&mut batch)
    }

    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        self.inner.get(key.as_ref(), self.inner.visible_seq.load(Ordering::Acquire))
    }

    /// Iterates `range` in key order as of now. The iterator is a stable snapshot.
    pub fn scan<K: AsRef<[u8]>, R: RangeBounds<K>>(&self, range: R) -> Result<DbIterator> {
        let seq = self.inner.visible_seq.load(Ordering::Acquire);
        self.inner.scan(to_owned_bound(range.start_bound()), to_owned_bound(range.end_bound()), seq)
    }

    /// Iterates the whole database in key order.
    pub fn iter(&self) -> Result<DbIterator> {
        self.scan::<&[u8], _>(..)
    }

    /// Takes a consistent read snapshot.
    pub fn snapshot(&self) -> Snapshot {
        let mut snaps = lock(&self.inner.snapshots);
        let seq = self.inner.visible_seq.load(Ordering::Acquire);
        *snaps.entry(seq).or_insert(0) += 1;
        Snapshot { inner: self.inner.clone(), seq }
    }

    /// Seals the active memtable and waits until every sealed memtable is on disk.
    pub fn flush(&self) -> Result<()> {
        {
            let mut w = lock(&self.inner.writer);
            let mut st = lock(&self.inner.state);
            if !st.mem.is_empty() {
                self.inner.rotate(&mut w, &mut st)?;
            }
        }
        let mut st = lock(&self.inner.state);
        loop {
            if let Some(e) = &st.bg_error {
                return Err(Error::Background(e.clone()));
            }
            if st.imm.is_empty() {
                return Ok(());
            }
            st = self.inner.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Blocks until no flush or compaction is pending or running.
    pub fn wait_for_compactions(&self) -> Result<()> {
        let mut st = lock(&self.inner.state);
        loop {
            if let Some(e) = &st.bg_error {
                return Err(Error::Background(e.clone()));
            }
            let idle = st.imm.is_empty()
                && !st.bg_busy
                && compaction::pick(&st.version, &self.inner.opts, &st.compact_pointers).is_none();
            if idle {
                return Ok(());
            }
            st = self.inner.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Flushes the memtable and runs compactions until every level is within its target.
    pub fn compact(&self) -> Result<()> {
        self.flush()?;
        self.wait_for_compactions()
    }

    pub fn stats(&self) -> StatsSnapshot {
        let levels = lock(&self.inner.state).version.level_stats();
        self.inner.stats.snapshot(levels)
    }

    pub fn recovery_report(&self) -> &RecoveryReport {
        &self.inner.recovery
    }

    pub fn path(&self) -> &Path {
        &self.inner.dir
    }

    /// Bytes currently held in the block cache.
    pub fn block_cache_usage(&self) -> usize {
        self.inner.cache.used()
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        // Closing makes acknowledged writes durable even under `SyncPolicy::Never`.
        let _ = lock(&self.inner.writer).wal.sync();
        self.inner.shutdown.store(true, Ordering::SeqCst);
        {
            let _st = lock(&self.inner.state);
            self.inner.cv.notify_all();
        }
        if let Some(h) = self.bg.take() {
            let _ = h.join();
        }
    }
}

impl Snapshot {
    /// Sequence number of the last write visible through this snapshot.
    pub fn sequence(&self) -> SeqNo {
        self.seq
    }

    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        self.inner.get(key.as_ref(), self.seq)
    }

    pub fn scan<K: AsRef<[u8]>, R: RangeBounds<K>>(&self, range: R) -> Result<DbIterator> {
        self.inner.scan(to_owned_bound(range.start_bound()), to_owned_bound(range.end_bound()), self.seq)
    }

    pub fn iter(&self) -> Result<DbIterator> {
        self.scan::<&[u8], _>(..)
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let mut snaps = lock(&self.inner.snapshots);
        if let Some(c) = snaps.get_mut(&self.seq) {
            *c -= 1;
            if *c == 0 {
                snaps.remove(&self.seq);
            }
        }
    }
}

fn replay_wal(
    path: &Path,
    mem: &Memtable,
    last_seq: &mut SeqNo,
    opts: &Options,
    report: &mut RecoveryReport,
) -> Result<()> {
    let data = std::fs::read(path)?;
    let contents = read_log(&data);
    if let Some(err) = contents.error {
        let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        if contents.mid_log && opts.paranoid_checks {
            return Err(Error::corruption(format!(
                "{name}: {err:?} at offset {} with valid data after it",
                contents.valid_len
            )));
        }
        let dropped = data.len() as u64 - contents.valid_len;
        report.wal_bytes_dropped += dropped;
        report
            .wal_tail_errors
            .push(format!("{name}: {err:?} at offset {}, dropped {dropped} bytes", contents.valid_len));
    }
    for rec in contents.records {
        let (first, ops) = batch::decode_record(rec)?;
        let n = ops.len() as u64;
        for (i, op) in ops.into_iter().enumerate() {
            mem.insert(first + i as u64, op.kind, op.key, op.value);
        }
        if n > 0 {
            *last_seq = (*last_seq).max(first + n - 1);
        }
        report.wal_records_replayed += 1;
    }
    Ok(())
}

impl DbInner {
    fn set_bg_error(&self, msg: String) {
        let mut st = lock(&self.state);
        st.bg_error.get_or_insert(msg);
        self.cv.notify_all();
    }

    fn write(&self, batch: &mut WriteBatch) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let mut w = lock(&self.writer);
        let mem = self.make_room(&mut w)?;
        let first = self.visible_seq.load(Ordering::Acquire) + 1;
        let last = first + batch.len() as u64 - 1;
        if last > MAX_SEQ {
            return Err(Error::InvalidArgument("sequence number space exhausted".into()));
        }
        let payload = batch.encode_with_seq(first);
        let wal_bytes = payload.len() as u64 + crate::log::HEADER_LEN as u64;
        let durable = w.wal.append(payload).and_then(|()| match self.opts.sync {
            SyncPolicy::Always => w.wal.sync(),
            SyncPolicy::Interval(d) if w.last_sync.elapsed() >= d => {
                w.last_sync = Instant::now();
                w.wal.sync()
            }
            _ => Ok(()),
        });
        if let Err(e) = durable {
            // The log may now end in a partial record; refuse further writes until reopen.
            self.set_bg_error(format!("WAL write failed: {e}"));
            return Err(e.into());
        }
        let mut user_bytes = 0;
        for (i, op) in batch.ops().enumerate() {
            let op = op?;
            mem.insert(first + i as u64, op.kind, op.key, op.value);
            user_bytes += (op.key.len() + op.value.len()) as u64;
        }
        self.visible_seq.store(last, Ordering::Release);
        stats::add(&self.stats.wal_bytes_written, wal_bytes);
        stats::add(&self.stats.user_bytes_written, user_bytes);
        Ok(())
    }

    /// Returns the memtable to write into, sealing a full one and applying backpressure.
    fn make_room(&self, w: &mut Writer) -> Result<Arc<Memtable>> {
        let mut slowed = false;
        let mut st = lock(&self.state);
        loop {
            if let Some(e) = &st.bg_error {
                return Err(Error::Background(e.clone()));
            }
            let l0 = st.version.levels[0].len();
            if !slowed && l0 >= self.opts.l0_slowdown_trigger {
                // Soft limit: give compaction a head start, once per write.
                drop(st);
                stats::add(&self.stats.write_stalls, 1);
                std::thread::sleep(Duration::from_millis(1));
                slowed = true;
                st = lock(&self.state);
                continue;
            }
            if st.mem.approximate_size() < self.opts.memtable_size {
                return Ok(st.mem.clone());
            }
            if st.imm.len() >= self.opts.max_immutable_memtables || l0 >= self.opts.l0_stop_trigger {
                stats::add(&self.stats.write_stalls, 1);
                st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
                continue;
            }
            self.rotate(w, &mut st)?;
        }
    }

    /// Seals the active memtable and switches to a fresh WAL.
    fn rotate(&self, w: &mut Writer, st: &mut State) -> Result<()> {
        let n = self.next_file.fetch_add(1, Ordering::SeqCst);
        let wal = LogWriter::create(&files::wal_path(&self.dir, n))?;
        // Everything in the old WAL must be durable before it can be the only copy of a
        // sealed memtable's data that is waiting for flush.
        w.wal.sync()?;
        w.wal = wal;
        w.last_sync = Instant::now();
        let mem = std::mem::replace(&mut st.mem, Arc::new(Memtable::new()));
        let wal = std::mem::replace(&mut st.mem_wal, n);
        st.imm.push_back(Sealed { mem, wal });
        self.cv.notify_all();
        Ok(())
    }

    fn read_view(&self) -> (Vec<Arc<Memtable>>, Arc<Version>) {
        let st = lock(&self.state);
        let mut mems = Vec::with_capacity(1 + st.imm.len());
        mems.push(st.mem.clone());
        mems.extend(st.imm.iter().rev().map(|s| s.mem.clone()));
        (mems, st.version.clone())
    }

    fn get(&self, key: &[u8], seq: SeqNo) -> Result<Option<Vec<u8>>> {
        stats::add(&self.stats.gets, 1);
        let (mems, version) = self.read_view();
        let found = mems.iter().find_map(|m| m.get(key, seq));
        let found = match found {
            Some(l) => Some(l),
            None => version.get(key, seq)?,
        };
        Ok(match found {
            Some(Lookup::Value(v)) => Some(v),
            Some(Lookup::Deleted) | None => None,
        })
    }

    fn scan(&self, start: Bound<Vec<u8>>, end: Bound<Vec<u8>>, seq: SeqNo) -> Result<DbIterator> {
        let (mems, version) = self.read_view();
        let mut children: Vec<Box<dyn InternalIterator>> =
            mems.iter().map(|m| Box::new(MemIter::new(m.clone())) as Box<dyn InternalIterator>).collect();
        children.extend(version.iterators());
        DbIterator::new(MergingIterator::new(children), seq, start, end, mems, version)
    }

    fn smallest_snapshot(&self) -> SeqNo {
        let snaps = lock(&self.snapshots);
        let visible = self.visible_seq.load(Ordering::Acquire);
        snaps.keys().next().map_or(visible, |&s| s.min(visible))
    }

    // ---------------------------------------------------------------- background work

    fn background_loop(self: Arc<Self>) {
        loop {
            let work = {
                let mut st = lock(&self.state);
                loop {
                    if self.shutdown.load(Ordering::SeqCst) {
                        st.bg_busy = false;
                        self.cv.notify_all();
                        return;
                    }
                    if st.bg_error.is_none() {
                        let work = match st.imm.front() {
                            Some(s) => Some(Work::Flush(s.mem.clone(), s.wal)),
                            None => compaction::pick(&st.version, &self.opts, &st.compact_pointers)
                                .map(Work::Compact),
                        };
                        if let Some(w) = work {
                            st.bg_busy = true;
                            break w;
                        }
                    }
                    st.bg_busy = false;
                    self.cv.notify_all();
                    st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
                }
            };
            let result = match work {
                Work::Flush(mem, wal) => self.flush_memtable(&mem, wal),
                Work::Compact(c) => self.run_compaction(c),
            };
            if let Err(e) = result {
                self.set_bg_error(e.to_string());
            }
            let _st = lock(&self.state);
            self.cv.notify_all();
        }
    }

    /// Commits `edit` to the manifest, then installs the resulting version.
    fn log_and_apply(
        &self,
        edit: VersionEdit,
        opened: HashMap<u64, Arc<TableFile>>,
        after_manifest: Option<FaultPoint>,
        update: impl FnOnce(&mut State),
    ) -> Result<()> {
        let mut manifest = lock(&self.manifest);
        manifest.append(&edit)?;
        if let Some(p) = after_manifest {
            self.opts.fault(p)?;
        }
        let mut st = lock(&self.state);
        let version = st.version.apply(&edit, &opened)?;
        st.version = Arc::new(version);
        update(&mut st);
        self.cv.notify_all();
        Ok(())
    }

    fn flush_memtable(&self, mem: &Arc<Memtable>, wal: u64) -> Result<()> {
        let number = self.next_file.fetch_add(1, Ordering::SeqCst);
        let mut edit = VersionEdit::default();
        let mut opened = HashMap::new();
        if let Some(summary) = write_memtable(&self.dir, number, mem, &self.opts)? {
            let meta = FileMeta::new(number, summary);
            stats::add(&self.stats.flush_bytes_written, meta.size);
            // Opening validates footer, index and filter before anything refers to the file.
            opened.insert(number, open_table_file(&self.dir, &meta, &self.cache, &self.stats)?);
            edit.added.push((0, meta));
        }
        files::sync_dir(&self.dir)?;
        self.opts.fault(FaultPoint::FlushBeforeManifest)?;
        {
            let st = lock(&self.state);
            edit.log_number = Some(st.imm.get(1).map_or(st.mem_wal, |s| s.wal));
        }
        edit.next_file_number = Some(self.next_file.load(Ordering::SeqCst));
        edit.last_sequence = Some(self.visible_seq.load(Ordering::Acquire));
        self.log_and_apply(edit, opened, None, |st| {
            st.imm.pop_front();
        })?;
        self.opts.fault(FaultPoint::FlushBeforeWalDelete)?;
        let _ = std::fs::remove_file(files::wal_path(&self.dir, wal));
        stats::add(&self.stats.flushes, 1);
        Ok(())
    }

    fn run_compaction(&self, c: Compaction) -> Result<()> {
        let out_level = c.level + 1;
        let mut edit = VersionEdit::default();
        for (i, files) in c.inputs.iter().enumerate() {
            for f in files {
                edit.deleted.push((c.level + i, f.meta.number));
            }
        }
        let new_pointer = c.inputs[0]
            .iter()
            .map(|f| f.meta.largest.clone())
            .max_by(|a, b| key::compare(a, b))
            .unwrap_or_default();
        let level = c.level;
        let set_pointer = move |st: &mut State| st.compact_pointers[level] = new_pointer;

        if c.is_trivial_move() {
            edit.added.push((out_level, c.inputs[0][0].meta.clone()));
            self.log_and_apply(edit, HashMap::new(), None, set_pointer)?;
            stats::add(&self.stats.trivial_moves, 1);
            return Ok(());
        }

        let smallest_snapshot = self.smallest_snapshot();
        let children: Vec<Box<dyn InternalIterator>> = c
            .inputs
            .iter()
            .flatten()
            .map(|f| Box::new(f.table.iter()) as Box<dyn InternalIterator>)
            .collect();
        let mut merged = MergingIterator::new(children);
        merged.seek_to_first()?;

        let mut outputs: Vec<FileMeta> = Vec::new();
        let mut builder: Option<(u64, TableBuilder)> = None;
        let mut current_user: Option<Vec<u8>> = None;
        let mut last_seq_for_key = u64::MAX;
        let mut steps = 0u64;
        while merged.valid() {
            steps += 1;
            if steps.is_multiple_of(1024) && self.shutdown.load(Ordering::Relaxed) {
                // Abort: outputs are not in the manifest, so they are removed now (or on reopen).
                if let Some((_, b)) = builder {
                    b.abandon();
                }
                for m in &outputs {
                    let _ = std::fs::remove_file(files::table_path(&self.dir, m.number));
                }
                return Ok(());
            }
            let (ukey, seq, kind) = key::parse(merged.key());
            if current_user.as_deref() != Some(ukey) {
                // Only cut output files between user keys, so a key never spans two files.
                if builder.as_ref().is_some_and(|(_, b)| b.estimated_size() >= self.opts.target_file_size) {
                    let (n, b) = builder.take().expect("checked");
                    outputs.push(FileMeta::new(n, b.finish()?));
                }
                current_user = Some(ukey.to_vec());
                last_seq_for_key = u64::MAX;
            }
            // Drop a version if a newer one of the same key is visible to every snapshot, or a
            // tombstone that every snapshot sees and that shadows nothing in deeper levels.
            let drop = last_seq_for_key <= smallest_snapshot
                || (kind == ValueKind::Delete as u8
                    && seq <= smallest_snapshot
                    && c.version.is_base_level_for_key(out_level, ukey));
            last_seq_for_key = seq;
            if !drop {
                if builder.is_none() {
                    let n = self.next_file.fetch_add(1, Ordering::SeqCst);
                    builder = Some((n, TableBuilder::create(&files::table_path(&self.dir, n), &self.opts)?));
                }
                let (_, b) = builder.as_mut().expect("just created");
                b.add(merged.key(), merged.value())?;
            }
            merged.next()?;
        }
        if let Some((n, b)) = builder {
            outputs.push(FileMeta::new(n, b.finish()?));
        }
        files::sync_dir(&self.dir)?;

        let mut opened = HashMap::new();
        let mut written = 0;
        for m in outputs {
            written += m.size;
            opened.insert(m.number, open_table_file(&self.dir, &m, &self.cache, &self.stats)?);
            edit.added.push((out_level, m));
        }
        self.opts.fault(FaultPoint::CompactionBeforeManifest)?;
        self.log_and_apply(edit, opened, Some(FaultPoint::CompactionAfterManifest), set_pointer)?;
        stats::add(&self.stats.compactions, 1);
        stats::add(&self.stats.compaction_bytes_read, c.input_bytes());
        stats::add(&self.stats.compaction_bytes_written, written);
        Ok(())
    }
}
