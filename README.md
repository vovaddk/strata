# strata

[![CI](https://github.com/vovaddk/strata/actions/workflows/ci.yml/badge.svg)](https://github.com/vovaddk/strata/actions/workflows/ci.yml)

An embeddable **LSM-tree key-value storage engine** in Rust: write-ahead log with per-record
checksums, a lock-free skiplist memtable, immutable SSTables with prefix-compressed blocks and
bloom filters, leveled background compaction, a crash-safe manifest, MVCC snapshots, atomic
write batches, a CLI and a small Redis-compatible TCP server.

It is built from first principles (about 3,800 lines of library code including unit tests, four runtime dependencies:
`crc32fast`, `crossbeam-skiplist`, `thiserror`, and `clap` for the CLI only). It is tested
against a `BTreeMap` model with property tests, and against crashes by fault injection, byte-level
WAL/SSTable damage and real process kills.

## Why

Most application developers use storage engines (RocksDB under Kafka Streams or CockroachDB,
LevelDB in Chrome, BoltDB in etcd) without seeing what makes them correct. strata exists to make
the hard parts explicit and *proven*:

* **Durability**: what exactly does "acknowledged" mean, and how does recovery tell a torn
  write from corruption?
* **Atomicity**: how does a multi-key batch become visible all at once, to readers and to
  recovery?
* **Consistency under background work**: how can compaction rewrite and delete files while
  readers and snapshots keep a stable view?
* **Amplification**: what does each design choice cost in bytes written, bytes stored and
  blocks read? It is measured, not guessed.

## Quick start

```rust
use strata::{Db, Options, WriteBatch};

let db = Db::open("my-db", Options::default())?;      // SyncPolicy::Always by default
db.put("user:1", "alice")?;
let snap = db.snapshot();                              // consistent read view
db.delete("user:1")?;
assert_eq!(db.get("user:1")?, None);
assert_eq!(snap.get("user:1")?, Some(b"alice".to_vec()));

let mut batch = WriteBatch::new();                     // all-or-nothing, even across a crash
batch.put("user:2", "bob").put("user:3", "carol").delete("user:4");
db.write(batch)?;

for kv in db.scan("user:".."user;")? {                 // merged range scan, stable snapshot
    let (k, v) = kv?;
    println!("{} = {}", String::from_utf8_lossy(&k), String::from_utf8_lossy(&v));
}
```

CLI and server:

```bash
cargo run --release -- --dir /tmp/demo put hello world
cargo run --release -- --dir /tmp/demo get hello
cargo run --release -- --dir /tmp/demo scan --from a --to z
cargo run --release -- --dir /tmp/demo stats          # levels, amplification counters
cargo run --release -- --dir /tmp/demo serve --addr 127.0.0.1:6380

redis-cli -p 6380 SET k v            # RESP2: works with redis-cli
redis-cli -p 6380 MSET a 1 b 2       # one atomic batch
redis-cli -p 6380 RANGE a + LIMIT 10 # range scan (non-Redis command)
```

Server commands: `PING GET SET DEL MSET MGET RANGE FLUSH STATS/INFO QUIT`, over RESP arrays
or inline text (`nc`/telnet), one thread per client.

Building needs only stable Rust (edition 2024, MSRV 1.89). On Windows with the
`x86_64-pc-windows-gnu` toolchain, the dev-dependencies (via `windows-sys` and criterion) also
need MinGW binutils (`as`, `dlltool`) on `PATH` and a C compiler for criterion's `alloca` shim.
The MSVC toolchain needs nothing extra.

## Architecture

```mermaid
flowchart LR
    W[put / delete / WriteBatch] -->|1 framed record, crc32| WAL[(WAL<br/>NNNNNN.wal)]
    W -->|2 insert, seq-stamped| MEM[active memtable<br/>lock-free skiplist]
    MEM -->|full: seal + new WAL| IMM[sealed memtables]
    IMM -->|background flush| L0[(L0 SSTables<br/>may overlap)]
    L0 -->|leveled compaction| L1[(L1 sorted run)]
    L1 --> L2[(L2 ... L6<br/>each 10x larger)]
    MAN[(MANIFEST + CURRENT)] -. records every table add/remove .- L0
    R[get / scan / snapshot] --> MEM & IMM & L0 & L1 & L2
```

```text
write path                                     read path (as of sequence S)
──────────                                     ────────────────────────────
writer mutex ─┐                                clone Arcs {memtables, Version}, then lock-free:
  make_room   │ seal full memtable, stall       memtable(s)  newest first ─┐
  seq = ++N   │ if L0/imm queues are full       L0 files     newest first  ├─ first entry with
  WAL append  │ + fsync (SyncPolicy)            L1..L6       1 file/level ─┘  seq <= S wins
  memtable    │                                 bloom filter → index block → data block
  publish N ──┘ readers never look past N       (block cache, CLOCK eviction)

background thread: flush sealed memtables (priority) → pick compaction by score → write
outputs → fsync → manifest edit + fsync → install new Version → old files deleted when the
last reader of the old Version lets go
```

### Design decisions

**Memtable: skiplist, not `BTreeMap`.** Writes are serialized by the WAL anyway, so the
question is how readers coexist with the writer. A `BTreeMap` needs a `RwLock`: every get takes
the lock, and a scan iterator must either hold it (blocking the writer) or copy the map.
`crossbeam_skiplist::SkipMap` is lock-free: gets and iterators traverse it while the writer
inserts. Because every entry carries a sequence number, an iterator simply ignores newer entries,
so no copy and no lock is needed for a consistent view. The owning `MemIter` buffers 128 entries
at a time and re-seeks past the last one, because skiplist entry handles borrow the map.
Measured in `benches/memtable.rs` (20k inserts, 100-byte values):

| scenario (throughput of the measured side) | skiplist run 1 | `RwLock<BTreeMap>` run 1 | skiplist run 2 | `RwLock<BTreeMap>` run 2 |
|---|---:|---:|---:|---:|
| inserts, no reader | 0.50 M/s | 0.80 M/s | 0.65 M/s | 0.86 M/s |
| inserts while a thread does point lookups | 1.33 M/s | 1.68 M/s | 0.19 M/s | 0.31 M/s |
| **inserts while a thread keeps scanning the map** | **1.69 M/s** | **0.007 M/s** | **0.16 M/s** | **0.020 M/s** |
| point lookups while a thread inserts | 1.07 M/s | 0.89 M/s | 0.40 M/s | 0.84 M/s |

Absolute numbers swing several-fold between runs on this laptop (hybrid P/E cores, other
builds running in parallel), so read the table per row. The honest conclusion: for plain inserts
and point lookups, a `BTreeMap` behind a lock is as fast or faster (cache-friendly nodes, no
atomics). The skiplist wins, by 8–245×, exactly when an **iterator is live**. A scan has to hold
the `RwLock` read guard for as long as it iterates, and the writer starves. An LSM engine hands
out iterators of unbounded lifetime (`Db::scan`, snapshot scans, flush, compaction), so this is
the case the design must not degrade on.

**Leveled compaction, not size-tiered.** Leveled keeps each level L1+ a single sorted run, so a
point read probes at most one file per level (plus L0), and space amplification stays near
1.1x. Size-tiered writes less (each byte is rewritten about once per tier), but reads must check
every run in a tier and it needs up to 2x space during merges. For an embeddable engine whose
workloads mix point reads and range scans, predictable read cost and disk usage matter more than
peak ingest. The cost is higher write amplification, measured below. Two mitigations are built
in: **trivial moves** (a file with nothing to merge against moves down by manifest edit alone,
which makes sequential loads nearly free) and **round-robin file picking** per level, so the
whole key space gets compacted evenly.

**One WAL record per batch.** A `WriteBatch` *is* the WAL payload. Its checksum covers the whole
batch, so recovery applies all of it or none, and readers see it atomically because the
sequence counter is published only after the whole batch is in the memtable.

**Commit point = manifest fsync.** Flush and compaction write and fsync their output tables
first, then append one manifest edit (fsynced), and only then change in-memory state or delete
anything. A crash before the edit leaves unreferenced tables, which are removed on the next open,
and the WAL is still there. A crash after it leaves a complete new state.

**Files outlive the version that dropped them.** Readers clone `Arc<Version>`; a committed edit
only *marks* removed tables obsolete, and each file is deleted in `Drop` when the last version
using it goes away. Long scans never see a file vanish under them.

## On-disk format

```text
db/
├── CURRENT            name of the live manifest, replaced atomically (write tmp, fsync, rename)
├── MANIFEST-000012    log of VersionEdits; rewritten as a snapshot on every open
├── 000011.wal         write-ahead log of the active memtable (one per memtable)
├── 000007.sst ...     immutable sorted tables
└── LOCK               OS file lock: one process at a time
```

All integers are little-endian; `varint` is unsigned LEB128.

### Log records (WAL and manifest)

```text
record   := crc32: u32 | len: u32 | payload[len]          crc32 (IEEE) over len bytes + payload
```

Each append is a single `write` of the whole framed record, so a crash can damage only the last
record. On recovery the reader stops at the first record that is incomplete (short header, short
payload) or fails its checksum:

* **default**: everything from that point on is dropped and reported in `RecoveryReport`
  (a torn tail is the expected result of a crash; with `SyncPolicy::Always` it is never an
  acknowledged write);
* **`paranoid_checks`**: if valid bytes *follow* the bad record (damage in the middle of the log,
  which a torn write cannot cause), `open` fails with `Error::Corruption` instead.

### WAL payload = write batch

```text
batch    := first_seq: u64 | count: u32 | op[count]
op       := kind: u8 (0 = delete, 1 = put) | varint key_len | key | [varint value_len | value]
```

### Internal keys

```text
internal_key := user_key | trailer: u64        trailer = seq << 8 | kind   (56-bit sequence numbers)
order        := user_key ascending, then trailer descending (newest version first)
```

A read as of sequence `S` seeks to `user_key | (S << 8 | 0xff)`; the first entry it lands on with
the same user key is the newest version visible at `S`. Snapshots cost one integer.

### SSTable

```text
table    := data_block* | filter_block | index_block | footer
block    := contents | crc32(contents): u32          every block is checksummed on read
data     := entry* | restart: u32 * n | n: u32
entry    := varint shared | varint unshared | varint value_len | key[shared..] | value
index    := data-format block: last internal key of each data block → varint offset | varint size
filter   := bloom bit array | k: u8                  whole-table filter over user keys
footer   := filter_off u64 | filter_len u64 | index_off u64 | index_len u64
          | entries u64 | format_version u32 | crc32(previous 44 bytes) u32 | magic "STRATA01"
```

* Data blocks (4 KiB target) are **prefix-compressed**: each key stores only the suffix it does
  not share with the previous key; every 16 entries a **restart point** stores a full key, so a
  seek binary-searches restart points and then scans at most 16 entries.
* The **bloom filter** uses 10 bits/key and k = 7 probes, derived by double hashing from one
  64-bit hash (FNV-1a + murmur3 finalizer): about 1% false positives.
* The 56-byte **footer** sits at a fixed offset from the end. A truncated or damaged table fails
  the magic/footer-checksum check at open (`Error::Corruption`) instead of silently losing data.
  A flipped bit inside a data block fails that block's checksum when it is read.

### Manifest records (`VersionEdit`)

```text
edit     := field*
field    := 1 varint log_number              WALs below this number are fully in tables
          | 2 varint next_file_number
          | 3 varint last_sequence
          | 4 varint level | varint file_number                          (table removed)
          | 5 varint level | varint number | varint size | varint entries
              | varint len | smallest_internal_key | varint len | largest_internal_key  (table added)
```

## Crash safety and recovery

`Db::open`:

1. Replay the manifest named by `CURRENT`: tables per level, `log_number`, `last_sequence`.
   A damaged *final* record is an edit whose fsync never completed and is ignored. Damage before
   the end is corruption.
2. Replay every WAL numbered `>= log_number` into a memtable, stopping at torn tails (see above).
3. Delete leftovers of interrupted work: tables not in the manifest, stale manifests, temp files.
4. Open and validate every live table (footer magic and checksum, index and filter checksums).
5. Write the recovered memtable as an L0 table, create a fresh WAL, write a new manifest whose
   first record is a snapshot of the whole version, switch `CURRENT` atomically, and only then
   delete the old manifest and the replayed WALs.

Every step is idempotent: a crash anywhere inside `open` is itself recovered by the next `open`
(tested with a fault injected before the `CURRENT` switch).

**Guarantees.** With `SyncPolicy::Always`, a write that returned `Ok` survives a process crash
and power loss. `SyncPolicy::Interval(d)` can lose up to `d` of acknowledged writes on power loss
(never a partial batch); `SyncPolicy::Never` survives process crashes but not OS crashes. A
background I/O failure puts the database into a read-only error state (`Error::Background`)
until it is reopened, because the in-memory state may no longer match the disk.

## Testing

```bash
cargo test                                  # everything below (~2 min, mostly crash tests)
PROPTEST_CASES=1000 cargo test --release --test model
```

| suite | what it proves |
|---|---|
| unit tests (21) | varint/decoder bounds, log framing at every truncation point, block seek with every restart interval, garbage blocks rejected without panics, bloom false-positive rate, table truncation/bit flips detected, version-edit round trip |
| `tests/model.rs` (proptest) | arbitrary sequences of put/delete/batch/get/scan/snapshot/flush/compact/**reopen** behave exactly like a `BTreeMap`; every live snapshot still returns its own `BTreeMap` copy after later writes, flushes and compactions. Tiny memtables/levels make flushes and multi-level compactions happen every few operations, concurrently with the test. Default 64 cases (~35 s); a 1000-case release run passed in 857 s (fsync-bound on Windows). |
| `tests/crash.rs` | WAL truncated at **every byte offset** recovers exactly the batches written completely (checked against a model per batch); corrupted WAL records drop the suffix (or fail in paranoid mode); truncated/bit-flipped SSTables are reported as corruption; faults injected at each commit step of flush (while writing the table, before the manifest edit, before WAL deletion), compaction (before/after the manifest edit), and the manifest switch on open. After each "crash" the recovered state equals exactly the acknowledged writes, no orphan files remain, and the database keeps working |
| `tests/kill.rs` | a real writer process (`strata torture`, `SyncPolicy::Always`, tiny levels so it is constantly flushing and compacting) is **killed** 10 times at different points. Each recovery must equal exactly the first `m` operations, with `m` >= the last acknowledgement read: no lost ack, no partial batch, no resurrected delete, earlier rounds intact. In a typical run some kills land while a sealed memtable awaits flush and some in the middle of writing a table |
| `tests/api.rs` | levels L0–L4 populated, reopen, range bounds, snapshots across compactions, batch atomicity under a concurrently scanning reader, concurrent writers, large keys/values, bloom filter rejecting >95% of in-range misses |
| `tests/server.rs` | RESP commands over TCP, binary-safe values, inline protocol, protocol errors |

A process kill keeps the OS page cache, so `tests/kill.rs` covers process crashes. Power loss
(unsynced data vanishing) is modeled in `tests/crash.rs` by truncating the WAL tail at every
offset.

## Benchmarks

Measured on a laptop: Intel Core i5-13420H (4 P + 4 E cores, 12 threads), 16 GB RAM, NVMe SSD
(Crucial P3), Windows 11, NTFS, Rust 1.100 (`x86_64-pc-windows-gnu`), `--release`. Versions:
sled 0.34.7, redb 5.0.0. Background load was about 20% (other builds), so expect ±20–30% noise.
Numbers are criterion medians from one run; rerun on your machine before you rely on them.

```bash
cargo bench --bench engines     # strata vs sled vs redb (criterion)
cargo bench --bench memtable    # skiplist vs RwLock<BTreeMap>
cargo run --release --example amplification
```

Keys are 16 bytes, values 100 bytes, one operation per call through each engine's native API
(strata `put`, sled `insert`, redb one write transaction per insert). Write groups use each
engine's non-fsync mode (strata `SyncPolicy::Never`, sled's default background flush, redb
`Durability::None`). `write_durable` fsyncs every write in all three (sled `insert` + `flush`,
redb `Durability::Immediate`). Reads run on 200k keys loaded in random order and settled
(strata: flushed and compacted).

| operation | strata | sled | redb |
|---|---:|---:|---:|
| sequential write | **8.3 µs** (121 K/s) | 10.6 µs (95 K/s) | 32.2 µs (31 K/s) |
| random write | **7.6 µs** (131 K/s) | 9.1 µs (110 K/s) | 26.8 µs (37 K/s) |
| random write, fsync each | **1.26 ms** (795/s) | 1.44 ms (694/s) | 1.75 ms (570/s) |
| point read, hit | **1.9 µs** | 2.4 µs | 2.2 µs |
| point read, miss | **0.43 µs** | 1.23 µs | 2.38 µs |
| scan 100 entries | 24.3 µs | 46.9 µs | **6.1 µs** |

What the numbers say:

* **Writes**: an LSM write is one sequential WAL append plus a memtable insert, and all
  reorganization happens later in the background. That is why strata leads on random writes,
  where redb (copy-on-write B-tree, one transaction per write) has to rewrite a root-to-leaf path
  every commit. With fsync per write, all three are bound by the SSD's flush latency
  (~1.2–1.7 ms on Windows). strata does exactly one fsync of an append-only file per write.
* **Misses** are where the bloom filters pay off: 0.43 µs, with ~0.01 blocks read per miss
  (see below), against 1.2–2.4 µs for engines that walk a tree to a leaf.
* **Scans** are redb's strength: a B-tree range scan reads one sorted leaf after another, while
  strata merges several sources (memtable, L0, each level), decodes prefix-compressed entries
  and copies every key and value out. 4x slower than redb is the classic LSM read-side cost;
  a zero-copy iterator API and a heap-based merge for deep trees would narrow it.

### Amplification

Workload: insert 500k random keys, overwrite 500k random existing keys, then settle. Bytes written
are what the process handed to the OS for writing (`GetProcessIoCounters`; `/proc/self/io`
`wchar` on Linux), measured in a fresh process per engine.

| engine | load time (1M ops) | written to OS | write amp | on disk | space amp |
|---|---:|---:|---:|---:|---:|
| strata | **5.4 s** (184 K ops/s) | 654 MB | 5.6x | **87 MB** | **1.50x** |
| sled | 11.4 s (88 K ops/s) | 434 MB | 3.7x | 254 MB | 4.38x |
| redb | 31.2 s (32 K ops/s) | 90 MB | 0.78x\* | 143 MB | 2.46x |

User bytes = 1M ops x 116 B = 116 MB; live data = 500k x 116 B = 58 MB.

strata's own counters split its write amplification: **WAL 1.20x** (record + batch headers on
116-byte entries), **flush 1.10x**, **compaction 3.43x**, total 5.72x (the OS-level 5.63x agrees).
Read amplification, block cache disabled:

| lookup | tables probed / get | rejected by bloom / get | data blocks read / get |
|---|---:|---:|---:|
| hit | 1.29 | 0.29 | 1.00 |
| miss | 1.83 | 1.82 | 0.01 |

Every hit costs exactly one data block read. Every miss is answered by bloom filters without
touching a data block, 99% of the time.

Reading these honestly:

* \*redb's 0.78x is not "less work per write". With `Durability::None` its commits stay in
  memory and only the final durable commit writes the resulting pages. In fsync-per-commit mode
  its write amplification is far higher (a page path per transaction).
* strata's **space amplification of 1.50x** is above the textbook ~1.1x for leveled compaction.
  At 87 MB the tree has only L1 (~32 MB target) and L2 (~55 MB). The last level holds ~1.7x the
  previous one instead of 10x, so stale versions in L1 are a large fraction of the total.
  RocksDB fixes this with *dynamic level sizing* (size levels from the bottom up). It is the
  most valuable next improvement here, together with block compression.
* strata's write amplification grows with the number of levels (each level adds roughly one
  rewrite per multiplier step), which is the price of leveled compaction's read and space bounds.

## Trade-offs and limitations

* **Single writer.** Writes are serialized; there is no group commit, so with
  `SyncPolicy::Always` throughput is bounded by fsync latency (one fsync per write). Group commit
  (one fsync for all writers queued behind the current one) is the natural next step.
* **One background thread** does flushes and compactions sequentially. That makes version changes
  race-free by construction, but a long L1→L2 compaction delays L0 compaction. Write stalls
  (`l0_slowdown_trigger`, `l0_stop_trigger`, `max_immutable_memtables`) apply backpressure
  instead of letting L0 grow without bound.
* **No compression**, no per-block filters, no shortened index separators (index keys are full
  last keys). Each would shrink tables or indexes; none changes correctness.
* **Forward iteration only.** No reverse scans.
* **All table readers stay open** (index + filter in memory per table). Fine for gigabytes, not
  for terabytes without a table cache with eviction.
* **Recovery replays all un-flushed WALs into one memtable** and flushes it as one L0 table; with
  a huge WAL backlog this costs memory during open.
* **Windows**: directories cannot be fsynced through `std`; NTFS journals metadata, so this is
  skipped there (it is done on Unix).

## Project layout

```text
src/
  db.rs           open/recovery, write path, reads, snapshots, background flush + compaction
  log.rs          checksummed record framing (WAL + manifest), torn-tail classification
  batch.rs        WriteBatch = WAL payload encoding
  memtable.rs     skiplist memtable + owning chunked iterator
  key.rs          internal keys and their ordering
  sstable/        block format, bloom filter, CLOCK block cache, table builder/reader
  version.rs      Version (live tables per level), VersionEdit, level iterator
  manifest.rs     manifest writing and replay, CURRENT switching
  compaction.rs   leveled compaction scoring and picking
  iter.rs         merging iterator, user-facing DbIterator
  server.rs       RESP2 server
  bin/strata.rs   CLI (+ hidden `torture` writer for the kill test)
tests/            api, model (proptest), crash (fault injection), kill (process kill), server
benches/          engines (vs sled/redb), memtable (skiplist vs BTreeMap)
examples/         amplification (write/space/read amplification)
```

## License

MIT
