# `lsm-storage-engine`

Crash-safe, on-disk Log-Structured Merge-Tree (LSM-Tree) key-value storage engine written in pure Rust (`std` only, zero external crates) with a CRC32 Write-Ahead Log, per-SSTable Bloom filters, leveled compaction, and MVCC point-in-time snapshots.

---

## The Problem

Update-in-place storage engines (such as traditional B-Trees) suffer under write-heavy workloads: random key mutations trigger scattered page reads, dirty-page writeback, and random I/O amplification. Log-Structured Merge-Trees (used in LevelDB, RocksDB, and Pebble) invert this trade-off by converting random mutations into sequential log appends and immutable sorted runs—introducing three core systems challenges that must be engineered together:

1. **Crash Consistency & Torn Writes**: Sudden power loss mid-append can leave partial frames, corrupted trailing bytes, or orphaned temporary files on disk. Recovery must validate every committed record, truncate torn tails cleanly, and never expose half-written SSTables.
2. **Read / Write / Space Amplification (RUM Trade-off)**:
   - *Read amplification*: Point lookups for missing keys can otherwise probe every overlapping L0 table and every deeper level. Per-SSTable Bloom filters and sparse block indexes eliminate unnecessary disk reads.
   - *Space amplification*: Overwrites and deletion tombstones accumulate across immutable files until background leveled compaction merges runs and reclaims dead space.
   - *Write amplification*: Bounded leveled compaction (`L0 -> L1 -> L2 -> ...`) controls rewrite ratios while keeping L1+ key ranges strictly non-overlapping.
3. **MVCC Snapshot Isolation under Compaction**: Point-in-time readers must observe a consistent historical view even while concurrent overwrites, deletes, and compactions rewrite underlying SSTables. Compaction must retain every version visible to an active snapshot and garbage-collect superseded versions and tombstones only once safe.

---

## On-Disk Layout & Architecture

```mermaid
flowchart LR
    W["put() / delete()"] --> WAL["CRC32 WAL (wal.log)"]
    W --> MEM["Active MemTable (BTreeMap)"]
    MEM -->|threshold reached| IMM["Immutable MemTable"]
    IMM -->|flush + atomic MANIFEST| L0["Level 0 SSTables (overlapping)"]
    L0 -->|k-way merge compaction| L1["Level 1 SSTables (non-overlapping)"]
    L1 -->|budget compaction| L2["Level 2+ SSTables (non-overlapping)"]
    SNAP["MVCC Snapshots (SeqNo pins)"] -.->|visibility stripes| L1
    R["get() / scan()"] --> MEM
    R --> L0
    R --> L1
    R --> L2
```

### WAL Binary Frame (`wal.log`)

Every mutation is appended sequentially as a little-endian CRC32-protected frame. On startup, `wal::recover` scans from byte 0, verifies each frame's checksum, and truncates any partial or corrupted tail cleanly to the last valid frame boundary (`set_len` + `sync_data`).

```text
+------------+----------+----------+-------------+-------------+---------+---------+
| crc32: u32 | seq: u64 | kind: u8 | key_len:u32 | val_len:u32 |   key   |   val   |
|  4 bytes   | 8 bytes  |  1 byte  |   4 bytes   |   4 bytes   | K bytes | V bytes |
+------------+----------+----------+-------------+-------------+---------+---------+
             |<------------------- IEEE CRC32 covered region --------------------->|
```

### SSTable Binary Layout (`sst_XXXXXX.sst`)

Entries inside every SSTable are sorted by `InternalKey` (`user_key ASC, seq DESC`), enabling $O(\log N)$ binary search for the newest version with `seq <= snapshot_seq`.

```text
+-----------------------------------------------------------------------+
| Data Block 0:   [entry_count: u32][entries...][block_crc32: u32]      |
| Data Block 1:   [entry_count: u32][entries...][block_crc32: u32]      |
| ...                                                                   |
+-----------------------------------------------------------------------+
| Sparse Index:   [block_count: u32][first_key, last_key, off, len]...  |
|                 [index_crc32: u32]                                    |
+-----------------------------------------------------------------------+
| Bloom Filter:   [num_hashes: u32][bit_len: u32][bit_array][crc32: u32]|
+-----------------------------------------------------------------------+
| Fixed Footer (64 bytes, little-endian):                               |
|   magic("LSMSST01": u64) | index_offset(u64) | index_len(u32) |       |
|   bloom_offset(u64)      | bloom_len(u32)    | min_seq(u64)   |       |
|   max_seq(u64)           | entry_count(u64)  | version(u32)   |       |
|   footer_crc32(u32)                                                   |
+-----------------------------------------------------------------------+
```

### Crash-Atomic Manifest & MVCC Compaction

- **Atomic `MANIFEST`**: Live `(level, table_id)` sets and the `flushed_seq` watermark are written to `MANIFEST.tmp`, synced with `sync_data()`, and atomically renamed over `MANIFEST`. Orphan `.sst` / `.tmp` files from interrupted flushes or compactions are removed on open.
- **MVCC Visibility Stripes**: Active `Snapshot` handles register their `SeqNo` in a reference-counted registry (automatically unregistered on `Drop`). Compaction partitions sequence numbers into visibility stripes `(s_{i-1}, s_i]`, retaining at most one version per key per stripe and dropping tombstones only in the oldest stripe at the bottommost level.

---

## Measured Disk Benchmarks & Crash-Recovery Results

Measured via `cargo run --release -- bench` (real on-disk files in a temporary directory cleaned up after execution; full reports saved to [lsm_benchmark_report.md](reports/lsm_benchmark_report.md) and [lsm_benchmark_report.json](reports/lsm_benchmark_report.json)):

| Benchmark | Measured Result | Workload Details |
| --- | --- | --- |
| Random Writes (buffered WAL) | **46,171 ops/s** (11.71 MiB/s) | 20,000 puts x 256 B values across flushes & leveled compaction |
| Durable Writes (`sync_data()` WAL) | **2,242 ops/s** | 500 per-write fsynced puts x 256 B values |
| Point Lookups (existing keys) | **101,216 ops/s** (9.88 us/op) | 10,000 lookups across L0/L1/L2 SSTables |
| Point Lookups (missing keys) | **873,202 ops/s** | 10,000 lookups interleaved within SSTable key ranges |
| Bloom Filter Skip Rate (10 bits/key) | **99.11%** (49,503 / 49,948 checks) | 419 disk block reads, **0.89%** empirical FPR (~0.82% theoretical) |
| Range Scans | **5,815 scans/s** | 100 scans x 100 keys merged across levels |
| Compaction Space Reclamation | **81.7% reclaimed** (2,137,502 B -> 390,744 B) | 3,000 keys x 4 overwrites + 50% deletes; 6,532 versions & 1,500 tombstones GC'd |
| Torn-WAL Crash Recovery | **1,000 / 1,000 committed records recovered** | Simulated 32-byte partial frame tail detected and truncated cleanly |
| Write Amplification (20k writes) | **3.44x** | Final layout: L0=4, L1=4, L2=8 SSTables |

---

## Documentation & Security

- **[Architecture Guide](docs/ARCHITECTURE.md)** — Module layering, MVCC visibility stripes, RUM complexity trade-offs, and crash-recovery ordering.
- **[Security Policy](SECURITY.md)** — Supported versions, input-bound & CRC32 integrity assumptions, and vulnerability disclosure.

---

## Repository Layout

```text
docs/
└── ARCHITECTURE.md          # Layering diagram, invariants, RUM trade-offs & crash-recovery protocol
SECURITY.md                  # Security model and vulnerability reporting
src/
├── crc32.rs                 # Pure-Rust IEEE 802.3 CRC32 lookup table & incremental hasher
├── bloom.rs                 # Bit-array Bloom filter (Kirsch-Mitzenmacher double hashing)
├── wal.rs                   # Binary CRC32-framed WAL writer & torn-tail crash recovery
├── sstable.rs               # Immutable SSTable builder, reader, sparse index & block iterator
├── manifest.rs              # Crash-atomic CRC32 MANIFEST catalog
├── compaction.rs            # K-way merge iterator, MVCC visibility-stripe GC & level compaction
├── engine.rs                # Public LsmEngine API, MemTable flush pipeline, Snapshots & stats
├── types.rs                 # InternalKey ordering, RecordKind, Entry & size validation
├── error.rs                 # Typed LsmError hierarchy (zero unwrap/expect/panic in library)
├── bench.rs                 # Real on-disk benchmark suite, crash-test verifier & demo runner
├── lib.rs                   # Public crate exports & runnable doctest
└── main.rs                  # CLI entrypoint (bench, crash-test, demo)
tests/
├── engine_integration.rs    # End-to-end integration tests
└── architecture_tests.rs    # Layering, purity, zero-unsafe, and zero-panic boundary checks
reports/
├── lsm_benchmark_report.md
└── lsm_benchmark_report.json
```

---

## Quickstart

### Build, Lint, and Test (100% Offline, Zero External Crates)

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
cargo test --doc
```

### Run Benchmarks, Crash Recovery Verification, and Demo

```bash
# Run full on-disk benchmarks and regenerate reports/lsm_benchmark_report.{md,json}
cargo run --release -- bench

# Verify torn-WAL power-loss recovery across partial headers, truncated frames, and CRC flips
cargo run --release -- crash-test

# Run end-to-end walkthrough (Put/Get/Delete, MVCC Snapshots, Compaction, Range Scan, Bloom stats)
cargo run --release -- demo
```

### Library Usage

```rust
use lsm_storage_engine::{LsmConfig, LsmEngine, Result};

fn example() -> Result<()> {
    let mut db = LsmEngine::open("./data", LsmConfig::default())?;

    db.put(b"account:1", b"100")?;
    let snap = db.snapshot(); // MVCC point-in-time read view

    db.put(b"account:1", b"250")?;
    db.delete(b"account:2")?;
    db.compact_all()?;

    assert_eq!(db.get_at(&snap, b"account:1")?, Some(b"100".to_vec()));
    assert_eq!(db.get(b"account:1")?, Some(b"250".to_vec()));

    let rows = db.scan(b"account:0", b"account:9")?;
    println!("Live rows: {}, stats: {:?}", rows.len(), db.stats());
    Ok(())
}
```

## License

MIT — see [LICENSE](LICENSE).
