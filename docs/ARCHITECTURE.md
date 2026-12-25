# Architecture — `lsm-storage-engine`

This document describes the module layering, on-disk invariants, RUM complexity trade-offs, MVCC snapshot semantics, and crash-recovery guarantees of `lsm-storage-engine`.

## Module Layering

`lsm-storage-engine` enforces a strict acyclic five-layer architecture with zero external crates, `#![forbid(unsafe_code)]`, and crate-wide `#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]`.

```mermaid
flowchart TD
    subgraph L4["Layer 4 — Binary-Only CLI & Benchmark Harness"]
        MAIN["src/main.rs (CLI)"]
        BENCH["src/bench.rs (Benchmarks, Crash Suite, Demo)"]
    end

    subgraph L3["Layer 3 — Storage Engine Orchestrator"]
        ENGINE["src/engine.rs (LsmEngine, MemTable, SnapshotRegistry)"]
    end

    subgraph L2["Layer 2 — Compaction Pipeline"]
        COMP["src/compaction.rs (MergeIterator, MVCC Visibility Stripes, compact_tables)"]
    end

    subgraph L1["Layer 1 — Isolated On-Disk Storage Primitives"]
        WAL["src/wal.rs (CRC32 WAL Writer & Torn-Tail Recovery)"]
        SST["src/sstable.rs (SstBuilder, SstReader, Sparse Index, SstIterator)"]
        MAN["src/manifest.rs (Atomic CRC32 MANIFEST)"]
    end

    subgraph L0["Layer 0 — Pure Primitives & Domain Core (Zero Filesystem I/O)"]
        CRC["src/crc32.rs (IEEE 802.3 CRC32)"]
        BLOOM["src/bloom.rs (Kirsch-Mitzenmacher Bloom Filter)"]
        TYPES["src/types.rs (InternalKey, Entry, RecordKind, Limits)"]
        ERR["src/error.rs (LsmError, Result)"]
    end

    MAIN --> BENCH
    BENCH --> ENGINE
    ENGINE --> COMP
    ENGINE --> WAL
    ENGINE --> SST
    ENGINE --> MAN
    ENGINE --> TYPES
    ENGINE --> ERR
    COMP --> SST
    COMP --> TYPES
    COMP --> ERR
    WAL --> CRC
    WAL --> TYPES
    WAL --> ERR
    MAN --> CRC
    MAN --> TYPES
    MAN --> ERR
    SST --> BLOOM
    SST --> CRC
    SST --> TYPES
    SST --> ERR
    BLOOM --> ERR
    TYPES --> ERR
```

Boundary discipline is continuously verified by [`tests/architecture_tests.rs`](../tests/architecture_tests.rs):
- **Layer 0** (`crc32`, `bloom`, `types`, `error`) contains zero filesystem, environment, or CLI dependencies.
- **Layer 1** (`wal`, `manifest`, `sstable`) encapsulates all low-level file format encoding/decoding; the three storage primitives never import one another.
- **Layer 2** (`compaction`) streams through `SstReader` / `SstBuilder` without touching `wal`, `manifest`, `engine`, or raw `std::fs`.
- **Layer 3** (`engine`) coordinates durability ordering, read lookup paths, snapshot pinning, and manifest commits without CLI/stdio concerns.
- **Layer 4** (`bench`, `main`) is excluded from `src/lib.rs` so library consumers link only the storage engine.

## Core Invariants

### 1. Internal Key Ordering & MVCC Versioning (`src/types.rs`)

Every mutation is assigned a strictly monotonic `SeqNo: u64` and stored as an `InternalKey { user_key, seq }` ordered by:
- `user_key` **ascending**
- `seq` **descending**

Consequently, the newest version of any user key always sorts first. A point lookup at `snapshot_seq` seeks `(user_key, snapshot_seq)` and returns the first matching entry with `entry.key.user_key == user_key` and `entry.key.seq <= snapshot_seq` (`Some(bytes)` for a Put, `None` for a Delete tombstone).

### 2. Level Invariants (`src/engine.rs`, `src/compaction.rs`)

- **MemTable / Immutable MemTable**: In-memory `BTreeMap<InternalKey, Option<Vec<u8>>>` holding mutations with `seq > flushed_seq`.
- **Level 0 (`L0`)**: Directly flushed MemTables. Key ranges may overlap across L0 SSTables; lookups scan L0 newest-to-oldest.
- **Levels `L1..L_{max-1}`**: Strictly **non-overlapping** sorted runs sorted by `min_key`. Point lookups binary-search each level (`partition_point`) so at most one SSTable is probed per level.
- **User-key split boundary**: Compaction splits output SSTables only at `user_key` boundaries (`src/compaction.rs`), guaranteeing all retained MVCC versions of a key reside inside a single SSTable at `target_level`.

### 3. MVCC Snapshot Visibility Stripes (`src/compaction.rs`, `src/engine.rs`)

Active `Snapshot` handles register their `SeqNo` in a reference-counted `SnapshotRegistry` (automatically unregistered via `Drop`). During compaction, sorted active snapshot sequence numbers $s_0 < s_1 < \dots < s_{k-1}$ partition sequence space into visibility stripes:

- Stripe `0`: $\text{seq} \le s_0$ (or all sequences when no snapshots are active)
- Stripe $i$: $s_{i-1} < \text{seq} \le s_i$
- Stripe $k$: $\text{seq} > s_{k-1}$

Within each `(user_key, stripe)` pair, only the newest entry is retained; shadowed older versions in the same stripe are garbage-collected. Deletion tombstones are dropped **only** when `stripe == 0` **and** `is_bottommost == true` (no deeper level holds an SSTable overlapping the compaction key range).

### 4. End-to-End Checksum Coverage

Every persistent artifact carries IEEE 802.3 CRC32 verification:
- Every WAL frame covers `[seq, kind, key_len, val_len, key, value]`.
- Every SSTable data block, sparse block index, serialized Bloom filter, and 64-byte footer (`magic = "LSMSST01"`) carries its own CRC32.
- The `MANIFEST` file (`magic = "LSMMAN01"`) carries a trailing CRC32 over its entire payload.

## Complexity & RUM Trade-Off Analysis

Let $N$ be total entries, $M$ MemTable size, $L$ number of levels, $T$ level size multiplier (`level_size_multiplier`), $B$ entries per SSTable data block, and $k_0$ number of L0 tables (`< l0_compaction_trigger`).

| Operation / Dimension | Complexity / Metric | Mechanism |
| --- | --- | --- |
| `put` / `delete` (amortized) | $O(\log M)$ CPU + $O(1)$ sequential WAL append | Converts random writes into sequential log appends; flushes asynchronously at `memtable_max_bytes` |
| `get` / `get_at` (missing key) | $O(\log M + k_0 + \sum_{l=1}^{L-1} \log |L_l|)$ in-memory | Range check + per-SSTable Bloom filter (`10 bits/key`, $k=7$, ~0.82% theoretical FPR) skips ~99% of disk reads |
| `get` / `get_at` (existing key) | Usually 1 disk block read | Sparse index binary search locates exact data block, then scans block entries |
| `scan` / `scan_at` | $O((K + S) \log S)$ ($S$ = overlapping runs, $K$ = scanned entries) | Min-heap k-way merge across MemTable and range-overlapping SSTables |
| Write Amplification | $O(L \cdot T)$ worst-case; ~3.4x measured on 20k-write workload | Bounded by `l0_compaction_trigger` and geometric level budgets (`L1 * T^(l-1)`) |
| Space Amplification | Bounded after compaction; ~81.7% reclaimed under overwrite+delete workloads | Visibility-stripe deduplication + bottommost tombstone GC |

## Crash-Recovery & Failure Semantics

`LsmEngine` enforces strict write-ordering invariants so a crash or power loss at any point leaves the database recoverable without data corruption or partial state exposure:

1. **Write Path Durability**: Every `put()` / `delete()` appends to `wal.log` (and calls `sync_data()` when `sync_wal = true`) **before** inserting into the MemTable.
2. **Torn-WAL Recovery (`wal::recover`)**: On `LsmEngine::open`, the WAL is scanned sequentially from offset 0. Any partial header, out-of-bounds length, invalid `RecordKind`, truncated payload, or CRC32 mismatch stops replay at the last verified frame boundary and truncates the tail (`file.set_len(offset)` + `file.sync_data()`). All previously committed frames remain intact.
3. **Crash-Atomic Flush (`LsmEngine::flush`)**:
   1. Freeze active MemTable into `immutable_memtable`.
   2. Write the new L0 SSTable to `sst_XXXXXX.sst.tmp`, `sync_data()`, and atomically rename to `sst_XXXXXX.sst`.
   3. Write updated `MANIFEST.tmp` (including the new table ID and advanced `flushed_seq`), `sync_data()`, and atomically rename over `MANIFEST`.
   4. Only after `MANIFEST` is durable: clear `immutable_memtable` and reset `wal.log`.
   - *Crash before manifest rename*: On reopen, orphan `sst_XXXXXX.sst` / `.tmp` files are deleted by `cleanup_orphan_files`, and uncommitted mutations are replayed cleanly from `wal.log`.
   - *Crash after manifest rename, before WAL reset*: On reopen, WAL replay filters `rec.seq > manifest.flushed_seq`, preventing duplicate replay of already-flushed records.
4. **Crash-Atomic Compaction (`LsmEngine::run_compaction_job`)**:
   1. Build all output SSTables via `.sst.tmp` -> `sync_data()` -> atomic rename.
   2. Persist the new `MANIFEST` referencing output tables and omitting superseded inputs.
   3. Drop input `SstReader` handles (ensuring Windows file handles close cleanly) and unlink obsolete input SSTables only **after** `MANIFEST` is committed.
   - *Crash before manifest rename*: Old input tables remain live in `MANIFEST`; partially written output tables are purged as orphans on reopen.
   - *Crash after manifest rename*: New output tables are live; any un-deleted old input tables are purged as orphans on reopen.
