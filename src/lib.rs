//! # `lsm-storage-engine`
//!
//! A pure-Rust, zero-dependency, crash-safe on-disk Log-Structured Merge-Tree (LSM-Tree)
//! key-value storage engine featuring:
//!
//! - **CRC32 Write-Ahead Log (WAL)** with binary framed records, `sync_data()` durability,
//!   and automatic torn-write tail recovery after simulated power loss.
//! - **Sorted String Tables (SSTables)** with CRC32-verified data blocks, sparse block
//!   indexes for binary-search point lookups, and a fixed 64-byte CRC32 footer.
//! - **Bit-Array Bloom Filters** (Kirsch-Mitzenmacher double hashing) serialized directly
//!   into every SSTable to skip disk reads on missing keys.
//! - **Leveled Compaction (`L0 -> L1 -> L2 -> ...`)** with k-way merge iteration,
//!   version deduplication, and bottommost tombstone garbage collection.
//! - **MVCC Point-in-Time Snapshots** that isolate historical reads from concurrent
//!   overwrites, deletes, and compaction.
//!
//! # Quick Example
//!
//! ```rust
//! use lsm_storage_engine::{LsmConfig, LsmEngine, Result};
//!
//! fn main() -> Result<()> {
//!     let dir = std::env::temp_dir().join(format!("lsm_doctest_{}", std::process::id()));
//!     let mut db = LsmEngine::open(&dir, LsmConfig::default())?;
//!
//!     db.put(b"account:1", b"100")?;
//!     let snap = db.snapshot();
//!     db.put(b"account:1", b"250")?;
//!
//!     assert_eq!(db.get_at(&snap, b"account:1")?, Some(b"100".to_vec()));
//!     assert_eq!(db.get(b"account:1")?, Some(b"250".to_vec()));
//!
//!     drop(snap);
//!     drop(db);
//!     let _ = std::fs::remove_dir_all(&dir);
//!     Ok(())
//! }
//! ```

#![forbid(unsafe_code)]

pub mod bloom;
pub mod compaction;
pub mod crc32;
pub mod engine;
pub mod error;
pub mod manifest;
pub mod sstable;
pub mod types;
pub mod wal;

pub use compaction::CompactionReport;
pub use engine::{EngineStats, LsmConfig, LsmEngine, Snapshot};
pub use error::{LsmError, Result};
pub use types::{Entry, InternalKey, RecordKind, SeqNo, TableId, WalRecord};
pub use wal::WalRecovery;
