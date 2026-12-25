//! Public [`LsmEngine`] API orchestrating the MemTable, WAL, SSTable levels,
//! Bloom-filtered reads, leveled compaction, and MVCC point-in-time snapshots.

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BinaryHeap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

use crate::compaction::{CompactionOptions, CompactionReport, compact_tables, sst_file_path};
use crate::error::{LsmError, Result};
use crate::manifest::{MANIFEST_FILE_NAME, ManifestState};
use crate::sstable::{LookupOutcome, SstBuilder, SstReader};
use crate::types::{Entry, InternalKey, RecordKind, SeqNo, TableId, validate_kv_sizes};
use crate::wal::{self, WalRecovery, WalWriter};

/// File name of the active Write-Ahead Log inside the database directory.
pub const WAL_FILE_NAME: &str = "wal.log";

/// Configuration knobs for [`LsmEngine`].
#[derive(Debug, Clone)]
pub struct LsmConfig {
    /// Approximate MemTable byte threshold that triggers a flush to L0.
    pub memtable_max_bytes: usize,
    /// Bloom filter bits allocated per distinct user key (`10` yields ~0.8–1.0% FPR).
    pub bloom_bits_per_key: usize,
    /// Target SSTable data block size in bytes.
    pub sst_block_size: usize,
    /// Number of L0 SSTables that triggers automatic compaction into L1.
    pub l0_compaction_trigger: usize,
    /// Maximum total bytes for L1 before compacting into L2.
    pub level1_max_bytes: u64,
    /// Size growth multiplier between consecutive levels (`L2 = L1 * multiplier`, etc.).
    pub level_size_multiplier: u64,
    /// Target size in bytes for each compacted SSTable in `L >= 1`.
    pub target_sst_bytes: u64,
    /// Total number of LSM levels (minimum `2`: L0 and L1; default `4`: L0..L3).
    pub max_levels: usize,
    /// When `true`, every WAL write calls `sync_data()` for strict crash durability.
    pub sync_wal: bool,
}

impl Default for LsmConfig {
    fn default() -> Self {
        Self {
            memtable_max_bytes: 256 * 1024,
            bloom_bits_per_key: 10,
            sst_block_size: 4096,
            l0_compaction_trigger: 4,
            level1_max_bytes: 512 * 1024,
            level_size_multiplier: 4,
            target_sst_bytes: 128 * 1024,
            max_levels: 4,
            sync_wal: true,
        }
    }
}

impl LsmConfig {
    /// Validates configuration bounds before opening the engine.
    pub fn validate(&self) -> Result<()> {
        if self.memtable_max_bytes < 1024 {
            return Err(LsmError::InvalidConfig(
                "memtable_max_bytes must be at least 1024".to_string(),
            ));
        }
        if self.bloom_bits_per_key < 2 {
            return Err(LsmError::InvalidConfig(
                "bloom_bits_per_key must be at least 2".to_string(),
            ));
        }
        if self.sst_block_size < 512 {
            return Err(LsmError::InvalidConfig(
                "sst_block_size must be at least 512".to_string(),
            ));
        }
        if self.l0_compaction_trigger == 0 {
            return Err(LsmError::InvalidConfig(
                "l0_compaction_trigger must be at least 1".to_string(),
            ));
        }
        if self.max_levels < 2 {
            return Err(LsmError::InvalidConfig(
                "max_levels must be at least 2".to_string(),
            ));
        }
        if self.level_size_multiplier < 2 {
            return Err(LsmError::InvalidConfig(
                "level_size_multiplier must be at least 2".to_string(),
            ));
        }
        if self.target_sst_bytes < 4096 {
            return Err(LsmError::InvalidConfig(
                "target_sst_bytes must be at least 4096".to_string(),
            ));
        }
        Ok(())
    }
}

/// Live operational telemetry exposed by [`LsmEngine::stats`].
#[derive(Debug, Clone)]
pub struct EngineStats {
    /// Cumulative logical key+value payload bytes written by callers.
    pub user_bytes_written: u64,
    /// Cumulative bytes appended to the WAL.
    pub wal_bytes_written: u64,
    /// Cumulative SSTable bytes written across flushes and compactions.
    pub sst_bytes_written: u64,
    /// Total write amplification: `(wal_bytes_written + sst_bytes_written) / user_bytes_written`.
    pub write_amplification: f64,
    /// Total SSTable Bloom filter probes evaluated.
    pub bloom_checks: u64,
    /// SSTable reads avoided because the Bloom filter ruled out the key.
    pub bloom_skips: u64,
    /// Bloom filter false positives that resulted in a disk block miss.
    pub bloom_false_positives: u64,
    /// Total SSTable data blocks read from disk.
    pub sst_block_reads: u64,
    /// Point lookups satisfied directly from the active or immutable MemTable.
    pub memtable_hits: u64,
    /// Current approximate active MemTable footprint in bytes.
    pub memtable_bytes: usize,
    /// Current entry count in the active MemTable.
    pub memtable_entries: usize,
    /// Number of live SSTables at each level (`levels[0]` = L0, etc.).
    pub level_files: Vec<usize>,
    /// Total on-disk SSTable bytes at each level.
    pub level_bytes: Vec<u64>,
    /// Total on-disk bytes across all live SSTables.
    pub total_sst_bytes: u64,
    /// Total MemTable flushes executed since open.
    pub flushes: u64,
    /// Total compaction jobs executed since open.
    pub compactions: u64,
    /// Number of currently open MVCC snapshots.
    pub active_snapshots: usize,
    /// Latest committed sequence number.
    pub current_seq: SeqNo,
}

#[derive(Debug, Default)]
struct MemTable {
    entries: BTreeMap<InternalKey, Option<Vec<u8>>>,
    approx_bytes: usize,
}

impl MemTable {
    fn insert(&mut self, entry: Entry) {
        self.approx_bytes = self.approx_bytes.saturating_add(entry.approx_size());
        self.entries.insert(entry.key, entry.value);
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn get(&self, user_key: &[u8], snapshot_seq: SeqNo) -> Option<Option<Vec<u8>>> {
        let seek_key = InternalKey::new(user_key.to_vec(), snapshot_seq);
        let (found_key, found_val) = self.entries.range(seek_key..).next()?;
        if found_key.user_key.as_slice() == user_key {
            Some(found_val.clone())
        } else {
            None
        }
    }

    fn scan_entries(&self, start: &[u8], end: &[u8]) -> Vec<Entry> {
        if start > end {
            return Vec::new();
        }
        let low = InternalKey::new(start.to_vec(), SeqNo::MAX);
        let high = InternalKey::new(end.to_vec(), 0);
        self.entries
            .range(low..=high)
            .map(|(k, v)| Entry {
                key: k.clone(),
                value: v.clone(),
            })
            .collect()
    }
}

#[derive(Debug, Default)]
struct SnapshotRegistry {
    counts: BTreeMap<SeqNo, usize>,
}

impl SnapshotRegistry {
    fn register(&mut self, seq: SeqNo) {
        *self.counts.entry(seq).or_insert(0) += 1;
    }

    fn unregister(&mut self, seq: SeqNo) {
        if let Some(count) = self.counts.get_mut(&seq) {
            if *count <= 1 {
                self.counts.remove(&seq);
            } else {
                *count -= 1;
            }
        }
    }

    fn active_seqs_sorted(&self) -> Vec<SeqNo> {
        self.counts.keys().copied().collect()
    }

    fn active_count(&self) -> usize {
        self.counts.values().sum()
    }
}

/// An MVCC point-in-time read handle that pins its sequence number against compaction GC.
///
/// Dropping a `Snapshot` automatically releases its pin so future compactions can reclaim
/// superseded versions and tombstones older than the next active snapshot.
#[derive(Debug)]
pub struct Snapshot {
    seq: SeqNo,
    registry: Arc<Mutex<SnapshotRegistry>>,
}

impl Snapshot {
    /// Returns the MVCC sequence number captured by this snapshot.
    #[must_use]
    pub const fn seq(&self) -> SeqNo {
        self.seq
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        if let Ok(mut reg) = self.registry.lock() {
            reg.unregister(self.seq);
        }
    }
}

#[derive(Debug, Default)]
struct ReadMetrics {
    bloom_checks: AtomicU64,
    bloom_skips: AtomicU64,
    bloom_false_positives: AtomicU64,
    sst_block_reads: AtomicU64,
    memtable_hits: AtomicU64,
}

/// Crash-safe, on-disk LSM-Tree key-value storage engine.
pub struct LsmEngine {
    dir: PathBuf,
    config: LsmConfig,
    wal: WalWriter,
    memtable: MemTable,
    immutable_memtable: Option<MemTable>,
    levels: Vec<Vec<Arc<SstReader>>>,
    next_seq: SeqNo,
    flushed_seq: SeqNo,
    next_table_id: TableId,
    snapshots: Arc<Mutex<SnapshotRegistry>>,
    recovery: WalRecovery,
    // Write & operational counters.
    user_bytes_written: u64,
    wal_bytes_written: u64,
    sst_bytes_written: u64,
    flushes: u64,
    compactions: u64,
    // Read-path counters updated from &self methods.
    read_metrics: ReadMetrics,
}

impl LsmEngine {
    /// Opens an existing database or creates a new one at `dir`.
    ///
    /// On startup, this loads the atomic `MANIFEST`, cleans up any uncommitted `.tmp` or
    /// orphan `.sst` files, recovers the CRC32 WAL (truncating any torn tail frame), and
    /// replays all uncommitted records into the active MemTable.
    pub fn open(dir: impl AsRef<Path>, config: LsmConfig) -> Result<Self> {
        config.validate()?;
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let manifest = match ManifestState::load(&dir)? {
            Some(mut m) => {
                if m.levels.len() < config.max_levels {
                    m.levels.resize_with(config.max_levels, Vec::new);
                }
                m
            }
            None => ManifestState::empty(config.max_levels),
        };

        let mut levels: Vec<Vec<Arc<SstReader>>> = vec![Vec::new(); manifest.levels.len()];
        let mut live_table_ids: HashSet<TableId> = HashSet::new();
        let mut max_sst_seq: SeqNo = manifest.flushed_seq;

        for (level_idx, table_ids) in manifest.levels.iter().enumerate() {
            for &table_id in table_ids {
                let path = sst_file_path(&dir, table_id);
                let reader = Arc::new(SstReader::open(&path, table_id, level_idx)?);
                max_sst_seq = max_sst_seq.max(reader.meta().max_seq);
                live_table_ids.insert(table_id);
                levels[level_idx].push(reader);
            }
            if level_idx >= 1 {
                levels[level_idx].sort_by(|a, b| a.meta().min_key.cmp(&b.meta().min_key));
            }
        }

        // Remove orphan .sst or .tmp files left behind by an interrupted flush/compaction.
        cleanup_orphan_files(&dir, &live_table_ids)?;

        let wal_path = dir.join(WAL_FILE_NAME);
        let recovery = wal::recover(&wal_path)?;

        let mut memtable = MemTable::default();
        let mut max_seq = max_sst_seq;
        for rec in &recovery.records {
            max_seq = max_seq.max(rec.seq);
            if rec.seq > manifest.flushed_seq {
                let entry = match rec.kind {
                    RecordKind::Put => Entry::put(rec.key.clone(), rec.seq, rec.value.clone()),
                    RecordKind::Delete => Entry::delete(rec.key.clone(), rec.seq),
                };
                memtable.insert(entry);
            }
        }

        let wal = WalWriter::open(&wal_path, config.sync_wal)?;

        Ok(Self {
            dir,
            config,
            wal,
            memtable,
            immutable_memtable: None,
            levels,
            next_seq: max_seq.saturating_add(1),
            flushed_seq: manifest.flushed_seq,
            next_table_id: manifest.next_table_id,
            snapshots: Arc::new(Mutex::new(SnapshotRegistry::default())),
            recovery,
            user_bytes_written: 0,
            wal_bytes_written: 0,
            sst_bytes_written: 0,
            flushes: 0,
            compactions: 0,
            read_metrics: ReadMetrics::default(),
        })
    }

    /// Inserts or overwrites `key` with `value`, returning the assigned MVCC sequence number.
    pub fn put(&mut self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<SeqNo> {
        let key = key.as_ref();
        let value = value.as_ref();
        validate_kv_sizes(key, value)?;

        let seq = self.next_seq;
        let wal_bytes = self.wal.append(seq, RecordKind::Put, key, value)?;
        self.next_seq = self.next_seq.saturating_add(1);

        self.user_bytes_written = self
            .user_bytes_written
            .saturating_add((key.len() + value.len()) as u64);
        self.wal_bytes_written = self.wal_bytes_written.saturating_add(wal_bytes as u64);

        self.memtable
            .insert(Entry::put(key.to_vec(), seq, value.to_vec()));

        if self.memtable.approx_bytes >= self.config.memtable_max_bytes {
            self.flush()?;
            let _ = self.compact()?;
        }
        Ok(seq)
    }

    /// Writes a deletion tombstone for `key`, returning the assigned MVCC sequence number.
    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> Result<SeqNo> {
        let key = key.as_ref();
        validate_kv_sizes(key, &[])?;

        let seq = self.next_seq;
        let wal_bytes = self.wal.append(seq, RecordKind::Delete, key, &[])?;
        self.next_seq = self.next_seq.saturating_add(1);

        self.user_bytes_written = self.user_bytes_written.saturating_add(key.len() as u64);
        self.wal_bytes_written = self.wal_bytes_written.saturating_add(wal_bytes as u64);

        self.memtable.insert(Entry::delete(key.to_vec(), seq));

        if self.memtable.approx_bytes >= self.config.memtable_max_bytes {
            self.flush()?;
            let _ = self.compact()?;
        }
        Ok(seq)
    }

    /// Looks up the latest committed value for `key`.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        let latest_seq = self.current_seq();
        self.get_internal(key.as_ref(), latest_seq)
    }

    /// Looks up the value of `key` as of the point in time captured by `snapshot`.
    pub fn get_at(&self, snapshot: &Snapshot, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        self.get_internal(key.as_ref(), snapshot.seq)
    }

    /// Captures a consistent MVCC point-in-time read snapshot at the current sequence number.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        let seq = self.current_seq();
        if let Ok(mut reg) = self.snapshots.lock() {
            reg.register(seq);
        }
        Snapshot {
            seq,
            registry: Arc::clone(&self.snapshots),
        }
    }

    /// Scans all live key-value pairs in the inclusive range `[start, end]` in ascending key order.
    pub fn scan(
        &self,
        start: impl AsRef<[u8]>,
        end: impl AsRef<[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let latest_seq = self.current_seq();
        self.scan_internal(start.as_ref(), end.as_ref(), latest_seq)
    }

    /// Scans all key-value pairs in `[start, end]` as of `snapshot` in ascending key order.
    pub fn scan_at(
        &self,
        snapshot: &Snapshot,
        start: impl AsRef<[u8]>,
        end: impl AsRef<[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.scan_internal(start.as_ref(), end.as_ref(), snapshot.seq)
    }

    /// Freezes the active MemTable into an immutable slot, flushes it to an L0 SSTable,
    /// atomically persists `MANIFEST`, and resets the WAL.
    pub fn flush(&mut self) -> Result<()> {
        if self.memtable.is_empty() && self.immutable_memtable.is_none() {
            return Ok(());
        }

        if self.immutable_memtable.is_none() {
            let frozen = std::mem::take(&mut self.memtable);
            self.immutable_memtable = Some(frozen);
        }

        if self
            .immutable_memtable
            .as_ref()
            .is_none_or(MemTable::is_empty)
        {
            self.immutable_memtable = None;
            return Ok(());
        }

        let table_id = self.alloc_table_id();
        let path = sst_file_path(&self.dir, table_id);
        let mut builder = SstBuilder::create(
            &path,
            table_id,
            0,
            self.config.bloom_bits_per_key,
            self.config.sst_block_size,
        )?;

        let mut max_flushed_seq = self.flushed_seq;
        if let Some(imm) = self.immutable_memtable.as_ref() {
            for (key, value) in &imm.entries {
                max_flushed_seq = max_flushed_seq.max(key.seq);
                builder.add(&Entry {
                    key: key.clone(),
                    value: value.clone(),
                })?;
            }
        }

        let meta = builder.finish()?;
        let reader = Arc::new(SstReader::open(&meta.path, table_id, 0)?);

        self.sst_bytes_written = self.sst_bytes_written.saturating_add(meta.file_size);
        self.levels[0].push(reader);
        self.flushed_seq = max_flushed_seq;
        self.flushes += 1;

        // Durably commit the new L0 table before clearing the immutable MemTable and WAL.
        self.persist_manifest()?;
        self.immutable_memtable = None;
        self.wal.reset()?;

        Ok(())
    }

    /// Runs threshold-triggered leveled compaction (`L0 -> L1 -> L2 -> ...`).
    pub fn compact(&mut self) -> Result<CompactionReport> {
        let mut total = CompactionReport::default();
        let max_iterations = self.config.max_levels * 8;

        for _ in 0..max_iterations {
            if self.levels[0].len() >= self.config.l0_compaction_trigger && self.levels.len() >= 2 {
                let source_ids: Vec<TableId> =
                    self.levels[0].iter().map(|t| t.meta().table_id).collect();
                let job = self.run_compaction_job(0, 1, &source_ids)?;
                total.merge_from(&job);
                continue;
            }

            let mut triggered = false;
            for level in 1..self.levels.len().saturating_sub(1) {
                let budget = self.level_byte_budget(level);
                let current_bytes: u64 =
                    self.levels[level].iter().map(|t| t.meta().file_size).sum();
                if current_bytes > budget && !self.levels[level].is_empty() {
                    // Pick enough tables from the start of this level to drop under budget.
                    let mut picked = Vec::new();
                    let mut picked_bytes = 0u64;
                    for table in &self.levels[level] {
                        picked.push(table.meta().table_id);
                        picked_bytes = picked_bytes.saturating_add(table.meta().file_size);
                        if current_bytes.saturating_sub(picked_bytes) <= budget {
                            break;
                        }
                    }
                    let job = self.run_compaction_job(level, level + 1, &picked)?;
                    total.merge_from(&job);
                    triggered = true;
                    break;
                }
            }

            if !triggered {
                break;
            }
        }

        Ok(total)
    }

    /// Forces full compaction across all levels down to the bottommost populated level,
    /// reclaiming superseded versions and expired tombstones (respecting active MVCC snapshots).
    pub fn compact_all(&mut self) -> Result<CompactionReport> {
        self.flush()?;

        let mut total = CompactionReport::default();
        let Some(deepest) = self.levels.iter().rposition(|l| !l.is_empty()) else {
            return Ok(total);
        };

        if deepest == 0 {
            let source_ids: Vec<TableId> =
                self.levels[0].iter().map(|t| t.meta().table_id).collect();
            let target = usize::from(self.levels.len() >= 2);
            let job = self.run_compaction_job(0, target, &source_ids)?;
            total.merge_from(&job);
            return Ok(total);
        }

        let has_upper_levels = self.levels[..deepest].iter().any(|l| !l.is_empty());
        if has_upper_levels {
            for src in 0..deepest {
                if !self.levels[src].is_empty() {
                    let source_ids: Vec<TableId> =
                        self.levels[src].iter().map(|t| t.meta().table_id).collect();
                    let job = self.run_compaction_job(src, src + 1, &source_ids)?;
                    total.merge_from(&job);
                }
            }
        } else {
            // All tables already live in `deepest`; rewrite in-place to GC tombstones
            // and versions pinned by snapshots that have since been released.
            let source_ids: Vec<TableId> = self.levels[deepest]
                .iter()
                .map(|t| t.meta().table_id)
                .collect();
            let job = self.run_compaction_job(deepest, deepest, &source_ids)?;
            total.merge_from(&job);
        }

        Ok(total)
    }

    /// Flushes and syncs the WAL to durable storage without forcing a MemTable flush.
    pub fn sync_wal(&mut self) -> Result<()> {
        self.wal.sync()
    }

    /// Returns the WAL crash-recovery summary recorded when this engine was opened.
    #[must_use]
    pub const fn recovery_info(&self) -> &WalRecovery {
        &self.recovery
    }

    /// Returns the latest committed sequence number (`0` if no writes have occurred).
    #[must_use]
    pub const fn current_seq(&self) -> SeqNo {
        self.next_seq.saturating_sub(1)
    }

    /// Returns a snapshot of live engine statistics.
    #[must_use]
    pub fn stats(&self) -> EngineStats {
        let level_files: Vec<usize> = self.levels.iter().map(Vec::len).collect();
        let level_bytes: Vec<u64> = self
            .levels
            .iter()
            .map(|lvl| lvl.iter().map(|t| t.meta().file_size).sum())
            .collect();
        let total_sst_bytes: u64 = level_bytes.iter().sum();

        let write_amplification = if self.user_bytes_written == 0 {
            0.0
        } else {
            ((self.wal_bytes_written + self.sst_bytes_written) as f64)
                / (self.user_bytes_written as f64)
        };

        let active_snapshots = self.snapshots.lock().map_or(0, |reg| reg.active_count());

        EngineStats {
            user_bytes_written: self.user_bytes_written,
            wal_bytes_written: self.wal_bytes_written,
            sst_bytes_written: self.sst_bytes_written,
            write_amplification,
            bloom_checks: self.read_metrics.bloom_checks.load(AtomicOrdering::Relaxed),
            bloom_skips: self.read_metrics.bloom_skips.load(AtomicOrdering::Relaxed),
            bloom_false_positives: self
                .read_metrics
                .bloom_false_positives
                .load(AtomicOrdering::Relaxed),
            sst_block_reads: self
                .read_metrics
                .sst_block_reads
                .load(AtomicOrdering::Relaxed),
            memtable_hits: self
                .read_metrics
                .memtable_hits
                .load(AtomicOrdering::Relaxed),
            memtable_bytes: self.memtable.approx_bytes,
            memtable_entries: self.memtable.len(),
            level_files,
            level_bytes,
            total_sst_bytes,
            flushes: self.flushes,
            compactions: self.compactions,
            active_snapshots,
            current_seq: self.current_seq(),
        }
    }

    /// Resets read-path telemetry counters (useful for isolated benchmark phases).
    pub fn reset_read_stats(&self) {
        self.read_metrics
            .bloom_checks
            .store(0, AtomicOrdering::Relaxed);
        self.read_metrics
            .bloom_skips
            .store(0, AtomicOrdering::Relaxed);
        self.read_metrics
            .bloom_false_positives
            .store(0, AtomicOrdering::Relaxed);
        self.read_metrics
            .sst_block_reads
            .store(0, AtomicOrdering::Relaxed);
        self.read_metrics
            .memtable_hits
            .store(0, AtomicOrdering::Relaxed);
    }

    fn get_internal(&self, user_key: &[u8], snapshot_seq: SeqNo) -> Result<Option<Vec<u8>>> {
        // 1. Active MemTable.
        if let Some(found) = self.memtable.get(user_key, snapshot_seq) {
            self.read_metrics
                .memtable_hits
                .fetch_add(1, AtomicOrdering::Relaxed);
            return Ok(found);
        }

        // 2. Immutable MemTable (if currently flushing).
        if let Some(imm) = &self.immutable_memtable
            && let Some(found) = imm.get(user_key, snapshot_seq)
        {
            self.read_metrics
                .memtable_hits
                .fetch_add(1, AtomicOrdering::Relaxed);
            return Ok(found);
        }

        // 3. Level 0 SSTables (may overlap; search newest to oldest).
        for table in self.levels[0].iter().rev() {
            if let Some(found) = self.probe_sstable(table, user_key, snapshot_seq)? {
                return Ok(found);
            }
        }

        // 4. Levels 1..N (non-overlapping sorted runs; binary search per level).
        for level in &self.levels[1..] {
            let idx = level.partition_point(|t| t.meta().max_key.as_slice() < user_key);
            if let Some(table) = level.get(idx)
                && table.meta().min_key.as_slice() <= user_key
                && let Some(found) = self.probe_sstable(table, user_key, snapshot_seq)?
            {
                return Ok(found);
            }
        }

        Ok(None)
    }

    fn probe_sstable(
        &self,
        table: &Arc<SstReader>,
        user_key: &[u8],
        snapshot_seq: SeqNo,
    ) -> Result<Option<Option<Vec<u8>>>> {
        match table.get(user_key, snapshot_seq)? {
            LookupOutcome::RangeSkipped => Ok(None),
            LookupOutcome::BloomFiltered => {
                self.read_metrics
                    .bloom_checks
                    .fetch_add(1, AtomicOrdering::Relaxed);
                self.read_metrics
                    .bloom_skips
                    .fetch_add(1, AtomicOrdering::Relaxed);
                Ok(None)
            }
            LookupOutcome::NotFoundOnDisk { blocks_read } => {
                self.read_metrics
                    .bloom_checks
                    .fetch_add(1, AtomicOrdering::Relaxed);
                self.read_metrics
                    .sst_block_reads
                    .fetch_add(blocks_read, AtomicOrdering::Relaxed);
                if snapshot_seq >= table.meta().max_seq {
                    self.read_metrics
                        .bloom_false_positives
                        .fetch_add(1, AtomicOrdering::Relaxed);
                }
                Ok(None)
            }
            LookupOutcome::Found {
                value, blocks_read, ..
            } => {
                self.read_metrics
                    .bloom_checks
                    .fetch_add(1, AtomicOrdering::Relaxed);
                self.read_metrics
                    .sst_block_reads
                    .fetch_add(blocks_read, AtomicOrdering::Relaxed);
                Ok(Some(value))
            }
        }
    }

    fn scan_internal(
        &self,
        start: &[u8],
        end: &[u8],
        snapshot_seq: SeqNo,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if start > end {
            return Ok(Vec::new());
        }

        let mut sources: Vec<Box<dyn Iterator<Item = Result<Entry>>>> = Vec::new();

        let mem_entries = self.memtable.scan_entries(start, end);
        if !mem_entries.is_empty() {
            sources.push(Box::new(mem_entries.into_iter().map(Ok)));
        }

        if let Some(imm) = &self.immutable_memtable {
            let imm_entries = imm.scan_entries(start, end);
            if !imm_entries.is_empty() {
                sources.push(Box::new(imm_entries.into_iter().map(Ok)));
            }
        }

        for level in &self.levels {
            for table in level {
                if table.overlaps_range(start, end) {
                    sources.push(Box::new(table.iter_range(start, end)));
                }
            }
        }

        let mut heap: BinaryHeap<Reverse<ScanHeapItem>> = BinaryHeap::with_capacity(sources.len());
        for (idx, src) in sources.iter_mut().enumerate() {
            if let Some(res) = src.next() {
                heap.push(Reverse(ScanHeapItem {
                    entry: res?,
                    source_idx: idx,
                }));
            }
        }

        let mut results = Vec::new();
        let mut last_user_key: Option<Vec<u8>> = None;

        while let Some(Reverse(ScanHeapItem { entry, source_idx })) = heap.pop() {
            if let Some(next_res) = sources[source_idx].next() {
                heap.push(Reverse(ScanHeapItem {
                    entry: next_res?,
                    source_idx,
                }));
            }

            if entry.key.user_key.as_slice() < start {
                continue;
            }
            if entry.key.user_key.as_slice() > end {
                break;
            }
            if entry.key.seq > snapshot_seq {
                continue;
            }
            if last_user_key
                .as_deref()
                .is_some_and(|prev| prev == entry.key.user_key.as_slice())
            {
                continue;
            }

            last_user_key = Some(entry.key.user_key.clone());
            if let Some(value) = entry.value {
                results.push((entry.key.user_key, value));
            }
        }

        Ok(results)
    }

    fn run_compaction_job(
        &mut self,
        src_level: usize,
        dst_level: usize,
        src_table_ids: &[TableId],
    ) -> Result<CompactionReport> {
        let src_id_set: HashSet<TableId> = src_table_ids.iter().copied().collect();
        let src_tables: Vec<Arc<SstReader>> = self.levels[src_level]
            .iter()
            .filter(|t| src_id_set.contains(&t.meta().table_id))
            .cloned()
            .collect();

        if src_tables.is_empty() {
            return Ok(CompactionReport::default());
        }

        // Compute the combined [min_key, max_key] range of source tables.
        let mut min_key: &[u8] = src_tables[0].meta().min_key.as_slice();
        let mut max_key: &[u8] = src_tables[0].meta().max_key.as_slice();
        for t in &src_tables[1..] {
            if t.meta().min_key.as_slice() < min_key {
                min_key = t.meta().min_key.as_slice();
            }
            if t.meta().max_key.as_slice() > max_key {
                max_key = t.meta().max_key.as_slice();
            }
        }
        let mut range_min = min_key.to_vec();
        let mut range_max = max_key.to_vec();

        // Collect overlapping tables from `dst_level` when compacting downward.
        let mut dst_overlap_ids: HashSet<TableId> = HashSet::new();
        let mut inputs = src_tables;

        if dst_level != src_level {
            for table in &self.levels[dst_level] {
                if table.overlaps_range(&range_min, &range_max) {
                    dst_overlap_ids.insert(table.meta().table_id);
                    if table.meta().min_key < range_min {
                        range_min = table.meta().min_key.clone();
                    }
                    if table.meta().max_key > range_max {
                        range_max = table.meta().max_key.clone();
                    }
                    inputs.push(Arc::clone(table));
                }
            }
        }

        // Bottommost iff no deeper level (> dst_level) has any overlapping SSTable.
        let is_bottommost = self.levels[dst_level + 1..]
            .iter()
            .all(|lvl| !lvl.iter().any(|t| t.overlaps_range(&range_min, &range_max)));

        let active_snapshots = self
            .snapshots
            .lock()
            .map_or_else(|_| Vec::new(), |reg| reg.active_seqs_sorted());

        let options = CompactionOptions {
            target_sst_bytes: self.config.target_sst_bytes,
            bloom_bits_per_key: self.config.bloom_bits_per_key,
            sst_block_size: self.config.sst_block_size,
        };

        let dir = self.dir.clone();
        let mut next_tid = self.next_table_id;
        let output = compact_tables(
            &dir,
            &inputs,
            dst_level,
            &active_snapshots,
            is_bottommost,
            options,
            || {
                let id = next_tid;
                next_tid = next_tid.saturating_add(1);
                id
            },
        )?;
        self.next_table_id = next_tid;

        // Collect obsolete file paths before detaching readers.
        let obsolete_paths: Vec<PathBuf> = inputs.iter().map(|t| t.meta().path.clone()).collect();

        // Update level table lists in memory.
        if src_level == dst_level {
            self.levels[src_level].retain(|t| !src_id_set.contains(&t.meta().table_id));
        } else {
            self.levels[src_level].retain(|t| !src_id_set.contains(&t.meta().table_id));
            self.levels[dst_level].retain(|t| !dst_overlap_ids.contains(&t.meta().table_id));
        }
        self.levels[dst_level].extend(output.new_tables);
        if dst_level >= 1 {
            self.levels[dst_level].sort_by(|a, b| a.meta().min_key.cmp(&b.meta().min_key));
        }

        self.sst_bytes_written = self
            .sst_bytes_written
            .saturating_add(output.report.bytes_after);
        self.compactions += 1;

        // Atomically commit new table set to MANIFEST before unlinking old SSTables.
        self.persist_manifest()?;

        // Explicitly drop all input readers to close Windows file handles before deletion.
        drop(inputs);
        for old_path in obsolete_paths {
            let _ = fs::remove_file(old_path);
        }

        Ok(output.report)
    }

    fn level_byte_budget(&self, level: usize) -> u64 {
        if level == 0 {
            return 0;
        }
        let exp = u32::try_from(level.saturating_sub(1)).unwrap_or(0);
        let mult = self.config.level_size_multiplier.saturating_pow(exp);
        self.config.level1_max_bytes.saturating_mul(mult)
    }

    fn alloc_table_id(&mut self) -> TableId {
        let id = self.next_table_id;
        self.next_table_id = self.next_table_id.saturating_add(1);
        id
    }

    fn persist_manifest(&self) -> Result<()> {
        let levels = self
            .levels
            .iter()
            .map(|lvl| lvl.iter().map(|t| t.meta().table_id).collect())
            .collect();
        let state = ManifestState {
            next_table_id: self.next_table_id,
            flushed_seq: self.flushed_seq,
            levels,
        };
        state.persist(&self.dir)
    }
}

struct ScanHeapItem {
    entry: Entry,
    source_idx: usize,
}

impl PartialEq for ScanHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.entry.key == other.entry.key && self.source_idx == other.source_idx
    }
}

impl Eq for ScanHeapItem {}

impl Ord for ScanHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        self.entry
            .key
            .cmp(&other.entry.key)
            .then_with(|| self.source_idx.cmp(&other.source_idx))
    }
}

impl PartialOrd for ScanHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn cleanup_orphan_files(dir: &Path, live_table_ids: &HashSet<TableId>) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name == WAL_FILE_NAME || name == MANIFEST_FILE_NAME {
            continue;
        }
        if name.ends_with(".tmp") {
            let _ = fs::remove_file(&path);
            continue;
        }
        if let Some(stem) = name
            .strip_prefix("sst_")
            .and_then(|s| s.strip_suffix(".sst"))
            && let Ok(tid) = stem.parse::<TableId>()
            && !live_table_ids.contains(&tid)
        {
            let _ = fs::remove_file(&path);
        }
    }
    Ok(())
}
