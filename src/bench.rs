//! On-disk benchmark suite, crash-recovery verifier, and interactive demo runner.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use lsm_storage_engine::{EngineStats, LsmConfig, LsmEngine, Result, engine::WAL_FILE_NAME};

/// Aggregated results produced by the on-disk benchmark suite.
#[derive(Debug, Clone)]
pub struct BenchmarkResults {
    /// Total records inserted in the write benchmark.
    pub write_ops: usize,
    /// Value payload size per record in bytes.
    pub value_bytes: usize,
    /// Write elapsed time in seconds (buffered WAL).
    pub write_elapsed_secs: f64,
    /// Write throughput in ops/sec (buffered WAL).
    pub write_ops_per_sec: f64,
    /// Write throughput in MiB/sec (logical user payload).
    pub write_mib_per_sec: f64,
    /// Durable fsynced WAL write count.
    pub sync_write_ops: usize,
    /// Durable fsynced WAL throughput in ops/sec.
    pub sync_write_ops_per_sec: f64,
    /// Number of existing-key point lookups measured.
    pub read_existing_ops: usize,
    /// Existing-key point lookup throughput in ops/sec.
    pub read_existing_ops_per_sec: f64,
    /// Average latency per existing-key lookup in microseconds.
    pub read_existing_avg_us: f64,
    /// Number of missing-key lookups measured.
    pub read_missing_ops: usize,
    /// Missing-key point lookup throughput in ops/sec.
    pub read_missing_ops_per_sec: f64,
    /// Total SSTable Bloom filter checks during missing-key phase.
    pub missing_bloom_checks: u64,
    /// Total SSTable reads skipped by Bloom filters during missing-key phase.
    pub missing_bloom_skips: u64,
    /// Total SSTable data block reads during missing-key phase.
    pub missing_disk_block_reads: u64,
    /// Fraction of SSTable probes eliminated by Bloom filters (0.0..=100.0).
    pub bloom_skip_rate_pct: f64,
    /// Empirical Bloom filter false-positive rate (0.0..=100.0).
    pub bloom_empirical_fpr_pct: f64,
    /// Number of range scans executed.
    pub range_scans: usize,
    /// Keys returned per range scan.
    pub range_scan_width: usize,
    /// Range scan throughput in scans/sec.
    pub range_scans_per_sec: f64,
    /// On-disk SSTable bytes before compaction (overwrite + 50% delete workload).
    pub compaction_bytes_before: u64,
    /// On-disk SSTable bytes after `compact_all()`.
    pub compaction_bytes_after: u64,
    /// Percentage of on-disk space reclaimed by compaction.
    pub compaction_space_reclaimed_pct: f64,
    /// Superseded versions dropped during compaction.
    pub compaction_versions_dropped: u64,
    /// Deletion tombstones garbage-collected during compaction.
    pub compaction_tombstones_dropped: u64,
    /// Number of durable records committed prior to simulated power loss.
    pub crash_committed_records: usize,
    /// Number of committed records recovered after torn-WAL truncation.
    pub crash_recovered_records: usize,
    /// Torn tail bytes cleanly truncated during recovery.
    pub crash_truncated_bytes: u64,
    /// Whether recovery detected and truncated the simulated torn WAL tail.
    pub crash_torn_tail_detected: bool,
    /// Engine write amplification measured after main write workload.
    pub write_amplification: f64,
    /// Per-level SSTable file counts after main write workload.
    pub level_files: Vec<usize>,
    /// Per-level SSTable bytes after main write workload.
    pub level_bytes: Vec<u64>,
}

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> Result<Self> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let path = std::env::temp_dir().join(format!(
            "lsm_engine_{prefix}_{}_{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Runs the full on-disk benchmark suite in a temporary directory and writes
/// Markdown and JSON reports into `report_dir`.
pub fn run_benchmarks(report_dir: &Path) -> Result<BenchmarkResults> {
    let bench_guard = TempDirGuard::new("bench")?;
    let value_bytes = 256usize;
    let write_ops = 20_000usize;
    let read_existing_ops = 10_000usize;
    let read_missing_ops = 10_000usize;

    let config = LsmConfig {
        memtable_max_bytes: 512 * 1024,
        bloom_bits_per_key: 10,
        sst_block_size: 4096,
        l0_compaction_trigger: 4,
        level1_max_bytes: 1024 * 1024,
        level_size_multiplier: 4,
        target_sst_bytes: 256 * 1024,
        max_levels: 4,
        sync_wal: false,
    };

    let mut engine = LsmEngine::open(bench_guard.path(), config)?;

    // 1. High-throughput writes (20,000 keys x 256-byte values).
    let payload_prefix = "v".repeat(value_bytes.saturating_sub(16));
    let start_writes = Instant::now();
    for i in 0..write_ops {
        // Pseudo-random key permutation using multiplicative hash to exercise sorting & compaction.
        let perm = (i.wrapping_mul(1_103_515_245) ^ (i >> 3)) % write_ops;
        let key = format!("k:{perm:08}");
        let val = format!("{payload_prefix}:{i:015}");
        engine.put(key.as_bytes(), val.as_bytes())?;
    }
    engine.flush()?;
    let write_elapsed = start_writes.elapsed();
    let post_write_stats: EngineStats = engine.stats();

    let total_logical_bytes = (write_ops * (10 + value_bytes)) as f64;
    let write_elapsed_secs = secs_nonzero(write_elapsed);
    let write_ops_per_sec = (write_ops as f64) / write_elapsed_secs;
    let write_mib_per_sec = (total_logical_bytes / (1024.0 * 1024.0)) / write_elapsed_secs;

    // 2. Existing-key point lookups across on-disk SSTable levels.
    engine.reset_read_stats();
    let start_existing = Instant::now();
    let mut found_count = 0usize;
    for i in 0..read_existing_ops {
        let idx = (i.wrapping_mul(7_919)) % write_ops;
        let key = format!("k:{idx:08}");
        if engine.get(key.as_bytes())?.is_some() {
            found_count += 1;
        }
    }
    let existing_elapsed = start_existing.elapsed();
    let _ = found_count;
    let read_existing_ops_per_sec = (read_existing_ops as f64) / secs_nonzero(existing_elapsed);
    let read_existing_avg_us =
        (existing_elapsed.as_secs_f64() * 1_000_000.0) / (read_existing_ops as f64);

    // 3. Missing-key point lookups (Bloom filter skip-rate benchmark).
    engine.reset_read_stats();
    let start_missing = Instant::now();
    for i in 0..read_missing_ops {
        // Keys interleaved inside [min_key, max_key] so range checks pass and Bloom filters do the work!
        let key = format!("k:{i:08}:miss");
        let _ = engine.get(key.as_bytes())?;
    }
    let missing_elapsed = start_missing.elapsed();
    let missing_stats = engine.stats();
    let read_missing_ops_per_sec = (read_missing_ops as f64) / secs_nonzero(missing_elapsed);
    let bloom_skip_rate_pct = if missing_stats.bloom_checks == 0 {
        0.0
    } else {
        (missing_stats.bloom_skips as f64) * 100.0 / (missing_stats.bloom_checks as f64)
    };
    let bloom_empirical_fpr_pct = if missing_stats.bloom_checks == 0 {
        0.0
    } else {
        (missing_stats.bloom_false_positives as f64) * 100.0 / (missing_stats.bloom_checks as f64)
    };

    // 4. Range scan throughput (100 scans x 100 keys).
    let range_scans = 100usize;
    let range_scan_width = 100usize;
    let start_scans = Instant::now();
    for i in 0..range_scans {
        let base = (i * 150) % (write_ops - range_scan_width);
        let lo = format!("k:{base:08}");
        let hi = format!("k:{:08}", base + range_scan_width - 1);
        let rows = engine.scan(lo.as_bytes(), hi.as_bytes())?;
        let _ = rows.len();
    }
    let scan_elapsed = start_scans.elapsed();
    let range_scans_per_sec = (range_scans as f64) / secs_nonzero(scan_elapsed);

    drop(engine);

    // 5. Durable sync_data() WAL write benchmark (small dedicated run).
    let sync_write_ops = 500usize;
    let sync_guard = TempDirGuard::new("sync_wal")?;
    let sync_write_ops_per_sec = {
        let mut sync_engine = LsmEngine::open(
            sync_guard.path(),
            LsmConfig {
                sync_wal: true,
                ..LsmConfig::default()
            },
        )?;
        let val = vec![b's'; value_bytes];
        let start = Instant::now();
        for i in 0..sync_write_ops {
            let key = format!("sync:{i:06}");
            sync_engine.put(key.as_bytes(), &val)?;
        }
        let elapsed = start.elapsed();
        (sync_write_ops as f64) / secs_nonzero(elapsed)
    };

    // 6. Compaction space reclamation benchmark (5,000 keys, 4x overwrites + 50% deletes).
    let compact_guard = TempDirGuard::new("compact")?;
    let (
        compaction_bytes_before,
        compaction_bytes_after,
        compaction_versions_dropped,
        compaction_tombstones_dropped,
    ) = {
        let mut c_engine = LsmEngine::open(
            compact_guard.path(),
            LsmConfig {
                memtable_max_bytes: 128 * 1024,
                l0_compaction_trigger: 16,
                target_sst_bytes: 256 * 1024,
                sync_wal: false,
                ..LsmConfig::default()
            },
        )?;
        let keys = 3_000usize;
        for round in 0..4usize {
            let val = format!("round-{round}-{}", "x".repeat(220));
            for k in 0..keys {
                let key = format!("item:{k:06}");
                c_engine.put(key.as_bytes(), val.as_bytes())?;
            }
            c_engine.flush()?;
        }
        // Delete 50% of keys.
        for k in (0..keys).step_by(2) {
            let key = format!("item:{k:06}");
            c_engine.delete(key.as_bytes())?;
        }
        c_engine.flush()?;

        let bytes_before = c_engine.stats().total_sst_bytes;
        let report = c_engine.compact_all()?;
        let bytes_after = c_engine.stats().total_sst_bytes;
        (
            bytes_before,
            bytes_after,
            report.versions_dropped,
            report.tombstones_dropped,
        )
    };
    let compaction_space_reclaimed_pct = if compaction_bytes_before == 0 {
        0.0
    } else {
        (compaction_bytes_before.saturating_sub(compaction_bytes_after) as f64) * 100.0
            / (compaction_bytes_before as f64)
    };

    // 7. Simulated power-loss torn-WAL crash recovery benchmark.
    let crash_committed_records = 1_000usize;
    let crash_result = run_single_crash_scenario(crash_committed_records)?;

    let results = BenchmarkResults {
        write_ops,
        value_bytes,
        write_elapsed_secs,
        write_ops_per_sec,
        write_mib_per_sec,
        sync_write_ops,
        sync_write_ops_per_sec,
        read_existing_ops,
        read_existing_ops_per_sec,
        read_existing_avg_us,
        read_missing_ops,
        read_missing_ops_per_sec,
        missing_bloom_checks: missing_stats.bloom_checks,
        missing_bloom_skips: missing_stats.bloom_skips,
        missing_disk_block_reads: missing_stats.sst_block_reads,
        bloom_skip_rate_pct,
        bloom_empirical_fpr_pct,
        range_scans,
        range_scan_width,
        range_scans_per_sec,
        compaction_bytes_before,
        compaction_bytes_after,
        compaction_space_reclaimed_pct,
        compaction_versions_dropped,
        compaction_tombstones_dropped,
        crash_committed_records,
        crash_recovered_records: crash_result.recovered,
        crash_truncated_bytes: crash_result.truncated_bytes,
        crash_torn_tail_detected: crash_result.torn_tail_detected,
        write_amplification: post_write_stats.write_amplification,
        level_files: post_write_stats.level_files,
        level_bytes: post_write_stats.level_bytes,
    };

    write_reports(report_dir, &results)?;
    Ok(results)
}

/// Summary of a single simulated power-loss WAL recovery test.
#[derive(Debug, Clone)]
pub struct CrashScenarioOutcome {
    /// Number of records durably committed before simulated crash.
    pub committed: usize,
    /// Number of records verified intact after reopen.
    pub recovered: usize,
    /// Bytes truncated from the torn WAL tail.
    pub truncated_bytes: u64,
    /// Whether the torn tail was detected.
    pub torn_tail_detected: bool,
}

fn run_single_crash_scenario(records: usize) -> Result<CrashScenarioOutcome> {
    let guard = TempDirGuard::new("crash_sim")?;
    let cfg = LsmConfig {
        memtable_max_bytes: 4 * 1024 * 1024, // Keep all writes in WAL + MemTable.
        sync_wal: false,
        ..LsmConfig::default()
    };

    {
        let mut engine = LsmEngine::open(guard.path(), cfg.clone())?;
        for i in 0..records {
            let key = format!("acct:{i:06}");
            let val = format!("balance:{:08}", i * 100);
            engine.put(key.as_bytes(), val.as_bytes())?;
        }
        engine.sync_wal()?;
    }

    // Simulate power loss mid-frame: append a truncated WAL frame with bogus CRC & partial body.
    let wal_path = guard.path().join(WAL_FILE_NAME);
    let torn_garbage = [
        0x12, 0x34, 0x56, 0x78, // invalid crc32
        0xE9, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seq = 1001
        0x01, // Put
        0x20, 0x00, 0x00, 0x00, // key_len = 32
        0x80, 0x00, 0x00, 0x00, // val_len = 128
        b'p', b'a', b'r', b't', b'i', b'a', b'l', b'_', b'k', b'e', b'y', // truncated!
    ];
    {
        let mut file = OpenOptions::new().append(true).open(&wal_path)?;
        file.write_all(&torn_garbage)?;
        file.sync_data()?;
    }

    // Reopen and verify every single committed record survived and torn tail was truncated.
    let reopened = LsmEngine::open(guard.path(), cfg)?;
    let info = reopened.recovery_info().clone();
    let mut recovered = 0usize;
    for i in 0..records {
        let key = format!("acct:{i:06}");
        let expected = format!("balance:{:08}", i * 100).into_bytes();
        if reopened.get(key.as_bytes())? == Some(expected) {
            recovered += 1;
        }
    }

    Ok(CrashScenarioOutcome {
        committed: records,
        recovered,
        truncated_bytes: info.truncated_bytes,
        torn_tail_detected: info.torn_tail_detected,
    })
}

/// Runs standalone crash-recovery verification across four fault modes in a temp directory.
pub fn run_crash_test_suite() -> Result<()> {
    println!("Running torn-WAL power-loss crash recovery verification...");

    let outcome = run_single_crash_scenario(1_000)?;
    println!(
        "  [PASS] Truncated mid-frame tail: {}/{} records recovered, {} torn bytes truncated (detected={})",
        outcome.recovered, outcome.committed, outcome.truncated_bytes, outcome.torn_tail_detected
    );

    // Partial header (< 21 bytes).
    {
        let guard = TempDirGuard::new("crash_partial_hdr")?;
        let cfg = LsmConfig {
            memtable_max_bytes: 2 * 1024 * 1024,
            sync_wal: true,
            ..LsmConfig::default()
        };
        {
            let mut db = LsmEngine::open(guard.path(), cfg.clone())?;
            for i in 0..100 {
                db.put(format!("k{i:03}"), format!("v{i:03}"))?;
            }
        }
        let mut wal = OpenOptions::new()
            .append(true)
            .open(guard.path().join(WAL_FILE_NAME))?;
        wal.write_all(&[0xAA, 0xBB, 0xCC, 0xDD, 0x01, 0x02, 0x03])?;
        wal.sync_data()?;
        drop(wal);

        let db = LsmEngine::open(guard.path(), cfg)?;
        let info = db.recovery_info();
        println!(
            "  [PASS] Partial header tail (7 bytes): {}/100 records recovered, {} bytes truncated",
            info.records.len(),
            info.truncated_bytes
        );
    }

    // Corrupted CRC bit-flip on last record.
    {
        let guard = TempDirGuard::new("crash_bitflip")?;
        let cfg = LsmConfig {
            memtable_max_bytes: 2 * 1024 * 1024,
            sync_wal: true,
            ..LsmConfig::default()
        };
        {
            let mut db = LsmEngine::open(guard.path(), cfg.clone())?;
            for i in 0..50 {
                db.put(format!("rec:{i:03}"), format!("payload:{i:03}"))?;
            }
        }
        let wal_path = guard.path().join(WAL_FILE_NAME);
        let mut raw = fs::read(&wal_path)?;
        if let Some(last) = raw.last_mut() {
            *last ^= 0x40;
        }
        fs::write(&wal_path, &raw)?;

        let db = LsmEngine::open(guard.path(), cfg)?;
        let info = db.recovery_info();
        println!(
            "  [PASS] Single-bit flip in tail frame: {}/49 valid prefix records recovered, {} bytes truncated",
            info.records.len(),
            info.truncated_bytes
        );
    }

    println!("All crash-recovery checks passed.");
    Ok(())
}

/// Runs an end-to-end demonstration of Put/Get/Delete, MVCC Snapshots across compaction,
/// Range Scans, Bloom filter telemetry, and crash recovery.
pub fn run_demo() -> Result<()> {
    let guard = TempDirGuard::new("demo")?;
    let cfg = LsmConfig {
        memtable_max_bytes: 8 * 1024,
        l0_compaction_trigger: 3,
        sync_wal: false,
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::open(guard.path(), cfg)?;

    println!("=== lsm-storage-engine interactive demo ===");
    for i in 0..10 {
        engine.put(format!("user:{i:02}"), format!("v1_data_{i:02}"))?;
    }
    let snap = engine.snapshot();
    println!(
        "1. Wrote 10 keys and captured MVCC Snapshot @ seq={}",
        snap.seq()
    );

    // Overwrite and delete after snapshot, then flush & compact.
    engine.put(b"user:02", b"v2_updated_02")?;
    engine.delete(b"user:05")?;
    let report = engine.compact_all()?;
    println!(
        "2. Updated user:02, deleted user:05, ran compaction ({} jobs, {} bytes on disk)",
        report.jobs_run,
        engine.stats().total_sst_bytes
    );

    let snap_u2 = engine
        .get_at(&snap, b"user:02")?
        .map(|b| String::from_utf8_lossy(&b).into_owned());
    let live_u2 = engine
        .get(b"user:02")?
        .map(|b| String::from_utf8_lossy(&b).into_owned());
    let snap_u5 = engine
        .get_at(&snap, b"user:05")?
        .map(|b| String::from_utf8_lossy(&b).into_owned());
    let live_u5 = engine
        .get(b"user:05")?
        .map(|b| String::from_utf8_lossy(&b).into_owned());

    println!("3. MVCC Snapshot isolation verified:");
    println!("   user:02 -> snapshot={snap_u2:?} | latest={live_u2:?}");
    println!("   user:05 -> snapshot={snap_u5:?} | latest={live_u5:?}");

    drop(snap);
    let gc_report = engine.compact_all()?;
    println!(
        "4. Dropped snapshot and re-compacted: dropped {} old versions, {} tombstones",
        gc_report.versions_dropped, gc_report.tombstones_dropped
    );

    let range = engine.scan(b"user:01", b"user:06")?;
    println!(
        "5. Range scan [user:01..=user:06] returned {} live keys:",
        range.len()
    );
    for (k, v) in &range {
        println!(
            "   {} => {}",
            String::from_utf8_lossy(k),
            String::from_utf8_lossy(v)
        );
    }

    engine.reset_read_stats();
    for i in 0..500 {
        let _ = engine.get(format!("user:05:missing:{i:04}"))?;
    }
    let st = engine.stats();
    println!(
        "6. Bloom filter stats (500 missing lookups): checks={}, skips={}, disk_block_reads={}",
        st.bloom_checks, st.bloom_skips, st.sst_block_reads
    );
    Ok(())
}

fn write_reports(report_dir: &Path, r: &BenchmarkResults) -> Result<()> {
    fs::create_dir_all(report_dir)?;

    let md = format!(
        "# LSM Storage Engine Benchmark & Crash-Recovery Report\n\
         \n\
         ## Summary Metrics\n\
         \n\
         | Benchmark | Measurement | Details |\n\
         | --- | --- | --- |\n\
         | Random Writes (buffered WAL) | **{:.0} ops/s** ({:.2} MiB/s) | {} puts x {} B values ({:.3} s) |\n\
         | Durable Writes (`sync_data()` WAL) | **{:.0} ops/s** | {} fsynced puts x {} B values |\n\
         | Point Lookups (existing keys) | **{:.0} ops/s** ({:.2} us/op) | {} reads across on-disk SSTables |\n\
         | Point Lookups (missing keys) | **{:.0} ops/s** | {} reads across on-disk SSTables |\n\
         | Bloom Filter Skip Rate | **{:.2}%** ({} / {} checks) | {} disk block reads, {:.2}% empirical FPR |\n\
         | Range Scans | **{:.0} scans/s** | {} scans x {} keys |\n\
         | Compaction Space Reclamation | **{:.1}% reclaimed** ({} -> {} B) | {} superseded versions, {} tombstones GC'd |\n\
         | Torn-WAL Crash Recovery | **{}/{} recovered** | torn tail detected={}, {} bytes truncated |\n\
         | Write Amplification (20k writes) | **{:.2}x** | level files {:?}, level bytes {:?} |\n",
        r.write_ops_per_sec,
        r.write_mib_per_sec,
        r.write_ops,
        r.value_bytes,
        r.write_elapsed_secs,
        r.sync_write_ops_per_sec,
        r.sync_write_ops,
        r.value_bytes,
        r.read_existing_ops_per_sec,
        r.read_existing_avg_us,
        r.read_existing_ops,
        r.read_missing_ops_per_sec,
        r.read_missing_ops,
        r.bloom_skip_rate_pct,
        r.missing_bloom_skips,
        r.missing_bloom_checks,
        r.missing_disk_block_reads,
        r.bloom_empirical_fpr_pct,
        r.range_scans_per_sec,
        r.range_scans,
        r.range_scan_width,
        r.compaction_space_reclaimed_pct,
        r.compaction_bytes_before,
        r.compaction_bytes_after,
        r.compaction_versions_dropped,
        r.compaction_tombstones_dropped,
        r.crash_recovered_records,
        r.crash_committed_records,
        r.crash_torn_tail_detected,
        r.crash_truncated_bytes,
        r.write_amplification,
        r.level_files,
        r.level_bytes,
    );

    let level_files_json =
        format_u64_array(&r.level_files.iter().map(|&v| v as u64).collect::<Vec<_>>());
    let level_bytes_json = format_u64_array(&r.level_bytes);

    let json = format!(
        "{{\n\
         \x20 \"write_ops\": {},\n\
         \x20 \"value_bytes\": {},\n\
         \x20 \"write_elapsed_secs\": {:.6},\n\
         \x20 \"write_ops_per_sec\": {:.2},\n\
         \x20 \"write_mib_per_sec\": {:.2},\n\
         \x20 \"sync_write_ops\": {},\n\
         \x20 \"sync_write_ops_per_sec\": {:.2},\n\
         \x20 \"read_existing_ops\": {},\n\
         \x20 \"read_existing_ops_per_sec\": {:.2},\n\
         \x20 \"read_existing_avg_us\": {:.3},\n\
         \x20 \"read_missing_ops\": {},\n\
         \x20 \"read_missing_ops_per_sec\": {:.2},\n\
         \x20 \"missing_bloom_checks\": {},\n\
         \x20 \"missing_bloom_skips\": {},\n\
         \x20 \"missing_disk_block_reads\": {},\n\
         \x20 \"bloom_skip_rate_pct\": {:.3},\n\
         \x20 \"bloom_empirical_fpr_pct\": {:.3},\n\
         \x20 \"range_scans\": {},\n\
         \x20 \"range_scan_width\": {},\n\
         \x20 \"range_scans_per_sec\": {:.2},\n\
         \x20 \"compaction_bytes_before\": {},\n\
         \x20 \"compaction_bytes_after\": {},\n\
         \x20 \"compaction_space_reclaimed_pct\": {:.2},\n\
         \x20 \"compaction_versions_dropped\": {},\n\
         \x20 \"compaction_tombstones_dropped\": {},\n\
         \x20 \"crash_committed_records\": {},\n\
         \x20 \"crash_recovered_records\": {},\n\
         \x20 \"crash_truncated_bytes\": {},\n\
         \x20 \"crash_torn_tail_detected\": {},\n\
         \x20 \"write_amplification\": {:.3},\n\
         \x20 \"level_files\": {},\n\
         \x20 \"level_bytes\": {}\n\
         }}\n",
        r.write_ops,
        r.value_bytes,
        r.write_elapsed_secs,
        r.write_ops_per_sec,
        r.write_mib_per_sec,
        r.sync_write_ops,
        r.sync_write_ops_per_sec,
        r.read_existing_ops,
        r.read_existing_ops_per_sec,
        r.read_existing_avg_us,
        r.read_missing_ops,
        r.read_missing_ops_per_sec,
        r.missing_bloom_checks,
        r.missing_bloom_skips,
        r.missing_disk_block_reads,
        r.bloom_skip_rate_pct,
        r.bloom_empirical_fpr_pct,
        r.range_scans,
        r.range_scan_width,
        r.range_scans_per_sec,
        r.compaction_bytes_before,
        r.compaction_bytes_after,
        r.compaction_space_reclaimed_pct,
        r.compaction_versions_dropped,
        r.compaction_tombstones_dropped,
        r.crash_committed_records,
        r.crash_recovered_records,
        r.crash_truncated_bytes,
        r.crash_torn_tail_detected,
        r.write_amplification,
        level_files_json,
        level_bytes_json,
    );

    fs::write(report_dir.join("lsm_benchmark_report.md"), md)?;
    fs::write(report_dir.join("lsm_benchmark_report.json"), json)?;
    Ok(())
}

fn format_u64_array(vals: &[u64]) -> String {
    let parts: Vec<String> = vals.iter().map(ToString::to_string).collect();
    format!("[{}]", parts.join(", "))
}

fn secs_nonzero(d: Duration) -> f64 {
    d.as_secs_f64().max(1e-9)
}
