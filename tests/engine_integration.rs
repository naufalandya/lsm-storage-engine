//! End-to-end integration tests for `lsm-storage-engine`.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use lsm_storage_engine::engine::WAL_FILE_NAME;
use lsm_storage_engine::types::MAX_KEY_SIZE;
use lsm_storage_engine::{LsmConfig, LsmEngine, LsmError, Result};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TestDir {
    path: PathBuf,
}

impl TestDir {
    fn new(name: &str) -> Result<Self> {
        let id = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let path = std::env::temp_dir().join(format!(
            "lsm_integ_{name}_{}_{id}_{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn small_level_config() -> LsmConfig {
    LsmConfig {
        memtable_max_bytes: 4 * 1024,
        bloom_bits_per_key: 10,
        sst_block_size: 1024,
        l0_compaction_trigger: 3,
        level1_max_bytes: 12 * 1024,
        level_size_multiplier: 2,
        target_sst_bytes: 4 * 1024,
        max_levels: 4,
        sync_wal: false,
    }
}

#[test]
fn put_get_overwrite_delete_across_memtable_and_all_levels() -> Result<()> {
    let dir = TestDir::new("crud_levels")?;
    let mut db = LsmEngine::open(dir.path(), small_level_config())?;

    // Write enough data to populate L2, L1, L0, and active MemTable simultaneously.
    for i in 0..450u32 {
        let k = format!("key:{i:05}");
        let v = format!("initial-val-{i:05}-{}", "a".repeat(80));
        db.put(k.as_bytes(), v.as_bytes())?;
    }

    // Overwrite a subset and delete another subset.
    for i in (0..450u32).step_by(3) {
        let k = format!("key:{i:05}");
        let v = format!("updated-val-{i:05}");
        db.put(k.as_bytes(), v.as_bytes())?;
    }
    for i in (1..450u32).step_by(5) {
        let k = format!("key:{i:05}");
        db.delete(k.as_bytes())?;
    }

    let stats = db.stats();
    assert!(
        stats.level_files[1] > 0 || stats.level_files[2] > 0,
        "expected leveled SSTables in L1/L2, got {:?}",
        stats.level_files
    );

    // Verify exact semantics across all 450 keys.
    for i in 0..450u32 {
        let k = format!("key:{i:05}");
        let got = db.get(k.as_bytes())?;
        if i % 5 == 1 {
            assert_eq!(got, None, "key {k} should be deleted");
        } else if i % 3 == 0 {
            assert_eq!(got, Some(format!("updated-val-{i:05}").into_bytes()));
        } else {
            let expected = format!("initial-val-{i:05}-{}", "a".repeat(80)).into_bytes();
            assert_eq!(got, Some(expected));
        }
    }

    Ok(())
}

#[test]
fn persistence_across_clean_reopen_preserves_wal_and_sstables() -> Result<()> {
    let dir = TestDir::new("reopen")?;
    let cfg = small_level_config();

    {
        let mut db = LsmEngine::open(dir.path(), cfg.clone())?;
        for i in 0..180u32 {
            db.put(format!("k:{i:04}"), format!("v:{i:04}:{}", "z".repeat(48)))?;
        }
        // Leave additional mutations unflushed in the WAL.
        db.put(b"hot:unflushed", b"wal-only-value")?;
        db.delete(b"k:0010")?;
        db.sync_wal()?;
    }

    let db = LsmEngine::open(dir.path(), cfg)?;
    assert!(!db.recovery_info().torn_tail_detected);
    assert_eq!(db.get(b"hot:unflushed")?, Some(b"wal-only-value".to_vec()));
    assert_eq!(db.get(b"k:0010")?, None);
    for i in 0..180u32 {
        if i == 10 {
            continue;
        }
        let expected = format!("v:{i:04}:{}", "z".repeat(48)).into_bytes();
        assert_eq!(db.get(format!("k:{i:04}"))?, Some(expected));
    }

    Ok(())
}

#[test]
fn crash_recovery_truncates_torn_wal_tail_and_preserves_all_committed_writes() -> Result<()> {
    let dir = TestDir::new("crash_torn")?;
    let cfg = LsmConfig {
        memtable_max_bytes: 1024 * 1024,
        sync_wal: true,
        ..LsmConfig::default()
    };

    let committed = 60usize;
    {
        let mut db = LsmEngine::open(dir.path(), cfg.clone())?;
        for i in 0..committed {
            db.put(format!("tx:{i:04}"), format!("committed_payload_{i:04}"))?;
        }
    }

    // Simulate sudden power loss by appending a truncated/corrupted WAL frame tail.
    let wal_path = dir.path().join(WAL_FILE_NAME);
    let clean_len = fs::metadata(&wal_path)?.len();
    let garbage = [
        0xFE, 0xED, 0xFA, 0xCE, // bogus CRC32
        0x3D, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seq=61
        0x01, // Put
        0x10, 0x00, 0x00, 0x00, // key_len=16
        0x40, 0x00, 0x00, 0x00, // val_len=64
        b'u', b'n', b'f', b'i', b'n', b'i', b's', b'h', b'e', b'd', // torn body
    ];
    {
        let mut f = OpenOptions::new().append(true).open(&wal_path)?;
        f.write_all(&garbage)?;
        f.sync_data()?;
    }

    let mut reopened = LsmEngine::open(dir.path(), cfg)?;
    let rec = reopened.recovery_info();
    assert!(rec.torn_tail_detected);
    assert_eq!(rec.valid_bytes, clean_len);
    assert_eq!(rec.truncated_bytes, garbage.len() as u64);
    assert_eq!(fs::metadata(&wal_path)?.len(), clean_len);

    for i in 0..committed {
        assert_eq!(
            reopened.get(format!("tx:{i:04}"))?,
            Some(format!("committed_payload_{i:04}").into_bytes())
        );
    }

    // Verify new writes after recovery append cleanly and persist.
    reopened.put(b"tx:after_recovery", b"healthy")?;
    assert_eq!(
        reopened.get(b"tx:after_recovery")?,
        Some(b"healthy".to_vec())
    );
    Ok(())
}

#[test]
fn crash_recovery_handles_corrupted_crc_in_last_frame() -> Result<()> {
    let dir = TestDir::new("crash_crc")?;
    let cfg = LsmConfig {
        memtable_max_bytes: 1024 * 1024,
        sync_wal: false,
        ..LsmConfig::default()
    };

    {
        let mut db = LsmEngine::open(dir.path(), cfg.clone())?;
        for i in 0..25 {
            db.put(format!("rec:{i:03}"), format!("val:{i:03}"))?;
        }
        db.sync_wal()?;
    }

    let wal_path = dir.path().join(WAL_FILE_NAME);
    let mut bytes = fs::read(&wal_path)?;
    if let Some(last) = bytes.last_mut() {
        *last ^= 0x01;
    }
    fs::write(&wal_path, &bytes)?;

    let reopened = LsmEngine::open(dir.path(), cfg)?;
    assert!(reopened.recovery_info().torn_tail_detected);
    assert_eq!(reopened.recovery_info().records.len(), 24);
    for i in 0..24 {
        assert_eq!(
            reopened.get(format!("rec:{i:03}"))?,
            Some(format!("val:{i:03}").into_bytes())
        );
    }
    assert_eq!(reopened.get(b"rec:024")?, None);
    Ok(())
}

#[test]
fn crash_recovery_cleans_up_orphan_sst_and_tmp_files() -> Result<()> {
    let dir = TestDir::new("orphan_cleanup")?;
    let cfg = small_level_config();

    {
        let mut db = LsmEngine::open(dir.path(), cfg.clone())?;
        db.put(b"live", b"yes")?;
        db.flush()?;
    }

    let orphan_tmp = dir.path().join("sst_000999.sst.tmp");
    let orphan_sst = dir.path().join("sst_000998.sst");
    fs::write(&orphan_tmp, b"partial-sst-data")?;
    fs::write(&orphan_sst, b"uncommitted-sst-data")?;

    let db = LsmEngine::open(dir.path(), cfg)?;
    assert_eq!(db.get(b"live")?, Some(b"yes".to_vec()));
    assert!(!orphan_tmp.exists(), "orphan .tmp file should be deleted");
    assert!(!orphan_sst.exists(), "orphan .sst file should be deleted");
    Ok(())
}

#[test]
fn mvcc_snapshot_isolates_reads_across_overwrites_deletes_and_compaction() -> Result<()> {
    let dir = TestDir::new("mvcc_snapshot")?;
    let mut db = LsmEngine::open(dir.path(), small_level_config())?;

    // Write seq 1..=10.
    for i in 1..=10u64 {
        let seq = db.put(format!("k:{i:02}"), format!("v1_{i:02}"))?;
        assert_eq!(seq, i);
    }

    // Capture MVCC snapshot at seq=10.
    let snap = db.snapshot();
    assert_eq!(snap.seq(), 10);
    assert_eq!(db.stats().active_snapshots, 1);

    // Overwrite k:01..=05 and delete k:06..=10 at seq 11..=20.
    for i in 1..=5u64 {
        db.put(format!("k:{i:02}"), format!("v2_{i:02}"))?;
    }
    for i in 6..=10u64 {
        db.delete(format!("k:{i:02}"))?;
    }
    assert_eq!(db.current_seq(), 20);

    // Force flush and full compaction while snapshot is alive.
    let report = db.compact_all()?;
    assert!(report.jobs_run >= 1);

    // Snapshot MUST still observe exact historical state from seq=10.
    for i in 1..=10u64 {
        let k = format!("k:{i:02}");
        assert_eq!(
            db.get_at(&snap, k.as_bytes())?,
            Some(format!("v1_{i:02}").into_bytes()),
            "snapshot at seq=10 lost historical value for {k}"
        );
    }

    // Latest view MUST reflect all updates and deletions.
    for i in 1..=5u64 {
        assert_eq!(
            db.get(format!("k:{i:02}"))?,
            Some(format!("v2_{i:02}").into_bytes())
        );
    }
    for i in 6..=10u64 {
        assert_eq!(db.get(format!("k:{i:02}"))?, None);
    }

    // Snapshot scan vs live scan.
    let snap_rows = db.scan_at(&snap, b"k:01", b"k:10")?;
    let live_rows = db.scan(b"k:01", b"k:10")?;
    assert_eq!(snap_rows.len(), 10);
    assert_eq!(live_rows.len(), 5);

    // Release snapshot and compact again -> old versions and tombstones are reclaimed!
    drop(snap);
    assert_eq!(db.stats().active_snapshots, 0);
    let gc = db.compact_all()?;
    assert!(gc.versions_dropped >= 5, "expected old versions reclaimed");
    assert!(gc.tombstones_dropped >= 5, "expected tombstones reclaimed");
    Ok(())
}

#[test]
fn multiple_concurrent_mvcc_snapshots_preserve_distinct_versions() -> Result<()> {
    let dir = TestDir::new("mvcc_multi")?;
    let mut db = LsmEngine::open(dir.path(), small_level_config())?;

    db.put(b"doc", b"rev1")?;
    let s1 = db.snapshot();
    db.flush()?;

    db.put(b"doc", b"rev2")?;
    let s2 = db.snapshot();
    db.flush()?;

    db.delete(b"doc")?;
    let s3 = db.snapshot();
    db.flush()?;

    db.put(b"doc", b"rev4")?;
    db.compact_all()?;

    assert_eq!(db.get_at(&s1, b"doc")?, Some(b"rev1".to_vec()));
    assert_eq!(db.get_at(&s2, b"doc")?, Some(b"rev2".to_vec()));
    assert_eq!(db.get_at(&s3, b"doc")?, None);
    assert_eq!(db.get(b"doc")?, Some(b"rev4".to_vec()));

    drop(s1);
    drop(s2);
    drop(s3);
    let gc = db.compact_all()?;
    assert!(gc.versions_dropped >= 2);
    assert_eq!(db.get(b"doc")?, Some(b"rev4".to_vec()));
    Ok(())
}

#[test]
fn bloom_filters_skip_over_95_percent_of_missing_key_disk_reads() -> Result<()> {
    let dir = TestDir::new("bloom_eff")?;
    let mut db = LsmEngine::open(dir.path(), small_level_config())?;

    for i in 0..1_500u32 {
        let k = format!("user:{i:06}");
        let v = format!("profile-data-{i:06}-{}", "p".repeat(64));
        db.put(k.as_bytes(), v.as_bytes())?;
    }
    db.flush()?;
    db.compact()?;

    db.reset_read_stats();
    let probes = 2_000u32;
    for i in 0..probes {
        // Interleaved within [user:000000, user:001499] so range checks pass and Bloom is exercised.
        let k = format!("user:{:06}:nonexistent:{i}", i % 1_500);
        assert_eq!(db.get(k.as_bytes())?, None);
    }

    let stats = db.stats();
    assert!(
        stats.bloom_checks >= u64::from(probes) * 9 / 10,
        "expected most missing probes to hit SSTable Bloom filters, got {}",
        stats.bloom_checks
    );
    let skip_rate = (stats.bloom_skips as f64) / (stats.bloom_checks as f64);
    assert!(
        skip_rate > 0.95,
        "expected >95% Bloom skip rate, got {:.2}% (skips={}, checks={}, disk_reads={})",
        skip_rate * 100.0,
        stats.bloom_skips,
        stats.bloom_checks,
        stats.sst_block_reads
    );
    Ok(())
}

#[test]
fn leveled_compaction_reclaims_overwrites_and_tombstones_on_disk() -> Result<()> {
    let dir = TestDir::new("compaction_gc")?;
    let cfg = LsmConfig {
        memtable_max_bytes: 256 * 1024,
        l0_compaction_trigger: 10,
        target_sst_bytes: 64 * 1024,
        sync_wal: false,
        ..LsmConfig::default()
    };
    let mut db = LsmEngine::open(dir.path(), cfg)?;

    let key_count = 400u32;
    // Write 4 generations of the same 400 keys into separate flushed L0 SSTables.
    for generation in 0..4u32 {
        let payload = format!("gen-{generation}-{}", "x".repeat(160));
        for k in 0..key_count {
            db.put(format!("row:{k:05}"), payload.as_bytes())?;
        }
        db.flush()?;
    }
    // Delete half of all keys.
    for k in (0..key_count).step_by(2) {
        db.delete(format!("row:{k:05}"))?;
    }
    db.flush()?;

    let bytes_before = db.stats().total_sst_bytes;
    let report = db.compact_all()?;
    let bytes_after = db.stats().total_sst_bytes;

    assert!(
        bytes_after < bytes_before / 3,
        "expected major disk reclamation: before={bytes_before}, after={bytes_after}"
    );
    assert!(report.versions_dropped >= u64::from(key_count * 3));
    assert_eq!(report.tombstones_dropped, u64::from(key_count / 2));

    // Verify all surviving keys still match the final generation and deleted keys stay gone.
    let expected_val = format!("gen-3-{}", "x".repeat(160)).into_bytes();
    for k in 0..key_count {
        let key = format!("row:{k:05}");
        if k % 2 == 0 {
            assert_eq!(db.get(key.as_bytes())?, None);
        } else {
            assert_eq!(db.get(key.as_bytes())?, Some(expected_val.clone()));
        }
    }
    Ok(())
}

#[test]
fn range_scan_orders_and_merges_across_memtable_and_multiple_levels() -> Result<()> {
    let dir = TestDir::new("range_scan")?;
    let mut db = LsmEngine::open(dir.path(), small_level_config())?;

    // Layer 1 (will compact into L1/L2): keys 0..300 with "v1"
    for i in 0..300u32 {
        db.put(format!("k:{i:04}"), format!("v1:{i:04}:{}", "a".repeat(60)))?;
    }
    db.flush()?;
    db.compact()?;

    // Layer 2 (L0): overwrite multiples of 4 with "v2" and delete multiples of 6
    for i in (0..300u32).step_by(4) {
        db.put(format!("k:{i:04}"), format!("v2:{i:04}"))?;
    }
    for i in (0..300u32).step_by(6) {
        db.delete(format!("k:{i:04}"))?;
    }
    db.flush()?;

    // Layer 3 (active MemTable): resurrect k:0060 and overwrite k:0075
    db.put(b"k:0060", b"v3:resurrected")?;
    db.put(b"k:0075", b"v3:memtable")?;

    let rows = db.scan(b"k:0050", b"k:0100")?;

    // Verify strict ascending key order and exact merged values.
    for window in rows.windows(2) {
        assert!(
            window[0].0 < window[1].0,
            "scan output must be strictly ascending"
        );
    }

    let mut expected_count = 0usize;
    for i in 50..=100u32 {
        let key = format!("k:{i:04}").into_bytes();
        let expected = if i == 60 {
            Some(b"v3:resurrected".to_vec())
        } else if i == 75 {
            Some(b"v3:memtable".to_vec())
        } else if i % 6 == 0 {
            None
        } else if i % 4 == 0 {
            Some(format!("v2:{i:04}").into_bytes())
        } else {
            Some(format!("v1:{i:04}:{}", "a".repeat(60)).into_bytes())
        };

        let found = rows.iter().find(|(k, _)| k == &key).map(|(_, v)| v.clone());
        assert_eq!(found, expected, "mismatch for key k:{i:04}");
        if expected.is_some() {
            expected_count += 1;
        }
    }
    assert_eq!(rows.len(), expected_count);

    // Inverted range returns empty cleanly.
    assert!(db.scan(b"k:0200", b"k:0100")?.is_empty());
    Ok(())
}

#[test]
fn binary_keys_and_empty_values_roundtrip_across_compaction() -> Result<()> {
    let dir = TestDir::new("binary_kv")?;
    let mut db = LsmEngine::open(dir.path(), small_level_config())?;

    let k1 = vec![0x00, 0x01, 0x00, 0xFF];
    let k2 = vec![0xFF, 0xFE, 0x00, 0x10];
    let v1 = Vec::new(); // empty value
    let v2 = vec![0x00, 0xAA, 0x55, 0xFF];

    db.put(&k1, &v1)?;
    db.put(&k2, &v2)?;
    db.compact_all()?;

    assert_eq!(db.get(&k1)?, Some(v1));
    assert_eq!(db.get(&k2)?, Some(v2));
    Ok(())
}

#[test]
fn validation_rejects_invalid_config_and_oversized_keys() -> Result<()> {
    let dir = TestDir::new("validation")?;
    let bad_cfg = LsmConfig {
        max_levels: 1,
        ..LsmConfig::default()
    };
    assert!(matches!(
        LsmEngine::open(dir.path(), bad_cfg),
        Err(LsmError::InvalidConfig(_))
    ));

    let mut db = LsmEngine::open(dir.path(), LsmConfig::default())?;
    let huge_key = vec![b'k'; MAX_KEY_SIZE + 1];
    assert!(matches!(
        db.put(&huge_key, b"val"),
        Err(LsmError::KeyTooLarge { .. })
    ));
    Ok(())
}

#[test]
fn corrupted_sstable_footer_returns_checksum_error_on_open() -> Result<()> {
    let dir = TestDir::new("corrupt_sst_footer")?;
    let cfg = LsmConfig {
        sync_wal: false,
        ..LsmConfig::default()
    };

    {
        let mut db = LsmEngine::open(dir.path(), cfg.clone())?;
        db.put(b"a", b"1")?;
        db.flush()?;
    }

    // Flip a byte inside the SSTable footer.
    let sst_path = dir.path().join("sst_000001.sst");
    let mut raw = fs::read(&sst_path)?;
    if let Some(byte) = raw.last_mut() {
        *byte ^= 0xFF;
    }
    fs::write(&sst_path, &raw)?;

    let res = LsmEngine::open(dir.path(), cfg);
    assert!(matches!(res, Err(LsmError::ChecksumMismatch { .. })));
    Ok(())
}

#[test]
fn write_amplification_and_stats_are_tracked_accurately() -> Result<()> {
    let dir = TestDir::new("stats")?;
    let mut db = LsmEngine::open(dir.path(), small_level_config())?;

    for i in 0..100u32 {
        db.put(
            format!("s:{i:04}"),
            format!("payload-{i:04}-{}", "q".repeat(40)),
        )?;
    }
    db.flush()?;

    let st = db.stats();
    assert!(st.user_bytes_written > 0);
    assert!(st.wal_bytes_written > st.user_bytes_written);
    assert!(st.sst_bytes_written > 0);
    assert!(st.write_amplification > 1.0);
    assert!(st.flushes >= 1);
    assert_eq!(st.current_seq, 100);
    Ok(())
}
