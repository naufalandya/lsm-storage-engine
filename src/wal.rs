//! Crash-safe Write-Ahead Log (WAL) with CRC32-framed binary records and
//! automatic torn-write tail recovery.
//!
//! # Binary Record Format (Little-Endian)
//!
//! ```text
//! +-----------+----------+----------+------------+------------+-------+-------+
//! | crc32: u32| seq: u64 | kind: u8 | key_len:u32| val_len:u32|  key  |  val  |
//! |  4 bytes  | 8 bytes  |  1 byte  |  4 bytes   |  4 bytes   | K B   | V B   |
//! +-----------+----------+----------+------------+------------+-------+-------+
//!             |<------------------ CRC32 covered region --------------------->|
//! ```

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::crc32::Hasher;
use crate::error::Result;
use crate::types::{MAX_KEY_SIZE, MAX_VALUE_SIZE, RecordKind, SeqNo, WalRecord, validate_kv_sizes};

/// Fixed binary header size per WAL record: 4 + 8 + 1 + 4 + 4 = 21 bytes.
pub const WAL_HEADER_SIZE: usize = 21;

/// Summary produced when recovering a WAL file on engine startup.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WalRecovery {
    /// All committed records successfully verified before EOF or a torn tail.
    pub records: Vec<WalRecord>,
    /// Byte offset of the last valid frame end (new file length after truncation).
    pub valid_bytes: u64,
    /// Number of torn or corrupted trailing bytes truncated from the WAL.
    pub truncated_bytes: u64,
    /// `true` if a partial or corrupted tail frame was detected and cleaned up.
    pub torn_tail_detected: bool,
}

/// Append-only writer for CRC32-framed WAL records.
#[derive(Debug)]
pub struct WalWriter {
    path: PathBuf,
    writer: BufWriter<File>,
    sync_on_write: bool,
    bytes_written: u64,
}

impl WalWriter {
    /// Opens (or creates) a WAL file for appending at its current end offset.
    pub fn open(path: impl AsRef<Path>, sync_on_write: bool) -> Result<Self> {
        let path_buf = path.as_ref().to_path_buf();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path_buf)?;
        let initial_len = file.metadata()?.len();
        Ok(Self {
            path: path_buf,
            writer: BufWriter::new(file),
            sync_on_write,
            bytes_written: initial_len,
        })
    }

    /// Appends a single CRC32-protected record to the WAL and returns the encoded byte count.
    pub fn append(
        &mut self,
        seq: SeqNo,
        kind: RecordKind,
        key: &[u8],
        value: &[u8],
    ) -> Result<usize> {
        validate_kv_sizes(key, value)?;
        let key_len = u32::try_from(key.len()).unwrap_or(u32::MAX);
        let val_len = u32::try_from(value.len()).unwrap_or(u32::MAX);

        let mut header_body = [0u8; WAL_HEADER_SIZE - 4];
        header_body[0..8].copy_from_slice(&seq.to_le_bytes());
        header_body[8] = kind.to_byte();
        header_body[9..13].copy_from_slice(&key_len.to_le_bytes());
        header_body[13..17].copy_from_slice(&val_len.to_le_bytes());

        let mut crc = Hasher::new();
        crc.update(&header_body);
        crc.update(key);
        crc.update(value);
        let checksum = crc.finalize();

        self.writer.write_all(&checksum.to_le_bytes())?;
        self.writer.write_all(&header_body)?;
        self.writer.write_all(key)?;
        self.writer.write_all(value)?;
        self.writer.flush()?;

        if self.sync_on_write {
            self.writer.get_ref().sync_data()?;
        }

        let frame_bytes = WAL_HEADER_SIZE + key.len() + value.len();
        self.bytes_written = self.bytes_written.saturating_add(frame_bytes as u64);
        Ok(frame_bytes)
    }

    /// Flushes buffered writes and calls `sync_data()` on the underlying WAL file.
    pub fn sync(&mut self) -> Result<()> {
        self.writer.flush()?;
        self.writer.get_ref().sync_data()?;
        Ok(())
    }

    /// Truncates the WAL cleanly to zero bytes after a durable MemTable flush.
    pub fn reset(&mut self) -> Result<()> {
        self.writer.flush()?;
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)?;
        file.sync_data()?;
        drop(file);

        let reopened = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&self.path)?;
        self.writer = BufWriter::new(reopened);
        self.bytes_written = 0;
        Ok(())
    }

    /// Returns the total bytes currently stored in the active WAL segment.
    #[must_use]
    pub const fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Returns the path of the WAL file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Scans a WAL file from byte 0, verifying every frame's CRC32 checksum.
///
/// If a partial header, truncated payload, invalid record kind, or CRC32 mismatch
/// is encountered at the tail (e.g. from sudden power loss), recovery stops at the
/// last valid frame boundary and truncates the file cleanly to `valid_bytes`.
pub fn recover(path: impl AsRef<Path>) -> Result<WalRecovery> {
    let path = path.as_ref();
    if !path.exists() {
        return Ok(WalRecovery::default());
    }

    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let file_len = file.metadata()?.len();
    file.seek(SeekFrom::Start(0))?;

    let mut records = Vec::new();
    let mut offset: u64 = 0;
    let mut torn = false;

    while offset < file_len {
        let remaining = file_len - offset;
        if remaining < WAL_HEADER_SIZE as u64 {
            torn = true;
            break;
        }

        let mut header = [0u8; WAL_HEADER_SIZE];
        if file.read_exact(&mut header).is_err() {
            torn = true;
            break;
        }

        let stored_crc = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
        let seq = u64::from_le_bytes([
            header[4], header[5], header[6], header[7], header[8], header[9], header[10],
            header[11],
        ]);
        let Ok(kind) = RecordKind::from_byte(header[12]) else {
            torn = true;
            break;
        };
        let key_len = u32::from_le_bytes([header[13], header[14], header[15], header[16]]) as usize;
        let val_len = u32::from_le_bytes([header[17], header[18], header[19], header[20]]) as usize;

        if key_len > MAX_KEY_SIZE || val_len > MAX_VALUE_SIZE {
            torn = true;
            break;
        }

        let Some(frame_len) = (WAL_HEADER_SIZE as u64)
            .checked_add(key_len as u64)
            .and_then(|v| v.checked_add(val_len as u64))
        else {
            torn = true;
            break;
        };

        if frame_len > remaining {
            torn = true;
            break;
        }

        let mut key = vec![0u8; key_len];
        let mut value = vec![0u8; val_len];
        if file.read_exact(&mut key).is_err() || file.read_exact(&mut value).is_err() {
            torn = true;
            break;
        }

        let mut hasher = Hasher::new();
        hasher.update(&header[4..WAL_HEADER_SIZE]);
        hasher.update(&key);
        hasher.update(&value);
        if hasher.finalize() != stored_crc {
            torn = true;
            break;
        }

        records.push(WalRecord {
            seq,
            kind,
            key,
            value,
        });
        offset += frame_len;
    }

    let truncated_bytes = file_len.saturating_sub(offset);
    if torn || truncated_bytes > 0 {
        file.set_len(offset)?;
        file.sync_data()?;
    }

    Ok(WalRecovery {
        records,
        valid_bytes: offset,
        truncated_bytes,
        torn_tail_detected: torn || truncated_bytes > 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_wal_path(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "lsm_wal_test_{label}_{}_{nanos}",
            std::process::id()
        ));
        let _ = fs::create_dir_all(&dir);
        dir.join("wal.log")
    }

    #[test]
    fn wal_append_and_clean_recovery() -> Result<()> {
        let path = temp_wal_path("clean");
        {
            let mut wal = WalWriter::open(&path, true)?;
            wal.append(1, RecordKind::Put, b"alpha", b"one")?;
            wal.append(2, RecordKind::Put, b"beta", b"two")?;
            wal.append(3, RecordKind::Delete, b"alpha", b"")?;
        }

        let rec = recover(&path)?;
        assert!(!rec.torn_tail_detected);
        assert_eq!(rec.truncated_bytes, 0);
        assert_eq!(rec.records.len(), 3);
        assert_eq!(rec.records[0].key, b"alpha");
        assert_eq!(rec.records[2].kind, RecordKind::Delete);

        if let Some(parent) = path.parent() {
            let _ = fs::remove_dir_all(parent);
        }
        Ok(())
    }

    #[test]
    fn wal_truncates_torn_tail_and_preserves_committed_records() -> Result<()> {
        let path = temp_wal_path("torn");
        let valid_len = {
            let mut wal = WalWriter::open(&path, true)?;
            wal.append(1, RecordKind::Put, b"k1", b"v1")?;
            wal.append(2, RecordKind::Put, b"k2", b"v2")?;
            wal.bytes_written()
        };

        // Append simulated torn frame (partial header + garbage bytes).
        {
            let mut f = OpenOptions::new().append(true).open(&path)?;
            f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04, 0x05])?;
            f.sync_data()?;
        }

        let rec = recover(&path)?;
        assert!(rec.torn_tail_detected);
        assert_eq!(rec.valid_bytes, valid_len);
        assert_eq!(rec.truncated_bytes, 9);
        assert_eq!(rec.records.len(), 2);
        assert_eq!(fs::metadata(&path)?.len(), valid_len);

        if let Some(parent) = path.parent() {
            let _ = fs::remove_dir_all(parent);
        }
        Ok(())
    }

    #[test]
    fn wal_detects_corrupted_crc_at_tail_and_recovers_prefix() -> Result<()> {
        let path = temp_wal_path("crc_flip");
        let second_end = {
            let mut wal = WalWriter::open(&path, true)?;
            wal.append(10, RecordKind::Put, b"good1", b"val1")?;
            wal.append(11, RecordKind::Put, b"good2", b"val2")?;
            let after_two = wal.bytes_written();
            wal.append(12, RecordKind::Put, b"corrupt3", b"val3")?;
            after_two
        };

        // Flip a byte inside the 3rd record's payload.
        let mut bytes = fs::read(&path)?;
        if let Some(last) = bytes.last_mut() {
            *last ^= 0xFF;
        }
        fs::write(&path, &bytes)?;

        let rec = recover(&path)?;
        assert!(rec.torn_tail_detected);
        assert_eq!(rec.records.len(), 2);
        assert_eq!(rec.valid_bytes, second_end);
        assert_eq!(fs::metadata(&path)?.len(), second_end);

        if let Some(parent) = path.parent() {
            let _ = fs::remove_dir_all(parent);
        }
        Ok(())
    }
}
