//! Crash-atomic binary manifest tracking live SSTables across LSM levels.
//!
//! Manifest updates are written to `MANIFEST.tmp`, synced with `sync_data()`,
//! and atomically renamed over `MANIFEST`. Any orphan `.sst` or `.tmp` files
//! left behind by an interrupted flush or compaction are safely cleaned up on open.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use crate::crc32;
use crate::error::{LsmError, Result};
use crate::types::{SeqNo, TableId};

/// 8-byte ASCII magic number `"LSMMAN01"`.
const MANIFEST_MAGIC: u64 = 0x4C53_4D4D_414E_3031;

/// On-disk manifest format version.
const MANIFEST_VERSION: u32 = 1;

/// File name of the live manifest inside the database directory.
pub const MANIFEST_FILE_NAME: &str = "MANIFEST";

/// Persistent catalog of live SSTable IDs per level and durability watermarks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestState {
    /// Next monotonically increasing SSTable identifier to allocate.
    pub next_table_id: TableId,
    /// Highest sequence number durably flushed into an SSTable.
    pub flushed_seq: SeqNo,
    /// Live SSTable IDs per level (`levels[0]` = L0, `levels[1]` = L1, ...).
    pub levels: Vec<Vec<TableId>>,
}

impl ManifestState {
    /// Creates an empty manifest state for a newly initialized database.
    #[must_use]
    pub fn empty(max_levels: usize) -> Self {
        Self {
            next_table_id: 1,
            flushed_seq: 0,
            levels: vec![Vec::new(); max_levels.max(1)],
        }
    }

    /// Loads and verifies `MANIFEST` from `dir`, returning `Ok(None)` if it does not exist.
    pub fn load(dir: impl AsRef<Path>) -> Result<Option<Self>> {
        let path = dir.as_ref().join(MANIFEST_FILE_NAME);
        if !path.exists() {
            return Ok(None);
        }

        let buf = fs::read(&path)?;
        if buf.len() < 8 + 4 + 8 + 8 + 4 + 4 {
            return Err(LsmError::CorruptData {
                context: "manifest",
                detail: format!("manifest file truncated ({} bytes)", buf.len()),
            });
        }

        let payload_len = buf.len() - 4;
        let stored_crc = u32::from_le_bytes([
            buf[payload_len],
            buf[payload_len + 1],
            buf[payload_len + 2],
            buf[payload_len + 3],
        ]);
        let actual_crc = crc32::checksum(&buf[..payload_len]);
        if stored_crc != actual_crc {
            return Err(LsmError::ChecksumMismatch {
                expected: stored_crc,
                actual: actual_crc,
                context: "manifest",
            });
        }

        let payload = &buf[..payload_len];
        let magic = read_u64(payload, 0)?;
        if magic != MANIFEST_MAGIC {
            return Err(LsmError::InvalidMagic {
                expected: MANIFEST_MAGIC,
                actual: magic,
            });
        }
        let version = read_u32(payload, 8)?;
        if version != MANIFEST_VERSION {
            return Err(LsmError::CorruptData {
                context: "manifest",
                detail: format!("unsupported manifest version: {version}"),
            });
        }
        let next_table_id = read_u64(payload, 12)?;
        let flushed_seq = read_u64(payload, 20)?;
        let level_count = read_u32(payload, 28)? as usize;

        let mut pos = 32usize;
        let mut levels = Vec::with_capacity(level_count);
        for _ in 0..level_count {
            let count = read_u32(payload, pos)? as usize;
            pos += 4;
            let mut ids = Vec::with_capacity(count);
            for _ in 0..count {
                ids.push(read_u64(payload, pos)?);
                pos += 8;
            }
            levels.push(ids);
        }

        if pos != payload.len() {
            return Err(LsmError::CorruptData {
                context: "manifest",
                detail: format!(
                    "unexpected trailing bytes in manifest: {}",
                    payload.len() - pos
                ),
            });
        }

        Ok(Some(Self {
            next_table_id,
            flushed_seq,
            levels,
        }))
    }

    /// Atomically persists the manifest state to disk via write -> `sync_data` -> rename.
    pub fn persist(&self, dir: impl AsRef<Path>) -> Result<()> {
        let dir = dir.as_ref();
        let final_path = dir.join(MANIFEST_FILE_NAME);
        let tmp_path = dir.join("MANIFEST.tmp");

        let mut buf = Vec::new();
        buf.extend_from_slice(&MANIFEST_MAGIC.to_le_bytes());
        buf.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
        buf.extend_from_slice(&self.next_table_id.to_le_bytes());
        buf.extend_from_slice(&self.flushed_seq.to_le_bytes());
        let level_count = u32::try_from(self.levels.len()).unwrap_or(u32::MAX);
        buf.extend_from_slice(&level_count.to_le_bytes());

        for level in &self.levels {
            let count = u32::try_from(level.len()).unwrap_or(u32::MAX);
            buf.extend_from_slice(&count.to_le_bytes());
            for &table_id in level {
                buf.extend_from_slice(&table_id.to_le_bytes());
            }
        }

        let crc = crc32::checksum(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());

        {
            let mut file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp_path)?;
            file.write_all(&buf)?;
            file.sync_data()?;
        }

        fs::rename(&tmp_path, &final_path)?;
        Ok(())
    }
}

fn read_u32(buf: &[u8], offset: usize) -> Result<u32> {
    let bytes = buf
        .get(offset..offset + 4)
        .ok_or_else(|| LsmError::CorruptData {
            context: "manifest",
            detail: format!("unexpected EOF reading u32 at {offset}"),
        })?;
    Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn read_u64(buf: &[u8], offset: usize) -> Result<u64> {
    let bytes = buf
        .get(offset..offset + 8)
        .ok_or_else(|| LsmError::CorruptData {
            context: "manifest",
            detail: format!("unexpected EOF reading u64 at {offset}"),
        })?;
    Ok(u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]))
}
