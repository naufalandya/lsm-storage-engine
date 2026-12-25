//! On-disk binary Sorted String Table (SSTable) builder, reader, and streaming iterator.
//!
//! # On-Disk File Layout
//!
//! ```text
//! +-------------------------------------------------------------------+
//! | Data Block 0:   [entry_count: u32][entries...][block_crc32: u32]  |
//! | Data Block 1:   [entry_count: u32][entries...][block_crc32: u32]  |
//! | ...                                                               |
//! +-------------------------------------------------------------------+
//! | Sparse Index:   [block_count: u32][index_entries...][crc32: u32]  |
//! +-------------------------------------------------------------------+
//! | Bloom Filter:   [num_hashes: u32][bit_len: u32][bits][crc32: u32] |
//! +-------------------------------------------------------------------+
//! | Fixed Footer (64 bytes, little-endian):                           |
//! |   magic(8) | index_off(8) | index_len(4) | bloom_off(8) |         |
//! |   bloom_len(4) | min_seq(8) | max_seq(8) | entry_count(8) |       |
//! |   version(4) | footer_crc32(4)                                    |
//! +-------------------------------------------------------------------+
//! ```

use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::bloom::BloomFilter;
use crate::crc32;
use crate::error::{LsmError, Result};
use crate::types::{Entry, InternalKey, RecordKind, SeqNo, TableId};

/// 8-byte ASCII magic number `"LSMSST01"`.
pub const SST_MAGIC: u64 = 0x4C53_4D53_5354_3031;

/// On-disk SSTable format version.
pub const SST_VERSION: u32 = 1;

/// Fixed footer size in bytes.
pub const SST_FOOTER_SIZE: usize = 64;

/// Sparse index entry mapping a data block's key span to its on-disk byte range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockIndexEntry {
    /// Smallest user key stored in this data block.
    pub first_key: Vec<u8>,
    /// Largest user key stored in this data block.
    pub last_key: Vec<u8>,
    /// Byte offset of the block from the start of the SSTable file.
    pub offset: u64,
    /// Total encoded block size in bytes (including trailing CRC32).
    pub len: u32,
}

/// Summary metadata for an immutable on-disk SSTable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstMeta {
    /// Unique table identifier.
    pub table_id: TableId,
    /// LSM level where this table resides (`0` = L0, `1` = L1, ...).
    pub level: usize,
    /// File path on disk.
    pub path: PathBuf,
    /// File size in bytes on disk.
    pub file_size: u64,
    /// Smallest user key in the table.
    pub min_key: Vec<u8>,
    /// Largest user key in the table.
    pub max_key: Vec<u8>,
    /// Minimum sequence number across all entries in this table.
    pub min_seq: SeqNo,
    /// Maximum sequence number across all entries in this table.
    pub max_seq: SeqNo,
    /// Total versioned entries stored in this table.
    pub entry_count: u64,
}

/// Result of a point lookup against a single SSTable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LookupOutcome {
    /// Key fell outside `[min_key, max_key]`; skipped without disk I/O.
    RangeSkipped,
    /// Bloom filter proved the key is definitely absent; skipped without disk I/O.
    BloomFiltered,
    /// Candidate data block(s) were read from disk, but no visible entry matched.
    NotFoundOnDisk {
        /// Number of data blocks read from disk.
        blocks_read: u64,
    },
    /// Matching entry found (`Some(bytes)` = value, `None` = tombstone).
    Found {
        /// Stored value or tombstone.
        value: Option<Vec<u8>>,
        /// Sequence number of the matched entry.
        seq: SeqNo,
        /// Number of data blocks read from disk.
        blocks_read: u64,
    },
}

/// Streaming writer that constructs an immutable, CRC32-verified SSTable on disk.
pub struct SstBuilder {
    table_id: TableId,
    level: usize,
    final_path: PathBuf,
    tmp_path: PathBuf,
    writer: BufWriter<File>,
    block_size: usize,
    bits_per_key: usize,
    offset: u64,
    current_block: Vec<u8>,
    current_block_entries: u32,
    current_first_key: Option<Vec<u8>>,
    current_last_key: Option<Vec<u8>>,
    index: Vec<BlockIndexEntry>,
    distinct_keys: Vec<Vec<u8>>,
    last_internal_key: Option<InternalKey>,
    min_key: Option<Vec<u8>>,
    max_key: Option<Vec<u8>>,
    min_seq: SeqNo,
    max_seq: SeqNo,
    entry_count: u64,
}

impl SstBuilder {
    /// Creates a new SSTable builder writing to a temporary file that is atomically
    /// renamed into `final_path` upon [`Self::finish`].
    pub fn create(
        final_path: impl AsRef<Path>,
        table_id: TableId,
        level: usize,
        bits_per_key: usize,
        block_size: usize,
    ) -> Result<Self> {
        let final_path = final_path.as_ref().to_path_buf();
        let tmp_path = final_path.with_extension("sst.tmp");
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;

        Ok(Self {
            table_id,
            level,
            final_path,
            tmp_path,
            writer: BufWriter::new(file),
            block_size: block_size.max(512),
            bits_per_key: bits_per_key.max(2),
            offset: 0,
            current_block: Vec::with_capacity(block_size.max(512)),
            current_block_entries: 0,
            current_first_key: None,
            current_last_key: None,
            index: Vec::new(),
            distinct_keys: Vec::new(),
            last_internal_key: None,
            min_key: None,
            max_key: None,
            min_seq: SeqNo::MAX,
            max_seq: 0,
            entry_count: 0,
        })
    }

    /// Appends an entry in strict ascending [`InternalKey`] order (`user_key ASC, seq DESC`).
    pub fn add(&mut self, entry: &Entry) -> Result<()> {
        if let Some(prev) = &self.last_internal_key
            && &entry.key <= prev
        {
            return Err(LsmError::CorruptData {
                context: "sstable builder",
                detail: "entries must be added in strictly ascending InternalKey order".to_string(),
            });
        }

        if self.current_block_entries == 0 {
            self.current_block.clear();
            // Reserve 4 bytes for entry_count header patched when flushing the block.
            self.current_block.extend_from_slice(&0u32.to_le_bytes());
            self.current_first_key = Some(entry.key.user_key.clone());
        }

        let val_bytes: &[u8] = entry.value.as_deref().unwrap_or(&[]);
        let key_len = u32::try_from(entry.key.user_key.len()).unwrap_or(u32::MAX);
        let val_len = u32::try_from(val_bytes.len()).unwrap_or(u32::MAX);

        self.current_block.extend_from_slice(&key_len.to_le_bytes());
        self.current_block
            .extend_from_slice(&entry.key.seq.to_le_bytes());
        self.current_block.push(entry.kind().to_byte());
        self.current_block.extend_from_slice(&val_len.to_le_bytes());
        self.current_block.extend_from_slice(&entry.key.user_key);
        self.current_block.extend_from_slice(val_bytes);

        self.current_block_entries += 1;
        self.current_last_key = Some(entry.key.user_key.clone());

        if self.min_key.is_none() {
            self.min_key = Some(entry.key.user_key.clone());
        }
        self.max_key = Some(entry.key.user_key.clone());
        self.min_seq = self.min_seq.min(entry.key.seq);
        self.max_seq = self.max_seq.max(entry.key.seq);
        self.entry_count += 1;

        if self
            .distinct_keys
            .last()
            .is_none_or(|k| k.as_slice() != entry.key.user_key.as_slice())
        {
            self.distinct_keys.push(entry.key.user_key.clone());
        }
        self.last_internal_key = Some(entry.key.clone());

        if self.current_block.len() >= self.block_size {
            self.flush_data_block()?;
        }
        Ok(())
    }

    /// Returns the approximate encoded bytes written so far (including buffered block).
    #[must_use]
    pub fn estimated_bytes(&self) -> u64 {
        self.offset + self.current_block.len() as u64
    }

    /// Returns the number of entries added so far.
    #[must_use]
    pub const fn entry_count(&self) -> u64 {
        self.entry_count
    }

    fn flush_data_block(&mut self) -> Result<()> {
        if self.current_block_entries == 0 {
            return Ok(());
        }
        let count_bytes = self.current_block_entries.to_le_bytes();
        self.current_block[0..4].copy_from_slice(&count_bytes);

        let block_crc = crc32::checksum(&self.current_block);
        self.current_block
            .extend_from_slice(&block_crc.to_le_bytes());

        let block_offset = self.offset;
        let block_len =
            u32::try_from(self.current_block.len()).map_err(|_| LsmError::CorruptData {
                context: "sstable builder",
                detail: "data block exceeded u32 length".to_string(),
            })?;

        self.writer.write_all(&self.current_block)?;
        self.offset += u64::from(block_len);

        let first_key = self.current_first_key.take().unwrap_or_default();
        let last_key = self.current_last_key.take().unwrap_or_default();
        self.index.push(BlockIndexEntry {
            first_key,
            last_key,
            offset: block_offset,
            len: block_len,
        });

        self.current_block.clear();
        self.current_block_entries = 0;
        Ok(())
    }

    /// Finalizes the SSTable by writing the sparse index, Bloom filter, and CRC32 footer,
    /// calling `sync_data()`, and atomically renaming the temp file into place.
    pub fn finish(mut self) -> Result<SstMeta> {
        if self.entry_count == 0 {
            let _ = fs::remove_file(&self.tmp_path);
            return Err(LsmError::CorruptData {
                context: "sstable builder",
                detail: "cannot finish an empty SSTable".to_string(),
            });
        }

        self.flush_data_block()?;

        // Encode & write sparse index block.
        let index_offset = self.offset;
        let mut index_buf = Vec::new();
        let block_count = u32::try_from(self.index.len()).map_err(|_| LsmError::CorruptData {
            context: "sstable index",
            detail: "too many data blocks".to_string(),
        })?;
        index_buf.extend_from_slice(&block_count.to_le_bytes());
        for entry in &self.index {
            let fk_len = u32::try_from(entry.first_key.len()).unwrap_or(u32::MAX);
            let lk_len = u32::try_from(entry.last_key.len()).unwrap_or(u32::MAX);
            index_buf.extend_from_slice(&fk_len.to_le_bytes());
            index_buf.extend_from_slice(&entry.first_key);
            index_buf.extend_from_slice(&lk_len.to_le_bytes());
            index_buf.extend_from_slice(&entry.last_key);
            index_buf.extend_from_slice(&entry.offset.to_le_bytes());
            index_buf.extend_from_slice(&entry.len.to_le_bytes());
        }
        let index_crc = crc32::checksum(&index_buf);
        index_buf.extend_from_slice(&index_crc.to_le_bytes());
        let index_len = u32::try_from(index_buf.len()).map_err(|_| LsmError::CorruptData {
            context: "sstable index",
            detail: "index block exceeded u32 length".to_string(),
        })?;
        self.writer.write_all(&index_buf)?;
        self.offset += u64::from(index_len);

        // Encode & write Bloom filter block.
        let bloom_offset = self.offset;
        let key_refs: Vec<&[u8]> = self.distinct_keys.iter().map(Vec::as_slice).collect();
        let bloom = BloomFilter::from_keys(key_refs, self.bits_per_key);
        let mut bloom_buf = bloom.to_bytes();
        let bloom_crc = crc32::checksum(&bloom_buf);
        bloom_buf.extend_from_slice(&bloom_crc.to_le_bytes());
        let bloom_len = u32::try_from(bloom_buf.len()).map_err(|_| LsmError::CorruptData {
            context: "sstable bloom",
            detail: "bloom block exceeded u32 length".to_string(),
        })?;
        self.writer.write_all(&bloom_buf)?;
        self.offset += u64::from(bloom_len);

        // Encode & write fixed 64-byte CRC32-verified footer.
        let mut footer = [0u8; SST_FOOTER_SIZE];
        footer[0..8].copy_from_slice(&SST_MAGIC.to_le_bytes());
        footer[8..16].copy_from_slice(&index_offset.to_le_bytes());
        footer[16..20].copy_from_slice(&index_len.to_le_bytes());
        footer[20..28].copy_from_slice(&bloom_offset.to_le_bytes());
        footer[28..32].copy_from_slice(&bloom_len.to_le_bytes());
        footer[32..40].copy_from_slice(&self.min_seq.to_le_bytes());
        footer[40..48].copy_from_slice(&self.max_seq.to_le_bytes());
        footer[48..56].copy_from_slice(&self.entry_count.to_le_bytes());
        footer[56..60].copy_from_slice(&SST_VERSION.to_le_bytes());
        let footer_crc = crc32::checksum(&footer[0..60]);
        footer[60..64].copy_from_slice(&footer_crc.to_le_bytes());

        self.writer.write_all(&footer)?;
        self.writer.flush()?;
        self.writer.get_ref().sync_data()?;
        self.offset += SST_FOOTER_SIZE as u64;

        // Release file handle before atomic rename (required on Windows).
        drop(self.writer);
        fs::rename(&self.tmp_path, &self.final_path)?;

        Ok(SstMeta {
            table_id: self.table_id,
            level: self.level,
            path: self.final_path,
            file_size: self.offset,
            min_key: self.min_key.unwrap_or_default(),
            max_key: self.max_key.unwrap_or_default(),
            min_seq: self.min_seq,
            max_seq: self.max_seq,
            entry_count: self.entry_count,
        })
    }

    /// Aborts construction and deletes the temporary file.
    pub fn abort(self) {
        drop(self.writer);
        let _ = fs::remove_file(&self.tmp_path);
    }
}

/// Immutable on-disk SSTable reader with in-memory sparse index and Bloom filter.
#[derive(Debug)]
pub struct SstReader {
    meta: SstMeta,
    index: Vec<BlockIndexEntry>,
    bloom: BloomFilter,
    file: Mutex<File>,
}

impl SstReader {
    /// Opens an existing SSTable, validating its footer, sparse index, and Bloom filter checksums.
    pub fn open(path: impl AsRef<Path>, table_id: TableId, level: usize) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = File::open(&path)?;
        let file_size = file.metadata()?.len();
        if file_size < SST_FOOTER_SIZE as u64 {
            return Err(LsmError::CorruptData {
                context: "sstable footer",
                detail: format!("file too small: {file_size} bytes"),
            });
        }

        // Read & verify 64-byte footer.
        file.seek(SeekFrom::Start(file_size - SST_FOOTER_SIZE as u64))?;
        let mut footer = [0u8; SST_FOOTER_SIZE];
        file.read_exact(&mut footer)?;

        let stored_crc = u32::from_le_bytes([footer[60], footer[61], footer[62], footer[63]]);
        let actual_crc = crc32::checksum(&footer[0..60]);
        if stored_crc != actual_crc {
            return Err(LsmError::ChecksumMismatch {
                expected: stored_crc,
                actual: actual_crc,
                context: "sstable footer",
            });
        }

        let magic = read_u64_le(&footer, 0)?;
        if magic != SST_MAGIC {
            return Err(LsmError::InvalidMagic {
                expected: SST_MAGIC,
                actual: magic,
            });
        }
        let version = read_u32_le(&footer, 56)?;
        if version != SST_VERSION {
            return Err(LsmError::CorruptData {
                context: "sstable footer",
                detail: format!("unsupported SSTable version: {version}"),
            });
        }

        let index_offset = read_u64_le(&footer, 8)?;
        let index_len = read_u32_le(&footer, 16)?;
        let bloom_offset = read_u64_le(&footer, 20)?;
        let bloom_len = read_u32_le(&footer, 28)?;
        let min_seq = read_u64_le(&footer, 32)?;
        let max_seq = read_u64_le(&footer, 40)?;
        let entry_count = read_u64_le(&footer, 48)?;

        // Read & verify sparse index block.
        let index_raw = read_verified_section(
            &mut file,
            file_size,
            index_offset,
            index_len,
            "sstable index",
        )?;
        let index = decode_index_block(&index_raw)?;
        if index.is_empty() {
            return Err(LsmError::CorruptData {
                context: "sstable index",
                detail: "SSTable index has zero blocks".to_string(),
            });
        }

        // Read & verify Bloom filter block.
        let bloom_raw = read_verified_section(
            &mut file,
            file_size,
            bloom_offset,
            bloom_len,
            "sstable bloom",
        )?;
        let bloom = BloomFilter::from_bytes(&bloom_raw)?;

        let min_key = index[0].first_key.clone();
        let max_key = index[index.len() - 1].last_key.clone();

        let meta = SstMeta {
            table_id,
            level,
            path,
            file_size,
            min_key,
            max_key,
            min_seq,
            max_seq,
            entry_count,
        };

        Ok(Self {
            meta,
            index,
            bloom,
            file: Mutex::new(file),
        })
    }

    /// Returns the immutable metadata of this SSTable.
    #[must_use]
    pub const fn meta(&self) -> &SstMeta {
        &self.meta
    }

    /// Returns a reference to the SSTable's Bloom filter.
    #[must_use]
    pub const fn bloom(&self) -> &BloomFilter {
        &self.bloom
    }

    /// Returns the number of data blocks in this SSTable.
    #[must_use]
    pub fn block_count(&self) -> usize {
        self.index.len()
    }

    /// Returns `true` if this SSTable's key range overlaps `[start, end]`.
    #[must_use]
    pub fn overlaps_range(&self, start: &[u8], end: &[u8]) -> bool {
        self.meta.max_key.as_slice() >= start && self.meta.min_key.as_slice() <= end
    }

    /// Performs an MVCC point lookup for the newest version of `user_key` with `seq <= snapshot_seq`.
    pub fn get(&self, user_key: &[u8], snapshot_seq: SeqNo) -> Result<LookupOutcome> {
        if user_key < self.meta.min_key.as_slice() || user_key > self.meta.max_key.as_slice() {
            return Ok(LookupOutcome::RangeSkipped);
        }
        if !self.bloom.may_contain(user_key) {
            return Ok(LookupOutcome::BloomFiltered);
        }

        let start_block = self
            .index
            .partition_point(|block| block.last_key.as_slice() < user_key);

        let mut blocks_read: u64 = 0;
        for block_idx in start_block..self.index.len() {
            if self.index[block_idx].first_key.as_slice() > user_key {
                break;
            }
            let entries = self.read_data_block(block_idx)?;
            blocks_read += 1;

            // Entries are sorted by (user_key ASC, seq DESC). Find the first entry where
            // user_key >= target AND (if equal) seq <= snapshot_seq.
            let pos = entries.partition_point(|e| {
                e.key.user_key.as_slice() < user_key
                    || (e.key.user_key.as_slice() == user_key && e.key.seq > snapshot_seq)
            });

            if let Some(entry) = entries.get(pos) {
                if entry.key.user_key.as_slice() == user_key {
                    return Ok(LookupOutcome::Found {
                        value: entry.value.clone(),
                        seq: entry.key.seq,
                        blocks_read,
                    });
                }
                // Moved past `user_key`; no older version exists in subsequent blocks.
                return Ok(LookupOutcome::NotFoundOnDisk { blocks_read });
            }
            // All entries in this block for `user_key` had `seq > snapshot_seq`; continue
            // to the next block in case older MVCC versions spill across the block boundary.
        }

        Ok(LookupOutcome::NotFoundOnDisk { blocks_read })
    }

    /// Reads and CRC32-verifies a single data block by index.
    pub fn read_data_block(&self, block_idx: usize) -> Result<Vec<Entry>> {
        let block_meta = self
            .index
            .get(block_idx)
            .ok_or_else(|| LsmError::CorruptData {
                context: "sstable block",
                detail: format!("block index {block_idx} out of bounds"),
            })?;

        let raw = {
            let mut file = self.file.lock().map_err(|_| LsmError::CorruptData {
                context: "sstable reader",
                detail: "file mutex poisoned".to_string(),
            })?;
            read_verified_section(
                &mut file,
                self.meta.file_size,
                block_meta.offset,
                block_meta.len,
                "sstable data block",
            )?
        };
        decode_data_block(&raw)
    }

    /// Creates a streaming iterator over every entry in this SSTable.
    #[must_use]
    pub fn iter_all(self: &Arc<Self>) -> SstIterator {
        SstIterator {
            reader: Arc::clone(self),
            next_block: 0,
            end_block: self.index.len(),
            current: Vec::new().into_iter(),
        }
    }

    /// Creates a streaming iterator covering only data blocks that overlap `[start, end]`.
    #[must_use]
    pub fn iter_range(self: &Arc<Self>, start: &[u8], end: &[u8]) -> SstIterator {
        if start > end || !self.overlaps_range(start, end) {
            return SstIterator {
                reader: Arc::clone(self),
                next_block: 0,
                end_block: 0,
                current: Vec::new().into_iter(),
            };
        }
        let start_block = self
            .index
            .partition_point(|b| b.last_key.as_slice() < start);
        let end_block = self
            .index
            .partition_point(|b| b.first_key.as_slice() <= end);
        SstIterator {
            reader: Arc::clone(self),
            next_block: start_block,
            end_block,
            current: Vec::new().into_iter(),
        }
    }
}

/// Block-by-block streaming iterator over an [`SstReader`].
pub struct SstIterator {
    reader: Arc<SstReader>,
    next_block: usize,
    end_block: usize,
    current: std::vec::IntoIter<Entry>,
}

impl Iterator for SstIterator {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(entry) = self.current.next() {
                return Some(Ok(entry));
            }
            if self.next_block >= self.end_block {
                return None;
            }
            let block_idx = self.next_block;
            self.next_block += 1;
            match self.reader.read_data_block(block_idx) {
                Ok(entries) => self.current = entries.into_iter(),
                Err(err) => {
                    self.next_block = self.end_block;
                    return Some(Err(err));
                }
            }
        }
    }
}

fn read_verified_section(
    file: &mut File,
    file_size: u64,
    offset: u64,
    len: u32,
    context: &'static str,
) -> Result<Vec<u8>> {
    if len < 4 {
        return Err(LsmError::CorruptData {
            context,
            detail: format!("section length {len} too small for CRC32"),
        });
    }
    let end = offset
        .checked_add(u64::from(len))
        .ok_or_else(|| LsmError::CorruptData {
            context,
            detail: "section offset overflow".to_string(),
        })?;
    if end > file_size {
        return Err(LsmError::CorruptData {
            context,
            detail: format!("section end {end} exceeds file size {file_size}"),
        });
    }

    file.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; len as usize];
    file.read_exact(&mut buf)?;

    let payload_len = buf.len() - 4;
    let stored_crc = read_u32_le(&buf, payload_len)?;
    let actual_crc = crc32::checksum(&buf[..payload_len]);
    if stored_crc != actual_crc {
        return Err(LsmError::ChecksumMismatch {
            expected: stored_crc,
            actual: actual_crc,
            context,
        });
    }
    buf.truncate(payload_len);
    Ok(buf)
}

fn decode_index_block(buf: &[u8]) -> Result<Vec<BlockIndexEntry>> {
    let block_count = read_u32_le(buf, 0)? as usize;
    let mut pos = 4usize;
    let mut entries = Vec::with_capacity(block_count.min(4096));

    for _ in 0..block_count {
        let fk_len = read_u32_le(buf, pos)? as usize;
        pos += 4;
        let first_key = read_slice(buf, pos, fk_len, "sstable index")?.to_vec();
        pos += fk_len;

        let lk_len = read_u32_le(buf, pos)? as usize;
        pos += 4;
        let last_key = read_slice(buf, pos, lk_len, "sstable index")?.to_vec();
        pos += lk_len;

        let offset = read_u64_le(buf, pos)?;
        pos += 8;
        let len = read_u32_le(buf, pos)?;
        pos += 4;

        entries.push(BlockIndexEntry {
            first_key,
            last_key,
            offset,
            len,
        });
    }

    if pos != buf.len() {
        return Err(LsmError::CorruptData {
            context: "sstable index",
            detail: format!(
                "trailing bytes in index block: {} remaining",
                buf.len() - pos
            ),
        });
    }
    Ok(entries)
}

fn decode_data_block(buf: &[u8]) -> Result<Vec<Entry>> {
    let entry_count = read_u32_le(buf, 0)? as usize;
    let mut pos = 4usize;
    let mut entries = Vec::with_capacity(entry_count.min(4096));

    for _ in 0..entry_count {
        let key_len = read_u32_le(buf, pos)? as usize;
        pos += 4;
        let seq = read_u64_le(buf, pos)?;
        pos += 8;
        let kind_byte = *buf.get(pos).ok_or_else(|| LsmError::CorruptData {
            context: "sstable data block",
            detail: "truncated entry kind".to_string(),
        })?;
        pos += 1;
        let kind = RecordKind::from_byte(kind_byte)?;
        let val_len = read_u32_le(buf, pos)? as usize;
        pos += 4;

        let user_key = read_slice(buf, pos, key_len, "sstable data block")?.to_vec();
        pos += key_len;
        let val_slice = read_slice(buf, pos, val_len, "sstable data block")?;
        pos += val_len;

        let value = match kind {
            RecordKind::Put => Some(val_slice.to_vec()),
            RecordKind::Delete => None,
        };
        entries.push(Entry {
            key: InternalKey::new(user_key, seq),
            value,
        });
    }

    if pos != buf.len() {
        return Err(LsmError::CorruptData {
            context: "sstable data block",
            detail: format!(
                "trailing bytes in data block: {} remaining",
                buf.len() - pos
            ),
        });
    }
    Ok(entries)
}

fn read_u32_le(buf: &[u8], offset: usize) -> Result<u32> {
    let bytes = buf
        .get(offset..offset + 4)
        .ok_or_else(|| LsmError::CorruptData {
            context: "sstable decode",
            detail: format!("unexpected EOF reading u32 at offset {offset}"),
        })?;
    Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn read_u64_le(buf: &[u8], offset: usize) -> Result<u64> {
    let bytes = buf
        .get(offset..offset + 8)
        .ok_or_else(|| LsmError::CorruptData {
            context: "sstable decode",
            detail: format!("unexpected EOF reading u64 at offset {offset}"),
        })?;
    Ok(u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]))
}

fn read_slice<'a>(
    buf: &'a [u8],
    offset: usize,
    len: usize,
    context: &'static str,
) -> Result<&'a [u8]> {
    let end = offset
        .checked_add(len)
        .ok_or_else(|| LsmError::CorruptData {
            context,
            detail: "slice length overflow".to_string(),
        })?;
    buf.get(offset..end).ok_or_else(|| LsmError::CorruptData {
        context,
        detail: format!("unexpected EOF reading {len} bytes at offset {offset}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_sst_path(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "lsm_sst_test_{label}_{}_{nanos}",
            std::process::id()
        ));
        let _ = fs::create_dir_all(&dir);
        dir.join("000001.sst")
    }

    #[test]
    fn sstable_roundtrip_point_lookups_and_bloom_skips() -> Result<()> {
        let path = temp_sst_path("roundtrip");
        let mut builder = SstBuilder::create(&path, 1, 0, 10, 512)?;
        for i in 0..200u64 {
            let key = format!("key:{i:05}").into_bytes();
            let val = format!("value-payload-{i:05}").into_bytes();
            builder.add(&Entry::put(key, i + 1, val))?;
        }
        let meta = builder.finish()?;
        assert_eq!(meta.entry_count, 200);
        assert_eq!(meta.min_seq, 1);
        assert_eq!(meta.max_seq, 200);

        let reader = Arc::new(SstReader::open(&path, 1, 0)?);
        assert!(reader.block_count() > 1);

        // Verify all present keys.
        for i in 0..200u64 {
            let key = format!("key:{i:05}");
            let expected = format!("value-payload-{i:05}").into_bytes();
            match reader.get(key.as_bytes(), SeqNo::MAX)? {
                LookupOutcome::Found { value, seq, .. } => {
                    assert_eq!(value, Some(expected));
                    assert_eq!(seq, i + 1);
                }
                other => {
                    return Err(LsmError::CorruptData {
                        context: "test",
                        detail: format!("expected Found for {key}, got {other:?}"),
                    });
                }
            }
        }

        // Verify missing keys strictly inside [min_key, max_key] are mostly Bloom-filtered.
        let mut bloom_skips = 0usize;
        let probes = 500usize;
        for i in 0..probes {
            let key = format!("key:{:05}:absent:{i}", i % 199);
            if matches!(
                reader.get(key.as_bytes(), SeqNo::MAX)?,
                LookupOutcome::BloomFiltered
            ) {
                bloom_skips += 1;
            }
        }
        assert!(
            bloom_skips >= 480,
            "expected >=96% Bloom skips, got {bloom_skips}/{probes}"
        );

        // Verify full iteration yields exact count.
        let mut iterated = 0usize;
        for res in reader.iter_all() {
            res?;
            iterated += 1;
        }
        assert_eq!(iterated, 200);

        drop(reader);
        if let Some(parent) = path.parent() {
            let _ = fs::remove_dir_all(parent);
        }
        Ok(())
    }

    #[test]
    fn sstable_detects_corrupted_data_block_crc() -> Result<()> {
        let path = temp_sst_path("corrupt_block");
        let mut builder = SstBuilder::create(&path, 7, 1, 10, 512)?;
        builder.add(&Entry::put(b"alpha".to_vec(), 1, b"payload-1".to_vec()))?;
        builder.add(&Entry::put(b"beta".to_vec(), 2, b"payload-2".to_vec()))?;
        builder.finish()?;

        // Flip a byte inside the first data block.
        let mut raw = fs::read(&path)?;
        raw[10] ^= 0x80;
        fs::write(&path, &raw)?;

        let reader = SstReader::open(&path, 7, 1)?;
        let err = reader.get(b"alpha", SeqNo::MAX);
        assert!(matches!(err, Err(LsmError::ChecksumMismatch { .. })));

        drop(reader);
        if let Some(parent) = path.parent() {
            let _ = fs::remove_dir_all(parent);
        }
        Ok(())
    }
}
