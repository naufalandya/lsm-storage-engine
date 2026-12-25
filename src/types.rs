//! Core internal key, sequence number, and record types shared across engine modules.

use std::cmp::Ordering;

use crate::error::{LsmError, Result};

/// Monotonically increasing MVCC sequence number assigned to every mutation.
pub type SeqNo = u64;

/// Unique identifier for an on-disk SSTable file.
pub type TableId = u64;

/// Maximum supported key size in bytes (64 KiB).
pub const MAX_KEY_SIZE: usize = 64 * 1024;

/// Maximum supported value size in bytes (16 MiB).
pub const MAX_VALUE_SIZE: usize = 16 * 1024 * 1024;

/// Mutation kind stored in both WAL frames and SSTable data blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RecordKind {
    /// Insert or overwrite a key-value pair.
    Put = 1,
    /// Tombstone marking a key as deleted at the associated sequence number.
    Delete = 2,
}

impl RecordKind {
    /// Encodes the record kind as a single byte.
    #[must_use]
    pub const fn to_byte(self) -> u8 {
        self as u8
    }

    /// Decodes a record kind from its on-disk tag byte.
    pub fn from_byte(byte: u8) -> Result<Self> {
        match byte {
            1 => Ok(Self::Put),
            2 => Ok(Self::Delete),
            other => Err(LsmError::CorruptData {
                context: "record kind",
                detail: format!("unknown record kind tag: {other}"),
            }),
        }
    }
}

/// Versioned key stored inside the MemTable and SSTables.
///
/// Ordering is ascending by `user_key` and **descending** by `seq`, ensuring that
/// the newest version of a key always sorts first for point lookups and MVCC scans.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalKey {
    /// Raw user-supplied key bytes.
    pub user_key: Vec<u8>,
    /// Sequence number at which this version was written.
    pub seq: SeqNo,
}

impl InternalKey {
    /// Constructs a new internal key from user bytes and a sequence number.
    #[must_use]
    pub fn new(user_key: Vec<u8>, seq: SeqNo) -> Self {
        Self { user_key, seq }
    }
}

impl Ord for InternalKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.user_key
            .cmp(&other.user_key)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

impl PartialOrd for InternalKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A single versioned key-value entry (`None` represents a deletion tombstone).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// Versioned internal key.
    pub key: InternalKey,
    /// `Some(bytes)` for a Put record; `None` for a Delete tombstone.
    pub value: Option<Vec<u8>>,
}

impl Entry {
    /// Creates a Put entry.
    #[must_use]
    pub fn put(user_key: Vec<u8>, seq: SeqNo, value: Vec<u8>) -> Self {
        Self {
            key: InternalKey::new(user_key, seq),
            value: Some(value),
        }
    }

    /// Creates a Delete tombstone entry.
    #[must_use]
    pub fn delete(user_key: Vec<u8>, seq: SeqNo) -> Self {
        Self {
            key: InternalKey::new(user_key, seq),
            value: None,
        }
    }

    /// Returns the record kind corresponding to this entry.
    #[must_use]
    pub const fn kind(&self) -> RecordKind {
        match self.value {
            Some(_) => RecordKind::Put,
            None => RecordKind::Delete,
        }
    }

    /// Returns the approximate in-memory footprint of this entry in bytes.
    #[must_use]
    pub fn approx_size(&self) -> usize {
        self.key.user_key.len() + self.value.as_ref().map_or(0, Vec::len) + 32
    }
}

/// A decoded Write-Ahead Log record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
    /// Assigned MVCC sequence number.
    pub seq: SeqNo,
    /// Mutation kind (`Put` or `Delete`).
    pub kind: RecordKind,
    /// User key bytes.
    pub key: Vec<u8>,
    /// Value bytes (empty for `Delete`).
    pub value: Vec<u8>,
}

/// Validates user key and value lengths against engine limits.
pub fn validate_kv_sizes(key: &[u8], value: &[u8]) -> Result<()> {
    if key.len() > MAX_KEY_SIZE {
        return Err(LsmError::KeyTooLarge {
            len: key.len(),
            max: MAX_KEY_SIZE,
        });
    }
    if value.len() > MAX_VALUE_SIZE {
        return Err(LsmError::ValueTooLarge {
            len: value.len(),
            max: MAX_VALUE_SIZE,
        });
    }
    Ok(())
}
