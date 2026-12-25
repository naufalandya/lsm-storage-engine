//! Error types returned by the LSM-Tree storage engine.

use std::fmt;
use std::io;

/// Convenient result alias for storage engine operations.
pub type Result<T> = std::result::Result<T, LsmError>;

/// Errors that can occur during storage engine I/O, encoding, or recovery.
#[derive(Debug)]
pub enum LsmError {
    /// An underlying filesystem or OS I/O error.
    Io(io::Error),
    /// On-disk bytes did not conform to the expected binary format.
    CorruptData {
        /// Subsystem or file section where corruption was detected.
        context: &'static str,
        /// Human-readable description of the format violation.
        detail: String,
    },
    /// A CRC32 integrity check failed while reading a block, footer, or manifest.
    ChecksumMismatch {
        /// Expected CRC32 stored on disk.
        expected: u32,
        /// Recomputed CRC32 over the read bytes.
        actual: u32,
        /// Subsystem or file section where the mismatch occurred.
        context: &'static str,
    },
    /// An SSTable or manifest file contained an unrecognized magic number.
    InvalidMagic {
        /// Expected magic number.
        expected: u64,
        /// Actual magic number found on disk.
        actual: u64,
    },
    /// Invalid engine configuration parameters.
    InvalidConfig(String),
    /// User key exceeded the maximum permitted byte length.
    KeyTooLarge {
        /// Supplied key length in bytes.
        len: usize,
        /// Maximum allowed key length in bytes.
        max: usize,
    },
    /// User value exceeded the maximum permitted byte length.
    ValueTooLarge {
        /// Supplied value length in bytes.
        len: usize,
        /// Maximum allowed value length in bytes.
        max: usize,
    },
}

impl fmt::Display for LsmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::CorruptData { context, detail } => {
                write!(f, "corrupt data in {context}: {detail}")
            }
            Self::ChecksumMismatch {
                expected,
                actual,
                context,
            } => write!(
                f,
                "CRC32 mismatch in {context}: expected 0x{expected:08x}, got 0x{actual:08x}"
            ),
            Self::InvalidMagic { expected, actual } => write!(
                f,
                "invalid magic number: expected 0x{expected:016x}, got 0x{actual:016x}"
            ),
            Self::InvalidConfig(msg) => write!(f, "invalid configuration: {msg}"),
            Self::KeyTooLarge { len, max } => {
                write!(f, "key length {len} exceeds maximum {max} bytes")
            }
            Self::ValueTooLarge { len, max } => {
                write!(f, "value length {len} exceeds maximum {max} bytes")
            }
        }
    }
}

impl std::error::Error for LsmError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for LsmError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}
