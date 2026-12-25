//! Pure-Rust Bit-Array Bloom Filter using Kirsch-Mitzenmacher double hashing.
//!
//! Each SSTable serializes a Bloom filter over its user keys to avoid unnecessary
//! disk block reads when serving point lookups for absent keys.

use std::f64::consts::LN_2;

use crate::error::{LsmError, Result};

/// Minimum bit array width to avoid degenerate tiny filters.
const MIN_BITS: usize = 64;

/// Maximum hash probes per key.
const MAX_HASHES: u32 = 30;

/// Serialized header size: `[num_hashes: u32][bit_len: u32]`.
const BLOOM_HEADER_SIZE: usize = 8;

/// Space-efficient probabilistic membership filter serialized into SSTables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BloomFilter {
    bits: Vec<u8>,
    bit_len: u32,
    num_hashes: u32,
}

impl BloomFilter {
    /// Creates an empty Bloom filter sized for `expected_keys` at `bits_per_key`.
    ///
    /// At `bits_per_key = 10`, optimal `k = round(10 * ln(2)) = 7`, yielding an
    /// expected false-positive rate of ~0.82%.
    #[must_use]
    pub fn with_capacity(expected_keys: usize, bits_per_key: usize) -> Self {
        let effective_bpk = bits_per_key.max(2);
        let raw_bits = expected_keys.saturating_mul(effective_bpk).max(MIN_BITS);
        // Round up to a multiple of 8 and cap safely within u32.
        let padded_bits = (raw_bits.saturating_add(7) / 8)
            .saturating_mul(8)
            .min(u32::MAX as usize - 7);

        let optimal_k = ((effective_bpk as f64) * LN_2).round() as u32;
        let num_hashes = optimal_k.clamp(1, MAX_HASHES);

        Self {
            bits: vec![0u8; padded_bits / 8],
            bit_len: padded_bits as u32,
            num_hashes,
        }
    }

    /// Builds a Bloom filter populated with every key from `keys`.
    #[must_use]
    pub fn from_keys<'a, I>(keys: I, bits_per_key: usize) -> Self
    where
        I: IntoIterator<Item = &'a [u8]>,
        I::IntoIter: ExactSizeIterator,
    {
        let iter = keys.into_iter();
        let mut filter = Self::with_capacity(iter.len(), bits_per_key);
        for key in iter {
            filter.insert(key);
        }
        filter
    }

    /// Inserts a user key into the filter.
    pub fn insert(&mut self, key: &[u8]) {
        let (h1, h2) = double_hash(key);
        let m = u64::from(self.bit_len);
        for i in 0..self.num_hashes {
            let bit_pos = (h1.wrapping_add(u64::from(i).wrapping_mul(h2)) % m) as usize;
            self.bits[bit_pos / 8] |= 1u8 << (bit_pos % 8);
        }
    }

    /// Returns `false` if `key` is definitely absent, or `true` if it may be present.
    #[must_use]
    pub fn may_contain(&self, key: &[u8]) -> bool {
        if self.bit_len == 0 {
            return false;
        }
        let (h1, h2) = double_hash(key);
        let m = u64::from(self.bit_len);
        for i in 0..self.num_hashes {
            let bit_pos = (h1.wrapping_add(u64::from(i).wrapping_mul(h2)) % m) as usize;
            if (self.bits[bit_pos / 8] & (1u8 << (bit_pos % 8))) == 0 {
                return false;
            }
        }
        true
    }

    /// Returns the number of bits in the filter.
    #[must_use]
    pub const fn bit_len(&self) -> u32 {
        self.bit_len
    }

    /// Returns the number of hash probes `k` used per key.
    #[must_use]
    pub const fn num_hashes(&self) -> u32 {
        self.num_hashes
    }

    /// Returns the serialized byte size of this filter.
    #[must_use]
    pub fn serialized_len(&self) -> usize {
        BLOOM_HEADER_SIZE + self.bits.len()
    }

    /// Serializes the filter to `[num_hashes: u32][bit_len: u32][bit_array]`.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.serialized_len());
        out.extend_from_slice(&self.num_hashes.to_le_bytes());
        out.extend_from_slice(&self.bit_len.to_le_bytes());
        out.extend_from_slice(&self.bits);
        out
    }

    /// Deserializes a filter from bytes produced by [`Self::to_bytes`].
    pub fn from_bytes(data: &[u8]) -> Result<Self> {
        if data.len() < BLOOM_HEADER_SIZE {
            return Err(LsmError::CorruptData {
                context: "bloom filter",
                detail: format!(
                    "truncated bloom header: expected at least {BLOOM_HEADER_SIZE} bytes, got {}",
                    data.len()
                ),
            });
        }
        let num_hashes = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
        let bit_len = u32::from_le_bytes([data[4], data[5], data[6], data[7]]);
        if num_hashes == 0 || num_hashes > MAX_HASHES {
            return Err(LsmError::CorruptData {
                context: "bloom filter",
                detail: format!("invalid hash count: {num_hashes}"),
            });
        }
        if bit_len == 0 || !bit_len.is_multiple_of(8) {
            return Err(LsmError::CorruptData {
                context: "bloom filter",
                detail: format!("invalid bit length: {bit_len}"),
            });
        }
        let expected_bytes = (bit_len as usize) / 8;
        let payload = &data[BLOOM_HEADER_SIZE..];
        if payload.len() != expected_bytes {
            return Err(LsmError::CorruptData {
                context: "bloom filter",
                detail: format!(
                    "bit array length mismatch: expected {expected_bytes}, got {}",
                    payload.len()
                ),
            });
        }
        Ok(Self {
            bits: payload.to_vec(),
            bit_len,
            num_hashes,
        })
    }
}

/// Computes two independent 64-bit hashes `(h1, h2)` for Kirsch-Mitzenmacher double hashing.
fn double_hash(key: &[u8]) -> (u64, u64) {
    // FNV-1a 64-bit pass followed by SplitMix64 avalanche finalization.
    let mut h1: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in key {
        h1 ^= u64::from(b);
        h1 = h1.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let h1 = splitmix64(h1 ^ (key.len() as u64));

    // Independent second seed pass with reversed byte order for decorrelation.
    let mut h2: u64 = 0x9e37_79b9_7f4a_7c15;
    for &b in key.iter().rev() {
        h2 ^= u64::from(b);
        h2 = h2.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    }
    // Ensure h2 is odd and non-zero so successive probes span the bit array cleanly.
    let h2 = splitmix64(h2 ^ h1.rotate_left(17)) | 1;
    (h1, h2)
}

const fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inserted_keys_have_zero_false_negatives() -> Result<()> {
        let keys: Vec<String> = (0..2_000).map(|i| format!("user:{i:06}")).collect();
        let key_slices: Vec<&[u8]> = keys.iter().map(String::as_bytes).collect();
        let bloom = BloomFilter::from_keys(key_slices.iter().copied(), 10);

        for k in &key_slices {
            assert!(
                bloom.may_contain(k),
                "Bloom filter must never false-negative"
            );
        }

        let roundtrip = BloomFilter::from_bytes(&bloom.to_bytes())?;
        assert_eq!(bloom, roundtrip);
        Ok(())
    }

    #[test]
    fn false_positive_rate_is_under_two_percent_at_ten_bits_per_key() {
        let count = 5_000usize;
        let mut bloom = BloomFilter::with_capacity(count, 10);
        for i in 0..count {
            let key = format!("present:{i:08}");
            bloom.insert(key.as_bytes());
        }

        let probes = 10_000usize;
        let mut false_positives = 0usize;
        for i in 0..probes {
            let key = format!("missing:{i:08}");
            if bloom.may_contain(key.as_bytes()) {
                false_positives += 1;
            }
        }
        let fpr = (false_positives as f64) / (probes as f64);
        assert!(
            fpr < 0.02,
            "expected FPR < 2% at 10 bits/key, measured {:.3}%",
            fpr * 100.0
        );
    }

    #[test]
    fn corrupted_bloom_bytes_are_rejected() {
        assert!(BloomFilter::from_bytes(&[1, 2, 3]).is_err());
        let bad_header = [0u8; 8];
        assert!(BloomFilter::from_bytes(&bad_header).is_err());
    }
}
