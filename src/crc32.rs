//! Pure-Rust IEEE 802.3 CRC32 checksum implementation for WAL frames,
//! SSTable blocks, footers, and manifest integrity verification.

/// Reflected IEEE 802.3 CRC32 polynomial.
const CRC32_POLY: u32 = 0xEDB8_8320;

/// Compile-time generated 256-entry CRC32 lookup table.
const CRC32_TABLE: [u32; 256] = make_crc32_table();

const fn make_crc32_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0u32;
    while i < 256 {
        let mut crc = i;
        let mut bit = 0;
        while bit < 8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ CRC32_POLY;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        table[i as usize] = crc;
        i += 1;
    }
    table
}

/// Incremental IEEE CRC32 hasher.
#[derive(Debug, Clone, Copy)]
pub struct Hasher {
    state: u32,
}

impl Default for Hasher {
    fn default() -> Self {
        Self::new()
    }
}

impl Hasher {
    /// Creates a new CRC32 hasher initialized to the IEEE standard seed.
    #[must_use]
    pub const fn new() -> Self {
        Self { state: 0xFFFF_FFFF }
    }

    /// Feeds additional bytes into the running checksum.
    pub fn update(&mut self, data: &[u8]) {
        let mut crc = self.state;
        for &byte in data {
            let idx = ((crc ^ u32::from(byte)) & 0xFF) as usize;
            crc = (crc >> 8) ^ CRC32_TABLE[idx];
        }
        self.state = crc;
    }

    /// Finalizes and returns the 32-bit IEEE CRC32 checksum.
    #[must_use]
    pub const fn finalize(self) -> u32 {
        !self.state
    }
}

/// Computes the IEEE CRC32 checksum of `data` in a single pass.
#[must_use]
pub fn checksum(data: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(data);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_matches_ieee_standard_vector() {
        assert_eq!(checksum(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn checksum_of_empty_slice_is_zero() {
        assert_eq!(checksum(b""), 0x0000_0000);
    }

    #[test]
    fn incremental_hasher_matches_one_shot() {
        let mut hasher = Hasher::new();
        hasher.update(b"lsm-");
        hasher.update(b"storage-");
        hasher.update(b"engine");
        assert_eq!(hasher.finalize(), checksum(b"lsm-storage-engine"));
    }

    #[test]
    fn checksum_detects_single_bit_flip() {
        let original = b"crash-safe-write-ahead-log";
        let mut corrupted = *original;
        corrupted[12] ^= 0x04;
        assert_ne!(checksum(original), checksum(&corrupted));
    }
}
