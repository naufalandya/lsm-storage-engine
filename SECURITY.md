# Security Policy — `lsm-storage-engine`

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.1.x` | Yes |

## Security Model & Assumptions

- **Memory Safety & Supply Chain**: `lsm-storage-engine` is implemented in 100% safe Rust `std` (`#![forbid(unsafe_code)]`) with zero external crate dependencies and crate-wide denial of `unwrap_used`, `expect_used`, and `panic`.
- **Input & Allocation Bounds**: `validate_kv_sizes` rejects keys exceeding `MAX_KEY_SIZE` (64 KiB) and values exceeding `MAX_VALUE_SIZE` (16 MiB) before WAL encoding or heap allocation. WAL recovery and SSTable/Bloom/Manifest decoders validate header bounds, magic numbers, format versions, and payload lengths before allocating buffers.
- **Integrity vs. Adversarial Tampering**: IEEE 802.3 CRC32 checksums protect WAL frames, SSTable blocks/indexes/Bloom filters/footers, and `MANIFEST` against accidental disk bit-rot and torn writes from power loss. CRC32 is **not** a cryptographic MAC and does not protect against an attacker with write access to the database directory.
- **Deployment Boundary**: `LsmEngine` is an embedded local storage library assuming trusted filesystem permissions on its data directory and single-process exclusive ownership of the directory. Callers exposing the engine over a network must enforce authentication, access control, encryption-at-rest (if required), and request rate/size quotas above the storage layer.

## Reporting a Vulnerability

If you discover a security vulnerability (such as a panic/DoS on crafted on-disk files, unbounded memory allocation, or crash-recovery corruption):

1. **Do not open a public issue** containing exploit details.
2. Report the finding privately via GitHub Security Advisories for this repository (or contact the repository maintainer directly).
3. Include a minimal reproduction (or malformed input sample), affected commit/version, and expected vs. observed behavior.

Initial acknowledgement will be provided within 72 hours, with a coordinated fix and disclosure timeline agreed upon before public release.
