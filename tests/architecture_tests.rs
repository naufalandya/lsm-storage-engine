//! Architecture and clean-code boundary verification tests for `lsm-storage-engine`.
//!
//! Enforces:
//! - Zero `unsafe` code and zero external runtime dependencies.
//! - Zero `.unwrap()`, `.expect()`, `panic!()`, `todo!()`, or `unimplemented!()` in
//!   non-test production source code (`src/`).
//! - Strict acyclic layering between pure domain primitives (`crc32`, `bloom`, `types`, `error`),
//!   isolated storage primitives (`wal`, `manifest`, `sstable`), compaction (`compaction`),
//!   engine orchestration (`engine`), and binary-only CLI/benchmark harness (`bench`, `main`).

use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

fn manifest_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn read_source(rel_path: &str) -> Result<String, Box<dyn Error>> {
    let path = manifest_dir().join(rel_path);
    Ok(fs::read_to_string(path)?)
}

fn production_code_only(source: &str) -> String {
    let mut non_test = String::with_capacity(source.len());
    for line in source.lines() {
        if line.trim_start().starts_with("#[cfg(test)]") {
            break;
        }
        non_test.push_str(line);
        non_test.push('\n');
    }

    let bytes = non_test.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0usize;

    while i < len {
        if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1usize;
            while i < len && depth > 0 {
                if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && i + 1 < len && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            out.push(' ');
            continue;
        }
        if bytes[i] == b'r'
            && (i == 0 || !is_ident_byte(bytes[i - 1]))
            && let Some(end_idx) = scan_raw_string(bytes, i)
        {
            out.push_str("\"\"");
            i = end_idx;
            continue;
        }
        if bytes[i] == b'"' {
            i += 1;
            while i < len {
                if bytes[i] == b'\\' {
                    i += 2;
                    continue;
                }
                if bytes[i] == b'"' {
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push_str("\"\"");
            continue;
        }
        if bytes[i] == b'\''
            && let Some(end_idx) = scan_char_literal(bytes, i)
        {
            out.push_str("''");
            i = end_idx;
            continue;
        }

        if let Some(ch) = non_test[i..].chars().next() {
            out.push(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }

    out
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn scan_raw_string(bytes: &[u8], start: usize) -> Option<usize> {
    let mut j = start + 1;
    let mut hashes = 0usize;
    while j < bytes.len() && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if j >= bytes.len() || bytes[j] != b'"' {
        return None;
    }
    j += 1;
    while j < bytes.len() {
        if bytes[j] == b'"' {
            let mut matched = 0usize;
            while matched < hashes && j + 1 + matched < bytes.len() {
                if bytes[j + 1 + matched] == b'#' {
                    matched += 1;
                } else {
                    break;
                }
            }
            if matched == hashes {
                return Some(j + 1 + hashes);
            }
        }
        j += 1;
    }
    Some(bytes.len())
}

fn scan_char_literal(bytes: &[u8], start: usize) -> Option<usize> {
    if start + 2 >= bytes.len() {
        return None;
    }
    if bytes[start + 1] == b'\\' {
        let mut j = start + 3;
        while j < bytes.len() && j <= start + 8 {
            if bytes[j] == b'\'' {
                return Some(j + 1);
            }
            j += 1;
        }
        None
    } else if bytes[start + 2] == b'\'' {
        Some(start + 3)
    } else {
        None
    }
}

fn contains_word(haystack: &str, word: &str) -> bool {
    let bytes = haystack.as_bytes();
    let word_len = word.len();
    for (idx, _) in haystack.match_indices(word) {
        let before_ok = idx == 0 || !is_ident_byte(bytes[idx - 1]);
        let after_idx = idx + word_len;
        let after_ok = after_idx == bytes.len() || !is_ident_byte(bytes[after_idx]);
        if before_ok && after_ok {
            return true;
        }
    }
    false
}

fn collect_src_files(dir: &Path) -> Result<Vec<PathBuf>, Box<dyn Error>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            files.extend(collect_src_files(&path)?);
        } else if path.extension().and_then(|s| s.to_str()) == Some("rs") {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

#[test]
fn crate_forbids_unsafe_and_has_zero_external_dependencies() -> Result<(), Box<dyn Error>> {
    let cargo_toml = read_source("Cargo.toml")?;
    assert!(
        cargo_toml.contains("unsafe_code = \"forbid\""),
        "Cargo.toml must enforce unsafe_code = \"forbid\""
    );
    assert!(
        cargo_toml.contains("unwrap_used = \"deny\""),
        "Cargo.toml must enforce unwrap_used = \"deny\""
    );
    assert!(
        cargo_toml.contains("expect_used = \"deny\""),
        "Cargo.toml must enforce expect_used = \"deny\""
    );
    assert!(
        cargo_toml.contains("panic = \"deny\""),
        "Cargo.toml must enforce panic = \"deny\""
    );

    let mut in_deps = false;
    let mut dep_entries = Vec::new();
    for line in cargo_toml.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            in_deps = trimmed == "[dependencies]";
            continue;
        }
        if in_deps && !trimmed.is_empty() && !trimmed.starts_with('#') {
            dep_entries.push(trimmed.to_string());
        }
    }
    assert!(
        dep_entries.is_empty(),
        "expected zero external dependencies in [dependencies], found: {dep_entries:?}"
    );
    Ok(())
}

#[test]
fn production_sources_contain_no_unsafe_or_panic_primitives() -> Result<(), Box<dyn Error>> {
    let src_files = collect_src_files(&manifest_dir().join("src"))?;
    assert!(!src_files.is_empty(), "src/ must contain Rust source files");

    let forbidden_tokens = [
        ".unwrap(",
        ".expect(",
        "panic!(",
        "todo!(",
        "unimplemented!(",
    ];

    for path in src_files {
        let raw = fs::read_to_string(&path)?;
        let code = production_code_only(&raw);

        assert!(
            !contains_word(&code, "unsafe"),
            "forbidden `unsafe` keyword found in {}",
            path.display()
        );

        for token in forbidden_tokens {
            assert!(
                !code.contains(token),
                "forbidden `{token}` found in production code of {}",
                path.display()
            );
        }
    }
    Ok(())
}

#[test]
fn module_layer_boundaries_are_strictly_enforced() -> Result<(), Box<dyn Error>> {
    let cli_tokens = ["std::env", "std::process", "println!(", "eprintln!("];
    let fs_and_cli_tokens = [
        "std::fs",
        "std::env",
        "std::process",
        "std::net",
        "std::time",
        "println!(",
        "eprintln!(",
    ];

    // Layer 0: pure domain/primitives (`crc32`, `bloom`, `types`, `error`) must never touch fs/CLI/storage.
    for rel in [
        "src/crc32.rs",
        "src/bloom.rs",
        "src/types.rs",
        "src/error.rs",
    ] {
        let code = production_code_only(&read_source(rel)?);
        for forbidden in [
            "crate::wal",
            "crate::sstable",
            "crate::manifest",
            "crate::compaction",
            "crate::engine",
        ]
        .into_iter()
        .chain(fs_and_cli_tokens)
        {
            assert!(
                !code.contains(forbidden),
                "Layer 0 module {rel} must not reference `{forbidden}`"
            );
        }
    }

    // Layer 1: storage primitives (`wal`, `manifest`, `sstable`) stay decoupled from each other and upper layers.
    let layer1_rules: [(&str, &[&str]); 3] = [
        (
            "src/wal.rs",
            &[
                "crate::sstable",
                "crate::manifest",
                "crate::compaction",
                "crate::engine",
            ],
        ),
        (
            "src/manifest.rs",
            &[
                "crate::wal",
                "crate::sstable",
                "crate::compaction",
                "crate::engine",
            ],
        ),
        (
            "src/sstable.rs",
            &[
                "crate::wal",
                "crate::manifest",
                "crate::compaction",
                "crate::engine",
            ],
        ),
    ];
    for (rel, forbidden_mods) in layer1_rules {
        let code = production_code_only(&read_source(rel)?);
        for forbidden in forbidden_mods.iter().copied().chain(cli_tokens) {
            assert!(
                !code.contains(forbidden),
                "Layer 1 module {rel} must not reference `{forbidden}`"
            );
        }
    }

    // Layer 2: `compaction` orchestrates SSTable merges only (no WAL, manifest, engine, or direct fs).
    let compaction_code = production_code_only(&read_source("src/compaction.rs")?);
    for forbidden in ["crate::wal", "crate::manifest", "crate::engine", "std::fs"]
        .into_iter()
        .chain(cli_tokens)
    {
        assert!(
            !compaction_code.contains(forbidden),
            "Layer 2 module src/compaction.rs must not reference `{forbidden}`"
        );
    }

    // Layer 3: `engine` must remain free of CLI/stdio/env concerns.
    let engine_code = production_code_only(&read_source("src/engine.rs")?);
    for forbidden in ["crate::bench"].into_iter().chain(cli_tokens) {
        assert!(
            !engine_code.contains(forbidden),
            "Layer 3 module src/engine.rs must not reference `{forbidden}`"
        );
    }

    // Library surface (`lib.rs`) must not expose binary-only benchmark harness (`bench`).
    let lib_code = production_code_only(&read_source("src/lib.rs")?);
    assert!(
        !lib_code.contains("mod bench"),
        "src/lib.rs must keep benchmark harness isolated in src/main.rs"
    );

    Ok(())
}
