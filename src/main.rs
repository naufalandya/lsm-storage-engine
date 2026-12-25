//! Command-line runner for `lsm-storage-engine` benchmarks, crash-recovery tests, and demo.

mod bench;

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let command = args.first().map_or("help", String::as_str);

    let outcome = match command {
        "bench" => {
            let report_dir = parse_report_dir(&args[1..]);
            bench::run_benchmarks(&report_dir).map(|r| {
                println!("LSM Storage Engine Benchmark Complete");
                println!(
                    "  Writes (buffered WAL):   {:.0} ops/s ({:.2} MiB/s)",
                    r.write_ops_per_sec, r.write_mib_per_sec
                );
                println!(
                    "  Writes (fsynced WAL):    {:.0} ops/s",
                    r.sync_write_ops_per_sec
                );
                println!(
                    "  Reads (existing keys):   {:.0} ops/s ({:.2} us/op)",
                    r.read_existing_ops_per_sec, r.read_existing_avg_us
                );
                println!(
                    "  Reads (missing keys):    {:.0} ops/s (Bloom skip: {:.2}%, disk blocks: {})",
                    r.read_missing_ops_per_sec, r.bloom_skip_rate_pct, r.missing_disk_block_reads
                );
                println!(
                    "  Range Scans (100 keys):  {:.0} scans/s",
                    r.range_scans_per_sec
                );
                println!(
                    "  Compaction Reclamation:  {:.1}% ({} -> {} B; {} versions, {} tombstones GC'd)",
                    r.compaction_space_reclaimed_pct,
                    r.compaction_bytes_before,
                    r.compaction_bytes_after,
                    r.compaction_versions_dropped,
                    r.compaction_tombstones_dropped
                );
                println!(
                    "  Torn-WAL Crash Recovery: {}/{} committed records intact ({} torn bytes truncated)",
                    r.crash_recovered_records, r.crash_committed_records, r.crash_truncated_bytes
                );
                println!(
                    "  Reports written to:      {}/lsm_benchmark_report.{{md,json}}",
                    report_dir.display()
                );
            })
        }
        "crash-test" => bench::run_crash_test_suite(),
        "demo" => bench::run_demo(),
        "help" | "--help" | "-h" => {
            print_usage();
            Ok(())
        }
        other => {
            eprintln!("Unknown command: {other}");
            print_usage();
            return ExitCode::FAILURE;
        }
    };

    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("Error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn parse_report_dir(args: &[String]) -> PathBuf {
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--report-dir"
            && let Some(val) = args.get(i + 1)
        {
            return PathBuf::from(val);
        }
        i += 1;
    }
    PathBuf::from("reports")
}

fn print_usage() {
    println!("lsm-storage-engine - Crash-safe on-disk LSM-Tree KV storage engine");
    println!();
    println!("USAGE:");
    println!(
        "  lsm-storage-engine bench [--report-dir <dir>]   Run on-disk benchmarks and write reports"
    );
    println!("  lsm-storage-engine crash-test                   Verify torn-WAL crash recovery");
    println!(
        "  lsm-storage-engine demo                         Run interactive feature walkthrough"
    );
}
