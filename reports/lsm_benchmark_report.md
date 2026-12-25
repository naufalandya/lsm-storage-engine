# LSM Storage Engine Benchmark & Crash-Recovery Report

## Summary Metrics

| Benchmark | Measurement | Details |
| --- | --- | --- |
| Random Writes (buffered WAL) | **46171 ops/s** (11.71 MiB/s) | 20000 puts x 256 B values (0.433 s) |
| Durable Writes (`sync_data()` WAL) | **2242 ops/s** | 500 fsynced puts x 256 B values |
| Point Lookups (existing keys) | **101216 ops/s** (9.88 us/op) | 10000 reads across on-disk SSTables |
| Point Lookups (missing keys) | **873202 ops/s** | 10000 reads across on-disk SSTables |
| Bloom Filter Skip Rate | **99.11%** (49503 / 49948 checks) | 419 disk block reads, 0.89% empirical FPR |
| Range Scans | **5815 scans/s** | 100 scans x 100 keys |
| Compaction Space Reclamation | **81.7% reclaimed** (2137502 -> 390744 B) | 6532 superseded versions, 1500 tombstones GC'd |
| Torn-WAL Crash Recovery | **1000/1000 recovered** | torn tail detected=true, 32 bytes truncated |
| Write Amplification (20k writes) | **3.44x** | level files [4, 4, 8, 0], level bytes [1701918, 1042693, 1893964, 0] |
