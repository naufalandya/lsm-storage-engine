//! Leveled compaction (`L0 -> L1 -> L2 -> ...`) with k-way merge iteration,
//! MVCC snapshot-safe version deduplication, and bottommost tombstone garbage collection.

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::error::Result;
use crate::sstable::{SstBuilder, SstIterator, SstReader};
use crate::types::{Entry, SeqNo, TableId};

/// Summary metrics returned after executing compaction.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactionReport {
    /// Number of individual level compaction jobs executed.
    pub jobs_run: usize,
    /// Total input SSTables merged across all jobs.
    pub input_tables: usize,
    /// Total new SSTables produced across all jobs.
    pub output_tables: usize,
    /// Total on-disk SSTable bytes across input tables before compaction.
    pub bytes_before: u64,
    /// Total on-disk SSTable bytes across output tables after compaction.
    pub bytes_after: u64,
    /// Total entries read from input SSTables.
    pub entries_read: u64,
    /// Total entries retained and written to output SSTables.
    pub entries_written: u64,
    /// Superseded key versions dropped during deduplication.
    pub versions_dropped: u64,
    /// Deletion tombstones garbage-collected at the bottommost level.
    pub tombstones_dropped: u64,
}

impl CompactionReport {
    /// Accumulates another compaction job's statistics into `self`.
    pub fn merge_from(&mut self, other: &Self) {
        self.jobs_run += other.jobs_run;
        self.input_tables += other.input_tables;
        self.output_tables += other.output_tables;
        self.bytes_before += other.bytes_before;
        self.bytes_after += other.bytes_after;
        self.entries_read += other.entries_read;
        self.entries_written += other.entries_written;
        self.versions_dropped += other.versions_dropped;
        self.tombstones_dropped += other.tombstones_dropped;
    }
}

/// Parameters controlling a single compaction job.
#[derive(Debug, Clone, Copy)]
pub struct CompactionOptions {
    /// Target SSTable file size for output tables in `L >= 1`.
    pub target_sst_bytes: u64,
    /// Bloom filter bits per distinct user key.
    pub bloom_bits_per_key: usize,
    /// Target SSTable data block size in bytes.
    pub sst_block_size: usize,
}

/// Output produced by compacting a set of overlapping SSTables into `target_level`.
pub struct CompactionOutput {
    /// Newly written SSTables ready to be installed at `target_level`.
    pub new_tables: Vec<Arc<SstReader>>,
    /// Statistics for this compaction job.
    pub report: CompactionReport,
}

struct HeapItem {
    entry: Entry,
    source_idx: usize,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.entry.key == other.entry.key && self.source_idx == other.source_idx
    }
}

impl Eq for HeapItem {}

impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        self.entry
            .key
            .cmp(&other.entry.key)
            .then_with(|| self.source_idx.cmp(&other.source_idx))
    }
}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Streaming k-way merge iterator yielding entries from multiple sorted SSTables
/// in global [`crate::types::InternalKey`] order (`user_key ASC, seq DESC`).
pub struct MergeIterator {
    iters: Vec<SstIterator>,
    heap: BinaryHeap<Reverse<HeapItem>>,
}

impl MergeIterator {
    /// Initializes a k-way merge iterator over the supplied SSTable iterators.
    pub fn new(mut iters: Vec<SstIterator>) -> Result<Self> {
        let mut heap = BinaryHeap::with_capacity(iters.len());
        for (source_idx, iter) in iters.iter_mut().enumerate() {
            if let Some(res) = iter.next() {
                heap.push(Reverse(HeapItem {
                    entry: res?,
                    source_idx,
                }));
            }
        }
        Ok(Self { iters, heap })
    }
}

impl Iterator for MergeIterator {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        let Reverse(HeapItem { entry, source_idx }) = self.heap.pop()?;
        if let Some(next_res) = self.iters[source_idx].next() {
            match next_res {
                Ok(next_entry) => {
                    self.heap.push(Reverse(HeapItem {
                        entry: next_entry,
                        source_idx,
                    }));
                }
                Err(err) => {
                    self.heap.clear();
                    return Some(Err(err));
                }
            }
        }
        Some(Ok(entry))
    }
}

/// Computes the MVCC visibility stripe index for `seq` given ascending `active_snapshots`.
///
/// Stripes partition sequence numbers into:
/// - Stripe `0`: `seq <= snapshots[0]` (or all sequences if no snapshots exist)
/// - Stripe `k`: `snapshots[k-1] < seq <= snapshots[k]`
/// - Stripe `N`: `seq > snapshots[N-1]` (latest view)
///
/// Within each stripe, only the newest version of a user key is observable by any reader.
#[must_use]
pub fn visibility_stripe(seq: SeqNo, active_snapshots: &[SeqNo]) -> usize {
    active_snapshots.partition_point(|&snap_seq| snap_seq < seq)
}

/// Formats the canonical SSTable file path inside `dir`.
#[must_use]
pub fn sst_file_path(dir: &Path, table_id: TableId) -> PathBuf {
    dir.join(format!("sst_{table_id:06}.sst"))
}

/// Merges `inputs` into one or more non-overlapping SSTables at `target_level`.
///
/// * `active_snapshots` MUST be sorted in ascending order.
/// * `is_bottommost` MUST be `true` only if no deeper level (`> target_level`) holds any
///   SSTable whose key range overlaps `inputs`.
/// * `alloc_table_id` allocates fresh monotonically increasing [`TableId`] values.
pub fn compact_tables<F>(
    dir: &Path,
    inputs: &[Arc<SstReader>],
    target_level: usize,
    active_snapshots: &[SeqNo],
    is_bottommost: bool,
    options: CompactionOptions,
    mut alloc_table_id: F,
) -> Result<CompactionOutput>
where
    F: FnMut() -> TableId,
{
    let bytes_before: u64 = inputs.iter().map(|t| t.meta().file_size).sum();
    let iters: Vec<SstIterator> = inputs.iter().map(SstReader::iter_all).collect();
    let merge = MergeIterator::new(iters)?;

    let mut report = CompactionReport {
        jobs_run: 1,
        input_tables: inputs.len(),
        bytes_before,
        ..CompactionReport::default()
    };

    let mut new_tables: Vec<Arc<SstReader>> = Vec::new();
    let mut current_builder: Option<(TableId, SstBuilder)> = None;

    let mut last_user_key: Option<Vec<u8>> = None;
    let mut last_kept_stripe: Option<usize> = None;

    for entry_res in merge {
        let entry = entry_res?;
        report.entries_read += 1;

        let same_user_key = last_user_key
            .as_deref()
            .is_some_and(|prev| prev == entry.key.user_key.as_slice());

        if !same_user_key {
            // Split output SSTables only on user_key boundaries so all MVCC versions
            // of a user key stay in a single non-overlapping table at target_level.
            if let Some((_, ref builder)) = current_builder
                && builder.estimated_bytes() >= options.target_sst_bytes
                && builder.entry_count() > 0
                && let Some((tid, finished_builder)) = current_builder.take()
            {
                let meta = finished_builder.finish()?;
                report.bytes_after += meta.file_size;
                report.output_tables += 1;
                let reader = SstReader::open(&meta.path, tid, target_level)?;
                new_tables.push(Arc::new(reader));
            }
            last_user_key = Some(entry.key.user_key.clone());
            last_kept_stripe = None;
        }

        let stripe = visibility_stripe(entry.key.seq, active_snapshots);
        if last_kept_stripe == Some(stripe) {
            // Shadowed by a newer version already kept in the same visibility stripe.
            report.versions_dropped += 1;
            continue;
        }
        last_kept_stripe = Some(stripe);

        // Drop deletion tombstones only when in the oldest visibility stripe AND
        // no deeper level can contain an older version of this key.
        if entry.value.is_none() && stripe == 0 && is_bottommost {
            report.tombstones_dropped += 1;
            continue;
        }

        if current_builder.is_none() {
            let tid = alloc_table_id();
            let path = sst_file_path(dir, tid);
            let builder = SstBuilder::create(
                &path,
                tid,
                target_level,
                options.bloom_bits_per_key,
                options.sst_block_size,
            )?;
            current_builder = Some((tid, builder));
        }

        if let Some((_, ref mut builder)) = current_builder {
            builder.add(&entry)?;
            report.entries_written += 1;
        }
    }

    if let Some((tid, builder)) = current_builder.take() {
        if builder.entry_count() > 0 {
            let meta = builder.finish()?;
            report.bytes_after += meta.file_size;
            report.output_tables += 1;
            let reader = SstReader::open(&meta.path, tid, target_level)?;
            new_tables.push(Arc::new(reader));
        } else {
            builder.abort();
        }
    }

    Ok(CompactionOutput { new_tables, report })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn visibility_stripes_partition_mvcc_snapshots_accurately() {
        let snaps = [10, 25];
        assert_eq!(visibility_stripe(1, &snaps), 0);
        assert_eq!(visibility_stripe(10, &snaps), 0);
        assert_eq!(visibility_stripe(11, &snaps), 1);
        assert_eq!(visibility_stripe(25, &snaps), 1);
        assert_eq!(visibility_stripe(26, &snaps), 2);
        assert_eq!(visibility_stripe(100, &[]), 0);
    }
}
