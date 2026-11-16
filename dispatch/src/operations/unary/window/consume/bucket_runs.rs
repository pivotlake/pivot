//! The sorted runs one worker holds for each bucket.
//!
//! A run is a sequence of batches whose rows are in sort key order from first
//! to last. [`BucketRuns`] holds the runs one bucket has collected.
//!
//! Every run is numbered and sampled when it is added: its first row and
//! every so-many-th row after it are set aside (see [`RunSampler`]). A
//! bucket that turns out to hold many rows or many runs has its merge
//! divided among the workers at rows of that sample. A run is sampled when
//! it is added, and not when the bucket is handed over, because its rows
//! were written a moment ago and are still in the worker's cache.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::ArrowError;

use crate::memory::SlabAllocator;
use crate::operations::unary::order_by::RunSampler;
use crate::operations::unary::order_by_limit::OrderBy;

/// A run with the number it was sampled under and the rows sampled of it.
pub struct SampledRun {
    /// The run's rows, in key order, as batch-sized chunks.
    pub chunks: Vec<RecordBatch>,
    pub run_number: u32,
    /// `None` for a window without a sort key, whose runs are in no order
    /// and are not sampled.
    pub sampled_rows: Option<RecordBatch>,
}

/// The runs one worker holds for one bucket.
pub struct BucketRuns {
    runs: Vec<SampledRun>,
    /// The window's sort key, which the runs are sampled by.
    sort_key: Arc<[OrderBy]>,
    /// The worker that holds these runs, which is part of every run's
    /// number.
    worker_id: usize,
    /// How many runs have been added to the bucket so far, merged away or
    /// not, which is the worker's number for the next one.
    added_run_count: usize,
    row_count: usize,
    /// Rows the bucket held right after all its runs were last merged into
    /// one, which is what the next such merge is measured against.
    row_count_after_full_merge: usize,
    /// How many of the newest runs came straight from sorting pending rows
    /// and have not been part of any merge.
    unmerged_run_count: usize,
}

impl BucketRuns {
    pub fn new(sort_key: Arc<[OrderBy]>, worker_id: usize) -> Self {
        Self {
            runs: Vec::new(),
            sort_key,
            worker_id,
            added_run_count: 0,
            row_count: 0,
            row_count_after_full_merge: 0,
            unmerged_run_count: 0,
        }
    }

    /// Adds a run freshly sorted from pending rows, and samples it. The
    /// sampled rows are written to the allocator's memory.
    pub fn push_run(
        &mut self,
        run: Vec<RecordBatch>,
        allocator: &mut SlabAllocator,
    ) -> Result<(), ArrowError> {
        let rows: usize = run.iter().map(RecordBatch::num_rows).sum();
        if rows == 0 {
            return Ok(());
        }
        let run_number = RunSampler::number_run(self.worker_id, self.added_run_count)?;
        self.added_run_count += 1;
        let sampled_rows = if self.sort_key.is_empty() {
            None
        } else {
            RunSampler::new(&self.sort_key, run_number).sample_next_chunks(allocator, &run)?
        };
        self.row_count += rows;
        self.runs.push(SampledRun {
            chunks: run,
            run_number,
            sampled_rows,
        });
        self.unmerged_run_count += 1;
        Ok(())
    }

    /// Whether the bucket holds no rows.
    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    /// Number of runs that have not been part of any merge.
    pub fn unmerged_run_count(&self) -> usize {
        self.unmerged_run_count
    }

    /// Whether the bucket has at least doubled since all its runs were last
    /// merged into one, measured against a floor of `min_rows`.
    ///
    /// Merging everything only when the row count has doubled keeps the
    /// total work proportional to the rows received: each such merge copies
    /// every row the bucket holds, and at least half of those arrived since
    /// the previous one.
    pub fn has_doubled_since_full_merge(&self, min_rows: usize) -> bool {
        self.runs.len() > 1 && self.row_count >= 2 * self.row_count_after_full_merge.max(min_rows)
    }

    /// Takes every run out with its number and its sampled rows, leaving the
    /// bucket empty. This is how the runs leave the worker for good.
    pub fn take_sampled_runs(&mut self) -> Vec<SampledRun> {
        self.row_count = 0;
        self.unmerged_run_count = 0;
        std::mem::take(&mut self.runs)
    }

    /// Takes every run out to be merged into one, leaving the bucket empty.
    /// The runs' samples are dropped: the merged run is sampled when it is
    /// added.
    pub fn take_runs(&mut self) -> Vec<Vec<RecordBatch>> {
        self.take_sampled_runs()
            .into_iter()
            .map(|run| run.chunks)
            .collect()
    }

    /// Takes out, to be merged into one, the runs that have not been part of
    /// any merge, leaving the older ones. The taken runs' samples are
    /// dropped: the merged run is sampled when it is added.
    pub fn take_unmerged_runs(&mut self) -> Vec<Vec<RecordBatch>> {
        let first_unmerged = self.runs.len() - self.unmerged_run_count;
        let unmerged_runs = self.runs.split_off(first_unmerged);
        self.row_count = self
            .runs
            .iter()
            .flat_map(|run| &run.chunks)
            .map(RecordBatch::num_rows)
            .sum();
        self.unmerged_run_count = 0;
        unmerged_runs.into_iter().map(|run| run.chunks).collect()
    }

    /// Adds the result of merging runs this bucket handed out.
    pub fn push_merged_run(
        &mut self,
        run: Vec<RecordBatch>,
        allocator: &mut SlabAllocator,
    ) -> Result<(), ArrowError> {
        self.push_run(run, allocator)?;
        self.unmerged_run_count = 0;
        Ok(())
    }

    /// Makes `run` the bucket's only run, as the result of merging every run
    /// that [`take_runs`](Self::take_runs) handed out.
    pub fn replace_with_fully_merged(
        &mut self,
        run: Vec<RecordBatch>,
        allocator: &mut SlabAllocator,
    ) -> Result<(), ArrowError> {
        debug_assert!(self.runs.is_empty());
        self.push_merged_run(run, allocator)?;
        self.row_count_after_full_merge = self.row_count;
        Ok(())
    }
}
