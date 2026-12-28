//! The sorted runs one worker holds for each bucket.
//!
//! A run that comes from sorting a bucket's pending rows is a [`KeyedRun`]:
//! the sorted keys of the rows, each naming its row. While a row limit is in
//! force a run is batches of rows in key order instead, because the limit
//! cuts rows out of runs and merges a bucket's runs before the input ends.
//! [`BucketRuns`] holds the runs one bucket has collected.

use arrow_array::RecordBatch;

use crate::operations::unary::order_by::{KeyedRun, MergeRun};

enum BucketRun {
    Keyed(KeyedRun),
    /// Batches whose rows are in key order from first to last, or in the
    /// order they arrived for a window without a sort key.
    InKeyOrder(Vec<RecordBatch>),
}

/// The runs one worker holds for one bucket.
#[derive(Default)]
pub struct BucketRuns {
    runs: Vec<BucketRun>,
    row_count: usize,
    /// Rows the bucket held right after all its runs were last merged into
    /// one, which is what the next such merge is measured against.
    row_count_after_full_merge: usize,
    /// How many of the newest runs came straight from sorting pending rows
    /// and have not been part of any merge.
    unmerged_run_count: usize,
}

impl BucketRuns {
    /// Adds a run freshly sorted from pending rows.
    pub fn push_keyed_run(&mut self, run: KeyedRun) {
        if run.row_count() == 0 {
            return;
        }
        self.row_count += run.row_count();
        self.runs.push(BucketRun::Keyed(run));
        self.unmerged_run_count += 1;
    }

    /// Adds a run freshly sorted from pending rows, as batches of its rows
    /// in key order.
    pub fn push_run(&mut self, run: Vec<RecordBatch>) {
        let rows: usize = run.iter().map(RecordBatch::num_rows).sum();
        if rows == 0 {
            return;
        }
        self.row_count += rows;
        self.runs.push(BucketRun::InKeyOrder(run));
        self.unmerged_run_count += 1;
    }

    /// Whether the bucket holds no rows.
    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    /// How many of the bucket's runs have not been part of any merge.
    pub fn unmerged_run_count(&self) -> usize {
        self.unmerged_run_count
    }

    /// Whether the bucket has several runs and holds at least twice the rows
    /// it held after its last full merge, or twice `min_rows` when it has
    /// not had one or that merge left fewer.
    pub fn has_doubled_since_full_merge(&self, min_rows: usize) -> bool {
        self.runs.len() > 1 && self.row_count >= 2 * self.row_count_after_full_merge.max(min_rows)
    }

    /// Takes all the bucket's runs out for the output phase's merge, as
    /// runs on node `node_id`.
    pub fn take_merge_runs(&mut self, node_id: usize) -> Vec<MergeRun> {
        self.row_count = 0;
        self.unmerged_run_count = 0;
        std::mem::take(&mut self.runs)
            .into_iter()
            .map(|run| match run {
                BucketRun::Keyed(run) => MergeRun::from_keyed_run(run, node_id),
                BucketRun::InKeyOrder(batches) => MergeRun::new(batches, node_id),
            })
            .collect()
    }

    /// Takes all the bucket's runs out, each as its batches of rows in key
    /// order. Only a bucket under a row limit is asked for them, and all its
    /// runs are such batches.
    pub fn take_runs(&mut self) -> Vec<Vec<RecordBatch>> {
        self.row_count = 0;
        self.unmerged_run_count = 0;
        std::mem::take(&mut self.runs)
            .into_iter()
            .map(BucketRun::into_batches_in_key_order)
            .collect()
    }

    /// Takes out the runs that have not been part of any merge, each as its
    /// batches of rows in key order, as [`take_runs`](Self::take_runs) does.
    pub fn take_unmerged_runs(&mut self) -> Vec<Vec<RecordBatch>> {
        let first_unmerged = self.runs.len() - self.unmerged_run_count;
        let unmerged_runs = self.runs.split_off(first_unmerged);
        self.row_count = self
            .runs
            .iter()
            .map(|run| match run {
                BucketRun::Keyed(run) => run.row_count(),
                BucketRun::InKeyOrder(batches) => batches.iter().map(RecordBatch::num_rows).sum(),
            })
            .sum();
        self.unmerged_run_count = 0;
        unmerged_runs
            .into_iter()
            .map(BucketRun::into_batches_in_key_order)
            .collect()
    }

    /// Adds a run that came out of merging some of the bucket's runs.
    pub fn push_merged_run(&mut self, run: Vec<RecordBatch>) {
        self.push_run(run);
        self.unmerged_run_count = 0;
    }

    /// Puts back the one run that all the bucket's runs were merged into.
    pub fn replace_with_fully_merged(&mut self, run: Vec<RecordBatch>) {
        debug_assert!(self.runs.is_empty());
        self.push_merged_run(run);
        self.row_count_after_full_merge = self.row_count;
    }
}

impl BucketRun {
    fn into_batches_in_key_order(self) -> Vec<RecordBatch> {
        match self {
            Self::InKeyOrder(batches) => batches,
            Self::Keyed(_) => {
                unreachable!("a bucket under a row limit holds its runs as rows in key order")
            }
        }
    }
}
