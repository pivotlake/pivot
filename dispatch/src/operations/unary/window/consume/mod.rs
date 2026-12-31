//! One worker's consume phase: turns input batches into sorted runs, one
//! list of runs per hash bucket.

pub mod bucket_runs;
mod bucketed_rows;
mod partition_cutoffs;
mod row_limit;

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::ArrowError;

use super::WindowLayout;
use super::output::{SharedBuckets, WindowOutputter};
use crate::arrays::TakerBatches;
use crate::memory::{QueryScratchBlock, SlabAllocator};
use crate::operations::channels::Sender;
use crate::operations::unary;
use crate::operations::unary::order_by::{RunSorter, SortScratch};
use crate::operations::unary::pipeline_breaker::Consumer;
use bucket_runs::BucketRuns;
use bucketed_rows::BucketedRows;
use row_limit::RunLimiter;

/// Receives one worker's share of the input (see the [module docs](super)).
///
/// ```text
///                │  RecordBatch: an input batch
///                ▼
///    ┌───────────────────────┐   Hash the partition keys of every row to a
///    │ BucketedRows::push    │   bucket and copy the batch so that each
///    │                       │   bucket's rows are next to each other.
///    └───────────────────────┘
///                │  RecordBatch + BucketGrouping: the batches in bucket
///                │  order, once enough rows are pending
///                ▼
///    ┌───────────────────────┐   Sort each bucket's pending rows into one
///    │ sort_pending_into_    │   run: their sorted keys, each naming its
///    │   runs                │   row.
///    └───────────────────────┘
///                │  KeyedRun: one run per bucket
///                ▼
///    ┌───────────────────────┐   Only with a row limit: copy the run's rows
///    │ RunLimiter            │   into key order and drop the rows that can
///    └───────────────────────┘   no longer pass the limit.
///                │  Vec<RecordBatch>: the run without the dropped rows
///                ▼
///    ┌───────────────────────┐   Per bucket, the sorted runs this worker has
///    │ BucketRuns            │   produced so far.
///    └───────────────────────┘
///                │  Vec<MergeRun> per bucket, handed to the output phase
///                ▼  when the input ends
/// ```
///
/// These are steps inside this one operator, connected by method calls, not
/// operators connected by channels.
pub struct WindowConsumer {
    layout: Arc<WindowLayout>,
    shared: Arc<SharedBuckets>,
    worker_id: usize,
    node_id: usize,
    pending: BucketedRows,
    runs_by_bucket: Vec<BucketRuns>,
    /// `None` for a window without a row limit.
    run_limiter: Option<RunLimiter>,
    /// Ring memory of the worker's own node: its runs of that node's buckets
    /// land in it. Taken on first use, so a worker that receives no rows
    /// holds none.
    allocator: Option<SlabAllocator>,
    /// Per node, an allocator that takes that node's ring memory: this
    /// worker's runs of that node's buckets land in it. Created on first
    /// use, and never for the worker's own node.
    allocators_of_other_nodes: Vec<Option<SlabAllocator>>,
    /// The lists the worker's runs pack and order their keys in.
    sort_scratch: SortScratch,
}

impl WindowConsumer {
    pub fn new(
        layout: Arc<WindowLayout>,
        shared: Arc<SharedBuckets>,
        worker_id: usize,
        node_id: usize,
        node_count: usize,
        scratch_block: Arc<QueryScratchBlock>,
    ) -> Self {
        Self {
            pending: BucketedRows::new(layout.spec.partition_by.clone(), layout.bucket_count),
            runs_by_bucket: (0..layout.bucket_count)
                .map(|_| BucketRuns::default())
                .collect(),
            run_limiter: RunLimiter::try_new(&layout, node_id, node_count, scratch_block),
            allocator: None,
            allocators_of_other_nodes: (0..node_count).map(|_| None).collect(),
            sort_scratch: SortScratch::default(),
            layout,
            shared,
            worker_id,
            node_id,
        }
    }

    /// The allocator a run of `bucket` is written with: one of the bucket's
    /// node. It takes the fields it works on instead of `&mut self` because
    /// its callers hold other fields of the consumer at the same time.
    fn select_run_allocator<'allocators>(
        allocator: &'allocators mut Option<SlabAllocator>,
        allocators_of_other_nodes: &'allocators mut [Option<SlabAllocator>],
        shared: &SharedBuckets,
        node_id: usize,
        bucket: usize,
    ) -> &'allocators mut SlabAllocator {
        let bucket_node = shared.find_node_of_bucket(bucket);
        if bucket_node == node_id {
            allocator.get_or_insert_with(|| SlabAllocator::new(false))
        } else {
            allocators_of_other_nodes[bucket_node]
                .get_or_insert_with(|| SlabAllocator::new_on_node(bucket_node))
        }
    }

    /// Sorts every bucket's pending rows into one run and adds it to the
    /// bucket's runs. Nothing is left pending.
    ///
    /// A run is either the bucket's rows, copied out of the pending batches
    /// into key order in memory of the bucket's node, or the sorted keys of
    /// those rows, which then stay in the order they arrived in, written
    /// side by side for the runs of all the buckets to share (see
    /// [`WindowLayout::runs_copy_their_rows`]).
    /// What a sort has to find in the pending batches is found once and
    /// reused for every bucket (see [`RunSorter`]).
    fn sort_pending_into_runs(&mut self) -> Result<(), ArrowError> {
        if self.pending.row_count() == 0 {
            return Ok(());
        }
        let (batches, groupings) = self.pending.take_batches_by_bucket();
        // The sorter reads the sort key for as long as it lives.
        let layout = self.layout.clone();
        if layout.sort_key.is_empty() {
            // Without keys there is one bucket and nothing to sort: the
            // batches form a run in the order they arrived, uncopied.
            return self.add_run(0, batches);
        }

        let batches = Arc::new(TakerBatches::new(batches));
        let mut run_sorter =
            RunSorter::try_new(&layout.sort_key, &batches, &layout.widest_key_layout)?;
        // One list of positions, refilled for each bucket.
        let mut positions = Vec::new();
        for bucket in 0..layout.bucket_count {
            positions.clear();
            for (batch_index, grouping) in groupings.iter().enumerate() {
                grouping.append_bucket_positions(bucket, batch_index as u32, &mut positions);
            }
            if positions.is_empty() {
                continue;
            }
            let allocator = Self::select_run_allocator(
                &mut self.allocator,
                &mut self.allocators_of_other_nodes,
                &self.shared,
                self.node_id,
                bucket,
            );
            // The row limit works on a run's rows in key order, so a run
            // that is under one copies its rows there right away.
            let run = match layout.runs_copy_their_rows || self.run_limiter.is_some() {
                true => run_sorter.sort_into_run_of_copied_rows(
                    &positions,
                    allocator,
                    &mut self.sort_scratch,
                )?,
                false => run_sorter.sort_into_run(&positions, allocator, &mut self.sort_scratch)?,
            };
            if self.run_limiter.is_none() {
                self.runs_by_bucket[bucket].push_keyed_run(run);
                continue;
            }
            // The row limit works on a run's rows in key order.
            let run = run.into_batches_in_key_order(&layout.sort_key, allocator)?;
            self.add_run(bucket, run)?;
        }
        Ok(())
    }

    /// Adds a freshly sorted run, as batches of its rows in key order, to
    /// `bucket`, applying the row limit to it when the window has one.
    fn add_run(&mut self, bucket: usize, run: Vec<RecordBatch>) -> Result<(), ArrowError> {
        let bucket_runs = &mut self.runs_by_bucket[bucket];
        let Some(run_limiter) = &mut self.run_limiter else {
            bucket_runs.push_run(run);
            return Ok(());
        };
        let allocator = Self::select_run_allocator(
            &mut self.allocator,
            &mut self.allocators_of_other_nodes,
            &self.shared,
            self.node_id,
            bucket,
        );
        // The first run of a bucket is everything the worker holds for it.
        let whole_bucket = bucket_runs.is_empty().then_some(bucket);
        let limited_run = run_limiter.limit_run(run, allocator, whole_bucket)?;
        bucket_runs.push_run(limited_run);
        run_limiter.merge_bucket_if_due(bucket, bucket_runs, allocator)?;
        if !run_limiter.is_worth_keeping() {
            self.run_limiter = None;
        }
        Ok(())
    }
}

impl Consumer<RecordBatch, RecordBatch> for WindowConsumer {
    type Outputter = WindowOutputter;

    fn consume(
        &mut self,
        batch: RecordBatch,
        _sender: &mut dyn Sender<RecordBatch>,
    ) -> unary::Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let batch = match &mut self.run_limiter {
            None => batch,
            Some(run_limiter) => {
                let allocator = self
                    .allocator
                    .get_or_insert_with(|| SlabAllocator::new(false));
                run_limiter.drop_rows_past_cutoffs(batch, allocator)?
            }
        };
        if batch.num_rows() == 0 {
            return Ok(());
        }
        self.pending.push(batch)?;
        if self.pending.row_count() >= self.layout.pending_row_capacity {
            self.sort_pending_into_runs()?;
        }
        Ok(())
    }

    fn into_outputter(mut self) -> unary::Result<Option<WindowOutputter>> {
        self.sort_pending_into_runs()?;
        // A bucket's merge runs on the bucket's node, and its runs are
        // handed over as that node's. Without keys nothing is sorted and
        // the run is the batches as they arrived, on this worker's node.
        let runs_are_on_bucket_node = !self.layout.sort_key.is_empty();
        let mut runs_by_bucket = Vec::with_capacity(self.runs_by_bucket.len());
        for bucket in 0..self.runs_by_bucket.len() {
            let run_node = if runs_are_on_bucket_node {
                self.shared.find_node_of_bucket(bucket)
            } else {
                self.node_id
            };
            runs_by_bucket.push(self.runs_by_bucket[bucket].take_merge_runs(run_node));
        }
        self.shared.arrive(self.worker_id, runs_by_bucket);
        Ok(Some(WindowOutputter::new(
            self.layout,
            self.shared,
            self.node_id,
            self.allocator,
        )))
    }
}
