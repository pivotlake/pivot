//! One worker's consume phase: turns input batches into sorted runs, one
//! list of runs per hash bucket.

pub mod bucket_runs;
mod bucketed_rows;
mod partition_cutoffs;
mod row_limit;

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::ArrowError;

use super::WindowLayout;
use super::output::{NumberedRun, SharedBuckets, WindowOutputter, WorkerBucketRuns};
use crate::RECORD_BATCH_SIZE;
use crate::arrays::take_chunked;
use crate::memory::SlabAllocator;
use crate::operations::channels::Sender;
use crate::operations::unary;
use crate::operations::unary::order_by::{ChunkedRowSorter, KWayMergePlan, MergeRun};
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
///    │ sort_pending_into_    │   sorted run, written into the memory of
///    │   runs                │   the bucket's NUMA node.
///    └───────────────────────┘
///                │  Vec<RecordBatch>: one run per bucket
///                ▼
///    ┌───────────────────────┐   Only with a row limit: drop the rows that
///    │ RunLimiter            │   can no longer pass it.
///    └───────────────────────┘
///                │  Vec<RecordBatch>: the run without the dropped rows
///                ▼
///    ┌───────────────────────┐   Per bucket, the sorted runs this worker has
///    │ BucketRuns            │   produced so far.
///    └───────────────────────┘
///                │  Vec<WorkerBucketRuns>: every bucket's runs, handed to
///                ▼  the output phase when the input ends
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
    /// Ring memory for the rows sampled of the worker's runs, taken on first
    /// use. The samples have an allocator of their own because they are
    /// small and live as long as their runs do: written with the same
    /// allocator as the run data, a sample of a few hundred bytes would keep
    /// the whole buffer it shares with that data from being reused after the
    /// data is gone.
    sample_allocator: Option<SlabAllocator>,
}

impl WindowConsumer {
    pub fn new(
        layout: Arc<WindowLayout>,
        shared: Arc<SharedBuckets>,
        worker_id: usize,
        node_id: usize,
        node_count: usize,
    ) -> Self {
        Self {
            pending: BucketedRows::new(layout.spec.partition_by.clone(), layout.bucket_count),
            runs_by_bucket: (0..layout.bucket_count)
                .map(|_| BucketRuns::new(layout.sort_key.clone(), worker_id))
                .collect(),
            run_limiter: RunLimiter::try_new(&layout, node_id, node_count),
            allocator: None,
            allocators_of_other_nodes: (0..node_count).map(|_| None).collect(),
            sample_allocator: None,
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
    /// Only row positions are sorted. Each bucket's rows are then gathered
    /// once, in sorted order, into batch-sized chunks on slab memory of the
    /// bucket's node. The comparison is bound to the pending batches once
    /// and reused for every bucket.
    fn sort_pending_into_runs(&mut self) -> Result<(), ArrowError> {
        if self.pending.row_count() == 0 {
            return Ok(());
        }
        let (batches, groupings) = self.pending.take_batches_by_bucket();
        if self.layout.sort_key.is_empty() {
            // Without keys there is one bucket and nothing to sort: the
            // batches form a run in the order they arrived, uncopied.
            return self.add_run(0, batches);
        }

        let schema = batches[0].schema();
        // The batches' columns regrouped per column, which is how a gather
        // across batches reads them.
        let batches_of_column: Vec<Vec<ArrayRef>> = (0..schema.fields().len())
            .map(|column| {
                batches
                    .iter()
                    .map(|batch| batch.column(column).clone())
                    .collect()
            })
            .collect();
        let mut row_sorter = ChunkedRowSorter::try_new(&self.layout.sort_key, &batches)?;
        // One list of positions, refilled for each bucket.
        let mut positions = Vec::new();
        for bucket in 0..self.layout.bucket_count {
            positions.clear();
            for (batch_index, grouping) in groupings.iter().enumerate() {
                grouping.append_bucket_positions(bucket, batch_index as u32, &mut positions);
            }
            if positions.is_empty() {
                continue;
            }
            row_sorter.sort(&mut positions);
            let allocator = Self::select_run_allocator(
                &mut self.allocator,
                &mut self.allocators_of_other_nodes,
                &self.shared,
                self.node_id,
                bucket,
            );
            let run = positions
                .chunks(RECORD_BATCH_SIZE)
                .map(|chunk_positions| {
                    let columns = batches_of_column
                        .iter()
                        .map(|column_batches| {
                            take_chunked(allocator, column_batches, chunk_positions)
                        })
                        .collect::<Result<Vec<ArrayRef>, _>>()?;
                    RecordBatch::try_new(schema.clone(), columns)
                })
                .collect::<Result<Vec<RecordBatch>, ArrowError>>()?;
            self.add_run(bucket, run)?;
        }
        Ok(())
    }

    /// Takes this worker's runs of `bucket`, which are on node `run_node`,
    /// out for the output phase, together with the samples of them.
    ///
    /// A merge of many rows or many runs divides its output among the
    /// workers at rows of a sample of the runs (see ORDER BY's
    /// `RunSampler`), and before it can, the bucket's sampled rows are
    /// merged. Every run was sampled when it was added to the bucket, so the
    /// samples exist. What is decided here is whether this worker sorts its
    /// own into one run first, which keeps that merge to about one run for
    /// every worker.
    ///
    /// Whether the bucket's merge will use the samples at all depends on
    /// what the other workers hold of the bucket, which this worker cannot
    /// see. So it sorts its samples together when the merge would use them
    /// if every worker held as much of the bucket as this worker does. A
    /// worker that holds less hands its few samples over as they are, a run
    /// of sampled rows for every run, which takes no work. Either way the
    /// output phase gets a sample of every run.
    fn take_bucket_runs_for_output(
        &mut self,
        bucket: usize,
        run_node: usize,
    ) -> Result<WorkerBucketRuns, ArrowError> {
        let sampled_runs = self.runs_by_bucket[bucket].take_sampled_runs();
        let row_count: usize = sampled_runs
            .iter()
            .flat_map(|run| &run.chunks)
            .map(RecordBatch::num_rows)
            .sum();
        let worker_count = self.shared.worker_count();
        let sorts_samples_together = KWayMergePlan::needs_sorted_sample(
            sampled_runs.len() * worker_count,
            row_count * worker_count,
        );
        let mut numbered_runs = Vec::with_capacity(sampled_runs.len());
        // A window without a sort key has no sampled rows.
        let mut sample_batches = Vec::new();
        for sampled_run in sampled_runs {
            sample_batches.extend(sampled_run.sampled_rows);
            numbered_runs.push(NumberedRun {
                run: MergeRun::new(sampled_run.chunks, run_node),
                run_number: sampled_run.run_number,
            });
        }
        let sample_runs = if sorts_samples_together && sample_batches.len() > 1 {
            let sample_allocator = self
                .sample_allocator
                .get_or_insert_with(|| SlabAllocator::new(false));
            let sample_chunks = ChunkedRowSorter::sort_batches_into_run(
                self.shared.sample_sort_key(),
                &sample_batches,
                true,
                sample_allocator,
            )?;
            vec![MergeRun::new(sample_chunks, run_node)]
        } else {
            // Each run's sampled rows are in order, so each batch is a run.
            sample_batches
                .into_iter()
                .map(|sample_batch| MergeRun::new(vec![sample_batch], run_node))
                .collect()
        };
        Ok(WorkerBucketRuns {
            runs: numbered_runs,
            sample_runs,
        })
    }

    /// Adds a freshly sorted run to `bucket`, applying the row limit to it
    /// when the window has one.
    fn add_run(&mut self, bucket: usize, run: Vec<RecordBatch>) -> Result<(), ArrowError> {
        let bucket_runs = &mut self.runs_by_bucket[bucket];
        let sample_allocator = self
            .sample_allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        let Some(run_limiter) = &mut self.run_limiter else {
            return bucket_runs.push_run(run, sample_allocator);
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
        bucket_runs.push_run(limited_run, sample_allocator)?;
        run_limiter.merge_bucket_if_due(bucket, bucket_runs, allocator, sample_allocator)?;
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
        // A sorted run was written into its bucket's node. Without keys
        // nothing is sorted and the run is the batches as they arrived, on
        // this worker's node.
        let runs_are_on_bucket_node = !self.layout.sort_key.is_empty();
        let mut runs_by_bucket = Vec::with_capacity(self.runs_by_bucket.len());
        for bucket in 0..self.runs_by_bucket.len() {
            let run_node = if runs_are_on_bucket_node {
                self.shared.find_node_of_bucket(bucket)
            } else {
                self.node_id
            };
            runs_by_bucket.push(self.take_bucket_runs_for_output(bucket, run_node)?);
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
