//! Parallel ORDER BY over a complete input stream.
//!
//! This operator is a pipeline breaker. Each worker sorts the record batches
//! it receives into runs, several batches to a run, and passes batches that
//! already arrive in key order on as they are. Once
//! input ends, workers on each NUMA node merge their runs locally. A second
//! k-way merge combines the node results. On a single-node machine that second
//! level is an identity operation and copies no rows.
//!
//! A node's merge is divided among its merge tasks by key range. With many
//! runs, the boundaries between those ranges come from a sample of the runs:
//! every worker samples each run while it makes it and sorts its own sampled
//! rows when its input ends, the node's workers then merge those sorted
//! samples, and the boundaries are read off the result (see
//! [`KWayMergePlan::try_new_from_sorted_sample`]).
//!
//! Merge tasks compare only key rows to construct a gather order, then apply
//! that order to every column through [`crate::arrays::take_chunked`].
//! Tasks run only on their selected NUMA node.

mod batch_sort;
mod k_way_merge;
mod keys;
mod run_sample;

pub use k_way_merge::{KWayMergePlan, KWayMergeTask, LocatedBatch, MergeRun, MergedOutput};

use crate::api::OperatorBuildContext;
use crate::operations::{Built, BuiltUnary};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::{ArrayRef, RecordBatch};
use crossbeam_deque::{Injector, Steal};

use crate::RECORD_BATCH_SIZE;
use crate::Topology;
use crate::arrays::take_chunked;
use crate::gather_barrier::GatherBarrier;
use crate::memory::SlabAllocator;
use crate::operations::channels::{NodeIdOutput, Sender};
use crate::operations::unary;
use crate::operations::unary::factory::UnaryFactory;
use crate::operations::unary::order_by_limit::OrderBy;
use crate::operations::unary::pipeline_breaker::{
    Consumer, OutputStatus, Outputter, PipelineBreaker,
};
use crate::operations::unary::{
    BatchesOutputter, CollectorFactory, InitializableOutputter, NormalizationBatches, Normalizer,
};
use crate::waker::waker_set;

use keys::{KeyOrdering, KeyedRow, Packed, PackedKeyPrefix, RunRow};
pub(crate) use run_sample::RunSampler;

/// Returns a valid row order for one batch. The identity order is returned
/// when the batch already satisfies `order_by`.
pub fn batch_sort_indices(
    order_by: &[OrderBy],
    batch: &RecordBatch,
) -> Result<Vec<u32>, arrow_schema::ArrowError> {
    let mut sorter = ChunkedRowSorter::try_new(order_by, std::slice::from_ref(batch))?;
    if sorter.ordering.chunk_arrives_sorted(batch.num_rows()) {
        return Ok((0..batch.num_rows() as u32).collect());
    }
    let mut positions: Vec<(u32, u32)> = (0..batch.num_rows() as u32).map(|row| (0, row)).collect();
    sorter.sort(&mut positions);
    Ok(positions.into_iter().map(|(_, row)| row).collect())
}

/// Sorts row positions that are spread over several batches.
///
/// The sorter is bound to the batches once and can then sort any number of
/// position lists over them, so a caller that sorts several subsets of the
/// same batches reads the key columns' buffers once. No row data moves: a
/// caller gathers the rows once, in the final order.
pub struct ChunkedRowSorter<'chunks> {
    ordering: KeyOrdering<'chunks>,
    /// Packs the key's leading columns next to each row's position, when
    /// they can be (see [`PackedKeyPrefix`]). The sort then compares those
    /// packed keys and reads the key columns once per row.
    packed_key_prefix: Option<PackedKeyPrefix<'chunks>>,
    /// Scratch space reused from sort to sort: the entries a sort packs, and
    /// the list it moves them to and from.
    keyed_rows: KeyedRowsByKeyWidth,
    spare_rows: KeyedRowsByKeyWidth,
}

/// The entries a sort moves around, kept from sort to sort so their memory
/// is reused. There is one list per key width: every sort uses the narrowest
/// key that holds the columns it packs, and that can differ from one sort to
/// the next when a string column is packed. A width that no sort used holds
/// no memory.
#[derive(Default)]
struct KeyedRowsByKeyWidth {
    bits32: Vec<KeyedRow<u32>>,
    bits64: Vec<KeyedRow<Packed<1>>>,
    bits128: Vec<KeyedRow<Packed<2>>>,
    bits192: Vec<KeyedRow<Packed<3>>>,
    bits256: Vec<KeyedRow<Packed<4>>>,
}

impl<'chunks> ChunkedRowSorter<'chunks> {
    pub fn try_new<Batch: std::borrow::Borrow<RecordBatch>>(
        order_by: &[OrderBy],
        chunks: &'chunks [Batch],
    ) -> Result<Self, arrow_schema::ArrowError> {
        Ok(Self {
            ordering: KeyOrdering::try_new(order_by, chunks, chunks)?,
            packed_key_prefix: PackedKeyPrefix::try_new(order_by, chunks),
            keyed_rows: KeyedRowsByKeyWidth::default(),
            spare_rows: KeyedRowsByKeyWidth::default(),
        })
    }

    /// Sorts all the rows of `batches` into one run, written to the
    /// allocator's memory in batches of [`RECORD_BATCH_SIZE`] rows. The
    /// batches must have the same columns.
    ///
    /// With `batches_are_in_key_order`, the rows of each batch are already
    /// in key order, and the sort merges the batches.
    pub(crate) fn sort_batches_into_run(
        order_by: &[OrderBy],
        batches: &[RecordBatch],
        batches_are_in_key_order: bool,
        allocator: &mut SlabAllocator,
    ) -> Result<Vec<RecordBatch>, arrow_schema::ArrowError> {
        let mut positions: Vec<(u32, u32)> = batches
            .iter()
            .enumerate()
            .flat_map(|(batch_index, batch)| {
                (0..batch.num_rows() as u32).map(move |row| (batch_index as u32, row))
            })
            .collect();
        let mut sorter = ChunkedRowSorter::try_new(order_by, batches)?;
        if batches_are_in_key_order {
            let batch_rows: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
            sorter.merge_sorted_runs(&mut positions, &batch_rows);
        } else {
            sorter.sort(&mut positions);
        }

        let schema = batches[0].schema();
        // The batches' columns regrouped per column, which is how a gather
        // across batches reads them.
        let batches_of_column: Vec<Vec<&ArrayRef>> = (0..schema.fields().len())
            .map(|column| batches.iter().map(|batch| batch.column(column)).collect())
            .collect();
        positions
            .chunks(RECORD_BATCH_SIZE)
            .map(|chunk_positions| {
                let columns = batches_of_column
                    .iter()
                    .map(|column_batches| take_chunked(allocator, column_batches, chunk_positions))
                    .collect::<Result<Vec<ArrayRef>, _>>()?;
                RecordBatch::try_new(schema.clone(), columns)
            })
            .collect()
    }

    /// Reorders `rows`, each a `(chunk, row)` pair naming a row of the
    /// sorter's batches, from lowest key to highest.
    pub fn sort(&mut self, rows: &mut [(u32, u32)]) {
        self.sort_rows(rows, None)
    }

    /// Reorders `rows` like [`sort`](Self::sort), for rows that are a
    /// sequence of stretches of `run_lengths` rows, each already in key
    /// order. Merging the stretches takes fewer comparisons than sorting
    /// from scratch, and rows with equal keys stay in the order they were
    /// given.
    pub fn merge_sorted_runs(&mut self, rows: &mut [(u32, u32)], run_lengths: &[usize]) {
        self.sort_rows(rows, Some(run_lengths))
    }

    fn sort_rows(&mut self, rows: &mut [(u32, u32)], sorted_run_lengths: Option<&[usize]>) {
        let Some(packed_key_prefix) = &self.packed_key_prefix else {
            let ordering = &self.ordering;
            let compare = |&left: &(u32, u32), &right: &(u32, u32)| {
                ordering.compare(left.into(), right.into())
            };
            match sorted_run_lengths {
                Some(_) => rows.sort_by(compare),
                None => rows.sort_unstable_by(compare),
            }
            return;
        };
        let column_bits = packed_key_prefix.plan_column_bits(rows);
        let ordering = &self.ordering;
        let keyed_rows = &mut self.keyed_rows;
        let spare_rows = &mut self.spare_rows;
        macro_rules! sort_with_keys_in {
            ($width:ident) => {{
                let keyed_rows = &mut keyed_rows.$width;
                let packed_keys = packed_key_prefix.pack_rows(&column_bits, rows, keyed_rows);
                match sorted_run_lengths {
                    None => KeyedRow::sort_packed_rows(
                        keyed_rows,
                        &packed_keys,
                        ordering,
                        &mut spare_rows.$width,
                    ),
                    Some(run_lengths) => KeyedRow::merge_sorted_stretches(
                        keyed_rows,
                        packed_keys.order_the_rows,
                        run_lengths,
                        ordering,
                        &mut spare_rows.$width,
                    ),
                }
                for (position, keyed_row) in rows.iter_mut().zip(keyed_rows.iter()) {
                    *position = (keyed_row.chunk, keyed_row.row);
                }
            }};
        }
        // One arm per key width, so the sort is compiled for each.
        match column_bits.iter().sum::<u32>() {
            0..=32 => sort_with_keys_in!(bits32),
            33..=64 => sort_with_keys_in!(bits64),
            65..=128 => sort_with_keys_in!(bits128),
            129..=192 => sort_with_keys_in!(bits192),
            _ => sort_with_keys_in!(bits256),
        }
    }
}

/// Compares rows of one set of batches with rows of another by a sort key.
///
/// The comparer is bound to both sets once and can then compare any number
/// of row pairs, so the key columns' buffers are read once.
pub struct RowComparer<'chunks> {
    ordering: KeyOrdering<'chunks>,
}

impl<'chunks> RowComparer<'chunks> {
    pub fn try_new(
        order_by: &[OrderBy],
        left_chunks: &'chunks [RecordBatch],
        right_chunks: &'chunks [RecordBatch],
    ) -> Result<Self, arrow_schema::ArrowError> {
        Ok(Self {
            ordering: KeyOrdering::try_new(order_by, left_chunks, right_chunks)?,
        })
    }

    /// How row `left`, a `(chunk, row)` position in the left batches, orders
    /// against row `right` of the right batches.
    #[inline(always)]
    pub fn compare(&self, left: (usize, usize), right: (usize, usize)) -> std::cmp::Ordering {
        let left = RunRow {
            chunk: left.0,
            row: left.1,
        };
        let right = RunRow {
            chunk: right.0,
            row: right.1,
        };
        self.ordering.compare(left, right)
    }
}

/// A maximal stretch of rows already in key order, held as the batch-sized
/// chunks in which it arrived.
pub(crate) struct SortedRun {
    chunks: Vec<RecordBatch>,
    /// Samples the chunks as they join the run. It also holds the number
    /// the run is sampled under.
    sampler: RunSampler,
}

impl SortedRun {
    fn last_chunk(&self) -> &RecordBatch {
        self.chunks.last().expect("a run is never empty")
    }
}

/// Runs and ownership context produced by one worker during the consume phase.
pub(crate) struct WorkerRuns {
    runs: Vec<SortedRun>,
    /// The rows the worker sampled of its runs, sorted into runs of their
    /// own (see [`RunSampler`]).
    sample_runs: Vec<Vec<RecordBatch>>,
    node_id: usize,
    local_worker_id: usize,
    allocator: Option<SlabAllocator>,
}

impl NormalizationBatches for WorkerRuns {
    fn visit_batches_mut(&mut self, visit: &mut dyn FnMut(&mut RecordBatch)) {
        for run in &mut self.runs {
            for batch in &mut run.chunks {
                visit(batch);
            }
        }
    }
}

/// Coordination shared by every worker participating in one ORDER BY.
struct SharedMergeState {
    order_by: Arc<[OrderBy]>,
    /// The sort key of the rows the workers sample of their runs.
    sample_order_by: Arc<[OrderBy]>,
    topology: Topology,
    /// Each node's runs while the node's workers merge the sample of them.
    /// Only a node with enough runs to need the sample puts its runs here.
    runs_awaiting_sample: Box<[Mutex<Option<SampledRuns>>]>,
    node_gathers: Box<[GatherBarrier<WorkerRuns>]>,
    node_outputs: Box<[OnceLock<MergedOutput>]>,
    nodes_remaining: AtomicUsize,
    tasks_by_node: Box<[Injector<MergeTask>]>,
    sorted_output: OnceLock<MergedOutput>,
    merges_complete: AtomicBool,
    output_claimed: AtomicBool,
}

/// A node's runs, with the number each was sampled under.
struct SampledRuns {
    runs: Vec<MergeRun>,
    run_numbers: Vec<u32>,
}

#[derive(Clone, Copy)]
enum MergeLevel {
    /// The merge of the rows a node's workers sampled of their runs, which
    /// comes before the node's merge of the runs themselves.
    LocalSample(usize),
    Local(usize),
    Global,
}

struct MergeTask {
    level: MergeLevel,
    merge: KWayMergeTask,
}

impl NodeIdOutput for MergeTask {
    fn node_id(&self) -> usize {
        self.merge.node_id()
    }
}

impl SharedMergeState {
    fn start_local_merge(
        &self,
        node_id: usize,
        gathered_by_worker: Vec<WorkerRuns>,
    ) -> unary::Result<()> {
        let mut runs = Vec::new();
        let mut run_numbers = Vec::new();
        let mut sample_runs = Vec::new();
        for worker in gathered_by_worker {
            for run in worker.runs {
                run_numbers.push(run.sampler.run_number());
                runs.push(MergeRun::new(run.chunks, node_id));
            }
            for sample_run in worker.sample_runs {
                sample_runs.push(MergeRun::new(sample_run, node_id));
            }
        }
        let node_count = self.topology.node_count;
        // A node's merges are run by the workers of that node.
        let node_workers = self.topology.workers_per_node;
        let row_count = runs.iter().map(MergeRun::row_count).sum();
        if !KWayMergePlan::needs_sorted_sample(runs.len(), row_count) {
            let plan =
                KWayMergePlan::try_new(self.order_by.clone(), runs, node_count, node_workers)?;
            return self.schedule(plan, MergeLevel::Local(node_id));
        }
        *self.runs_awaiting_sample[node_id]
            .lock()
            .expect("no worker panics while it holds a node's runs") =
            Some(SampledRuns { runs, run_numbers });
        let sample_plan = KWayMergePlan::try_new(
            self.sample_order_by.clone(),
            sample_runs,
            node_count,
            node_workers,
        )?;
        self.schedule(sample_plan, MergeLevel::LocalSample(node_id))
    }

    /// Plans a node's merge of its runs, now that the sample of them is
    /// sorted, with the boundaries between the merge tasks taken from it.
    fn start_local_merge_from_sorted_sample(
        &self,
        node_id: usize,
        sorted_sample: MergedOutput,
    ) -> unary::Result<()> {
        let SampledRuns { runs, run_numbers } = self.runs_awaiting_sample[node_id]
            .lock()
            .expect("no worker panics while it holds a node's runs")
            .take()
            .expect("a node's sample is merged once, after its runs were set aside");
        let plan = KWayMergePlan::try_new_from_sorted_sample(
            self.order_by.clone(),
            runs,
            &run_numbers,
            &sorted_sample,
            self.topology.node_count,
            self.topology.workers_per_node,
        )?;
        self.schedule(plan, MergeLevel::Local(node_id))
    }

    fn schedule(&self, plan: KWayMergePlan, level: MergeLevel) -> unary::Result<()> {
        match plan {
            KWayMergePlan::Empty => self.complete_level(level, MergedOutput::empty()),
            KWayMergePlan::Identity(output) => self.complete_level(level, output),
            KWayMergePlan::Parallel(tasks) => {
                self.enqueue(level, tasks);
                Ok(())
            }
        }
    }

    /// Push one level's tasks onto their nodes' deques and wake workers there.
    fn enqueue(&self, level: MergeLevel, tasks: Vec<KWayMergeTask>) {
        for merge in tasks {
            let node_id = merge.node_id();
            self.tasks_by_node[node_id].push(MergeTask { level, merge });
            waker_set().notify_one_near(node_id);
        }
    }

    fn complete_level(&self, level: MergeLevel, output: MergedOutput) -> unary::Result<()> {
        match level {
            MergeLevel::LocalSample(node_id) => {
                self.start_local_merge_from_sorted_sample(node_id, output)
            }
            MergeLevel::Local(node_id) => self.complete_local_merge(node_id, output),
            MergeLevel::Global => {
                self.finish_output(output);
                Ok(())
            }
        }
    }

    fn complete_local_merge(&self, node_id: usize, output: MergedOutput) -> unary::Result<()> {
        self.node_outputs[node_id]
            .set(output)
            .unwrap_or_else(|_| panic!("NUMA node {node_id} completed its local merge twice"));
        if self.nodes_remaining.fetch_sub(1, Ordering::AcqRel) != 1 {
            return Ok(());
        }

        let node_runs = self
            .node_outputs
            .iter()
            .enumerate()
            .filter_map(|(node_id, output)| {
                let output = output
                    .get()
                    .expect("the final node observes every local merge")
                    .clone();
                (output.row_count() > 0).then(|| output.into_run(node_id))
            })
            .collect();
        let global = KWayMergePlan::try_new(
            self.order_by.clone(),
            node_runs,
            self.topology.node_count,
            self.topology.total_workers(),
        )?;
        self.schedule(global, MergeLevel::Global)
    }

    fn execute(&self, task: MergeTask, allocator: &mut SlabAllocator) -> unary::Result<()> {
        let MergeTask { level, merge } = task;
        if let Some(output) = merge.execute(allocator)? {
            self.complete_level(level, output)?;
        }
        Ok(())
    }

    fn claim_task(&self, node_id: usize) -> Option<MergeTask> {
        loop {
            match self.tasks_by_node[node_id].steal() {
                Steal::Success(task) => return Some(task),
                Steal::Retry => continue,
                Steal::Empty => return None,
            }
        }
    }

    fn finish_output(&self, output: MergedOutput) {
        self.sorted_output
            .set(output)
            .unwrap_or_else(|_| unreachable!("the output finishes once"));
        self.merges_complete.store(true, Ordering::Release);
        waker_set().notify_all();
    }
}

/// Builds one worker's [`OrderBySorter`].
pub struct OrderByFactory<O = RunMerger> {
    order_by: Arc<[OrderBy]>,
    node_id: usize,
    local_worker_id: usize,
    outputter: O,
}

type NormalizingOrderByFactory = OrderByFactory<Normalizer<WorkerRuns>>;
type OrderByCollectorFactory = CollectorFactory<WorkerRuns, RunMerger>;
type NormalizingOrderByFactories = (Vec<NormalizingOrderByFactory>, Vec<OrderByCollectorFactory>);

impl OrderByFactory<RunMerger> {
    /// Creates one factory per worker with shared merge coordination.
    pub fn create_for_workers(order_by: Vec<OrderBy>, topology: Topology) -> Vec<OrderByFactory> {
        let order_by: Arc<[OrderBy]> = order_by.into();
        let shared = Arc::new(SharedMergeState {
            order_by: order_by.clone(),
            sample_order_by: RunSampler::build_sample_order_by(&order_by).into(),
            topology,
            runs_awaiting_sample: (0..topology.node_count).map(|_| Mutex::new(None)).collect(),
            node_gathers: (0..topology.node_count)
                .map(|_| GatherBarrier::new(topology.workers_per_node))
                .collect(),
            node_outputs: (0..topology.node_count).map(|_| OnceLock::new()).collect(),
            nodes_remaining: AtomicUsize::new(topology.node_count),
            tasks_by_node: (0..topology.node_count).map(|_| Injector::new()).collect(),
            sorted_output: OnceLock::new(),
            merges_complete: AtomicBool::new(false),
            output_claimed: AtomicBool::new(false),
        });
        (0..topology.total_workers())
            .map(|worker_id| {
                let node_id = topology.node_of_worker(worker_id);
                let local_worker_id = topology.local_index_of_worker(worker_id);
                OrderByFactory {
                    order_by: order_by.clone(),
                    node_id,
                    local_worker_id,
                    outputter: RunMerger {
                        shared: shared.clone(),
                        node_id,
                        allocator: None,
                    },
                }
            })
            .collect()
    }
}

/// Build the two-breaker ORDER BY composition used for variant-bearing input.
/// The sorter first outputs through [`Normalizer`]; a single collector then
/// initializes the ordinary shared [`RunMerger`] outputters.
pub(crate) fn create_normalizing_for_workers(
    order_by: Vec<OrderBy>,
    topology: Topology,
    collector_worker: usize,
) -> NormalizingOrderByFactories {
    let direct = OrderByFactory::create_for_workers(order_by, topology);
    let normalizers = Normalizer::create_for_workers(topology.total_workers());
    let mut sorters = Vec::with_capacity(topology.total_workers());
    let mut collectors = Vec::with_capacity(topology.total_workers());
    for (worker, (factory, normalizer)) in direct.into_iter().zip(normalizers).enumerate() {
        let OrderByFactory {
            order_by,
            node_id,
            local_worker_id,
            outputter,
        } = factory;
        sorters.push(OrderByFactory {
            order_by,
            node_id,
            local_worker_id,
            outputter: normalizer,
        });
        collectors.push(CollectorFactory::new(outputter, worker == collector_worker));
    }
    (sorters, collectors)
}

impl<O, Out> UnaryFactory<RecordBatch, Out> for OrderByFactory<O>
where
    O: BatchesOutputter<WorkerRuns, Out> + Send + 'static,
    Out: 'static,
{
    type Unary = PipelineBreaker<RecordBatch, Out, OrderBySorter<O>>;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(PipelineBreaker::Consuming(OrderBySorter {
            order_by: self.order_by,
            node_id: self.node_id,
            local_worker_id: self.local_worker_id,
            pending_batches: Vec::new(),
            pending_row_count: 0,
            open_run: None,
            completed_runs: Vec::new(),
            sample_batches: Vec::new(),
            allocator: None,
            sample_allocator: None,
            outputter: self.outputter,
        }))
    }
}

/// How many rows a worker gathers before it sorts them into one run.
///
/// The merge cuts its output into record batches, and every cut takes a
/// search in every run. So the cost of planning the merge grows with the
/// number of runs, and a run per incoming batch makes planning take longer
/// than everything else in the sort. Sixteen batches to a run keep the rows
/// of one sort within a worker's cache.
const PENDING_RUN_ROWS: usize = 16 * RECORD_BATCH_SIZE;

/// Sorts the batches received by one worker into runs.
pub struct OrderBySorter<O = RunMerger> {
    order_by: Arc<[OrderBy]>,
    node_id: usize,
    local_worker_id: usize,
    /// Batches that did not arrive in key order and are not sorted yet. They
    /// are sorted together into one run when they hold [`PENDING_RUN_ROWS`]
    /// rows, or when the input ends. All of them have the same schema.
    pending_batches: Vec<RecordBatch>,
    /// How many rows `pending_batches` hold.
    pending_row_count: usize,
    /// Most recent run, retained separately so the next batches can extend it.
    open_run: Option<SortedRun>,
    completed_runs: Vec<SortedRun>,
    /// The rows sampled of the worker's runs so far, a batch for every time
    /// chunks joined a run. Each batch is in the sample's sort order.
    sample_batches: Vec<RecordBatch>,
    /// Ring memory the sorted copies of unsorted batches land in. Taken on
    /// first use, so a worker whose batches all arrive sorted holds none.
    allocator: Option<SlabAllocator>,
    /// Ring memory for the rows sampled of the worker's runs, taken on first
    /// use. The samples have an allocator of their own because they are
    /// small and live as long as their runs do: written with the same
    /// allocator as the run data, a sample of a few hundred bytes would keep
    /// the whole buffer it shares with that data from being reused after the
    /// data is gone.
    sample_allocator: Option<SlabAllocator>,
    outputter: O,
}

impl<O> OrderBySorter<O> {
    /// Sorts the rows of the pending batches into one run, written to ring
    /// memory in batches of [`RECORD_BATCH_SIZE`] rows, and adds it to the
    /// worker's runs.
    fn sort_pending_into_run(&mut self) -> unary::Result<()> {
        if self.pending_batches.is_empty() {
            return Ok(());
        }
        let pending_batches = std::mem::take(&mut self.pending_batches);
        self.pending_row_count = 0;
        let allocator = self
            .allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        let sorted_chunks = ChunkedRowSorter::sort_batches_into_run(
            &self.order_by,
            &pending_batches,
            false,
            allocator,
        )?;
        self.append_sorted_chunks(sorted_chunks)
    }

    /// Sorts the rows this worker sampled of its runs into runs of their
    /// own, of up to [`PENDING_RUN_ROWS`] sampled rows each, and returns
    /// them.
    fn sort_sample_into_runs(&mut self, run_count: usize) -> unary::Result<Vec<Vec<RecordBatch>>> {
        let sample_batches = std::mem::take(&mut self.sample_batches);
        if run_count <= 1 {
            // The sample of a single run is in order as it was taken.
            return Ok(vec![sample_batches]);
        }
        let sample_allocator = self
            .sample_allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        let sample_order_by = RunSampler::build_sample_order_by(&self.order_by);
        let mut sample_runs = Vec::new();
        let mut first_batch_of_run = 0;
        while first_batch_of_run < sample_batches.len() {
            let mut end_batch_of_run = first_batch_of_run;
            let mut run_rows = 0;
            while end_batch_of_run < sample_batches.len() && run_rows < PENDING_RUN_ROWS {
                run_rows += sample_batches[end_batch_of_run].num_rows();
                end_batch_of_run += 1;
            }
            sample_runs.push(ChunkedRowSorter::sort_batches_into_run(
                &sample_order_by,
                &sample_batches[first_batch_of_run..end_batch_of_run],
                true,
                sample_allocator,
            )?);
            first_batch_of_run = end_batch_of_run;
        }
        Ok(sample_runs)
    }

    /// Adds `chunks`, whose rows are in key order from the first chunk's
    /// first row to the last chunk's last, to the worker's runs: to the open
    /// run when they continue it, and as a new open run when they do not.
    fn append_sorted_chunks(&mut self, chunks: Vec<RecordBatch>) -> unary::Result<()> {
        if !self.extends_open_run(&chunks[0])? {
            self.completed_runs.extend(self.open_run.take());
            // A run's number is unique among the runs of its NUMA node, and
            // ascends in the order the node's runs are handed to the merge:
            // worker by worker, each worker's runs in the order it made them.
            let run_number =
                RunSampler::number_run(self.local_worker_id, self.completed_runs.len())?;
            self.open_run = Some(SortedRun {
                chunks: Vec::new(),
                sampler: RunSampler::new(&self.order_by, run_number),
            });
        }
        let open_run = self
            .open_run
            .as_mut()
            .expect("the chunks extend the open run, or a new one was opened for them");
        let sample_allocator = self
            .sample_allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        self.sample_batches.extend(
            open_run
                .sampler
                .sample_next_chunks(sample_allocator, &chunks)?,
        );
        open_run.chunks.extend(chunks);
        Ok(())
    }

    /// Whether the rows of `batch` are in key order as they arrive.
    fn arrives_in_key_order(&self, batch: &RecordBatch) -> unary::Result<bool> {
        let batches = std::slice::from_ref(batch);
        let ordering = KeyOrdering::try_new(&self.order_by, batches, batches)?;
        Ok(ordering.chunk_arrives_sorted(batch.num_rows()))
    }

    /// Whether appending `batch` preserves the ordering of the open run.
    fn extends_open_run(&self, batch: &RecordBatch) -> unary::Result<bool> {
        let Some(run) = &self.open_run else {
            return Ok(false);
        };
        let run_tail = std::slice::from_ref(run.last_chunk());
        let ordering = KeyOrdering::try_new(&self.order_by, run_tail, std::slice::from_ref(batch))?;
        let last_of_run = RunRow {
            chunk: 0,
            row: run.last_chunk().num_rows() - 1,
        };
        let first_of_batch = RunRow { chunk: 0, row: 0 };
        Ok(ordering.compare(last_of_run, first_of_batch) != std::cmp::Ordering::Greater)
    }
}

impl<O, Out> Consumer<RecordBatch, Out> for OrderBySorter<O>
where
    O: BatchesOutputter<WorkerRuns, Out>,
{
    type Outputter = O;

    fn consume(&mut self, batch: RecordBatch, _sender: &mut dyn Sender<Out>) -> unary::Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        // A batch that is already in key order joins the runs as it is,
        // uncopied. It can only do that while nothing is pending, because
        // the pending rows arrived before it.
        if self.pending_batches.is_empty() && self.arrives_in_key_order(&batch)? {
            return self.append_sorted_chunks(vec![batch]);
        }
        // Rows are gathered across the pending batches column by column,
        // which needs the batches to have the same columns.
        let schema_differs = self
            .pending_batches
            .first()
            .is_some_and(|pending_batch| pending_batch.schema() != batch.schema());
        if schema_differs {
            self.sort_pending_into_run()?;
        }
        self.pending_row_count += batch.num_rows();
        self.pending_batches.push(batch);
        if self.pending_row_count >= PENDING_RUN_ROWS {
            self.sort_pending_into_run()?;
        }
        Ok(())
    }

    fn into_outputter(mut self) -> unary::Result<Option<Self::Outputter>> {
        self.sort_pending_into_run()?;
        self.completed_runs.extend(self.open_run.take());
        let sample_runs = self.sort_sample_into_runs(self.completed_runs.len())?;
        let group = WorkerRuns {
            runs: std::mem::take(&mut self.completed_runs),
            sample_runs,
            node_id: self.node_id,
            local_worker_id: self.local_worker_id,
            allocator: self.allocator.take(),
        };
        self.outputter.accept(group)?;
        Ok(Some(self.outputter))
    }
}

/// One worker's output phase: run node-local tasks until one worker emits the
/// completed global output.
pub struct RunMerger {
    shared: Arc<SharedMergeState>,
    node_id: usize,
    allocator: Option<SlabAllocator>,
}

impl BatchesOutputter<WorkerRuns, RecordBatch> for RunMerger {
    fn accept(&mut self, mut group: WorkerRuns) -> unary::Result<()> {
        debug_assert_eq!(group.node_id, self.node_id);
        self.allocator = group.allocator.take();
        let shared = self.shared.clone();
        if let Some(result) = self.shared.node_gathers[group.node_id].arrive_at(
            group.local_worker_id,
            group,
            |groups| shared.start_local_merge(self.node_id, groups),
        ) {
            result?;
        }
        Ok(())
    }
}

impl InitializableOutputter<WorkerRuns, RecordBatch> for RunMerger {
    fn initialize(&mut self, groups: Vec<WorkerRuns>) -> unary::Result<()> {
        let mut by_node: Vec<Vec<WorkerRuns>> = (0..self.shared.topology.node_count)
            .map(|_| Vec::new())
            .collect();
        let mut kept_allocator = false;
        for mut group in groups {
            if !kept_allocator
                && group.node_id == self.node_id
                && let Some(allocator) = group.allocator.take()
            {
                self.allocator = Some(allocator);
                kept_allocator = true;
            }
            by_node[group.node_id].push(group);
        }
        for (node_id, mut groups) in by_node.into_iter().enumerate() {
            // A node's runs go to its merge worker by worker, which is the
            // order their run numbers ascend in.
            groups.sort_by_key(|group| group.local_worker_id);
            self.shared.start_local_merge(node_id, groups)?;
        }
        Ok(())
    }
}

impl Outputter<RecordBatch> for RunMerger {
    fn output(
        &mut self,
        sender: &mut dyn Sender<RecordBatch>,
        _io: &mut crate::io::OperatorIO,
    ) -> unary::Result<OutputStatus> {
        if let Some(task) = self.shared.claim_task(self.node_id) {
            let allocator = self
                .allocator
                .get_or_insert_with(|| SlabAllocator::new(false));
            self.shared.execute(task, allocator)?;
            // One slice per call keeps the worker responsive to the rest of
            // its dataflow.
            return Ok(OutputStatus::Working);
        }
        if !self.shared.merges_complete.load(Ordering::Acquire) {
            // Other workers are still sorting or merging; their completions
            // will feed the queues.
            return Ok(OutputStatus::Working);
        }
        if !self.shared.output_claimed.swap(true, Ordering::AcqRel) {
            let output = self
                .shared
                .sorted_output
                .get()
                .expect("completed merges set the output");
            for batch in output.batches() {
                sender.send(batch.batch().clone())?;
            }
        }
        Ok(OutputStatus::Done)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::init_test_free_pool;
    use crate::operations::unary::test_utils::{CollectSender, run_consumers};
    use crate::waker::{WakerSet, WorkerWaker, init_waker_set, init_worker_waker};
    use crate::worker::WORKER_IDX;
    use arrow_array::{Int64Array, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};

    fn consumers(order_by: Vec<OrderBy>, worker_count: usize) -> Vec<OrderBySorter> {
        OrderByFactory::create_for_workers(order_by, Topology::single_node(worker_count))
            .into_iter()
            .map(|factory| {
                match factory
                    .build_unary(
                        &crate::api::BuildContext::new(0).create_next_operator_context(None),
                    )
                    .inner
                {
                    PipelineBreaker::Consuming(sorter) => sorter,
                    _ => unreachable!("factories build consuming breakers"),
                }
            })
            .collect()
    }

    fn int_batch(values: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, true)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap()
    }

    fn string_int_batch(names: &[&str], values: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8View, false),
            Field::new("key", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(names.to_vec())),
                Arc::new(Int64Array::from(values.to_vec())),
            ],
        )
        .unwrap()
    }

    fn ascending_by_key() -> Vec<OrderBy> {
        vec![OrderBy::new(0, false, true)]
    }

    #[test]
    fn shuffled_batches_across_workers_come_out_sorted() {
        init_test_free_pool(16);
        let worker_batches = vec![
            vec![int_batch(&[9, 3, 41]), int_batch(&[7, 7, 0])],
            vec![int_batch(&[25, -4, 8])],
            vec![int_batch(&[12, 1])],
        ];

        let output = run_consumers(consumers(ascending_by_key(), 3), worker_batches);

        assert_eq!(
            output.i64_column(0),
            vec![-4, 0, 1, 3, 7, 7, 8, 9, 12, 25, 41]
        );
    }

    #[test]
    fn two_nodes_merge_locally_then_globally() {
        init_test_free_pool(16);
        let topology = Topology {
            workers_per_node: 1,
            node_count: 2,
        };
        let node_wakers: Vec<_> = (0..2).map(|_| Arc::new(WorkerWaker::new(1))).collect();
        init_worker_waker(&node_wakers[0]);
        init_waker_set(WakerSet::new(node_wakers, 1));
        let mut consumers: Vec<_> =
            OrderByFactory::create_for_workers(ascending_by_key(), topology)
                .into_iter()
                .map(|factory| {
                    match factory
                        .build_unary(
                            &crate::api::BuildContext::new(0).create_next_operator_context(None),
                        )
                        .inner
                    {
                        PipelineBreaker::Consuming(sorter) => sorter,
                        _ => unreachable!("factories build consuming breakers"),
                    }
                })
                .collect();
        let mut ignored = CollectSender::new();
        consumers[0]
            .consume(int_batch(&[9, 1, 5]), &mut ignored)
            .unwrap();
        consumers[1]
            .consume(int_batch(&[8, 2, 4]), &mut ignored)
            .unwrap();

        let mut outputters = Vec::new();
        for (worker_id, consumer) in consumers.into_iter().enumerate() {
            WORKER_IDX.set(worker_id);
            outputters.push(consumer.into_outputter().unwrap().unwrap());
        }
        WORKER_IDX.set(0);
        let mut output = CollectSender::new();
        let mut test_io = crate::io::TestOperatorIO::default();
        loop {
            let mut done = true;
            for outputter in &mut outputters {
                done &=
                    outputter.output(&mut output, &mut test_io.io()).unwrap() == OutputStatus::Done;
            }
            if done {
                break;
            }
        }

        assert_eq!(output.i64_column(0), vec![1, 2, 4, 5, 8, 9]);
    }

    #[test]
    fn presorted_batches_pass_through_as_the_same_arrays() {
        init_test_free_pool(16);
        let first = int_batch(&[1, 2, 3]);
        let second = int_batch(&[3, 5, 9]);
        let worker_batches = vec![vec![first.clone(), second.clone()]];

        let output = run_consumers(consumers(ascending_by_key(), 1), worker_batches);

        assert_eq!(output.items.len(), 2);
        assert!(Arc::ptr_eq(output.items[0].column(0), first.column(0)));
        assert!(Arc::ptr_eq(output.items[1].column(0), second.column(0)));
    }

    #[test]
    fn a_batch_already_in_descending_order_passes_through_as_the_same_array() {
        init_test_free_pool(16);
        let batch = int_batch(&[9, 5, 5, 1]);
        let descending_by_key = vec![OrderBy::new(0, true, false)];

        let output = run_consumers(consumers(descending_by_key, 1), vec![vec![batch.clone()]]);

        assert_eq!(output.items.len(), 1);
        assert!(Arc::ptr_eq(output.items[0].column(0), batch.column(0)));
    }

    #[test]
    fn a_sorted_batch_that_follows_an_unsorted_one_is_sorted_with_it() {
        init_test_free_pool(16);
        let worker_batches = vec![vec![int_batch(&[9, 1, 5]), int_batch(&[2, 3, 4])]];

        let output = run_consumers(consumers(ascending_by_key(), 1), worker_batches);

        assert_eq!(output.i64_column(0), vec![1, 2, 3, 4, 5, 9]);
    }

    #[test]
    fn a_hundred_sorted_batches_that_overlap_come_out_in_key_order() {
        init_test_free_pool(64);
        // Batch `i` holds `i`, `i + 100`, `i + 200` and so on: it is in key
        // order and overlaps every other batch, so each batch is a run.
        let batch_of = |batch_index: i64| {
            let values: Vec<i64> = (0..300).map(|row| batch_index + 100 * row).collect();
            int_batch(&values)
        };
        let worker_batches = vec![
            (0..50).map(batch_of).collect(),
            (50..100).map(batch_of).collect(),
        ];

        let output = run_consumers(consumers(ascending_by_key(), 2), worker_batches);

        let expected_keys: Vec<i64> = (0..30_000).collect();
        assert_eq!(output.i64_column(0), expected_keys);
    }

    #[test]
    fn a_descending_key_reverses_the_order() {
        init_test_free_pool(16);
        let worker_batches = vec![vec![int_batch(&[3, 41, 9])], vec![int_batch(&[25, 7])]];

        let output = run_consumers(
            consumers(vec![OrderBy::new(0, true, true)], 2),
            worker_batches,
        );

        assert_eq!(output.i64_column(0), vec![41, 25, 9, 7, 3]);
    }

    #[test]
    fn string_keys_sort_by_their_bytes() {
        init_test_free_pool(16);
        let worker_batches = vec![
            vec![string_int_batch(
                &["pear", "apple", "a value long enough to leave the view"],
                &[1, 2, 3],
            )],
            vec![string_int_batch(&["banana", "quince"], &[4, 5])],
        ];

        let output = run_consumers(consumers(ascending_by_key(), 2), worker_batches);

        assert_eq!(
            output.string_column(0),
            vec![
                "a value long enough to leave the view",
                "apple",
                "banana",
                "pear",
                "quince"
            ]
        );
    }

    #[test]
    fn null_keys_order_first() {
        init_test_free_pool(16);
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, true)]));
        let with_null = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![Some(5), None, Some(2)]))],
        )
        .unwrap();
        let worker_batches = vec![vec![with_null], vec![int_batch(&[3])]];

        let output = run_consumers(consumers(ascending_by_key(), 2), worker_batches);

        let keys: Vec<Option<i64>> = output
            .items
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(keys, vec![None, Some(2), Some(3), Some(5)]);
    }

    #[test]
    fn a_second_key_breaks_ties_of_the_first() {
        init_test_free_pool(16);
        let worker_batches = vec![vec![string_int_batch(&["b", "a", "b", "a"], &[1, 9, 0, 4])]];
        let order_by = vec![OrderBy::new(0, false, true), OrderBy::new(1, false, true)];

        let output = run_consumers(consumers(order_by, 1), worker_batches);

        assert_eq!(output.string_column(0), vec!["a", "a", "b", "b"]);
        assert_eq!(output.i64_column(1), vec![4, 9, 0, 1]);
    }

    #[test]
    fn equal_keys_may_use_any_legal_sql_order() {
        init_test_free_pool(16);
        let worker_batches = vec![vec![string_int_batch(
            &["tie", "tie", "tie", "tie"],
            &[10, 20, 30, 40],
        )]];

        let output = run_consumers(consumers(ascending_by_key(), 1), worker_batches);

        let mut payloads = output.i64_column(1);
        payloads.sort_unstable();
        assert_eq!(payloads, vec![10, 20, 30, 40]);
    }

    fn nullable_int_pair_batch(rows: &[(Option<i64>, Option<i64>)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("first", DataType::Int64, true),
            Field::new("second", DataType::Int64, true),
        ]));
        let first: Int64Array = rows.iter().map(|&(first, _)| first).collect();
        let second: Int64Array = rows.iter().map(|&(_, second)| second).collect();
        RecordBatch::try_new(schema, vec![Arc::new(first), Arc::new(second)]).unwrap()
    }

    fn nullable_int_pairs(batches: &[RecordBatch]) -> Vec<(Option<i64>, Option<i64>)> {
        batches
            .iter()
            .flat_map(|batch| {
                let column = |index: usize| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter()
                        .collect::<Vec<_>>()
                };
                column(0).into_iter().zip(column(1))
            })
            .collect()
    }

    #[test]
    fn two_keys_each_follow_their_own_direction_and_null_placement() {
        init_test_free_pool(16);
        let worker_batches = vec![
            vec![nullable_int_pair_batch(&[
                (Some(1), Some(9)),
                (None, Some(3)),
                (Some(1), None),
            ])],
            vec![nullable_int_pair_batch(&[
                (Some(1), Some(2)),
                (None, Some(5)),
            ])],
        ];
        let first_ascending_nulls_first = OrderBy::new(0, false, true);
        let second_descending_nulls_last = OrderBy::new(1, true, false);

        let output = run_consumers(
            consumers(
                vec![first_ascending_nulls_first, second_descending_nulls_last],
                2,
            ),
            worker_batches,
        );

        assert_eq!(
            nullable_int_pairs(&output.items),
            vec![
                (None, Some(5)),
                (None, Some(3)),
                (Some(1), Some(9)),
                (Some(1), Some(2)),
                (Some(1), None),
            ]
        );
    }

    #[test]
    fn boolean_and_wide_decimal_keys_sort_by_value() {
        init_test_free_pool(16);
        let schema = Arc::new(Schema::new(vec![
            Field::new("flag", DataType::Boolean, true),
            Field::new("amount", DataType::Decimal128(38, 0), false),
        ]));
        let batch = |flags: Vec<Option<bool>>, amounts: Vec<i128>| {
            let amounts = arrow_array::Decimal128Array::from(amounts)
                .with_precision_and_scale(38, 0)
                .unwrap();
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(arrow_array::BooleanArray::from(flags)),
                    Arc::new(amounts),
                ],
            )
            .unwrap()
        };
        let beyond_64_bits = 1i128 << 100;
        let worker_batches = vec![
            vec![batch(
                vec![Some(true), Some(false), None],
                vec![-beyond_64_bits, 7, 1],
            )],
            vec![batch(
                vec![Some(true), Some(false)],
                vec![beyond_64_bits, -3],
            )],
        ];
        let flag_ascending_nulls_last = OrderBy::new(0, false, false);
        let amount_descending = OrderBy::new(1, true, false);

        let output = run_consumers(
            consumers(vec![flag_ascending_nulls_last, amount_descending], 2),
            worker_batches,
        );

        let rows: Vec<(Option<bool>, i128)> = output
            .items
            .iter()
            .flat_map(|batch| {
                let flags = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::BooleanArray>()
                    .unwrap();
                let amounts = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<arrow_array::Decimal128Array>()
                    .unwrap();
                flags
                    .iter()
                    .zip(amounts.values().iter().copied())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(
            rows,
            vec![
                (Some(false), 7),
                (Some(false), -3),
                (Some(true), beyond_64_bits),
                (Some(true), -beyond_64_bits),
                (None, 1),
            ]
        );
    }

    #[test]
    fn empty_input_emits_nothing() {
        init_test_free_pool(16);

        let output = run_consumers(consumers(ascending_by_key(), 2), vec![vec![], vec![]]);

        assert!(output.items.is_empty());
    }

    /// Enough rows for the merge plan to split its output across several
    /// independently executable slices.
    #[test]
    fn large_shuffled_input_sorts_across_merge_slices() {
        init_test_free_pool(64);
        let rows_per_batch = 4_096;
        let batches: Vec<RecordBatch> = (0..8)
            .map(|batch_index| {
                let values: Vec<i64> = (0..rows_per_batch)
                    .map(|row| {
                        let scattered = (row * 7919 + batch_index * 13) % 100_000;
                        scattered as i64 - 50_000
                    })
                    .collect();
                int_batch(&values)
            })
            .collect();
        let worker_batches = vec![
            batches[..3].to_vec(),
            batches[3..6].to_vec(),
            batches[6..].to_vec(),
        ];

        let output = run_consumers(consumers(ascending_by_key(), 3), worker_batches);

        let keys = output.i64_column(0);
        assert_eq!(keys.len(), 8 * rows_per_batch);
        assert!(keys.windows(2).all(|pair| pair[0] <= pair[1]));
    }

    /// A batch of `(day, amount, name)` rows.
    fn day_amount_name_batch(rows: &[(i32, i64, &str)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("day", DataType::Date32, false),
            Field::new("amount", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, false),
        ]));
        let days = arrow_array::Date32Array::from_iter_values(rows.iter().map(|row| row.0));
        let amounts = Int64Array::from_iter_values(rows.iter().map(|row| row.1));
        let names = StringViewArray::from_iter_values(rows.iter().map(|row| row.2));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(days), Arc::new(amounts), Arc::new(names)],
        )
        .unwrap()
    }

    fn sort_positions(order_by: &[OrderBy], batches: &[RecordBatch], positions: &mut [(u32, u32)]) {
        let mut sorter = ChunkedRowSorter::try_new(order_by, batches).unwrap();
        sorter.sort(positions);
    }

    /// Orders `positions`, which are stretches of `stretch_lengths` rows
    /// that are each in key order already.
    fn merge_sorted_positions(
        order_by: &[OrderBy],
        batches: &[RecordBatch],
        positions: &mut [(u32, u32)],
        stretch_lengths: &[usize],
    ) {
        let mut sorter = ChunkedRowSorter::try_new(order_by, batches).unwrap();
        sorter.merge_sorted_runs(positions, stretch_lengths);
    }

    /// Every `(batch, row)` position of two batches of two rows.
    fn positions_of_two_batches_of_two_rows() -> Vec<(u32, u32)> {
        vec![(0, 0), (0, 1), (1, 0), (1, 1)]
    }

    #[test]
    fn row_positions_sort_by_keys_of_different_widths_and_directions() {
        let batches = [
            day_amount_name_batch(&[(-3, 10, "a"), (7, -5, "b")]),
            day_amount_name_batch(&[(7, -9, "c"), (-3, 2, "d")]),
        ];
        let descending_day_then_amount =
            [OrderBy::new(0, true, false), OrderBy::new(1, false, false)];
        let mut positions = positions_of_two_batches_of_two_rows();

        sort_positions(&descending_day_then_amount, &batches, &mut positions);

        assert_eq!(positions, vec![(1, 0), (0, 1), (1, 1), (0, 0)]);
    }

    #[test]
    fn row_positions_that_tie_on_the_fixed_width_keys_sort_by_the_string_key() {
        let batches = [
            day_amount_name_batch(&[(1, 5, "pear"), (1, 5, "apple")]),
            day_amount_name_batch(&[(0, 9, "zebra"), (1, 5, "fig")]),
        ];
        let day_then_amount_then_name = [
            OrderBy::new(0, false, false),
            OrderBy::new(1, false, false),
            OrderBy::new(2, false, false),
        ];
        let mut positions = positions_of_two_batches_of_two_rows();

        sort_positions(&day_then_amount_then_name, &batches, &mut positions);

        assert_eq!(positions, vec![(1, 0), (0, 1), (1, 1), (0, 0)]);
    }

    #[test]
    fn sorted_stretches_merge_into_key_order_with_equal_rows_in_the_order_given() {
        let batches = [
            day_amount_name_batch(&[(1, 5, "apple"), (1, 5, "pear")]),
            day_amount_name_batch(&[(0, 9, "zebra"), (1, 5, "fig")]),
            day_amount_name_batch(&[(1, 5, "apple")]),
        ];
        let day_then_amount_then_name = [
            OrderBy::new(0, false, false),
            OrderBy::new(1, false, false),
            OrderBy::new(2, false, false),
        ];
        let mut positions = vec![(0, 0), (0, 1), (1, 0), (1, 1), (2, 0)];

        merge_sorted_positions(
            &day_then_amount_then_name,
            &batches,
            &mut positions,
            &[2, 2, 1],
        );

        assert_eq!(positions, vec![(1, 0), (0, 0), (2, 0), (1, 1), (0, 1)]);
    }

    fn name_then_day() -> [OrderBy; 2] {
        [OrderBy::new(2, false, false), OrderBy::new(0, false, false)]
    }

    #[test]
    fn row_positions_that_tie_on_a_short_string_key_sort_by_the_next_key() {
        let batches = [
            day_amount_name_batch(&[(5, 0, "ab"), (3, 0, "b")]),
            day_amount_name_batch(&[(1, 0, "ab"), (9, 0, "a")]),
        ];
        let mut positions = positions_of_two_batches_of_two_rows();

        sort_positions(&name_then_day(), &batches, &mut positions);

        assert_eq!(positions, vec![(1, 1), (1, 0), (0, 0), (0, 1)]);
    }

    #[test]
    fn a_string_sorts_before_the_same_string_followed_by_zero_bytes() {
        let batches = [
            day_amount_name_batch(&[(0, 0, "a\0"), (0, 0, "a")]),
            day_amount_name_batch(&[(0, 0, ""), (0, 0, "a\0\0")]),
        ];
        let mut positions = positions_of_two_batches_of_two_rows();

        sort_positions(&name_then_day(), &batches, &mut positions);

        assert_eq!(positions, vec![(1, 0), (0, 1), (0, 0), (1, 1)]);
    }

    #[test]
    fn long_strings_that_share_their_first_bytes_sort_by_the_rest_of_the_key() {
        let batches = [
            day_amount_name_batch(&[
                (2, 0, "same first bytes, last"),
                (1, 0, "same first bytes, first"),
            ]),
            day_amount_name_batch(&[(0, 0, "same first b"), (7, 0, "same first bytes, first")]),
        ];
        let mut positions = positions_of_two_batches_of_two_rows();

        sort_positions(&name_then_day(), &batches, &mut positions);

        assert_eq!(positions, vec![(1, 0), (0, 1), (1, 1), (0, 0)]);
    }

    #[test]
    fn short_strings_next_to_a_long_one_still_tie_break_on_the_next_key() {
        let batches = [
            day_amount_name_batch(&[(5, 0, "pear"), (1, 0, "a string of over twelve bytes")]),
            day_amount_name_batch(&[(2, 0, "pear"), (0, 0, "apple")]),
        ];
        let mut positions = positions_of_two_batches_of_two_rows();

        sort_positions(&name_then_day(), &batches, &mut positions);

        assert_eq!(positions, vec![(0, 1), (1, 1), (1, 0), (0, 0)]);
    }

    #[test]
    fn row_positions_sort_by_a_descending_string_key_of_short_and_long_values() {
        let batches = [
            day_amount_name_batch(&[(0, 0, "same first bytes, a"), (0, 0, "same first bytes, b")]),
            day_amount_name_batch(&[(0, 0, "same first b"), (0, 0, "zz")]),
        ];
        let descending_name = [OrderBy::new(2, true, false)];
        let mut positions = positions_of_two_batches_of_two_rows();

        sort_positions(&descending_name, &batches, &mut positions);

        assert_eq!(positions, vec![(1, 1), (0, 1), (0, 0), (1, 0)]);
    }

    #[test]
    fn a_key_after_two_strings_of_twelve_bytes_still_breaks_their_ties() {
        let names_and_amount_batch = |rows: &[(&str, &str, i64)]| {
            let schema = Arc::new(Schema::new(vec![
                Field::new("first_name", DataType::Utf8View, false),
                Field::new("last_name", DataType::Utf8View, false),
                Field::new("amount", DataType::Int64, false),
            ]));
            let columns: Vec<ArrayRef> = vec![
                Arc::new(StringViewArray::from_iter_values(
                    rows.iter().map(|row| row.0),
                )),
                Arc::new(StringViewArray::from_iter_values(
                    rows.iter().map(|row| row.1),
                )),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
            ];
            RecordBatch::try_new(schema, columns).unwrap()
        };
        let batches = [
            names_and_amount_batch(&[
                ("twelve bytes", "twelve bytes", 30),
                ("twelve bytes", "twelve bytes", -40),
            ]),
            names_and_amount_batch(&[
                ("twelve bytes", "twelve bytes", 0),
                ("twelve bytes", "eleven byte", 99),
            ]),
        ];
        let all_three_ascending = [
            OrderBy::new(0, false, false),
            OrderBy::new(1, false, false),
            OrderBy::new(2, false, false),
        ];
        let mut positions = positions_of_two_batches_of_two_rows();

        sort_positions(&all_three_ascending, &batches, &mut positions);

        assert_eq!(positions, vec![(1, 1), (0, 1), (1, 0), (0, 0)]);
    }

    #[test]
    fn a_batch_sorts_by_a_string_column_that_holds_offsets() {
        let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, false)]));
        let names: ArrayRef =
            Arc::new(arrow_array::StringArray::from(vec!["pear", "apple", "fig"]));
        let batch = RecordBatch::try_new(schema, vec![names]).unwrap();

        let sorted_rows = batch_sort_indices(&ascending_by_key(), &batch).unwrap();

        assert_eq!(sorted_rows, vec![1, 2, 0]);
    }

    #[test]
    fn ordering_by_a_struct_column_is_an_error_that_names_the_type() {
        let numbers: ArrayRef = Arc::new(Int64Array::from(vec![2, 1]));
        let pair_type = DataType::Struct(vec![Field::new("number", DataType::Int64, false)].into());
        let pairs: ArrayRef = Arc::new(arrow_array::StructArray::from(vec![(
            Arc::new(Field::new("number", DataType::Int64, false)),
            numbers,
        )]));
        let schema = Arc::new(Schema::new(vec![Field::new("pair", pair_type, false)]));
        let batch = RecordBatch::try_new(schema, vec![pairs]).unwrap();

        let result = batch_sort_indices(&ascending_by_key(), &batch);

        let message = result.unwrap_err().to_string();
        assert!(message.contains("cannot be ordered by a column of type Struct"));
    }

    #[test]
    fn row_positions_sort_by_negative_8_bit_and_16_bit_keys() {
        let narrow_numbers_batch = |rows: &[(i8, i16)]| {
            let schema = Arc::new(Schema::new(vec![
                Field::new("tiny", DataType::Int8, false),
                Field::new("small", DataType::Int16, false),
            ]));
            let columns: Vec<ArrayRef> = vec![
                Arc::new(arrow_array::Int8Array::from_iter_values(
                    rows.iter().map(|row| row.0),
                )),
                Arc::new(arrow_array::Int16Array::from_iter_values(
                    rows.iter().map(|row| row.1),
                )),
            ];
            RecordBatch::try_new(schema, columns).unwrap()
        };
        let batches = [
            narrow_numbers_batch(&[(-1, 5), (-128, 0)]),
            narrow_numbers_batch(&[(127, -3), (-1, -7)]),
        ];
        let tiny_then_descending_small =
            [OrderBy::new(0, false, false), OrderBy::new(1, true, false)];
        let mut positions = positions_of_two_batches_of_two_rows();

        sort_positions(&tiny_then_descending_small, &batches, &mut positions);

        assert_eq!(positions, vec![(0, 1), (0, 0), (1, 1), (1, 0)]);
    }

    #[test]
    fn row_positions_sort_by_a_single_descending_32_bit_key() {
        let batches = [
            day_amount_name_batch(&[(-3, 0, "a"), (7, 0, "b")]),
            day_amount_name_batch(&[(0, 0, "c"), (-9, 0, "d")]),
        ];
        let descending_day = [OrderBy::new(0, true, false)];
        let mut positions = positions_of_two_batches_of_two_rows();

        sort_positions(&descending_day, &batches, &mut positions);

        assert_eq!(positions, vec![(0, 1), (1, 0), (0, 0), (1, 1)]);
    }

    #[test]
    fn row_positions_sort_by_three_64_bit_keys_when_only_the_last_differs() {
        let numbers_batch = |rows: &[(i64, i64, i64)]| {
            let column = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
            let schema = Arc::new(Schema::new(vec![
                Field::new("first", DataType::Int64, false),
                Field::new("second", DataType::Int64, false),
                Field::new("third", DataType::Int64, false),
            ]));
            let columns = vec![
                column(rows.iter().map(|row| row.0).collect()),
                column(rows.iter().map(|row| row.1).collect()),
                column(rows.iter().map(|row| row.2).collect()),
            ];
            RecordBatch::try_new(schema, columns).unwrap()
        };
        let batches = [
            numbers_batch(&[(5, -1, 30), (5, -1, -40)]),
            numbers_batch(&[(5, -1, 0), (4, 9, 99)]),
        ];
        let all_three_ascending = [
            OrderBy::new(0, false, false),
            OrderBy::new(1, false, false),
            OrderBy::new(2, false, false),
        ];
        let mut positions = positions_of_two_batches_of_two_rows();

        sort_positions(&all_three_ascending, &batches, &mut positions);

        assert_eq!(positions, vec![(1, 1), (0, 1), (1, 0), (0, 0)]);
    }

    /// A batch of 64-bit integer columns, each given as its rows' values.
    fn integer_columns_batch(columns: &[&[i64]]) -> RecordBatch {
        let fields: Vec<Field> = (0..columns.len())
            .map(|column| Field::new(format!("column_{column}"), DataType::Int64, false))
            .collect();
        let arrays = columns
            .iter()
            .map(|values| Arc::new(Int64Array::from(values.to_vec())) as ArrayRef)
            .collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    /// The positions of the first `row_count` rows of one batch, in row order.
    fn positions_of_one_batch(row_count: u32) -> Vec<(u32, u32)> {
        (0..row_count).map(|row| (0, row)).collect()
    }

    #[test]
    fn two_thousand_shuffled_row_positions_sort_by_a_64_bit_key() {
        // Every number below 2,000 once, in a scattered order.
        let numbers: Vec<i64> = (0..2000).map(|row| row * 7919 % 2000).collect();
        let batches = [integer_columns_batch(&[&numbers])];
        let mut positions = positions_of_one_batch(2000);

        sort_positions(&[OrderBy::new(0, false, false)], &batches, &mut positions);

        let sorted_numbers: Vec<i64> = positions
            .iter()
            .map(|&(_, row)| numbers[row as usize])
            .collect();
        assert_eq!(sorted_numbers, (0..2000).collect::<Vec<i64>>());
    }

    #[test]
    fn stretches_of_seven_keys_that_differ_in_five_bytes_merge_with_equal_rows_in_the_order_given()
    {
        // 300 stretches that each hold the same seven numbers in order.
        let numbers: Vec<i64> = (0..300)
            .flat_map(|_| (1..=7).map(|number| number * 0x01_0101_0101))
            .collect();
        let batches = [integer_columns_batch(&[&numbers])];
        let mut positions = positions_of_one_batch(300 * 7);

        merge_sorted_positions(
            &[OrderBy::new(0, false, false)],
            &batches,
            &mut positions,
            &[7; 300],
        );

        let each_number_stretch_by_stretch: Vec<(u32, u32)> = (0..7)
            .flat_map(|number| (0..300).map(move |stretch| (0, stretch * 7 + number)))
            .collect();
        assert_eq!(positions, each_number_stretch_by_stretch);
    }

    #[test]
    fn row_positions_whose_keys_take_one_value_more_than_a_byte_holds_come_out_in_key_order() {
        // 256 numbers that differ in two bytes, over and over in a scattered
        // order, and a 257th in the last row.
        let mut numbers: Vec<i64> = (0..2999).map(|row| row * 7919 % 256 * 0x0101).collect();
        numbers.push(256 * 0x0101);
        let batches = [integer_columns_batch(&[&numbers])];
        let mut positions = positions_of_one_batch(3000);

        sort_positions(&[OrderBy::new(0, false, false)], &batches, &mut positions);

        let sorted_numbers: Vec<i64> = positions
            .iter()
            .map(|&(_, row)| numbers[row as usize])
            .collect();
        let mut expected = numbers.clone();
        expected.sort_unstable();
        assert_eq!(sorted_numbers, expected);
    }

    #[test]
    fn shuffled_row_positions_sort_by_two_keys_that_differ_in_nine_bytes() {
        // The first key differs in six bytes. The second differs in its fifth
        // byte and in its lowest two.
        let first_keys: Vec<i64> = (0..3000).map(|row| row % 50 * 0x0101_0101_0101).collect();
        let second_keys: Vec<i64> = (0..3000)
            .map(|row| ((row % 7) << 32) | (row * 7919 % 3000))
            .collect();
        let batches = [integer_columns_batch(&[&first_keys, &second_keys])];
        let both_ascending = [OrderBy::new(0, false, false), OrderBy::new(1, false, false)];
        let mut positions = positions_of_one_batch(3000);

        sort_positions(&both_ascending, &batches, &mut positions);

        let sorted_keys: Vec<(i64, i64)> = positions
            .iter()
            .map(|&(_, row)| (first_keys[row as usize], second_keys[row as usize]))
            .collect();
        let mut expected_keys: Vec<(i64, i64)> = first_keys.into_iter().zip(second_keys).collect();
        expected_keys.sort();
        assert_eq!(sorted_keys, expected_keys);
    }

    #[test]
    fn two_thousand_long_strings_that_start_the_same_sort_by_their_endings() {
        let names: Vec<String> = (0..2000)
            .map(|row| format!("a name that starts the same way {:04}", row * 7919 % 2000))
            .collect();
        let rows: Vec<(i32, i64, &str)> = names.iter().map(|name| (0, 0, name.as_str())).collect();
        let batches = [day_amount_name_batch(&rows)];
        let mut positions = positions_of_one_batch(2000);

        sort_positions(&[OrderBy::new(2, false, false)], &batches, &mut positions);

        let sorted_names: Vec<&String> = positions
            .iter()
            .map(|&(_, row)| &names[row as usize])
            .collect();
        let mut expected_names: Vec<&String> = names.iter().collect();
        expected_names.sort();
        assert_eq!(sorted_names, expected_names);
    }

    #[test]
    fn rows_that_tie_on_a_day_and_a_long_string_sort_by_the_key_after_the_string() {
        // Four days. Every name is longer than a packed key holds and is
        // held by two rows of the same day, with different amounts.
        let names: Vec<String> = (0..2000)
            .map(|row| format!("a name that starts the same way {:03}", row * 7919 % 1000))
            .collect();
        let rows: Vec<(i32, i64, &str)> = (0..2000)
            .map(|row| {
                (
                    (row % 4) as i32,
                    (row * 31 % 2000) as i64,
                    names[row].as_str(),
                )
            })
            .collect();
        let batches = [day_amount_name_batch(&rows)];
        let day_then_name_then_amount = [
            OrderBy::new(0, false, false),
            OrderBy::new(2, false, false),
            OrderBy::new(1, false, false),
        ];
        let mut positions = positions_of_one_batch(2000);

        sort_positions(&day_then_name_then_amount, &batches, &mut positions);

        let key_of = |&(day, amount, name): &(i32, i64, &str)| (day, name.to_string(), amount);
        let sorted_keys: Vec<(i32, String, i64)> = positions
            .iter()
            .map(|&(_, row)| key_of(&rows[row as usize]))
            .collect();
        let mut expected_keys: Vec<(i32, String, i64)> = rows.iter().map(key_of).collect();
        expected_keys.sort();
        assert_eq!(sorted_keys, expected_keys);
    }

    #[test]
    fn many_short_sorted_stretches_merge_with_equal_rows_in_the_order_given() {
        // 64 stretches that each hold the numbers 0 to 31.
        let numbers: Vec<i64> = (0..64).flat_map(|_| 0..32).collect();
        let batches = [integer_columns_batch(&[&numbers])];
        let mut positions = positions_of_one_batch(64 * 32);

        merge_sorted_positions(
            &[OrderBy::new(0, false, false)],
            &batches,
            &mut positions,
            &[32; 64],
        );

        let each_number_stretch_by_stretch: Vec<(u32, u32)> = (0..32)
            .flat_map(|number| (0..64).map(move |stretch| (0, stretch * 32 + number)))
            .collect();
        assert_eq!(positions, each_number_stretch_by_stretch);
    }

    #[test]
    fn a_long_sorted_stretch_merges_with_many_short_ones() {
        // One stretch of the 3,000 lowest even numbers, then 128 stretches
        // of 16 odd numbers each, whose numbers interleave.
        let even_numbers = (0..3000).map(|row| 2 * row);
        let odd_numbers =
            (0..128).flat_map(|stretch| (0..16).map(move |row| 2 * (stretch + 128 * row) + 1));
        let numbers: Vec<i64> = even_numbers.chain(odd_numbers).collect();
        let batches = [integer_columns_batch(&[&numbers])];
        let mut positions = positions_of_one_batch(numbers.len() as u32);
        let mut stretch_lengths = vec![3000];
        stretch_lengths.extend([16; 128]);

        merge_sorted_positions(
            &[OrderBy::new(0, false, false)],
            &batches,
            &mut positions,
            &stretch_lengths,
        );

        let merged_numbers: Vec<i64> = positions
            .iter()
            .map(|&(_, row)| numbers[row as usize])
            .collect();
        let mut expected_numbers = numbers.clone();
        expected_numbers.sort();
        assert_eq!(merged_numbers, expected_numbers);
    }

    #[test]
    fn row_positions_in_reverse_key_order_come_out_in_key_order() {
        // Every number from 1,999 down to 0, each held by four rows.
        let numbers: Vec<i64> = (0..8000).rev().map(|row| row / 4).collect();
        let batches = [integer_columns_batch(&[&numbers])];
        let mut positions = positions_of_one_batch(8000);

        sort_positions(&[OrderBy::new(0, false, false)], &batches, &mut positions);

        let sorted_numbers: Vec<i64> = positions
            .iter()
            .map(|&(_, row)| numbers[row as usize])
            .collect();
        let expected_numbers: Vec<i64> = (0..8000).map(|row| row / 4).collect();
        assert_eq!(sorted_numbers, expected_numbers);
    }

    #[test]
    fn long_runs_in_and_against_key_order_sort_with_the_scattered_rows_between_them() {
        // A run of even numbers going up, then scattered numbers, then a
        // run of odd numbers going down. Every number below 6,000 once.
        let rising_evens = (0..2000).map(|row| 2 * row);
        let scattered = (0..2000).map(|row| 4000 + row * 7919 % 2000);
        let falling_odds = (0..2000).rev().map(|row| 2 * row + 1);
        let numbers: Vec<i64> = rising_evens.chain(scattered).chain(falling_odds).collect();
        let batches = [integer_columns_batch(&[&numbers])];
        let mut positions = positions_of_one_batch(6000);

        sort_positions(&[OrderBy::new(0, false, false)], &batches, &mut positions);

        let sorted_numbers: Vec<i64> = positions
            .iter()
            .map(|&(_, row)| numbers[row as usize])
            .collect();
        assert_eq!(sorted_numbers, (0..6000).collect::<Vec<i64>>());
    }
}
