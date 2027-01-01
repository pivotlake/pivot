//! Parallel ORDER BY over a complete input stream.
//!
//! This operator is a pipeline breaker. Each worker sorts the record batches
//! it receives into runs, several batches to a run, and keeps batches that
//! already arrive in key order as runs without sorting them. Once input
//! ends, workers on each NUMA node merge their runs locally. A second k-way
//! merge combines the node results. On a single-node machine that second
//! level is an identity operation and copies no rows.
//!
//! A run is the packed sort keys of its rows, in key order, each naming its
//! row, or, where those keys do not say how the rows order, the rows
//! themselves in key order (see [`KeyedRun`]). The merge works on keys: it
//! cuts itself into tasks by key range, orders the keys of each range, and
//! copies the rows they name into the output (see [`KWayMergePlan`]). Tasks
//! run only on their selected NUMA node.

mod batch_sort;
mod k_way_merge;
mod key_columns;
mod keyed_merge;
mod keyed_run;
mod keys;

pub use k_way_merge::{KWayMergePlan, KWayMergeTask, LocatedBatch, MergeRun, MergedOutput};
pub use keyed_run::{KeyedRun, RunSorter, SortScratch, WidestKeyLayout};

use crate::api::OperatorBuildContext;
use crate::operations::{Built, BuiltUnary};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use crossbeam_deque::{Injector, Steal};

use crate::RECORD_BATCH_SIZE;
use crate::Topology;
use crate::arrays::TakerBatches;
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

use keyed_run::KeyedRows;
use keys::{KeyOrdering, PackedKeyPrefix, RunRow};

/// Returns a valid row order for one batch. The identity order is returned
/// when the batch already satisfies `order_by`.
pub fn batch_sort_indices(
    order_by: &[OrderBy],
    batch: &RecordBatch,
) -> Result<Vec<u32>, arrow_schema::ArrowError> {
    let batches = std::slice::from_ref(batch);
    let ordering = KeyOrdering::try_new(order_by, batches, batches)?;
    if ordering.chunk_arrives_sorted(batch.num_rows()) {
        return Ok((0..batch.num_rows() as u32).collect());
    }
    let positions: Vec<(u32, u32)> = (0..batch.num_rows() as u32).map(|row| (0, row)).collect();
    let positions = sort_row_positions(order_by, batches, &ordering, &positions);
    Ok(positions.into_iter().map(|(_, row)| row).collect())
}

/// The rows at `positions` of `batches`, each a batch and a row of it, from
/// lowest key to highest. `ordering` orders the rows of `batches` by
/// `order_by`.
fn sort_row_positions(
    order_by: &[OrderBy],
    batches: &[RecordBatch],
    ordering: &KeyOrdering,
    positions: &[(u32, u32)],
) -> Vec<(u32, u32)> {
    let packed_key_prefix = PackedKeyPrefix::try_new(order_by, batches);
    let column_bits = match &packed_key_prefix {
        Some(packed_key_prefix) => packed_key_prefix.plan_column_bits(positions),
        None => Vec::new(),
    };
    let (mut keyed_rows, packed_keys) =
        KeyedRows::pack(packed_key_prefix.as_ref(), positions, &column_bits, None);
    keyed_rows.sort(&packed_keys, ordering, &mut None);
    keyed_rows.list_positions()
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

/// Runs and ownership context produced by one worker during the consume phase.
pub(crate) struct WorkerRuns {
    runs: Vec<KeyedRun>,
    node_id: usize,
    local_worker_id: usize,
    allocator: Option<SlabAllocator>,
}

impl NormalizationBatches for WorkerRuns {
    fn visit_batches_mut(&mut self, visit: &mut dyn FnMut(&mut RecordBatch)) {
        for run in &mut self.runs {
            run.visit_batches_mut(visit);
        }
    }
}

/// Coordination shared by every worker participating in one ORDER BY.
struct SharedMergeState {
    order_by: Arc<[OrderBy]>,
    topology: Topology,
    node_gathers: Box<[GatherBarrier<WorkerRuns>]>,
    node_outputs: Box<[OnceLock<MergedOutput>]>,
    nodes_remaining: AtomicUsize,
    tasks_by_node: Box<[Injector<MergeTask>]>,
    sorted_output: OnceLock<MergedOutput>,
    merges_complete: AtomicBool,
    output_claimed: AtomicBool,
}

#[derive(Clone, Copy)]
enum MergeLevel {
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
        let runs = gathered_by_worker
            .into_iter()
            .flat_map(|worker| worker.runs)
            .map(|run| MergeRun::from_keyed_run(run, node_id))
            .collect();
        // A node's merge is run by the workers of that node. With more nodes
        // than one, its output is merged with the outputs of the others.
        let plan_merge = match self.topology.node_count {
            1 => KWayMergePlan::try_new,
            _ => KWayMergePlan::try_new_for_a_later_merge,
        };
        let plan = plan_merge(
            self.order_by.clone(),
            runs,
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
    widest_key_layout: Arc<WidestKeyLayout>,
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
        let widest_key_layout = Arc::new(WidestKeyLayout::new(order_by.len()));
        let shared = Arc::new(SharedMergeState {
            order_by: order_by.clone(),
            topology,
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
                    widest_key_layout: widest_key_layout.clone(),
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
            widest_key_layout,
            node_id,
            local_worker_id,
            outputter,
        } = factory;
        sorters.push(OrderByFactory {
            order_by,
            widest_key_layout,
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
            widest_key_layout: self.widest_key_layout,
            node_id: self.node_id,
            local_worker_id: self.local_worker_id,
            pending_batches: Vec::new(),
            pending_row_count: 0,
            open_run: Vec::new(),
            completed_runs: Vec::new(),
            allocator: None,
            sort_scratch: SortScratch::default(),
            outputter: self.outputter,
        }))
    }
}

/// How many rows a worker gathers before it sorts them into one run.
///
/// The merge cuts its output into chunks, and every cut takes a search in
/// every run. So the cost of planning the merge grows with the number of
/// runs, and a run per incoming batch makes planning take longer than
/// everything else in the sort. Sixteen batches to a run keep the keys of
/// one sort within a worker's cache.
const PENDING_RUN_ROWS: usize = 16 * RECORD_BATCH_SIZE;

/// Sorts the batches received by one worker into runs.
pub struct OrderBySorter<O = RunMerger> {
    order_by: Arc<[OrderBy]>,
    /// Shared by the workers of the sort, so that their runs come to one
    /// key layout.
    widest_key_layout: Arc<WidestKeyLayout>,
    node_id: usize,
    local_worker_id: usize,
    /// Batches that did not arrive in key order and are not sorted yet. They
    /// are sorted together into one run when they hold [`PENDING_RUN_ROWS`]
    /// rows, or when the input ends. All of them have the same schema.
    pending_batches: Vec<RecordBatch>,
    /// How many rows `pending_batches` hold.
    pending_row_count: usize,
    /// The batches that arrived in key order most recently, each continuing
    /// the one before it, kept apart so that the next such batch can
    /// continue them. Together they are one run.
    open_run: Vec<RecordBatch>,
    completed_runs: Vec<KeyedRun>,
    /// Ring memory for what the worker writes while it makes runs. Taken on
    /// first use, so a worker whose batches all arrive sorted holds none.
    allocator: Option<SlabAllocator>,
    /// The lists the worker's runs pack and order their keys in.
    sort_scratch: SortScratch,
    outputter: O,
}

impl<O> OrderBySorter<O> {
    /// Sorts the rows of the pending batches into one run and adds it to the
    /// worker's runs.
    fn sort_pending_into_run(&mut self) -> unary::Result<()> {
        if self.pending_batches.is_empty() {
            return Ok(());
        }
        let pending_batches =
            Arc::new(TakerBatches::new(std::mem::take(&mut self.pending_batches)));
        self.pending_row_count = 0;
        let allocator = self
            .allocator
            .get_or_insert_with(|| SlabAllocator::new(false));
        let mut run_sorter =
            RunSorter::try_new(&self.order_by, &pending_batches, &self.widest_key_layout)?;
        let all_rows = run_sorter.list_all_rows();
        self.completed_runs.push(run_sorter.sort_into_run(
            &all_rows,
            allocator,
            &mut self.sort_scratch,
        )?);
        Ok(())
    }

    /// Adds `batch`, whose rows are in key order, to the worker's runs: to
    /// the open run when it continues it, and as a new open run when it does
    /// not.
    fn append_batch_in_key_order(&mut self, batch: RecordBatch) -> unary::Result<()> {
        if !self.extends_open_run(&batch)? {
            self.close_open_run()?;
        }
        self.open_run.push(batch);
        Ok(())
    }

    /// Moves the open run to the worker's completed runs. Its rows stay in
    /// the batches they arrived in, and no key is packed.
    fn close_open_run(&mut self) -> unary::Result<()> {
        if self.open_run.is_empty() {
            return Ok(());
        }
        let batches = std::mem::take(&mut self.open_run);
        self.completed_runs
            .push(KeyedRun::try_from_sorted_batches(&self.order_by, batches)?);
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
        let Some(last_of_open_run) = self.open_run.last() else {
            return Ok(false);
        };
        let run_tail = std::slice::from_ref(last_of_open_run);
        let ordering = KeyOrdering::try_new(&self.order_by, run_tail, std::slice::from_ref(batch))?;
        let last_of_run = RunRow {
            chunk: 0,
            row: last_of_open_run.num_rows() - 1,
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
            return self.append_batch_in_key_order(batch);
        }
        // A run names its rows in batches that have the same columns.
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
        self.close_open_run()?;
        let group = WorkerRuns {
            runs: std::mem::take(&mut self.completed_runs),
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
        for (node_id, groups) in by_node.into_iter().enumerate() {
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
        worker_is_on_query: bool,
    ) -> unary::Result<OutputStatus> {
        // A worker that is not on the query leaves the tasks to the workers
        // that are, and waits here for the merges to complete.
        if worker_is_on_query && let Some(task) = self.shared.claim_task(self.node_id) {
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
            // will feed the queues, and the one that completes the output
            // wakes the workers that are not on the query and wait for it.
            return Ok(if worker_is_on_query {
                OutputStatus::Working
            } else {
                OutputStatus::Waiting
            });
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
    use super::keys::{KeyedRow, Packed};
    use super::*;
    use crate::memory::init_test_free_pool;
    use crate::operations::unary::test_utils::{CollectSender, run_consumers};
    use crate::waker::{WakerSet, WorkerWaker, init_waker_set, init_worker_waker};
    use crate::worker::WORKER_IDX;
    use arrow_array::{ArrayRef, Int64Array, StringViewArray};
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

    /// A row of a key, an amount and a note, of which the last two may be
    /// null.
    type NotedRow = (i64, Option<i64>, Option<String>);

    fn noted_batch(rows: &[NotedRow]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("amount", DataType::Int64, true),
            Field::new("note", DataType::Utf8View, true),
        ]));
        let keys = Int64Array::from_iter_values(rows.iter().map(|row| row.0));
        let amounts: Int64Array = rows.iter().map(|row| row.1).collect();
        let notes: StringViewArray = rows.iter().map(|row| row.2.as_deref()).collect();
        let columns: Vec<ArrayRef> = vec![Arc::new(keys), Arc::new(amounts), Arc::new(notes)];
        RecordBatch::try_new(schema, columns).unwrap()
    }

    fn read_noted_rows(batches: &[RecordBatch]) -> Vec<NotedRow> {
        batches
            .iter()
            .flat_map(|batch| {
                let keys: &Int64Array = batch.column(0).as_any().downcast_ref().unwrap();
                let amounts: &Int64Array = batch.column(1).as_any().downcast_ref().unwrap();
                let notes: &StringViewArray = batch.column(2).as_any().downcast_ref().unwrap();
                keys.iter()
                    .zip(amounts.iter())
                    .zip(notes.iter())
                    .map(|((key, amount), note)| (key.unwrap(), amount, note.map(str::to_string)))
                    .collect::<Vec<_>>()
            })
            .collect()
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
                done &= outputter
                    .output(&mut output, &mut test_io.io(), true)
                    .unwrap()
                    == OutputStatus::Done;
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
        let ordering = KeyOrdering::try_new(order_by, batches, batches).unwrap();
        let sorted = sort_row_positions(order_by, batches, &ordering, positions);
        positions.copy_from_slice(&sorted);
    }

    /// Orders `positions`, which are stretches of `stretch_lengths` rows
    /// that are each in key order already.
    fn merge_sorted_positions(
        order_by: &[OrderBy],
        batches: &[RecordBatch],
        positions: &mut [(u32, u32)],
        stretch_lengths: &[usize],
    ) {
        let ordering = KeyOrdering::try_new(order_by, batches, batches).unwrap();
        let packed_key_prefix = PackedKeyPrefix::try_new(order_by, batches).unwrap();
        let column_bits = packed_key_prefix.plan_column_bits(positions);
        let mut keyed_rows: Vec<KeyedRow<Packed<4>>> = Vec::new();
        let packed_keys = packed_key_prefix.pack_rows(&column_bits, positions, &mut keyed_rows);
        KeyedRow::merge_sorted_stretches(
            &mut keyed_rows,
            packed_keys.order_the_rows,
            stretch_lengths,
            &ordering,
            &mut Vec::new(),
        );
        for (position, keyed_row) in positions.iter_mut().zip(&keyed_rows) {
            *position = (keyed_row.chunk, keyed_row.row);
        }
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

    /// `values` in batches of 4,096, each made by `make_batch`.
    fn batches_of_4096<Row>(
        rows: &[Row],
        make_batch: impl Fn(&[Row]) -> RecordBatch,
    ) -> Vec<RecordBatch> {
        rows.chunks(4_096).map(make_batch).collect()
    }

    #[test]
    fn string_keys_of_runs_laid_out_differently_merge_into_key_order() {
        init_test_free_pool(64);
        let rows_of_worker = |worker: usize| -> Vec<(String, i64)> {
            (0..16_384usize)
                .map(|row| {
                    let name = match worker {
                        0 => ["a", "b", "c", "d"][row % 4].to_string(),
                        1 => ["air", "fob", "mail", "reg air"][row % 4].to_string(),
                        _ if row % 3 == 0 => "c".to_string(),
                        _ => format!("a shared start of a name {}", (row * 7919) % 1000),
                    };
                    (name, ((row * 7919 + worker * 13) % 100_000) as i64)
                })
                .collect()
        };
        let all_rows: Vec<Vec<(String, i64)>> = (0..3).map(rows_of_worker).collect();
        let worker_batches: Vec<Vec<RecordBatch>> = all_rows
            .iter()
            .map(|rows| {
                batches_of_4096(rows, |rows| {
                    let names: Vec<&str> = rows.iter().map(|(name, _)| name.as_str()).collect();
                    let keys: Vec<i64> = rows.iter().map(|&(_, key)| key).collect();
                    string_int_batch(&names, &keys)
                })
            })
            .collect();
        let name_ascending_then_key_descending =
            vec![OrderBy::new(0, false, true), OrderBy::new(1, true, true)];

        let output = run_consumers(
            consumers(name_ascending_then_key_descending, 3),
            worker_batches,
        );

        let mut expected: Vec<(String, i64)> = all_rows.into_iter().flatten().collect();
        expected.sort_by(|left, right| left.0.cmp(&right.0).then(right.1.cmp(&left.1)));
        let sorted: Vec<(String, i64)> = output
            .string_column(0)
            .into_iter()
            .zip(output.i64_column(1))
            .collect();
        assert!(sorted == expected);
    }

    #[test]
    fn nullable_keys_with_nulls_in_some_runs_merge_into_key_order() {
        init_test_free_pool(64);
        let rows_of_worker = |worker: usize| -> Vec<(Option<i64>, Option<i64>)> {
            (0..16_384usize)
                .map(|row| {
                    let first = ((row * 31 + worker) % 50) as i64 - 25;
                    let second = ((row * 7919 + worker * 13) % 100_000) as i64 - 50_000;
                    (
                        (worker == 0 || row % 7 != 0).then_some(first),
                        (worker != 2 || row % 5 != 0).then_some(second),
                    )
                })
                .collect()
        };
        let all_rows: Vec<Vec<(Option<i64>, Option<i64>)>> = (0..3).map(rows_of_worker).collect();
        let worker_batches: Vec<Vec<RecordBatch>> = all_rows
            .iter()
            .map(|rows| batches_of_4096(rows, nullable_int_pair_batch))
            .collect();
        let first_ascending_nulls_first = OrderBy::new(0, false, true);
        let second_descending_nulls_last = OrderBy::new(1, true, false);

        let output = run_consumers(
            consumers(
                vec![first_ascending_nulls_first, second_descending_nulls_last],
                3,
            ),
            worker_batches,
        );

        let mut expected: Vec<(Option<i64>, Option<i64>)> =
            all_rows.into_iter().flatten().collect();
        // `None` orders before every value. The second column wants its
        // values from high to low and its nulls after them.
        expected.sort_by(|left, right| {
            left.0.cmp(&right.0).then_with(|| match (left.1, right.1) {
                (Some(left_second), Some(right_second)) => right_second.cmp(&left_second),
                (left_second, right_second) => left_second.is_none().cmp(&right_second.is_none()),
            })
        });
        assert!(nullable_int_pairs(&output.items) == expected);
    }

    #[test]
    fn a_key_wider_than_a_packed_key_merges_into_key_order() {
        init_test_free_pool(64);
        let rows_of_worker = |worker: usize| -> Vec<[i64; 5]> {
            (0..16_384usize)
                .map(|row| {
                    [
                        (row % 3) as i64,
                        (row / 3 % 3) as i64,
                        (row / 9 % 3) as i64,
                        (row / 27 % 3) as i64,
                        ((row * 7919 + worker * 13) % 100_000) as i64,
                    ]
                })
                .collect()
        };
        let all_rows: Vec<Vec<[i64; 5]>> = (0..3).map(rows_of_worker).collect();
        let worker_batches: Vec<Vec<RecordBatch>> = all_rows
            .iter()
            .map(|rows| {
                batches_of_4096(rows, |rows| {
                    let columns: Vec<Vec<i64>> = (0..5)
                        .map(|column| rows.iter().map(|row| row[column]).collect())
                        .collect();
                    let columns: Vec<&[i64]> = columns.iter().map(Vec::as_slice).collect();
                    integer_columns_batch(&columns)
                })
            })
            .collect();
        let all_five_ascending: Vec<OrderBy> = (0..5)
            .map(|column| OrderBy::new(column, false, true))
            .collect();

        let output = run_consumers(consumers(all_five_ascending, 3), worker_batches);

        let mut expected: Vec<[i64; 5]> = all_rows.into_iter().flatten().collect();
        expected.sort_unstable();
        let columns: Vec<Vec<i64>> = (0..5).map(|column| output.i64_column(column)).collect();
        let sorted: Vec<[i64; 5]> = (0..expected.len())
            .map(|row| std::array::from_fn(|column| columns[column][row]))
            .collect();
        assert!(sorted == expected);
    }

    #[test]
    fn runs_whose_rows_are_kept_in_different_ways_merge_into_key_order() {
        init_test_free_pool(64);
        // Every row is a key, a value that is twice the key or null, and a
        // value that is the key plus seven. Worker 0's rows arrive shuffled
        // without nulls, worker 1's shuffled with nulls, worker 2's in key
        // order.
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("double", DataType::Int64, true),
            Field::new("plus_seven", DataType::Int64, false),
        ]));
        let is_null = |key: i64| key % 3 == 1 && key % 5 == 0;
        let batch_of_keys = |keys: &[i64]| {
            let doubles: Int64Array = keys
                .iter()
                .map(|&key| (!is_null(key)).then_some(key * 2))
                .collect();
            let plus_sevens: Vec<i64> = keys.iter().map(|&key| key + 7).collect();
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from(keys.to_vec())),
                Arc::new(doubles),
                Arc::new(Int64Array::from(plus_sevens)),
            ];
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        };
        let keys_of_worker = |worker: i64| -> Vec<i64> {
            (0..20_000i64)
                .map(|row| match worker {
                    2 => row * 3 + worker,
                    _ => (row * 7919) % 20_000 * 3 + worker,
                })
                .collect()
        };
        let worker_batches: Vec<Vec<RecordBatch>> = (0..3)
            .map(|worker| batches_of_4096(&keys_of_worker(worker), batch_of_keys))
            .collect();

        let output = run_consumers(consumers(ascending_by_key(), 3), worker_batches);

        let keys = output.i64_column(0);
        let doubles: Vec<Option<i64>> = output
            .items
            .iter()
            .flat_map(|batch| {
                let doubles = batch.column(1).as_any().downcast_ref::<Int64Array>();
                doubles.unwrap().iter().collect::<Vec<_>>()
            })
            .collect();
        let expected_doubles: Vec<Option<i64>> = (0..60_000i64)
            .map(|key| (!is_null(key)).then_some(key * 2))
            .collect();
        assert_eq!(keys, (0..60_000).collect::<Vec<i64>>());
        assert_eq!(doubles, expected_doubles);
        assert_eq!(output.i64_column(2), (7..60_007).collect::<Vec<i64>>());
    }

    #[test]
    fn rows_too_wide_for_one_buffer_of_a_batch_come_out_in_key_order() {
        init_test_free_pool(64);
        // A key and 32 more columns of 8 bytes: 8,192 rows of them take a
        // whole buffer.
        let keys: Vec<i64> = (0..8192).map(|row| row * 7919 % 8192).collect();
        let columns: Vec<&[i64]> = vec![keys.as_slice(); 33];
        let worker_batches = vec![
            vec![integer_columns_batch(&columns)],
            vec![integer_columns_batch(&columns)],
        ];

        let output = run_consumers(consumers(ascending_by_key(), 2), worker_batches);

        let every_key_twice: Vec<i64> = (0..8192).flat_map(|key| [key, key]).collect();
        assert_eq!(output.i64_column(0), every_key_twice);
        assert_eq!(output.i64_column(32), every_key_twice);
    }

    #[test]
    fn nulls_in_columns_beside_the_sort_key_stay_with_their_rows() {
        init_test_free_pool(16);
        let long_note = "a note longer than a view holds".to_string();
        let rows_of_workers = [
            vec![
                (5, None, Some("e".to_string())),
                (1, Some(10), None),
                (3, None, Some(long_note.clone())),
            ],
            vec![
                (4, Some(40), None),
                (2, None, None),
                (6, Some(60), Some(long_note)),
            ],
        ];
        let worker_batches = rows_of_workers
            .iter()
            .map(|rows| vec![noted_batch(rows)])
            .collect();

        let output = run_consumers(consumers(ascending_by_key(), 2), worker_batches);

        let mut sorted_rows = rows_of_workers.concat();
        sorted_rows.sort();
        assert_eq!(read_noted_rows(&output.items), sorted_rows);
    }

    #[test]
    fn a_null_that_first_arrives_after_a_run_was_made_stays_with_its_row() {
        init_test_free_pool(64);
        // The worker makes one run of its first 131,072 rows, which hold no
        // null, and one of the rest, whose last row holds two.
        let row_count = 140_000;
        let mut rows: Vec<NotedRow> = (0..row_count)
            .map(|row| {
                (
                    row * 7919 % row_count,
                    Some(row),
                    Some(format!("note {row}")),
                )
            })
            .collect();
        let last_row = rows.last_mut().unwrap();
        (last_row.1, last_row.2) = (None, None);
        let batches = rows.chunks(8_192).map(noted_batch).collect();

        let output = run_consumers(consumers(ascending_by_key(), 1), vec![batches]);

        rows.sort();
        assert!(read_noted_rows(&output.items) == rows);
    }

    /// A row of a name and a score.
    type ScoredName = (String, i64);

    /// Sorts 140,000 rows of one worker by name and then by highest score,
    /// and returns them as they came out and as they should have. The
    /// worker makes one run of its first 131,072 rows and one of the rest.
    /// The names fit a packed key, but for the two at `long_name_rows`,
    /// which differ after the bytes a key holds. The rows of a name take
    /// `score_count` scores in turn.
    fn sort_names_with_long_ones_at(
        long_name_rows: [usize; 2],
        score_count: i64,
    ) -> (Vec<ScoredName>, Vec<ScoredName>) {
        let row_count = 140_000;
        let mut rows: Vec<ScoredName> = (0..row_count)
            .map(|row| (format!("name {}", row * 7919 % 50), row * 31 % score_count))
            .collect();
        rows[long_name_rows[0]].0 = "a name too long for a key".to_string();
        rows[long_name_rows[1]].0 = "a name too long, again".to_string();
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8View, false),
            Field::new("score", DataType::Int64, false),
            Field::new("arrival", DataType::Int64, false),
        ]));
        let batches: Vec<RecordBatch> = rows
            .chunks(8_192)
            .map(|rows| {
                let names = StringViewArray::from_iter_values(rows.iter().map(|row| &row.0));
                let scores = Int64Array::from_iter_values(rows.iter().map(|row| row.1));
                let arrivals = Int64Array::from_iter_values(0..rows.len() as i64);
                let columns: Vec<ArrayRef> =
                    vec![Arc::new(names), Arc::new(scores), Arc::new(arrivals)];
                RecordBatch::try_new(schema.clone(), columns).unwrap()
            })
            .collect();
        let by_name_then_highest_score =
            vec![OrderBy::new(0, false, true), OrderBy::new(1, true, true)];

        let output = run_consumers(consumers(by_name_then_highest_score, 1), vec![batches]);

        let sorted_rows: Vec<ScoredName> = output
            .items
            .iter()
            .flat_map(|batch| {
                let names: &StringViewArray = batch.column(0).as_any().downcast_ref().unwrap();
                let scores: &Int64Array = batch.column(1).as_any().downcast_ref().unwrap();
                (0..batch.num_rows())
                    .map(|row| (names.value(row).to_string(), scores.value(row)))
                    .collect::<Vec<_>>()
            })
            .collect();
        rows.sort_by(|left, right| left.0.cmp(&right.0).then(right.1.cmp(&left.1)));
        (sorted_rows, rows)
    }

    #[test]
    fn a_run_of_short_names_merges_with_a_later_run_that_holds_names_too_long_for_a_key() {
        init_test_free_pool(64);

        let (sorted_rows, rows_in_order) = sort_names_with_long_ones_at([139_998, 139_999], 1_000);

        assert!(sorted_rows == rows_in_order);
    }

    #[test]
    fn a_run_that_holds_names_too_long_for_a_key_merges_with_a_later_run_of_short_names() {
        init_test_free_pool(64);
        let more_scores_than_rows = 100_003;

        let (sorted_rows, rows_in_order) =
            sort_names_with_long_ones_at([0, 1], more_scores_than_rows);

        assert!(sorted_rows == rows_in_order);
    }

    #[test]
    fn rows_with_the_same_name_and_score_merge_from_a_run_with_long_names_and_one_without() {
        init_test_free_pool(64);

        let (sorted_rows, rows_in_order) = sort_names_with_long_ones_at([0, 1], 1_000);

        assert!(sorted_rows == rows_in_order);
    }

    #[test]
    fn rows_with_equal_keys_in_runs_with_and_without_stored_keys_come_out_once() {
        init_test_free_pool(64);
        // Few tags that repeat, and one longer than a packed key holds in
        // the rows of two workers: their runs store no keys, and those of
        // the others do.
        let mut next_id = 0;
        let worker_batches: Vec<Vec<RecordBatch>> = (0..8)
            .map(|worker| {
                (0..4)
                    .map(|_| {
                        let ids: Vec<i64> = (next_id..next_id + 2_000 + 700 * worker).collect();
                        next_id += ids.len() as i64;
                        let tag_of = |id: &i64| match worker % 4 == 0 && id % 5_000 == 0 {
                            true => "DELIVER NOW!!",
                            false => ["AIR", "DELIVER NOW!", "TRUCK"][(id * 7919 % 3) as usize],
                        };
                        let tags: Vec<&str> = ids.iter().map(tag_of).collect();
                        string_int_batch(&tags, &ids)
                    })
                    .collect()
            })
            .collect();

        let output = run_consumers(consumers(ascending_by_key(), 8), worker_batches);

        let mut ids = output.i64_column(1);
        ids.sort();
        assert!(ids == (0..next_id).collect::<Vec<i64>>());
    }

    #[test]
    fn key_columns_declared_nullable_by_one_worker_only_come_out_whole() {
        init_test_free_pool(64);
        let batch_of = |ids: std::ops::Range<i64>, nullable: bool| {
            let fields =
                ["a", "b", "c", "id"].map(|name| Field::new(name, DataType::Int64, nullable));
            let columns = [3, 5, 7, i64::MAX].map(|modulus| {
                Arc::new(Int64Array::from_iter_values(
                    ids.clone().map(|id| id % modulus),
                )) as ArrayRef
            });
            RecordBatch::try_new(Arc::new(Schema::new(fields.to_vec())), columns.to_vec()).unwrap()
        };
        let worker_batches = vec![
            vec![batch_of(0..100, true)],
            vec![batch_of(100..200, false)],
        ];
        let by_every_column = (0..4)
            .map(|column| OrderBy::new(column, false, true))
            .collect();

        let output = run_consumers(consumers(by_every_column, 2), worker_batches);

        let mut ids = output.i64_column(3);
        ids.sort();
        assert_eq!(ids, (0..200).collect::<Vec<i64>>());
    }

    #[test]
    fn a_sort_key_that_names_a_column_twice_orders_rows_when_a_later_run_holds_a_null() {
        init_test_free_pool(64);
        // Values over the whole range of 64 bits: the four entries of the
        // sort key fill a packed key, with no room for a null flag. The
        // worker makes one run of its first 131,072 rows, which hold no
        // null, and one of the rest, whose last row holds one.
        let row_count = 140_000i64;
        let spread = i64::MAX / (row_count / 2);
        let mut rows: Vec<[Option<i64>; 3]> = (0..row_count)
            .map(|row| {
                [
                    Some((row * 7919 % row_count - row_count / 2) * spread),
                    Some((row - row_count / 2) * spread),
                    Some((row * 31 % row_count - row_count / 2) * spread),
                ]
            })
            .collect();
        rows[row_count as usize - 1][0] = None;
        let schema = Arc::new(Schema::new(vec![
            Field::new("first", DataType::Int64, true),
            Field::new("second", DataType::Int64, true),
            Field::new("third", DataType::Int64, true),
        ]));
        let batches: Vec<RecordBatch> = rows
            .chunks(8_192)
            .map(|rows| {
                let columns: Vec<ArrayRef> = (0..3)
                    .map(|column| {
                        let values: Int64Array = rows.iter().map(|row| row[column]).collect();
                        Arc::new(values) as ArrayRef
                    })
                    .collect();
                RecordBatch::try_new(schema.clone(), columns).unwrap()
            })
            .collect();
        let first_named_twice: Vec<OrderBy> = [0, 1, 2, 0]
            .into_iter()
            .map(|column| OrderBy::new(column, false, true))
            .collect();

        let output = run_consumers(consumers(first_named_twice, 1), vec![batches]);

        let sorted_rows: Vec<[Option<i64>; 3]> = output
            .items
            .iter()
            .flat_map(|batch| {
                let columns: Vec<&Int64Array> = (0..3)
                    .map(|column| batch.column(column).as_any().downcast_ref().unwrap())
                    .collect();
                let values: Vec<Vec<Option<i64>>> = columns
                    .iter()
                    .map(|column| column.iter().collect())
                    .collect();
                (0..batch.num_rows())
                    .map(|row| std::array::from_fn(|column| values[column][row]))
                    .collect::<Vec<_>>()
            })
            .collect();
        rows.sort();
        assert!(sorted_rows == rows);
    }

    #[test]
    fn a_worker_whose_batches_arrive_sorted_merges_with_one_whose_batches_do_not() {
        init_test_free_pool(64);
        let sorted_keys: Vec<i64> = (0..20_000).map(|row| row * 3).collect();
        let shuffled_keys: Vec<i64> = (0..20_000)
            .map(|row| (row * 7919) % 20_000 * 3 + 1)
            .collect();
        let worker_batches = vec![
            sorted_keys.chunks(4_096).map(int_batch).collect(),
            shuffled_keys.chunks(4_096).map(int_batch).collect(),
        ];

        let output = run_consumers(consumers(ascending_by_key(), 2), worker_batches);

        let mut expected = [sorted_keys, shuffled_keys].concat();
        expected.sort_unstable();
        assert_eq!(output.i64_column(0), expected);
    }
}
