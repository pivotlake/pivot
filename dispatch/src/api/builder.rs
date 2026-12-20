use crate::Identifier;
use crate::api::BuildContext;
use crate::data_flow::DataFlow;
use crate::memory::Evict;
use crate::operations::Operator;
use crate::stats::{CpuAndIoCounters, DataFlowLiveStats};
use ahash::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, mpsc};
use thiserror::Error;

static ID: LazyLock<AtomicUsize> = LazyLock::new(|| AtomicUsize::new(0));

/// Allocate the id of a dataflow about to be launched. Ids grow with launch
/// order, so of two dataflows the one launched first holds the smaller id.
pub(crate) fn allocate_dataflow_id() -> Identifier {
    ID.fetch_add(1, Ordering::Relaxed)
}

#[derive(Error, Debug)]
pub enum Error {
    #[error("{0}")]
    PanicOnBuild(String),
}

type Result<T, E = Error> = std::result::Result<T, E>;

/// A build-time operator graph assembled by factories on a worker thread.
///
/// `output` identifies the leaf to which ordinary unary stages append. Disconnected
/// side graphs can be merged without changing that output, allowing one dataflow to
/// contain multiple roots while preserving the fluent pipeline's primary result path.
pub struct OperatorGraphBuilder {
    /// The operators, which edges, roots and gates name by the index the
    /// [`BuildContext`] allocated for each. They are added in the order
    /// their indices were allocated, so they hold consecutive indices from
    /// `first_operator_idx` on, and in the finished graph, which starts at
    /// index 0, each one sits at its index.
    operators: Vec<Box<dyn Operator>>,
    first_operator_idx: Identifier,
    /// One entry per operator: the evictor it registered while being built,
    /// or `None` for an operator that keeps no ring slots of its own.
    evictors: Vec<Option<Box<dyn Evict>>>,
    edges: Vec<(Identifier, Identifier)>,
    roots: Vec<Identifier>,
    gates: HashMap<Identifier, Vec<Arc<AtomicBool>>>,
    /// Nodes whose publisher is built later, grouped by a tag both sides agree
    /// on. A node registers itself here when the stage feeding it lives in a
    /// graph that doesn't exist yet, and
    /// [`with_producer_side_graph`](Self::with_producer_side_graph) wires them
    /// up once it does.
    awaiting_input: HashMap<usize, Vec<Identifier>>,
    /// Pairs of an operator and the operator that uses its result without
    /// reading it as input (see
    /// [`with_side_input_graph`](Self::with_side_input_graph)). The dataflow
    /// does not schedule by them; they only describe the graph to a query's
    /// live stats.
    side_inputs: Vec<(Identifier, Identifier)>,
    output: Identifier,
}

impl OperatorGraphBuilder {
    /// Start a graph with one root, which is also its designated output.
    /// `operator_idx` is the index the [`BuildContext`] allocated for the
    /// operator, and `evictor` is what the operator's build returned
    /// alongside it, if anything (see [`Built`](crate::operations::Built)).
    pub fn root(
        operator_idx: Identifier,
        operator: Box<dyn Operator>,
        evictor: Option<Box<dyn Evict>>,
    ) -> Self {
        Self {
            operators: vec![operator],
            first_operator_idx: operator_idx,
            evictors: vec![evictor],
            edges: Vec::new(),
            roots: vec![operator_idx],
            gates: HashMap::default(),
            awaiting_input: HashMap::default(),
            side_inputs: Vec::new(),
            output: operator_idx,
        }
    }

    /// Append an operator to the graph's designated output path, under the
    /// index the [`BuildContext`] allocated for it and with the evictor its
    /// build returned alongside it, if any.
    pub fn with(
        mut self,
        operator_idx: Identifier,
        operator: Box<dyn Operator>,
        evictor: Option<Box<dyn Evict>>,
    ) -> Self {
        assert_eq!(
            operator_idx,
            self.first_operator_idx + self.operators.len(),
            "an operator is added right after the ones built before it"
        );
        self.edges.push((self.output, operator_idx));
        self.operators.push(operator);
        self.evictors.push(evictor);
        self.output = operator_idx;
        self
    }

    /// Prevent every current root from running until `gate` is published.
    ///
    /// Gates compose: when a graph is used as the input to nested joins, a root
    /// runs only after all gates attached to it have opened.
    pub fn gated_by(mut self, gate: Arc<AtomicBool>) -> Self {
        for &root in &self.roots {
            self.gates.entry(root).or_default().push(gate.clone());
        }
        self
    }

    /// Mark this graph's output as waiting for a publisher that some ancestor
    /// will supply, identified by `tag`.
    pub fn awaiting_input(mut self, tag: usize) -> Self {
        self.awaiting_input
            .entry(tag)
            .or_default()
            .push(self.output);
        self
    }

    /// Merge a disconnected side graph while preserving this graph's output
    /// path. Both graphs name their operators by indices one [`BuildContext`]
    /// allocated, so the side graph's edges, roots and gates hold in the
    /// merged graph as they are.
    pub fn with_side_graph(mut self, mut side: Self) -> Self {
        assert_eq!(
            side.first_operator_idx,
            self.first_operator_idx + self.operators.len(),
            "a side graph is built right after the graph it is merged into"
        );
        self.operators.append(&mut side.operators);
        self.evictors.append(&mut side.evictors);
        self.edges.extend(side.edges);
        self.roots.extend(side.roots);
        self.gates.extend(side.gates);
        for (tag, nodes) in side.awaiting_input {
            self.awaiting_input.entry(tag).or_default().extend(nodes);
        }
        self.side_inputs.append(&mut side.side_inputs);
        self
    }

    /// Merge a side graph whose result operator `user_idx` of this graph
    /// uses without reading it as input, as a join's probe uses its build
    /// side. The dataflow runs the two as disconnected graphs, exactly as
    /// after [`with_side_graph`](Self::with_side_graph); that `user_idx`
    /// uses the side graph's output is kept only to describe the graph to a
    /// query's live stats.
    pub fn with_side_input_graph(self, side: Self, user_idx: Identifier) -> Self {
        let side_output = side.output;
        let mut merged = self.with_side_graph(side);
        merged.side_inputs.push((side_output, user_idx));
        merged
    }

    /// Merge a side graph whose output feeds every node registered under `tag`
    /// by [`awaiting_input`](Self::awaiting_input).
    ///
    /// Unlike [`with_side_graph`](Self::with_side_graph) the two halves end up
    /// connected, so the scheduler treats the merged side as upstream of those
    /// nodes: it runs them before making more of its output, and holds their
    /// finish until it has finished.
    pub fn with_producer_side_graph(self, side: Self, tag: usize) -> Self {
        let producer = side.output;
        let mut merged = self.with_side_graph(side);
        let subscribers = merged.awaiting_input.remove(&tag).unwrap_or_default();
        merged
            .edges
            .extend(subscribers.into_iter().map(|node| (producer, node)));
        merged
    }

    /// Merge a side graph whose output feeds this graph's output node.
    ///
    /// The two halves end up connected, as with
    /// [`with_producer_side_graph`](Self::with_producer_side_graph), but the
    /// subscriber is this graph's own output rather than nodes registered
    /// under a tag. The output node then converges several inputs, and the
    /// scheduler holds its finish until every one of them has finished.
    pub fn with_input_side_graph(self, side: Self) -> Self {
        let producer = side.output;
        let subscriber = self.output;
        let mut merged = self.with_side_graph(side);
        merged.edges.push((producer, subscriber));
        merged
    }

    /// Convert this build-time graph into an executable `DataFlow` with the id
    /// the build was started under (see [`BuildContext::dataflow_id`]).
    pub fn into_data_flow(
        self,
        id: Identifier,
        cancelled: Arc<AtomicBool>,
        err_tx: mpsc::Sender<crate::data_flow::Error>,
        stats_tx: mpsc::Sender<CpuAndIoCounters>,
        collect_stats: bool,
    ) -> DataFlow {
        DataFlow::new(
            id,
            cancelled,
            err_tx,
            self.operators,
            self.evictors,
            self.edges,
            self.gates,
            stats_tx,
            collect_stats,
        )
    }
}

/// A factory + output sender pair, ready to be sent to a worker thread.
///
/// Created by [`RecordBatchOperatorSpec::collect`](super::record_batch_operator::RecordBatchOperatorSpec::collect),
/// one per worker. The worker calls [`build`](DataFlowBuilder::build) to produce a `DataFlow`,
/// which triggers the recursive factory build chain on the worker thread.
pub struct DataFlowBuilder {
    /// The id of the dataflow this builds, the same on every worker it is
    /// launched on (see [`allocate_dataflow_id`]).
    dataflow_id: Identifier,
    /// A flag shared across all workers (and the DataFlowHandle) on whether to cancel this query
    cancelled: Arc<AtomicBool>,
    /// A sender for errors that may occur during running
    err_tx: mpsc::Sender<crate::data_flow::Error>,
    /// Where this worker's stats tally is shipped (used only when `collect_stats`)
    stats_tx: mpsc::Sender<CpuAndIoCounters>,
    /// Whether the query opted into per-dataflow stats collection
    collect_stats: bool,
    /// Whether this dataflow is profiled: it runs exclusively (the worker pauses
    /// other dataflows) while a `perf` capture is in progress. Set when the
    /// launching dispatcher was marked (see [`with_profiling`](Self::with_profiling)).
    #[cfg(feature = "perf")]
    profiled: bool,
    /// Whether the dataflow reads from a client outside the pool (see
    /// [`DataFlowDispatcher::for_client_fed_dataflow`](crate::DataFlowDispatcher::for_client_fed_dataflow)).
    is_fed_by_client: bool,
    /// The live stats of this dataflow, which every worker's builder of it
    /// is given a clone of. `None` when the query did not subscribe.
    live_stats: Option<DataFlowLiveStats>,
    /// Builds the per-worker operator graph.
    build: Box<dyn FnOnce(&mut BuildContext) -> OperatorGraphBuilder + Send>,
}

impl DataFlowBuilder {
    pub(crate) fn new(
        dataflow_id: Identifier,
        build: Box<dyn FnOnce(&mut BuildContext) -> OperatorGraphBuilder + Send>,
        cancelled: Arc<AtomicBool>,
        err_tx: mpsc::Sender<crate::data_flow::Error>,
        stats_tx: mpsc::Sender<CpuAndIoCounters>,
        collect_stats: bool,
    ) -> Self {
        Self {
            dataflow_id,
            cancelled,
            err_tx,
            stats_tx,
            collect_stats,
            #[cfg(feature = "perf")]
            profiled: false,
            is_fed_by_client: false,
            live_stats: None,
            build,
        }
    }

    /// The id of the dataflow this builds.
    pub(crate) fn id(&self) -> Identifier {
        self.dataflow_id
    }

    /// Mark whether the dataflow this builds reads from a client outside
    /// the pool.
    pub(crate) fn with_client_feeding(mut self, is_fed_by_client: bool) -> Self {
        self.is_fed_by_client = is_fed_by_client;
        self
    }

    /// Whether the dataflow this builds reads from a client outside the
    /// pool.
    pub(crate) fn is_fed_by_client(&self) -> bool {
        self.is_fed_by_client
    }

    /// Whether the dataflow this builds was cancelled before it was built.
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }

    /// Have the dataflow this builds send its live stats. Every worker's
    /// builder of one launched dataflow is given a clone of the same
    /// `live_stats`, so the first of them to build sends the description of
    /// the dataflow's operators and the others send only their stats.
    pub(crate) fn with_live_stats(mut self, live_stats: DataFlowLiveStats) -> Self {
        self.live_stats = Some(live_stats);
        self
    }

    /// Mark this builder's dataflow profiled, so it runs exclusively while a
    /// `perf` capture is in progress.
    #[cfg(feature = "perf")]
    pub fn with_profiling(mut self, profiled: bool) -> Self {
        self.profiled = profiled;
        self
    }

    /// Build the full operator graph and convert it into an executable `DataFlow`.
    /// Called on the worker thread.
    pub fn build(self) -> Result<DataFlow> {
        let dataflow_id = self.dataflow_id;
        let context = BuildContext::new(dataflow_id);
        let mut context = match &self.live_stats {
            Some(live_stats) => context.with_live_stats(live_stats.clone()),
            None => context,
        };
        let (graph, side_inputs) = match catch_unwind(AssertUnwindSafe(|| {
            let graph = (self.build)(&mut context);
            // The dataflow finds an operator by its position, and everything
            // built names it by its allocated index.
            assert_eq!(
                (graph.first_operator_idx, graph.operators.len()),
                (0, context.count_allocated_operators()),
                "the graph holds every operator an index was allocated for"
            );
            graph
        })) {
            Ok(mut graph) => {
                let side_inputs = std::mem::take(&mut graph.side_inputs);
                (graph, side_inputs)
            }
            Err(e) => {
                let msg = e
                    .downcast_ref::<String>()
                    .map(|s| s.as_str())
                    .or_else(|| e.downcast_ref::<&str>().copied())
                    .unwrap_or("unknown panic");
                // A build failure must fail the whole query the way a runtime
                // failure does (see `DataFlow::bail_and_cancel`): peers that
                // built their piece of the graph hold output senders until the
                // query is cancelled, and the collector blocks until every
                // sender drops, so swallowing the error here hangs the caller.
                if self
                    .err_tx
                    .send(crate::data_flow::Error::Panic(msg.to_string()))
                    .is_err()
                {
                    tracing::warn!("Unable to send build error...");
                }
                self.cancelled.store(true, Ordering::Relaxed);
                crate::waker::waker_set().notify_all();
                return Err(Error::PanicOnBuild(msg.to_string()));
            }
        };

        let data_flow = graph.into_data_flow(
            dataflow_id,
            self.cancelled,
            self.err_tx,
            self.stats_tx,
            self.collect_stats,
        );
        #[cfg(feature = "perf")]
        let data_flow = data_flow.with_profiling(self.profiled);
        Ok(match self.live_stats {
            Some(live_stats) => data_flow.with_live_stats(
                live_stats,
                &side_inputs,
                &context.take_plan_node_ids(),
                context.take_rows_sent_counters(),
            ),
            None => data_flow,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_flow::WorkStatus;
    use crate::io::{FsWriteRequest, HttpUploadRequest, OperatorIO};
    use crate::operations::{FinishStatus, Result};

    /// Stand-in for a real operator: these tests only assert on the shape of the
    /// graph the builder produces, never run it.
    struct InertOperator;

    impl Operator for InertOperator {
        fn run_cpu_work(&mut self, _io: &mut OperatorIO) -> Result<WorkStatus> {
            Ok(WorkStatus::Pending)
        }
        fn process_fs_write_response(&mut self, _request: FsWriteRequest) -> Result<()> {
            Ok(())
        }
        fn process_http_upload_response(&mut self, _request: HttpUploadRequest) -> Result<()> {
            Ok(())
        }
        fn try_finish(&mut self) -> Result<FinishStatus> {
            Ok(FinishStatus::Done)
        }
    }

    fn root(operator_idx: Identifier) -> OperatorGraphBuilder {
        OperatorGraphBuilder::root(operator_idx, Box::new(InertOperator), None)
    }

    #[test]
    fn nested_join_gates_all_probe_roots_but_not_its_build_root() {
        let inner_gate = Arc::new(AtomicBool::new(false));
        let outer_gate = Arc::new(AtomicBool::new(false));

        let inner_join = root(0)
            .gated_by(inner_gate.clone())
            .with(1, Box::new(InertOperator), None)
            .with_side_graph(root(2));
        let graph = inner_join
            .gated_by(outer_gate.clone())
            .with(3, Box::new(InertOperator), None)
            .with_side_graph(root(4));

        assert_eq!(graph.roots, vec![0, 2, 4]);
        let probe_gates = &graph.gates[&0];
        assert_eq!(probe_gates.len(), 2);
        assert!(Arc::ptr_eq(&probe_gates[0], &inner_gate));
        assert!(Arc::ptr_eq(&probe_gates[1], &outer_gate));
        assert!(Arc::ptr_eq(&graph.gates[&2][0], &outer_gate));
        assert!(!graph.gates.contains_key(&4));
    }
}
