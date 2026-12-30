//! Scratch state shared by the factories building one worker's operator graph.

use crate::Identifier;
use crate::memory::QueryScratchBlock;
use crate::operations::channels::Sender;
use crate::operations::channels::row_counting::RowCountingSender;
use crate::stats::{CustomStatSender, DataFlowLiveStats};
use ahash::HashMap;
use arrow_array::RecordBatch;
use crossbeam_deque::Worker;
use std::any::TypeId;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

/// State that outlives a single factory's `build` but not the graph build as a
/// whole, passed down the recursive build chain.
///
/// A chain is built by calls that hand values *downstream only*: a stage creates
/// the channel it reads from and passes the sending end to the chain below it. A
/// CTE needs the reverse. Each of its scan sites creates the channel it will
/// read from, and the chain that produces the CTE's rows, built once by an
/// ancestor of every site, needs all of their sending ends together. Sites leave
/// them here on the way past, and the ancestor collects them.
///
/// Created on the worker thread and dropped when the build ends, so it can hold
/// the `Rc`-shared sending end of a work-stealing channel: neither `Send`, nor
/// creatable before the build.
///
/// It also carries the id of the dataflow being built. The id is decided before
/// any operator is constructed, so an operator that has to register itself with
/// per-worker state (for example to be found again by dataflow) can do so while
/// it is being built, instead of waiting for the finished `DataFlow` to tell it.
///
/// And it numbers the operators: each one's index in the dataflow is
/// allocated here just before the operator is built (see
/// [`create_next_operator_context`](Self::create_next_operator_context)), so
/// the operator can be constructed knowing it.
///
/// For a query with live stats it also notes which node of the query's plan
/// each operator was created for, which the factory creating the operator
/// says as it asks for the operator's index.
pub struct BuildContext {
    dataflow_id: Identifier,
    cte_senders: HashMap<usize, Vec<Rc<Worker<RecordBatch>>>>,
    /// The index the next operator to be built gets.
    next_operator_idx: Identifier,
    /// Shared by every operator this build creates.
    scratch_block: Arc<QueryScratchBlock>,
    /// The live stats of the dataflow being built; `None` when the query did
    /// not subscribe.
    live_stats: Option<DataFlowLiveStats>,
    /// The count of rows sent by each operator built so far that sends
    /// record batches, with the operator's index (see
    /// [`count_rows_sent`](Self::count_rows_sent)). Empty for a query without
    /// live stats.
    rows_sent_counters: Vec<(Identifier, Rc<Cell<u64>>)>,
    /// The plan node of each operator built so far, indexed by operator
    /// index, for the description of the dataflow's operators (see
    /// [`OperatorDescription::plan_node_id`](crate::OperatorDescription::plan_node_id)).
    /// Empty for a query without live stats.
    plan_node_ids: Vec<Option<Identifier>>,
}

/// What the factories of one operator are given to build it: the transform's
/// factory and, for a root operator, the factory of the receiver it reads.
pub struct OperatorBuildContext {
    /// The id of the dataflow the operator belongs to.
    pub dataflow_id: Identifier,
    /// The operator's index in that dataflow, the same on every worker.
    pub operator_idx: Identifier,
    /// The buffer the dataflow's operators share on this worker for data
    /// that is usually small (see [`QueryScratchBlock`]).
    pub scratch_block: Arc<QueryScratchBlock>,
    live_stats: Option<DataFlowLiveStats>,
}

impl OperatorBuildContext {
    /// The sender this operator reports its custom stats through. For a
    /// query without live stats it sends nothing.
    pub fn create_custom_stat_sender(&self) -> CustomStatSender {
        match &self.live_stats {
            Some(live_stats) => CustomStatSender::new(live_stats.clone(), self.operator_idx),
            None => CustomStatSender::default(),
        }
    }
}

impl BuildContext {
    /// Start a build for the dataflow that will be known as `dataflow_id`.
    pub fn new(dataflow_id: Identifier) -> Self {
        Self {
            dataflow_id,
            cte_senders: HashMap::default(),
            next_operator_idx: 0,
            scratch_block: Arc::new(QueryScratchBlock::new()),
            live_stats: None,
            rows_sent_counters: Vec::new(),
            plan_node_ids: Vec::new(),
        }
    }

    /// Have the operators this build creates send their custom stats as
    /// part of `live_stats`, the live stats of the dataflow being built.
    pub(crate) fn with_live_stats(mut self, live_stats: DataFlowLiveStats) -> Self {
        self.live_stats = Some(live_stats);
        self
    }

    /// Allocate the index of the operator about to be built, and return what
    /// its factories build it with. Called once per operator, after
    /// everything upstream of it in its chain was built and right before the
    /// operator itself is, so indices follow the order operators are added to
    /// the graph. `plan_node_id` is the plan node the operator was created
    /// for, which the factory calling this was created with; `None` for an
    /// operator that no plan node stands for, such as the stages of a file
    /// write.
    pub fn create_next_operator_context(
        &mut self,
        plan_node_id: Option<Identifier>,
    ) -> OperatorBuildContext {
        let operator_idx = self.next_operator_idx;
        self.next_operator_idx += 1;
        if self.live_stats.is_some() {
            self.plan_node_ids.push(plan_node_id);
        }
        OperatorBuildContext {
            dataflow_id: self.dataflow_id,
            operator_idx,
            scratch_block: self.scratch_block.clone(),
            live_stats: self.live_stats.clone(),
        }
    }

    /// Have the rows of the record batches operator `operator_idx` sends
    /// through `sender` counted for the query's live stats, and return the
    /// sender to give the operator. For a query without live stats, and for
    /// an operator that sends something other than record batches, that is
    /// `sender` itself, so neither pays for the counting.
    pub fn count_rows_sent<O: 'static>(
        &mut self,
        operator_idx: Identifier,
        sender: Box<dyn Sender<O>>,
    ) -> Box<dyn Sender<O>> {
        if self.live_stats.is_none() || TypeId::of::<O>() != TypeId::of::<RecordBatch>() {
            return sender;
        }
        let rows_sent = Rc::new(Cell::new(0));
        self.rows_sent_counters
            .push((operator_idx, rows_sent.clone()));
        Box::new(RowCountingSender { sender, rows_sent })
    }

    /// Hand over the counts [`count_rows_sent`](Self::count_rows_sent) set
    /// up, each with its operator's index, for the dataflow's stats to read.
    pub(crate) fn take_rows_sent_counters(&mut self) -> Vec<(Identifier, Rc<Cell<u64>>)> {
        std::mem::take(&mut self.rows_sent_counters)
    }

    /// Hand over the plan node of every operator built, indexed by operator
    /// index, for the dataflow's description of its operators.
    pub(crate) fn take_plan_node_ids(&mut self) -> Vec<Option<Identifier>> {
        std::mem::take(&mut self.plan_node_ids)
    }

    /// How many operators an index was allocated for so far.
    pub(crate) fn count_allocated_operators(&self) -> usize {
        self.next_operator_idx
    }

    /// The id the `DataFlow` produced by this build will have.
    pub fn dataflow_id(&self) -> Identifier {
        self.dataflow_id
    }

    /// Leave one scan site's sending end for CTE `id` to pick up.
    pub fn deposit_cte_sender(&mut self, id: usize, sender: Rc<Worker<RecordBatch>>) {
        self.cte_senders.entry(id).or_default().push(sender);
    }

    /// Take every sending end left for CTE `id`, in the order the sites were
    /// built. Taking them empties the entry, so a second CTE with the same id
    /// (which cannot happen: ids are minted per compile) would find nothing.
    pub fn take_cte_senders(&mut self, id: usize) -> Vec<Rc<Worker<RecordBatch>>> {
        self.cte_senders.remove(&id).unwrap_or_default()
    }
}
