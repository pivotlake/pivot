//! Work-stealing source that feeds row groups into the fetching pipeline.
//!
//! [`RowGroupInjectorFactory`] pre-loads the index of every row group of a
//! [`ParquetTable`] into shared [`Injector`] queues, one per NUMA node for the
//! row groups expected to be in memory and one per node for those expected to
//! need a read, with one factory per kind (see
//! [`RowGroupInjectorFactory::create_by_expected_need`]). Each worker gets a
//! [`RowGroupInjector`] over each kind (via [`RootChannelFactory`]), which
//! claims row groups from its node's queue on demand: the in-memory ones as
//! the scan's input channel, taken when the worker has no other work, and the
//! others for its fetcher to ask for ahead of the worker's CPU work. The
//! claiming worker builds the metadata a row group is read through, for the
//! row groups the scan's filter admits.
//!
//! A row group is expected to be in memory when the decompressed cache holds
//! pages of it at the time the scan is planned. That is a guess: the pages
//! may be of columns the scan does not read, or evicted before the claim. The
//! fetcher handles a row group that turns out the other way.
//!
//! Row groups are assigned to nodes by a stable hash of their identity (file +
//! index within the file), so the *same* row group lands on the *same* node
//! query after query. Everything a claim produces (the read into the
//! compressed cache, decompression, decode) happens on the claiming worker,
//! so sticky assignment keeps a row group's cached bytes on one node and its
//! next scan node-local. A worker whose node's queue runs dry claims from
//! other nodes' queues rather than idle (the stolen row group is still read
//! and decoded entirely on the claiming node; only its cached bytes end up
//! remote for a later query).

use crate::types::metadata::{QueryRowGroupMetadata, RowGroupMetadata, RowSelection};
use crate::types::projection::Projection;
use crate::types::table::ParquetTable;
use arrow_array::{Array, ArrayRef};
use arrow_ord::ord::make_comparator;
use arrow_ord::sort::sort_to_indices;
use arrow_schema::SortOptions;
use arrow_select::interleave::interleave;
use crossbeam_deque::{Injector, Steal};
use dispatch::io::OpenFile;
use dispatch::{Receiver, RootChannelFactory};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::reading::scan_live_stats::ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER;
use crate::{RowGroupFilter, ScanOrder};

/// The NUMA node each row group of `table` is assigned to, in the table's
/// order, by a hash of the row group's stable identity (its file and its
/// index within that file). Deterministic across queries so assignment is
/// sticky for as long as the file stays open, and uniform enough to split any
/// table's row groups evenly across nodes.
///
/// A file is hashed once for each run of its row groups: every row group of
/// the run continues from a copy of the hasher that has taken the file in.
fn assign_affinity_nodes(table: &ParquetTable, node_count: usize) -> Vec<usize> {
    let mut hashed_file: Option<&OpenFile> = None;
    let mut file_hasher = DefaultHasher::new();
    table
        .row_groups
        .iter()
        .map(|row_group| {
            if hashed_file != Some(&row_group.open_file) {
                file_hasher = DefaultHasher::new();
                row_group.open_file.hash(&mut file_hasher);
                hashed_file = Some(&row_group.open_file);
            }
            let mut hasher = file_hasher.clone();
            row_group.file_row_group_idx.hash(&mut hasher);
            (hasher.finish() % node_count as u64) as usize
        })
        .collect()
}

/// The column of bounds a Top-N's [`ScanOrder`] ranks the row groups of
/// `row_group`'s file by (lower bounds ascending, upper bounds descending),
/// holding each row group's bound at its index in the file; `None` where the
/// file recorded no bound of the column.
fn find_order_bounds<'a>(
    row_group: &'a RowGroupMetadata,
    order: &ScanOrder,
) -> Option<&'a ArrayRef> {
    let statistics = row_group.column_statistics(order.column_idx)?;
    if order.descending {
        statistics.file_max_bounds()
    } else {
        statistics.file_min_bounds()
    }
}

/// Whether two row groups read their statistics from the same file's, laid
/// out by the same schema: a column's bounds are then one column for both.
fn share_file_statistics(left: &RowGroupMetadata, right: &RowGroupMetadata) -> bool {
    Arc::ptr_eq(&left.statistics, &right.statistics) && Arc::ptr_eq(&left.schema, &right.schema)
}

/// Steal order for the row groups of `table` under a Top-N's [`ScanOrder`]:
/// indices sorted so the most-promising row group (smallest `min` ascending,
/// largest `max` descending) is handed out first, making the dynamic boundary
/// tighten before the bulk of the data is touched. Row groups with equal bounds
/// keep the table's order. Row groups lacking the stat can't be pruned (missing
/// stats are never eliminated), so they must be read regardless — they go
/// last. Reordering is purely an optimization: any order is correct (the Top-N
/// re-sorts), this just minimizes how much gets read.
///
/// The bounds are compared where the files hold them, as columns: each file's
/// column of bounds is looked up once for the run of its row groups, and the
/// bounds of the whole table are gathered into one column to sort.
fn steal_order(table: &ParquetTable, order: &ScanOrder) -> Vec<usize> {
    let mut bound_columns: Vec<&dyn Array> = Vec::new();
    // Where each bounded row group's bound is: the index of its file's column
    // in `bound_columns`, and the row group's index in that column.
    let mut bound_positions: Vec<(usize, usize)> = Vec::with_capacity(table.row_groups.len());
    let mut bounded: Vec<usize> = Vec::with_capacity(table.row_groups.len());
    let mut unbounded: Vec<usize> = Vec::new();
    let mut row_group_index = 0;
    for file_row_groups in table
        .row_groups
        .chunk_by(|left, right| share_file_statistics(left, right))
    {
        let file_bounds = find_order_bounds(&file_row_groups[0], order);
        if let Some(file_bounds) = file_bounds {
            bound_columns.push(file_bounds.as_ref());
        }
        for row_group in file_row_groups {
            match file_bounds {
                Some(file_bounds) if file_bounds.is_valid(row_group.file_row_group_idx) => {
                    bound_positions.push((bound_columns.len() - 1, row_group.file_row_group_idx));
                    bounded.push(row_group_index);
                }
                _ => unbounded.push(row_group_index),
            }
            row_group_index += 1;
        }
    }
    // No file recorded a bound, so there is no column to gather or sort.
    if bounded.is_empty() {
        return unbounded;
    }

    let bounds = interleave(&bound_columns, &bound_positions)
        .expect("a column's bounds are of one type in every file of a table");
    let sort_options = SortOptions {
        descending: order.descending,
        nulls_first: false,
    };
    let mut sorted_positions = sort_to_indices(&bounds, Some(sort_options), None)
        .expect("a column's bounds are of a type that has an order")
        .values()
        .to_vec();
    // The sort leaves equal bounds in no particular order. `bounded` is in the
    // table's order, so a run of them is in it once its positions ascend.
    let compare_bounds = make_comparator(&bounds, &bounds, sort_options)
        .expect("a column's bounds are of a type that has an order");
    for positions_of_equal_bounds in sorted_positions
        .chunk_by_mut(|&left, &right| compare_bounds(left as usize, right as usize).is_eq())
    {
        positions_of_equal_bounds.sort_unstable();
    }
    let mut result: Vec<usize> = sorted_positions
        .into_iter()
        .map(|position| bounded[position as usize])
        .collect();
    result.extend(unbounded);
    result
}

/// Order a plain scan's row groups for handout, by two keys:
///
/// 1. Most decompressed-cache-resident pages first, so the scan consumes them
///    before its own churn can evict them - without this, a repeated scan asks
///    for each row group exactly when its cached pages are the oldest thing in
///    the ring, and hits nothing.
/// 2. Ties (a fully cold table in particular, where every count is zero) break
///    to the largest projected compressed size. A row group's whole decode is
///    pinned to the worker that claims it, so a scan's wall time is the
///    makespan of placing unequal-cost row groups onto workers; handing out the
///    biggest first is the classic longest-processing-time rule - the
///    expensive row groups start immediately and the small ones fill the gaps
///    behind them. With any other order, a large row group claimed behind
///    another job sets a whole query's critical path (worst when the row-group
///    count is close to the worker count, where one unlucky claim adds an
///    entire extra job to the tail). Cache-resident row groups jumping the LPT
///    queue can't set that critical path: their decode skips the expensive
///    decompression, so they are the cheap tail-filler jobs anyway.
pub(crate) fn plain_scan_order(table: &ParquetTable, projection: &Projection) -> Vec<usize> {
    // The cache counters move concurrently (other queries insert and evict
    // pages mid-sort), so each is read exactly once, into its row group's key:
    // a per-comparison re-read hands the sort an inconsistent ordering.
    let mut handout_keys: Vec<u128> = table
        .row_groups
        .iter()
        .enumerate()
        .map(|(index, row_group)| {
            let cached_pages = row_group.live_decompressed_pages.load(Ordering::Relaxed);
            let projected_size = projection
                .indices()
                .iter()
                .map(|&column| row_group.columns[column].total_compressed_size)
                .sum();
            pack_handout_key(cached_pages, projected_size, index)
        })
        .collect();
    handout_keys.sort_unstable();
    handout_keys
        .into_iter()
        .map(unpack_row_group_index)
        .collect()
}

/// A plain scan's sort key of the row group at `index`, as one integer whose
/// ascending order is the handout order: more cached pages first, then the
/// larger projected size, then the smaller index. From its highest bits down
/// it holds the complement of the page count in 32 bits, the complement of the
/// size in 64 (its sign bit flipped, so sizes order as unsigned), and the
/// index in 32. A count is taken as at most `u32::MAX`, more pages than a row
/// group holds.
fn pack_handout_key(cached_pages: usize, projected_size: i64, index: usize) -> u128 {
    const SIGN_BIT: u64 = 1 << 63;
    let cached_pages = cached_pages.min(u32::MAX as usize) as u32;
    let index = u32::try_from(index).expect("a table has fewer than 2^32 row groups");
    (u128::from(!cached_pages) << 96)
        | (u128::from(!(projected_size as u64 ^ SIGN_BIT)) << 32)
        | u128::from(index)
}

/// The index of the row group a key of [`pack_handout_key`] was packed for.
fn unpack_row_group_index(handout_key: u128) -> usize {
    handout_key as u32 as usize
}

/// The metadata the row group at `row_group_index` of `table` is read
/// through, whole. The worker that claims a row group builds it, so a row
/// group the scan's filter rejects never has one.
fn build_claimed_row_group(
    table: &Arc<ParquetTable>,
    row_group_index: usize,
) -> QueryRowGroupMetadata {
    QueryRowGroupMetadata::new(table, row_group_index, RowSelection::All)
}

/// The per-node queues of one kind of row group, each row group queued as its
/// index in the table.
type RowGroupQueues = Arc<Vec<Injector<usize>>>;

/// Factory over the per-NUMA-node queues of one kind of a table's row groups
/// (split by [`assign_affinity_nodes`]), producing a [`RowGroupInjector`]
/// receiver for each worker.
#[derive(Clone)]
pub struct RowGroupInjectorFactory {
    /// The table the queued indices are row groups of.
    table: Arc<ParquetTable>,
    row_group_queues: RowGroupQueues,
    /// Queues whose row groups are all claimed before any of this factory's
    /// (see [`RowGroupInjector::queues_claimed_first`]).
    queues_claimed_first: Option<RowGroupQueues>,
    filter: Option<RowGroupFilter>,
    speculation: Option<Arc<SpeculationGate>>,
}

/// The allowance on outstanding claims while the boundary has not yet proven
/// it can prune (see [`RowGroupInjector::acquire_speculation_ticket`]). The
/// floor stays flat until admissions outgrow it: letting the allowance rise
/// from the very first admission instead widens the pre-convergence window,
/// measured as a heavy tail on gated scans (occasional runs admit several
/// times the floor before the boundary catches up).
const SPECULATION_ALLOWANCE_FLOOR: usize = 16;

/// Shared state for throttling a Top-N scan's claims while its boundary
/// converges.
///
/// A Top-N scan's dynamic boundary starts empty and only *tightens* as the
/// operator consumes rows, so every claim admitted early is judged by a
/// boundary weaker than the one a moment later - and a claim is a read that
/// cannot be retracted. Crucially, a boundary that has a value is not yet a
/// boundary worth trusting: the first published value comes from whichever
/// batch happened to consume first, and letting the whole pool claim the
/// entire scan the instant one appears prunes against that lottery ticket
/// (sometimes near-optimal, sometimes keeping half the table).
///
/// The gate therefore never "opens": every claim holds a ticket, capped by an
/// allowance on *outstanding* claims (claimed but not yet fully decoded,
/// tracked by the scan's shared counter). Row groups are handed out
/// most-promising-first, so the throttled front claims are exactly the ones
/// the boundary needs to converge, and each admitted round tightens it before
/// deeper row groups are judged. Once the boundary is tight enough to prune
/// the next row group, the sorted order means the entire remaining queue
/// prunes too - pruned claims release their ticket immediately, so draining
/// the tail is a cheap stats check per row group, not a read. A boundary that
/// never arms (or a scan the boundary cannot prune) converges to an
/// unthrottled scan through the allowance ramp (see
/// [`RowGroupInjector::acquire_speculation_ticket`]).
pub struct SpeculationGate {
    /// Row groups claimed but not yet fully decoded, scan-wide (incremented on
    /// claim here, decremented as each row group's last decode range is
    /// decoded, or when it is pruned).
    outstanding: Arc<AtomicUsize>,
    /// Claims admitted so far. Every admitted claim raises the allowance on
    /// outstanding claims (half this count, floored at
    /// [`SPECULATION_ALLOWANCE_FLOOR`]); pruned claims don't, which is what
    /// keeps a converged scan at the floor while the ramp opens unprunable
    /// scans geometrically.
    admitted_claims: AtomicUsize,
    /// Row groups still queued, scan-wide (see
    /// [`SpeculationGate::note_claimed`]).
    remaining: AtomicUsize,
}

impl SpeculationGate {
    /// Count one row group leaving the queues; broadcast-wake the pool when
    /// the last one goes. Workers the gate turned away park without having
    /// finished their pipelines (a denied claim is a no-op pass,
    /// indistinguishable from an idle one), and neither the drain nor the
    /// finish cascade wakes them on its own - pruned claims send nothing
    /// downstream, and the finish protocol needs *every* worker to run its own
    /// finalization. Without this wake the query hangs with the pool parked
    /// one step short of done.
    fn note_claimed(&self) {
        if self.remaining.fetch_sub(1, Ordering::Relaxed) == 1 {
            dispatch::waker::waker_set().notify_all();
        }
    }
}

impl RowGroupInjectorFactory {
    /// Creates the two factories of a scan of `table`: the first over the
    /// row groups expected to be in memory, the second over those expected to
    /// need a read. Each row group's index is pushed into its affinity node's
    /// queue of its kind (`node_count` queues of each kind): expected to be in
    /// memory when the decompressed cache holds pages of it, expected to need
    /// a read otherwise. The two share the filter and the Top-N throttle, so
    /// a scan is pruned and throttled as one. When `filter` is
    /// set, each row group is offered to it on claim and skipped if it returns
    /// `false`. When `scan_order` is set (a Top-N boundary on one key), row
    /// groups are pushed in that key's order so the most-promising are claimed
    /// first and the boundary prunes the rest; otherwise decompressed-cache-covered
    /// row groups go first, largest-first within a tie (see
    /// [`plain_scan_order`]).
    pub fn create_by_expected_need(
        table: &Arc<ParquetTable>,
        projection: Projection,
        filter: Option<RowGroupFilter>,
        scan_order: Option<ScanOrder>,
        outstanding_row_groups: Arc<AtomicUsize>,
        node_count: usize,
    ) -> (Self, Self) {
        let in_memory_queues: RowGroupQueues =
            Arc::new((0..node_count).map(|_| Injector::new()).collect());
        let io_row_group_queues: RowGroupQueues =
            Arc::new((0..node_count).map(|_| Injector::new()).collect());
        let order = match &scan_order {
            Some(order) => steal_order(table, order),
            None => plain_scan_order(table, &projection),
        };
        let speculation = scan_order.map(|_| {
            Arc::new(SpeculationGate {
                outstanding: outstanding_row_groups,
                admitted_claims: AtomicUsize::new(0),
                remaining: AtomicUsize::new(order.len()),
            })
        });
        let affinity_nodes = assign_affinity_nodes(table, node_count);
        // Read in the table's order, the order the row groups' metadata lies
        // in memory in; the scan's order visits it at random.
        let is_expected_in_memory: Vec<bool> = table
            .row_groups
            .iter()
            .map(|row_group| row_group.live_decompressed_pages.load(Ordering::Relaxed) > 0)
            .collect();
        for row_group_index in order {
            let node = affinity_nodes[row_group_index];
            if is_expected_in_memory[row_group_index] {
                in_memory_queues[node].push(row_group_index);
            } else {
                io_row_group_queues[node].push(row_group_index);
            }
        }
        // In a Top-N scan no row group expected to need a read is claimed
        // while one expected to be in memory is left. The in-memory ones are
        // the cheap way to tighten the boundary, and a row group claimed
        // before it has tightened is read for nothing.
        let queues_claimed_first = speculation.is_some().then(|| in_memory_queues.clone());
        let in_memory_row_groups = Self {
            table: table.clone(),
            row_group_queues: in_memory_queues,
            queues_claimed_first: None,
            filter: filter.clone(),
            speculation: speculation.clone(),
        };
        let io_row_groups = Self {
            table: table.clone(),
            row_group_queues: io_row_group_queues,
            queues_claimed_first,
            filter,
            speculation,
        };
        (in_memory_row_groups, io_row_groups)
    }
}

impl RootChannelFactory<QueryRowGroupMetadata> for RowGroupInjectorFactory {
    type Receiver = RowGroupInjector;

    /// Runs on the worker thread, so the receiver can snapshot which node's
    /// queue is local to it. `context` is the fetcher's, which the receiver
    /// feeds and reports as.
    fn build(self, context: &dispatch::OperatorBuildContext) -> Self::Receiver {
        RowGroupInjector {
            numa_node_idx: dispatch::worker::current_node(),
            table: self.table,
            row_group_queues: self.row_group_queues,
            queues_claimed_first: self.queues_claimed_first,
            filter: self.filter,
            speculation: self.speculation,
            custom_stat_sender: context.create_custom_stat_sender(),
        }
    }
}

/// A [`Receiver`] that claims row groups from the per-node [`Injector`]
/// queues: its own node's queue on the hot path, other nodes' queues only
/// when its own runs dry.
pub struct RowGroupInjector {
    /// The table the queued indices are row groups of.
    table: Arc<ParquetTable>,
    row_group_queues: RowGroupQueues,
    /// Queues that must be empty before this injector hands a row group out.
    /// A receiver that returns nothing has not said its queue is empty (the
    /// throttle may have refused, or another worker may have been at the
    /// queue), so the queues themselves are asked.
    queues_claimed_first: Option<RowGroupQueues>,
    /// Index of this worker's node's queue in `row_group_queues`.
    numa_node_idx: usize,
    filter: Option<RowGroupFilter>,
    speculation: Option<Arc<SpeculationGate>>,
    /// What each row group `filter` eliminates is reported through: the
    /// sender of the fetcher this injector feeds. It sends nothing for a
    /// query without live stats.
    custom_stat_sender: dispatch::CustomStatSender,
}

impl Receiver<QueryRowGroupMetadata> for RowGroupInjector {
    fn is_empty(&self) -> bool {
        self.row_group_queues.iter().all(|queue| queue.is_empty())
    }

    /// Pull eagerly from this node's own queue. The injector is the *only*
    /// source of row groups, so it must be reachable from `run_cpu_work` (which
    /// calls `try_recv`), otherwise row groups are claimed only in the worker's
    /// idle branch, one at a time, and a high-latency remote scan never builds
    /// read-ahead (in-flight reads peak at 1 per worker). A single non-spinning
    /// attempt keeps the hot loop from spinning on `Steal::Retry`; the next
    /// iteration retries. A pruned row group also returns `None` (it has been
    /// removed; the next call advances).
    fn try_recv(&self) -> Option<QueryRowGroupMetadata> {
        // This pre-check is a plain load; once the queue drains (every pass
        // for the rest of the query) it avoids an epoch-pinning steal per
        // call.
        let queue = &self.row_group_queues[self.numa_node_idx];
        if queue.is_empty() || self.must_wait_for_queues_claimed_first() {
            return None;
        }
        let ticket = self.acquire_speculation_ticket()?;
        match queue.steal() {
            Steal::Success(row_group_index) => self.admit_unless_pruned(row_group_index, ticket),
            // Dropping the ticket releases its reservation; the next call
            // retries.
            Steal::Retry | Steal::Empty => None,
        }
    }

    /// Pull on the idle path: drain this node's queue first, then fall back
    /// to other nodes' queues so a node that finished its share keeps its
    /// CPUs busy instead of waiting out the tail.
    fn steal(&self) -> Option<QueryRowGroupMetadata> {
        if self.must_wait_for_queues_claimed_first() {
            return None;
        }
        let queue_count = self.row_group_queues.len();
        // A ticket is acquired only once a non-empty queue is found; a lost
        // steal race or a queue drained under us carries it to the next
        // attempt rather than bouncing the reservation off the gate.
        let mut ticket = None;
        for offset in 0..queue_count {
            let queue = &self.row_group_queues[(self.numa_node_idx + offset) % queue_count];
            while !queue.is_empty() {
                let held = match ticket.take() {
                    Some(held) => held,
                    None => self.acquire_speculation_ticket()?,
                };
                match queue.steal() {
                    Steal::Success(row_group_index) => {
                        // A pruned row group released the ticket; keep
                        // claiming (back through the gate) rather than
                        // handing the worker a no-op.
                        if let Some(request) = self.admit_unless_pruned(row_group_index, held) {
                            return Some(request);
                        }
                    }
                    Steal::Retry => ticket = Some(held),
                    Steal::Empty => {
                        ticket = Some(held);
                        break;
                    }
                }
            }
        }
        None
    }
}

/// A reserved slot in the speculation allowance, held from queue pop to claim
/// admission (see [`RowGroupInjector::acquire_speculation_ticket`]). Dropping
/// the ticket releases the reservation, so every claim path that produces no
/// row group gives its slot back without further ceremony.
enum SpeculationTicket<'a> {
    /// The scan is not throttled (no Top-N boundary): claims need no
    /// reservation.
    Unthrottled,
    /// A claim's reservation in the speculation allowance.
    Reserved(&'a SpeculationGate),
}

impl Drop for SpeculationTicket<'_> {
    fn drop(&mut self) {
        if let SpeculationTicket::Reserved(gate) = self {
            gate.outstanding.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl SpeculationTicket<'_> {
    /// Hand the reservation over to the claimed row group: it becomes the
    /// claim's outstanding count, released when the row group is decoded
    /// instead of by drop.
    fn transfer_to_row_group(self) {
        std::mem::forget(self);
    }
}

impl RowGroupInjector {
    /// Whether a queue that is claimed before this injector's still holds a
    /// row group.
    fn must_wait_for_queues_claimed_first(&self) -> bool {
        self.queues_claimed_first
            .as_ref()
            .is_some_and(|queues| queues.iter().any(|queue| !queue.is_empty()))
    }

    /// Admit the claimed row group at `row_group_index` of the table (see
    /// [`build_claimed_row_group`]), or `None` (and release the ticket) when
    /// the row-group filter proves it holds no matching row.
    fn admit_unless_pruned(
        &self,
        row_group_index: usize,
        ticket: SpeculationTicket<'_>,
    ) -> Option<QueryRowGroupMetadata> {
        if let Some(gate) = &self.speculation {
            gate.note_claimed();
        }
        let row_group = &self.table.row_groups[row_group_index];
        if let Some(filter) = &self.filter
            && !filter(row_group)
        {
            self.custom_stat_sender
                .report(ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER, || {
                    row_group.describe_for_live_stats()
                });
            return None;
        }
        if let SpeculationTicket::Reserved(gate) = &ticket {
            // The ticket becomes the claim's outstanding count (released when
            // the row group is decoded). While throttled the
            // pool is mostly parked (gated claims are no-op passes) and a
            // claim, unlike a channel send, wakes nobody on its own; waking
            // one worker per admitted claim lets the working set grow with
            // the allowance. The wake prefers this node but spills to the
            // others when nobody here is parked: every other wake during the
            // throttled phase is node-local, so a purely local wake can leave
            // an entire node parked for the whole phase whenever the other
            // node wins the early tickets (a self-reinforcing race: awake
            // workers claim freed tickets before parked ones hear of them),
            // while an unconditional cross-node wake invites remote workers
            // to claim, and decode through, the other node's cached bytes
            // even when local workers were available.
            gate.admitted_claims.fetch_add(1, Ordering::Relaxed);
            dispatch::waker::waker_set().notify_one_near(self.numa_node_idx);
        }
        ticket.transfer_to_row_group();
        Some(build_claimed_row_group(&self.table, row_group_index))
    }

    /// Reserve a slot in the speculation allowance, or `None` when the scan is
    /// currently throttled (the allowance already claimed). The reservation
    /// happens *before* the queue pop and atomically (reserve, then check), so
    /// a burst of workers racing the gate cannot collectively overshoot it:
    /// each one either holds a counted slot or backs off. A plain load screens
    /// out the already-throttled case first, so denied passes (every spinning
    /// worker's, while the gate is closed) don't write the shared counter.
    ///
    /// The allowance ramps instead of staying a fixed cap: every *admitted*
    /// claim raises it, so a scan whose boundary can't keep up - a selective
    /// filter above it, a boundary with no publisher, statistics it can't
    /// prune - opens up geometrically instead of trickling forever, and a
    /// boundary that never helps converges to an unthrottled scan. Pruned
    /// claims release their ticket without raising the allowance, so a
    /// well-converged boundary keeps the scan at the small cap while the
    /// remaining queue drains as cheap stats checks.
    fn acquire_speculation_ticket(&self) -> Option<SpeculationTicket<'_>> {
        let Some(speculation) = self.speculation.as_deref() else {
            return Some(SpeculationTicket::Unthrottled);
        };
        let allowance = SPECULATION_ALLOWANCE_FLOOR
            .max(speculation.admitted_claims.load(Ordering::Relaxed) / 2);
        if speculation.outstanding.load(Ordering::Relaxed) >= allowance {
            return None;
        }
        if speculation.outstanding.fetch_add(1, Ordering::Relaxed) >= allowance {
            speculation.outstanding.fetch_sub(1, Ordering::Relaxed);
            return None;
        }
        Some(SpeculationTicket::Reserved(speculation))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::dummy_row_group;
    use crate::types::metadata::FileLeafStatistics;
    use crate::types::table::scalar_lt;
    use arrow_array::{
        BinaryViewArray, BooleanArray, Date32Array, Decimal64Array, Decimal128Array, Float64Array,
        Int64Array, StringViewArray, TimestampMicrosecondArray, UInt64Array,
    };
    use arrow_schema::{DataType, Field, Schema};
    use dispatch::io::{LocalFile, RemoteFile};
    use std::cmp::Ordering as CmpOrdering;

    fn table_of(count: usize) -> Arc<ParquetTable> {
        Arc::new(ParquetTable::new(
            (0..count).map(|_| dummy_row_group()).collect(),
        ))
    }

    #[test]
    fn cache_covered_row_groups_are_fed_first() {
        let table = table_of(3);
        table.row_groups[1]
            .live_decompressed_pages
            .store(5, Ordering::Relaxed);
        table.row_groups[2]
            .live_decompressed_pages
            .store(2, Ordering::Relaxed);

        let order = plain_scan_order(&table, &Projection::columns([]));

        assert_eq!(order, vec![1, 2, 0]);
    }

    #[test]
    fn equal_size_ties_keep_file_order() {
        let table = table_of(4);

        let order = plain_scan_order(&table, &Projection::columns([]));

        assert_eq!(order, vec![0, 1, 2, 3]);
    }

    fn sized_row_group(compressed_size: i64) -> Arc<RowGroupMetadata> {
        let dummy = dummy_row_group();
        Arc::new(RowGroupMetadata {
            open_file: dummy.open_file.clone(),
            schema: dummy.schema.clone(),
            columns: vec![crate::types::metadata::ColumnChunkMeta {
                codec: crate::thrift::general::CompressionCodec::SNAPPY,
                dictionary_page_offset: None,
                data_page_offset: 0,
                total_compressed_size: compressed_size,
                total_uncompressed_size: compressed_size,
                max_def_level: 0,
                physical_type: 0,
                fixed_len_byte_width: None,
                data_pages_all_dictionary: false,
                absent: false,
            }],
            statistics: Arc::default(),
            num_rows: 0,
            file_row_offset: 0,
            deleted_rows: None,
            file_row_group_idx: 0,
            live_decompressed_pages: Arc::new(AtomicUsize::new(0)),
        })
    }

    #[test]
    fn a_cold_table_is_claimed_largest_first() {
        let table = Arc::new(ParquetTable::new(vec![
            sized_row_group(10),
            sized_row_group(30),
            sized_row_group(20),
        ]));

        let order = plain_scan_order(&table, &Projection::columns([0]));

        assert_eq!(order, vec![1, 2, 0]);
    }

    /// A table of one column with a row group per element of
    /// `cached_pages_and_sizes`: how many of its pages the cache holds, and its
    /// compressed size.
    fn table_of_cached_pages_and_sizes(
        cached_pages_and_sizes: &[(usize, i64)],
    ) -> Arc<ParquetTable> {
        let row_groups = cached_pages_and_sizes
            .iter()
            .map(|&(cached_pages, compressed_size)| {
                let row_group = sized_row_group(compressed_size);
                row_group
                    .live_decompressed_pages
                    .store(cached_pages, Ordering::Relaxed);
                row_group
            })
            .collect();
        Arc::new(ParquetTable::new(row_groups))
    }

    #[test]
    fn more_cached_pages_come_first_then_the_larger_size_then_the_tables_order() {
        let table = table_of_cached_pages_and_sizes(&[
            (0, 10),
            (0, 30),
            (0, 30),
            (2, 20),
            (5, 5),
            (2, 20),
            (2, 25),
        ]);

        let order = plain_scan_order(&table, &Projection::columns([0]));

        assert_eq!(order, vec![4, 6, 3, 5, 1, 2, 0]);
    }

    #[test]
    fn a_plain_scan_orders_as_a_stable_sort_by_cached_pages_then_size_does() {
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut draw = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let cached_pages = [0, 0, 0, 1, 2, 700, u32::MAX as usize];
        let sizes = [i64::MIN, -1, 0, 1, 7, 7, 1 << 40, i64::MAX];
        let cached_pages_and_sizes: Vec<(usize, i64)> = (0..2000)
            .map(|_| {
                (
                    cached_pages[draw() as usize % cached_pages.len()],
                    sizes[draw() as usize % sizes.len()],
                )
            })
            .collect();
        let table = table_of_cached_pages_and_sizes(&cached_pages_and_sizes);

        let order = plain_scan_order(&table, &Projection::columns([0]));

        let mut stably_sorted: Vec<usize> = (0..cached_pages_and_sizes.len()).collect();
        stably_sorted.sort_by_key(|&index| std::cmp::Reverse(cached_pages_and_sizes[index]));
        assert_eq!(order, stably_sorted);
    }

    const ASCENDING: ScanOrder = ScanOrder {
        column_idx: 0,
        descending: false,
    };
    const DESCENDING: ScanOrder = ScanOrder {
        column_idx: 0,
        descending: true,
    };

    /// A table of one column with a file per element of `files` and a row
    /// group per value: a file's lower and upper bounds of the column are
    /// both its column of values, a null being a row group that recorded
    /// none. A file given `None` recorded no statistics and has one row group.
    fn table_of_bounds(files: Vec<Option<ArrayRef>>) -> Arc<ParquetTable> {
        let open_file = dummy_row_group().open_file.clone();
        let row_groups = files
            .into_iter()
            .flat_map(|bounds| {
                let row_group_count = bounds.as_ref().map_or(1, |bounds| bounds.len());
                let data_type = bounds
                    .as_ref()
                    .map_or(DataType::Int64, |bounds| bounds.data_type().clone());
                let schema = Arc::new(Schema::new(vec![Field::new("key", data_type, true)]));
                let statistics = Arc::new(vec![bounds.map(|bounds| FileLeafStatistics {
                    min: Some(bounds.clone()),
                    max: Some(bounds),
                    min_is_exact: vec![true; row_group_count],
                    max_is_exact: vec![true; row_group_count],
                    null_counts: vec![None; row_group_count],
                    distinct_counts: vec![None; row_group_count],
                    nan_counts: Vec::new(),
                })]);
                let open_file = open_file.clone();
                (0..row_group_count).map(move |file_row_group_idx| {
                    Arc::new(RowGroupMetadata {
                        open_file: open_file.clone(),
                        schema: schema.clone(),
                        columns: vec![],
                        statistics: statistics.clone(),
                        num_rows: 0,
                        file_row_offset: 0,
                        deleted_rows: None,
                        file_row_group_idx,
                        live_decompressed_pages: Arc::new(AtomicUsize::new(0)),
                    })
                })
            })
            .collect();
        Arc::new(ParquetTable::new(row_groups))
    }

    fn int64_bounds(bounds: impl IntoIterator<Item = Option<i64>>) -> Option<ArrayRef> {
        Some(Arc::new(bounds.into_iter().collect::<Int64Array>()))
    }

    /// The steal order as its definition gives it: the row groups that have a
    /// bound, stably sorted by comparing their bounds two at a time as single
    /// values, then the rest in the table's order.
    fn order_by_pairwise_comparison(table: &ParquetTable, order: &ScanOrder) -> Vec<usize> {
        let find_bound = |index: usize| {
            let statistics = table.row_groups[index].column_statistics(order.column_idx)?;
            if order.descending {
                statistics.max()
            } else {
                statistics.min()
            }
        };
        let (mut bounded, unbounded): (Vec<usize>, Vec<usize>) =
            (0..table.row_groups.len()).partition(|&index| find_bound(index).is_some());
        bounded.sort_by(|&left, &right| {
            let (left, right) = (find_bound(left).unwrap(), find_bound(right).unwrap());
            let ordering = if scalar_lt(&left, &right) {
                CmpOrdering::Less
            } else if scalar_lt(&right, &left) {
                CmpOrdering::Greater
            } else {
                CmpOrdering::Equal
            };
            if order.descending {
                ordering.reverse()
            } else {
                ordering
            }
        });
        bounded.into_iter().chain(unbounded).collect()
    }

    #[test]
    fn the_smallest_lower_bound_is_claimed_first() {
        let table = table_of_bounds(vec![
            int64_bounds([Some(30), Some(10)]),
            int64_bounds([Some(20)]),
        ]);

        let order = steal_order(&table, &ASCENDING);

        assert_eq!(order, vec![1, 2, 0]);
    }

    #[test]
    fn the_largest_upper_bound_is_claimed_first_when_descending() {
        let table = table_of_bounds(vec![
            int64_bounds([Some(30), Some(10)]),
            int64_bounds([Some(20)]),
        ]);

        let order = steal_order(&table, &DESCENDING);

        assert_eq!(order, vec![0, 2, 1]);
    }

    #[test]
    fn equal_bounds_keep_the_tables_order_in_both_directions() {
        let table = table_of_bounds(vec![
            int64_bounds([Some(5), Some(3)]),
            int64_bounds([Some(5), Some(3)]),
        ]);

        let orders = [
            steal_order(&table, &ASCENDING),
            steal_order(&table, &DESCENDING),
        ];

        assert_eq!(orders, [vec![1, 3, 0, 2], vec![0, 2, 1, 3]]);
    }

    #[test]
    fn row_groups_without_a_bound_are_claimed_last_in_the_tables_order() {
        let table = table_of_bounds(vec![
            int64_bounds([None, Some(2)]),
            None,
            int64_bounds([Some(1), None]),
        ]);

        let orders = [
            steal_order(&table, &ASCENDING),
            steal_order(&table, &DESCENDING),
        ];

        assert_eq!(orders, [vec![3, 1, 0, 2, 4], vec![1, 3, 0, 2, 4]]);
    }

    #[test]
    fn a_table_that_recorded_no_bound_keeps_its_order() {
        let table = table_of_bounds(vec![None, int64_bounds([None, None]), None]);

        let order = steal_order(&table, &ASCENDING);

        assert_eq!(order, vec![0, 1, 2, 3]);
    }

    #[test]
    fn a_table_without_row_groups_has_an_empty_steal_order() {
        let table = table_of(0);

        let order = steal_order(&table, &ASCENDING);

        assert_eq!(order, Vec::<usize>::new());
    }

    #[test]
    fn integer_bounds_order_by_value_over_their_whole_range() {
        let signed = table_of_bounds(vec![int64_bounds([
            Some(3),
            Some(-1),
            Some(i64::MAX),
            Some(3),
            Some(i64::MIN),
        ])]);
        let unsigned = table_of_bounds(vec![Some(Arc::new(UInt64Array::from(vec![
            u64::MAX,
            0,
            1 << 63,
            7,
        ])))]);

        let orders = [
            steal_order(&signed, &ASCENDING),
            steal_order(&signed, &DESCENDING),
            steal_order(&unsigned, &ASCENDING),
            steal_order(&unsigned, &DESCENDING),
        ];

        assert_eq!(
            orders,
            [
                vec![4, 1, 0, 3, 2],
                vec![2, 0, 3, 1, 4],
                vec![1, 3, 2, 0],
                vec![0, 2, 3, 1]
            ]
        );
        assert_eq!(orders[0], order_by_pairwise_comparison(&signed, &ASCENDING));
        assert_eq!(
            orders[1],
            order_by_pairwise_comparison(&signed, &DESCENDING)
        );
        assert_eq!(
            orders[2],
            order_by_pairwise_comparison(&unsigned, &ASCENDING)
        );
        assert_eq!(
            orders[3],
            order_by_pairwise_comparison(&unsigned, &DESCENDING)
        );
    }

    #[test]
    fn float_bounds_order_with_nan_outermost_and_negative_zero_below_zero() {
        let table = table_of_bounds(vec![Some(Arc::new(Float64Array::from(vec![
            f64::NAN,
            1.5,
            0.0,
            -0.0,
            f64::NEG_INFINITY,
            1.5,
            -f64::NAN,
            f64::INFINITY,
        ])))]);

        let orders = [
            steal_order(&table, &ASCENDING),
            steal_order(&table, &DESCENDING),
        ];

        assert_eq!(
            orders,
            [vec![6, 4, 3, 2, 1, 5, 7, 0], vec![0, 7, 1, 5, 2, 3, 4, 6]]
        );
        assert_eq!(orders[0], order_by_pairwise_comparison(&table, &ASCENDING));
        assert_eq!(orders[1], order_by_pairwise_comparison(&table, &DESCENDING));
    }

    #[test]
    fn decimal_bounds_order_by_value() {
        let narrow = table_of_bounds(vec![Some(Arc::new(
            Decimal64Array::from(vec![150, -275, 0, 150])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        ))]);
        let wide = table_of_bounds(vec![Some(Arc::new(
            Decimal128Array::from(vec![1 << 100, -(1 << 100), 9, -(1 << 100)])
                .with_precision_and_scale(38, 4)
                .unwrap(),
        ))]);

        let orders = [
            steal_order(&narrow, &ASCENDING),
            steal_order(&narrow, &DESCENDING),
            steal_order(&wide, &ASCENDING),
            steal_order(&wide, &DESCENDING),
        ];

        assert_eq!(
            orders,
            [
                vec![1, 2, 0, 3],
                vec![0, 3, 2, 1],
                vec![1, 3, 2, 0],
                vec![0, 2, 1, 3]
            ]
        );
        assert_eq!(orders[0], order_by_pairwise_comparison(&narrow, &ASCENDING));
        assert_eq!(
            orders[1],
            order_by_pairwise_comparison(&narrow, &DESCENDING)
        );
        assert_eq!(orders[2], order_by_pairwise_comparison(&wide, &ASCENDING));
        assert_eq!(orders[3], order_by_pairwise_comparison(&wide, &DESCENDING));
    }

    #[test]
    fn string_bounds_order_by_their_bytes_whatever_their_length() {
        let table = table_of_bounds(vec![Some(Arc::new(StringViewArray::from(vec![
            "b",
            "",
            "a long bound that a view holds out of line, ending in z",
            "a",
            "a long bound that a view holds out of line, ending in y",
            "a long bound that a view holds",
            "Z",
            "\u{e9}",
            "a",
        ])))]);

        let orders = [
            steal_order(&table, &ASCENDING),
            steal_order(&table, &DESCENDING),
        ];

        assert_eq!(
            orders,
            [
                vec![1, 6, 3, 8, 5, 4, 2, 0, 7],
                vec![7, 0, 2, 4, 5, 3, 8, 6, 1]
            ]
        );
        assert_eq!(orders[0], order_by_pairwise_comparison(&table, &ASCENDING));
        assert_eq!(orders[1], order_by_pairwise_comparison(&table, &DESCENDING));
    }

    #[test]
    fn binary_bounds_order_by_their_bytes_unsigned() {
        let table = table_of_bounds(vec![Some(Arc::new(BinaryViewArray::from(vec![
            b"\xff".as_slice(),
            b"",
            b"\x00",
            b"\x7f\xff",
            b"\xff\x00",
            b"\x00",
        ])))]);

        let orders = [
            steal_order(&table, &ASCENDING),
            steal_order(&table, &DESCENDING),
        ];

        assert_eq!(orders, [vec![1, 2, 5, 3, 0, 4], vec![4, 0, 3, 2, 5, 1]]);
        assert_eq!(orders[0], order_by_pairwise_comparison(&table, &ASCENDING));
        assert_eq!(orders[1], order_by_pairwise_comparison(&table, &DESCENDING));
    }

    #[test]
    fn date_and_timestamp_bounds_order_by_time() {
        let dates = table_of_bounds(vec![Some(Arc::new(Date32Array::from(vec![
            19_000, -5, 0, 19_000,
        ])))]);
        let timestamps = table_of_bounds(vec![Some(Arc::new(
            TimestampMicrosecondArray::from(vec![1_700_000_000_000_000, -1, 0, -1])
                .with_timezone("UTC"),
        ))]);

        let orders = [
            steal_order(&dates, &ASCENDING),
            steal_order(&dates, &DESCENDING),
            steal_order(&timestamps, &ASCENDING),
            steal_order(&timestamps, &DESCENDING),
        ];

        assert_eq!(
            orders,
            [
                vec![1, 2, 0, 3],
                vec![0, 3, 2, 1],
                vec![1, 3, 2, 0],
                vec![0, 2, 1, 3]
            ]
        );
        assert_eq!(orders[0], order_by_pairwise_comparison(&dates, &ASCENDING));
        assert_eq!(orders[1], order_by_pairwise_comparison(&dates, &DESCENDING));
        assert_eq!(
            orders[2],
            order_by_pairwise_comparison(&timestamps, &ASCENDING)
        );
        assert_eq!(
            orders[3],
            order_by_pairwise_comparison(&timestamps, &DESCENDING)
        );
    }

    #[test]
    fn boolean_bounds_order_false_before_true() {
        let table = table_of_bounds(vec![Some(Arc::new(BooleanArray::from(vec![
            true, false, true, false,
        ])))]);

        let orders = [
            steal_order(&table, &ASCENDING),
            steal_order(&table, &DESCENDING),
        ];

        assert_eq!(orders, [vec![1, 3, 0, 2], vec![0, 2, 1, 3]]);
        assert_eq!(orders[0], order_by_pairwise_comparison(&table, &ASCENDING));
        assert_eq!(orders[1], order_by_pairwise_comparison(&table, &DESCENDING));
    }

    #[test]
    fn bounds_spread_over_many_files_order_as_their_pairwise_comparison_does() {
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut draw = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let numbers = table_of_bounds(
            (0..60)
                .map(|file| match file % 7 {
                    0 => None,
                    _ => int64_bounds(
                        (0..1 + draw() % 25)
                            .map(|_| (draw() % 5 != 0).then(|| (draw() % 40) as i64 - 20))
                            .collect::<Vec<_>>(),
                    ),
                })
                .collect(),
        );
        let strings = table_of_bounds(
            (0..60)
                .map(|_| -> Option<ArrayRef> {
                    Some(Arc::new(
                        (0..1 + draw() % 25)
                            .map(|_| (draw() % 5 != 0).then(|| "ab".repeat((draw() % 12) as usize)))
                            .collect::<StringViewArray>(),
                    ))
                })
                .collect(),
        );

        let orders = [
            steal_order(&numbers, &ASCENDING),
            steal_order(&numbers, &DESCENDING),
            steal_order(&strings, &ASCENDING),
            steal_order(&strings, &DESCENDING),
        ];

        assert_eq!(
            orders[0],
            order_by_pairwise_comparison(&numbers, &ASCENDING)
        );
        assert_eq!(
            orders[1],
            order_by_pairwise_comparison(&numbers, &DESCENDING)
        );
        assert_eq!(
            orders[2],
            order_by_pairwise_comparison(&strings, &ASCENDING)
        );
        assert_eq!(
            orders[3],
            order_by_pairwise_comparison(&strings, &DESCENDING)
        );
    }

    /// A table of `row_groups_per_file` row groups of each of `files`, in turn,
    /// then of each of them once more, so every file has two runs of row
    /// groups.
    fn table_of_files(files: &[OpenFile], row_groups_per_file: usize) -> Arc<ParquetTable> {
        let dummy = dummy_row_group();
        let row_groups = files
            .iter()
            .chain(files)
            .enumerate()
            .flat_map(|(run, open_file)| {
                let dummy = dummy.clone();
                (0..row_groups_per_file).map(move |index_in_run| {
                    Arc::new(RowGroupMetadata {
                        open_file: open_file.clone(),
                        file_row_group_idx: (run / files.len()) * row_groups_per_file
                            + index_in_run,
                        ..dummy.as_ref().clone()
                    })
                })
            })
            .collect();
        Arc::new(ParquetTable::new(row_groups))
    }

    #[test]
    fn a_row_group_is_assigned_the_node_its_file_and_index_in_it_hash_to() {
        let directory = tempfile::tempdir().unwrap();
        let open_local = |name: &str| {
            let path = directory.path().join(name);
            std::fs::write(&path, name).unwrap();
            OpenFile::Local(LocalFile::new(std::fs::File::open(&path).unwrap(), &path).unwrap())
        };
        let open_remote = |url: &str| {
            OpenFile::Remote(Arc::new(
                RemoteFile::open(url.parse().unwrap(), None, 10).unwrap(),
            ))
        };
        let files = [
            open_local("first"),
            open_local("second"),
            open_remote("https://store.example/table/data/part-0.parquet"),
            open_remote("https://store.example/table/data/part-1.parquet"),
            // The same object as the one before it, opened again.
            open_remote("https://store.example/table/data/part-1.parquet"),
        ];
        let table = table_of_files(&files, 40);

        let nodes = assign_affinity_nodes(&table, 3);

        let hashed_nodes: Vec<usize> = table
            .row_groups
            .iter()
            .map(|row_group| {
                let mut hasher = DefaultHasher::new();
                row_group.open_file.hash(&mut hasher);
                row_group.file_row_group_idx.hash(&mut hasher);
                (hasher.finish() % 3) as usize
            })
            .collect();
        assert_eq!(nodes, hashed_nodes);
    }

    /// The row groups a worker on node 0 claims from `factory`'s queues, in
    /// the order it claims them.
    fn claim_all(factory: RowGroupInjectorFactory) -> Vec<QueryRowGroupMetadata> {
        let injector = RowGroupInjector {
            table: factory.table,
            row_group_queues: factory.row_group_queues,
            queues_claimed_first: factory.queues_claimed_first,
            numa_node_idx: 0,
            filter: factory.filter,
            speculation: factory.speculation,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        std::iter::from_fn(|| injector.steal()).collect()
    }

    #[test]
    fn row_groups_are_claimed_in_scan_order_each_as_the_tables_own() {
        let table = Arc::new(ParquetTable::new(vec![
            sized_row_group(10),
            sized_row_group(30),
            sized_row_group(20),
        ]));
        let (_, needing_a_read) = RowGroupInjectorFactory::create_by_expected_need(
            &table,
            Projection::columns([0]),
            None,
            None,
            Arc::default(),
            1,
        );

        let claimed = claim_all(needing_a_read);

        let claimed_indices: Vec<usize> =
            claimed.iter().map(|row_group| row_group.index()).collect();
        assert_eq!(claimed_indices, vec![1, 2, 0]);
        assert!(claimed.iter().all(|row_group| Arc::ptr_eq(
            &row_group.row_group_metadata,
            &table.row_groups[row_group.index()]
        )));
    }

    #[test]
    fn a_row_group_holding_cached_pages_is_claimed_from_the_in_memory_queues() {
        let table = Arc::new(ParquetTable::new(vec![
            sized_row_group(10),
            sized_row_group(30),
            sized_row_group(20),
        ]));
        table.row_groups[2]
            .live_decompressed_pages
            .store(1, Ordering::Relaxed);
        let (in_memory, needing_a_read) = RowGroupInjectorFactory::create_by_expected_need(
            &table,
            Projection::columns([0]),
            None,
            None,
            Arc::default(),
            1,
        );

        let claimed: [Vec<usize>; 2] = [claim_all(in_memory), claim_all(needing_a_read)]
            .map(|claimed| claimed.iter().map(|row_group| row_group.index()).collect());

        assert_eq!(claimed, [vec![2], vec![1, 0]]);
    }

    #[test]
    fn a_row_group_the_filter_rejects_is_never_handed_out() {
        let table = Arc::new(ParquetTable::new(vec![
            sized_row_group(10),
            sized_row_group(30),
            sized_row_group(20),
        ]));
        let rejects_the_largest: RowGroupFilter =
            Arc::new(|row_group| row_group.columns[0].total_compressed_size != 30);
        let (_, needing_a_read) = RowGroupInjectorFactory::create_by_expected_need(
            &table,
            Projection::columns([0]),
            Some(rejects_the_largest),
            None,
            Arc::default(),
            1,
        );

        let claimed: Vec<usize> = claim_all(needing_a_read)
            .iter()
            .map(|row_group| row_group.index())
            .collect();

        assert_eq!(claimed, vec![2, 0]);
    }
}
