//! Work-stealing source that feeds row groups into the fetching pipeline.
//!
//! [`create_scan_source`] pre-loads every row group from a [`ParquetTable`]
//! into shared [`Injector`] queues, one per NUMA node for the row groups
//! expected to be in memory and one per node for those expected to need a
//! read. Each worker gets a [`RowGroupInjector`] over the first kind and a
//! [`ReadInjector`] over the second (via [`RootChannelFactory`]), which claim
//! from their node's queue on demand: the in-memory ones as the scan's input
//! channel, taken when the worker has no other work, and the others for its
//! fetcher to ask for ahead of the worker's CPU work.
//!
//! The queues are filled when the scan's operators are built, by the first
//! worker to build one of them (see [`LazyScanQueues`]): filling them asks
//! the pool's caches what they hold, which a worker does. No worker waits
//! for them: one that builds meanwhile finds nothing to claim until they are
//! filled.
//!
//! A row group is expected to be in memory when the decompressed cache holds
//! pages of it at the time the queues are filled. That is a guess: the pages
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
//!
//! A row group of a file whose deleted positions are still to be read is
//! queued only once they are: the file is claimed first, as one
//! [`FileAwaitingDeletes`], by the one worker whose fetcher reads them, and
//! its row groups are queued once every position is gathered, by whichever
//! worker gathers the last (see [`FilesAwaitingDeletes`] and
//! [`crate::reading::deleted_positions`]). The positions are held by those
//! row groups alone, so a scan holds the positions of the files it is
//! reading and of no other. The row groups queued this way go to queues of
//! their own (see [`ReleasedQueue`]), which the workers push to side by side
//! and claim from before the queues filled when the scan started. Each
//! goes to the queue of its own node, whichever worker read its file's
//! positions, and is claimed like any row group: by a worker of that node,
//! or of another once its own has none left.

use crate::types::deletes::FileDeletes;
use crate::types::deletion_bitmap::DeletionBitmap;
use crate::types::metadata::{QueryRowGroupMetadata, RowGroupMetadata, RowSelection};
use crate::types::projection::Projection;
use crate::types::requests::RowGroupRequest;
use crate::types::table::ParquetTable;
use arrow_array::{ArrayRef, Scalar};
use crossbeam_deque::{Injector, Steal};
use dispatch::io::OpenFile;
use dispatch::memory::{PageCaches, memory_ctx};
use dispatch::{Receiver, RootChannelFactory};
use std::cmp::{Ordering as CmpOrdering, Reverse};
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, TryLockError};

use crate::reading::scan_live_stats::ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER;
use crate::{RowGroupFilter, ScanOrder};

/// The NUMA node a row group is assigned to, by a hash of its stable identity
/// (its file and its index within that file). Deterministic across queries so
/// assignment is sticky for as long as the file stays open, and uniform enough
/// to split any table's row groups evenly across nodes.
fn affinity_node(row_group: &RowGroupMetadata, node_count: usize) -> usize {
    let mut hasher = DefaultHasher::new();
    row_group.open_file.hash(&mut hasher);
    row_group.file_row_group_idx.hash(&mut hasher);
    (hasher.finish() % node_count as u64) as usize
}

use crate::types::table::scalar_lt;

/// Steal order for the row groups of `table` under a Top-N's [`ScanOrder`]:
/// indices sorted so the most-promising row group (smallest `min` ascending,
/// largest `max` descending) is handed out first, making the dynamic boundary
/// tighten before the bulk of the data is touched. Row groups lacking the stat
/// can't be pruned (missing stats are never eliminated), so they must be read
/// regardless — they go last. Reordering is purely an optimization: any order is
/// correct (the Top-N re-sorts), this just minimizes how much gets read.
fn steal_order(table: &ParquetTable, order: &ScanOrder) -> Vec<usize> {
    let n = table.row_groups.len();
    let mut keyed: Vec<(usize, Scalar<ArrayRef>)> = Vec::with_capacity(n);
    let mut unkeyed: Vec<usize> = Vec::new();
    for idx in 0..n {
        let stat = table.row_groups[idx]
            .column_statistics(order.column_idx)
            .and_then(|s| if order.descending { s.max() } else { s.min() });
        match stat {
            Some(scalar) => keyed.push((idx, scalar)),
            None => unkeyed.push(idx),
        }
    }
    keyed.sort_by(|(_, a), (_, b)| {
        // Smallest `min` first when ascending; largest `max` first when
        // descending (reverse the ascending comparison).
        let ord = if scalar_lt(a, b) {
            CmpOrdering::Less
        } else if scalar_lt(b, a) {
            CmpOrdering::Greater
        } else {
            CmpOrdering::Equal
        };
        if order.descending { ord.reverse() } else { ord }
    });
    let mut result: Vec<usize> = keyed.into_iter().map(|(idx, _)| idx).collect();
    result.extend(unkeyed);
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
    let mut order: Vec<usize> = (0..table.row_groups.len()).collect();
    let projected_size = |idx: usize| -> i64 {
        let row_group = &table.row_groups[idx];
        projection
            .indices()
            .iter()
            .map(|&col| row_group.columns[col].total_compressed_size)
            .sum()
    };
    // The cache counters move concurrently (other queries insert and evict
    // pages mid-sort), so each must be read exactly once - a per-comparison
    // re-read hands the sort an inconsistent ordering. sort_by_cached_key
    // guarantees the single read.
    order.sort_by_cached_key(|&idx| {
        Reverse((
            table.row_groups[idx]
                .live_decompressed_pages
                .load(Ordering::Relaxed),
            projected_size(idx),
        ))
    });
    order
}

/// A data file some of whose deleted positions are still to be read, with
/// the row groups of it a scan reads, which wait for them. Whoever takes it
/// off a queue is the only one to read the positions.
pub struct FileAwaitingDeletes {
    deletes: Arc<FileDeletes>,
    /// The file's row groups the scan reads, in the order it claims them.
    row_groups: Vec<QueryRowGroupMetadata>,
    /// Whether the decompressed cache held, when the scan started, every
    /// page of the columns the scan reads of any of the row groups: reading
    /// the file's deleted positions is then all that row group waits for.
    has_cached_row_groups: bool,
    /// The file's place in a Top-N scan's allowance of outstanding claims,
    /// held while its positions are read.
    reservation: Option<SpeculationReservation>,
}

impl FileAwaitingDeletes {
    pub fn deletes(&self) -> &Arc<FileDeletes> {
        &self.deletes
    }

    pub fn row_groups(&self) -> &[QueryRowGroupMetadata] {
        &self.row_groups
    }

    /// The data file, as the caches identify it.
    pub fn open_file(&self) -> &OpenFile {
        let row_group = self.row_groups.first();
        let row_group = row_group.expect("a file is claimed with a row group left to read");
        &row_group.get_metadata().open_file
    }

    /// Whether the decompressed cache held, when the scan started, every
    /// page of the columns the scan reads of any of the row groups.
    pub fn has_cached_row_groups(&self) -> bool {
        self.has_cached_row_groups
    }
}

/// What a fetcher asks for next.
pub enum NextRead {
    /// The projected column chunks of a row group.
    RowGroup(QueryRowGroupMetadata),
    /// The deleted positions of a file, which its row groups wait for.
    FileDeletes(FileAwaitingDeletes),
}

/// A queue per NUMA node.
type NodeQueues<T> = Vec<Injector<T>>;

/// A queue a scan's workers claim from.
trait ClaimQueue<T> {
    fn is_empty(&self) -> bool;

    /// One attempt to take an item, which another worker at the queue may
    /// defeat ([`Steal::Retry`]).
    fn steal(&self) -> Steal<T>;
}

impl<T> ClaimQueue<T> for Injector<T> {
    fn is_empty(&self) -> bool {
        Injector::is_empty(self)
    }

    fn steal(&self) -> Steal<T> {
        Injector::steal(self)
    }
}

/// How many parts a [`ReleasedQueue`] is in.
const RELEASED_QUEUE_PARTS: usize = 16;

/// A queue that a scan's workers push to as well as claim from: the row
/// groups of the files whose deleted positions the scan has read.
///
/// Many workers release files at the same moment, each pushing a file's row
/// groups one after the other, and pushes to one [`Injector`] retry against
/// one another until most of a push is retries. So the queue is in parts: a
/// worker pushes to the part its index falls on, and a claim looks through
/// the parts starting at the claiming worker's own.
struct ReleasedQueue<T> {
    parts: Box<[Injector<T>]>,
    queued: QueuedCount,
}

/// How many items are in the parts of a [`ReleasedQueue`] or about to be
/// pushed to one, for a claim to find the queue empty by one load. Every
/// worker at the queue writes it, so it has cache lines to itself.
#[repr(align(128))]
struct QueuedCount(AtomicUsize);

impl<T> ReleasedQueue<T> {
    fn new() -> Self {
        Self {
            parts: (0..RELEASED_QUEUE_PARTS).map(|_| Injector::new()).collect(),
            queued: QueuedCount(AtomicUsize::new(0)),
        }
    }

    /// The part the calling thread pushes to and claims from first.
    fn own_part(&self) -> usize {
        dispatch::worker::WORKER_IDX.get() % self.parts.len()
    }

    fn push(&self, item: T) {
        // Counted before it is pushed, so the count is never below what the
        // parts hold: a claim may look for an item that is not there yet,
        // and never misses one that is.
        self.queued.0.fetch_add(1, Ordering::Release);
        self.parts[self.own_part()].push(item);
    }
}

impl<T> ClaimQueue<T> for ReleasedQueue<T> {
    fn is_empty(&self) -> bool {
        self.queued.0.load(Ordering::Acquire) == 0
    }

    fn steal(&self) -> Steal<T> {
        let first = self.own_part();
        let mut lost_a_race = false;
        for offset in 0..self.parts.len() {
            let part = &self.parts[(first + offset) % self.parts.len()];
            if part.is_empty() {
                continue;
            }
            match part.steal() {
                Steal::Success(item) => {
                    self.queued.0.fetch_sub(1, Ordering::Release);
                    return Steal::Success(item);
                }
                Steal::Retry => lost_a_race = true,
                Steal::Empty => {}
            }
        }
        if lost_a_race {
            Steal::Retry
        } else {
            Steal::Empty
        }
    }
}

/// Everything a scan of one table still has to claim, shared by its workers.
struct ScanQueues {
    /// The row groups expected to be in memory, ready to be read, that
    /// waited for nothing when the scan started.
    in_memory: NodeQueues<QueryRowGroupMetadata>,
    /// The row groups expected to be in memory whose file's deleted positions
    /// have been read since the scan started, by node. They are claimed
    /// before `in_memory`, as `released_reads` are before `reads`.
    released_in_memory: Vec<ReleasedQueue<QueryRowGroupMetadata>>,
    /// The row groups expected to need a read and the files whose deleted
    /// positions are still to be read, in the order the scan claims them.
    reads: NodeQueues<NextRead>,
    /// The row groups expected to need a read whose file's deleted positions
    /// have been read since the scan started, by node. They are claimed
    /// before `reads`: their positions are held from the moment they are
    /// read.
    released_reads: Vec<ReleasedQueue<QueryRowGroupMetadata>>,
    /// The files whose deleted positions are still to be read that have a
    /// row group whose every page of the columns the scan reads was in the
    /// decompressed cache when the scan started. One small read makes
    /// those row groups ready, so these are read before anything in `reads`.
    files_with_cached_row_groups: Injector<FileAwaitingDeletes>,
    /// The files whose row groups are not in a queue yet: waiting in one
    /// themselves, or with their deleted positions on their way.
    unreleased_files: AtomicUsize,
    /// Those of `unreleased_files` that came from
    /// `files_with_cached_row_groups`.
    unreleased_files_with_cached_row_groups: AtomicUsize,
    /// The row groups neither claimed nor pruned yet: those in a queue and
    /// those waiting for their file's deleted positions (see
    /// [`ScanQueues::note_claimed`]).
    unclaimed_row_groups: AtomicUsize,
    filter: Option<RowGroupFilter>,
    speculation: Option<Arc<SpeculationGate>>,
}

/// The allowance on outstanding claims while the boundary has not yet proven
/// it can prune (see [`ScanQueues::acquire_speculation_ticket`]). The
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
/// [`ScanQueues::acquire_speculation_ticket`]).
///
/// A file whose deleted positions are still to be read holds one slot of the
/// allowance from its claim until its row groups are queued, so the scan asks
/// for the positions of no more files than it may claim row groups.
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
}

/// A reserved slot in the speculation allowance, held from queue pop to claim
/// admission (see [`ScanQueues::acquire_speculation_ticket`]). Dropping
/// the ticket releases the reservation, so every claim path that produces no
/// row group gives its slot back without further ceremony.
enum SpeculationTicket<'a> {
    /// The scan is not throttled (no Top-N boundary): claims need no
    /// reservation.
    Unthrottled,
    /// A claim's reservation in the speculation allowance.
    Reserved(&'a Arc<SpeculationGate>),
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

    /// Keep the reservation for as long as a claimed file's deleted
    /// positions are on their way.
    fn hold_for_file(self) -> Option<SpeculationReservation> {
        let reservation = match &self {
            SpeculationTicket::Unthrottled => None,
            SpeculationTicket::Reserved(gate) => Some(SpeculationReservation(Arc::clone(gate))),
        };
        std::mem::forget(self);
        reservation
    }
}

/// A slot of the speculation allowance held past the claim that reserved it.
/// Dropping it gives the slot back.
struct SpeculationReservation(Arc<SpeculationGate>);

impl Drop for SpeculationReservation {
    fn drop(&mut self) {
        self.0.outstanding.fetch_sub(1, Ordering::Relaxed);
    }
}

impl ScanQueues {
    /// Count one row group as claimed or pruned, and wake the pool when the
    /// last one goes. A worker can park without having finished its pipeline
    /// while a row group is left: it found the queues not empty and then
    /// nothing to claim, because another worker took the row group in
    /// between or a Top-N scan's throttle turned it away. Neither the drain
    /// nor the finish cascade wakes such a worker on its own: a claim sends
    /// it nothing, and the finish protocol needs *every* worker to run its
    /// own finalization. Without this wake the query hangs with the pool
    /// parked one step short of done.
    fn note_claimed(&self) {
        if self.unclaimed_row_groups.fetch_sub(1, Ordering::Relaxed) == 1 {
            dispatch::waker::waker_set().notify_all();
        }
    }

    /// Admit a claimed row group, or `None` (and release the ticket) when the
    /// row-group filter proves it holds no matching row, which is reported
    /// through `custom_stat_sender`. `node` is the claiming worker's.
    fn admit_unless_pruned(
        &self,
        row_group: QueryRowGroupMetadata,
        ticket: SpeculationTicket<'_>,
        node: usize,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> Option<QueryRowGroupMetadata> {
        self.note_claimed();
        if let Some(filter) = &self.filter
            && !filter(row_group.get_metadata())
        {
            custom_stat_sender.report(ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER, || {
                row_group.row_group_metadata.describe_for_live_stats()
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
            dispatch::waker::waker_set().notify_one_near(node);
        }
        ticket.transfer_to_row_group();
        Some(row_group)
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
        let Some(speculation) = &self.speculation else {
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

    /// Drop the row groups of a claimed `file` the row-group filter proves
    /// hold no matching row, each reported through `custom_stat_sender`.
    /// `None` when that is all of them: the file's deleted positions are then
    /// never read.
    fn drop_pruned_row_groups(
        &self,
        mut file: FileAwaitingDeletes,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> Option<FileAwaitingDeletes> {
        if let Some(filter) = &self.filter {
            file.row_groups.retain(|row_group| {
                let is_kept = filter(row_group.get_metadata());
                if !is_kept {
                    self.note_claimed();
                    custom_stat_sender.report(ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER, || {
                        row_group.row_group_metadata.describe_for_live_stats()
                    });
                }
                is_kept
            });
        }
        if file.row_groups.is_empty() {
            self.note_file_released(file.has_cached_row_groups);
            return None;
        }
        Some(file)
    }

    /// Count one file as done with: its row groups queued, or all pruned.
    /// The pool is woken when a count runs out, for the workers that found
    /// nothing to claim while it had not: once no file with a cached row
    /// group is left a Top-N scan claims its reads, and once no file is left
    /// every worker owes its finish.
    fn note_file_released(&self, had_cached_row_groups: bool) {
        let was_last_with_cached_row_groups = had_cached_row_groups
            && self
                .unreleased_files_with_cached_row_groups
                .fetch_sub(1, Ordering::AcqRel)
                == 1;
        let was_last = self.unreleased_files.fetch_sub(1, Ordering::AcqRel) == 1;
        if was_last || was_last_with_cached_row_groups {
            dispatch::waker::waker_set().notify_all();
        }
    }
}

/// The files of a table scan whose deleted positions are still to be read,
/// as each worker's fetcher takes and gives them back.
#[derive(Clone)]
pub struct FilesAwaitingDeletes {
    queues: Arc<LazyScanQueues>,
}

impl ScanQueues {
    /// Whether no row group expected to be in memory is left to claim for
    /// now: one of a file whose deleted positions are still to be read is in
    /// no queue yet.
    fn has_no_in_memory_row_group(&self) -> bool {
        self.in_memory.iter().all(|queue| queue.is_empty())
            && self.released_in_memory.iter().all(|queue| queue.is_empty())
    }
}

impl FilesAwaitingDeletes {
    /// Claim a file with a row group the decompressed cache held the scan's
    /// columns of when the scan started, less the row groups the
    /// row-group filter rules out, each reported through
    /// `custom_stat_sender`.
    pub fn take_file_with_cached_row_groups(
        &self,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> Option<FileAwaitingDeletes> {
        let queues = self.queues.get()?;
        loop {
            match queues.files_with_cached_row_groups.steal() {
                Steal::Success(file) => {
                    if let Some(file) = queues.drop_pruned_row_groups(file, custom_stat_sender) {
                        return Some(file);
                    }
                }
                Steal::Empty => return None,
                Steal::Retry => {}
            }
        }
    }

    /// Queue the row groups of `file` now that `deleted`, every position
    /// deleted from it, is read: each holds the positions from here on, and
    /// goes to the row groups expected to be in memory when the decompressed
    /// cache holds pages of it, to those expected to need a read otherwise.
    pub fn release(&self, file: FileAwaitingDeletes, deleted: &Arc<DeletionBitmap>) {
        let FileAwaitingDeletes {
            row_groups,
            has_cached_row_groups,
            reservation,
            ..
        } = file;
        let queues = self.queues.get();
        let queues = queues.expect("a file is claimed from the queues once they are filled");
        let node_count = queues.in_memory.len();
        for mut row_group in row_groups {
            row_group.hold_deleted_rows(deleted);
            let metadata = row_group.get_metadata();
            let node = affinity_node(metadata, node_count);
            if metadata.live_decompressed_pages.load(Ordering::Relaxed) > 0 {
                queues.released_in_memory[node].push(row_group);
            } else {
                queues.released_reads[node].push(row_group);
            }
            // A push into a queue, unlike a channel send, wakes nobody.
            dispatch::waker::waker_set().notify_one_near(node);
        }
        // The row groups are queued before the file stops counting, so the
        // scan never looks drained in between.
        queues.note_file_released(has_cached_row_groups);
        drop(reservation);
    }

    /// Whether a worker of `node` has an in-memory row group of its node to
    /// take before it decodes the positions of one more file. A Top-N scan
    /// says no whatever is queued: its throttle may keep a worker from a row
    /// group that is there, and a file whose positions wait holds a slot of
    /// the allowance the throttle counts. Queues still to be filled have
    /// none to take yet.
    pub fn has_in_memory_row_group_to_take(&self, node: usize) -> bool {
        self.queues.get().is_some_and(|queues| {
            queues.speculation.is_none()
                && !(queues.in_memory[node].is_empty()
                    && queues.released_in_memory[node].is_empty())
        })
    }

    /// Whether a file with a row group that waits for nothing but its
    /// deleted positions is still to have its row groups queued: in-memory
    /// work is still to come, which a read that has come back waits behind.
    /// Queues still to be filled may hold such a file.
    pub fn has_unreleased_files_with_cached_row_groups(&self) -> bool {
        self.queues.get().is_none_or(|queues| {
            queues
                .unreleased_files_with_cached_row_groups
                .load(Ordering::Acquire)
                > 0
        })
    }

    /// Whether a file's row groups are still to be queued: no worker is done
    /// while one is, as any of them may be the one to read those. Queues
    /// still to be filled may hold such a file.
    pub fn has_unreleased_files(&self) -> bool {
        let queues = self.queues.get();
        queues.is_none_or(|queues| queues.unreleased_files.load(Ordering::Acquire) > 0)
    }
}

/// Factory of each worker's [`RowGroupInjector`] over the row groups of a
/// scan expected to be in memory (see [`create_scan_source`]).
#[derive(Clone)]
pub struct RowGroupInjectorFactory {
    queues: Arc<LazyScanQueues>,
}

/// Factory of each worker's [`ReadInjector`] over what a scan has to ask
/// reads for (see [`create_scan_source`]).
#[derive(Clone)]
pub struct ReadInjectorFactory {
    queues: Arc<LazyScanQueues>,
}

/// Factory of each worker's [`FilesAwaitingDeletes`] over the files of a
/// scan whose deleted positions are still to be read (see
/// [`create_scan_source`]).
#[derive(Clone)]
pub struct FilesAwaitingDeletesFactory {
    queues: Arc<LazyScanQueues>,
}

impl FilesAwaitingDeletesFactory {
    /// Runs on the worker thread, as the scan's queues are filled by the
    /// first worker to build a handle on them.
    pub(crate) fn build(&self) -> FilesAwaitingDeletes {
        self.queues.fill_unless_taken();
        FilesAwaitingDeletes {
            queues: self.queues.clone(),
        }
    }
}

/// A scan's queues, filled by the first worker to build an operator of the
/// scan, on that worker: filling them asks the caches of the pool the scan
/// runs on what they hold, which a worker does.
///
/// No worker waits for them. A worker that builds an operator of the scan
/// meanwhile is handed queues still to be filled: it finds nothing in them to
/// claim and the scan unfinished, as a worker does whose claim a Top-N scan's
/// throttle turns away, and the pool is woken once they are filled.
struct LazyScanQueues {
    /// What fills the queues, until a worker takes it to.
    fill: Mutex<Option<FillScanQueues>>,
    filled: OnceLock<ScanQueues>,
}

type FillScanQueues = Box<dyn FnOnce() -> ScanQueues + Send>;

impl LazyScanQueues {
    /// Fill the queues on the calling worker, unless a worker has taken that
    /// on before it.
    fn fill_unless_taken(&self) {
        let fill = match self.fill.try_lock() {
            Ok(mut fill) => fill.take(),
            // The worker holding the lock is taking the fill, or finding it
            // taken.
            Err(TryLockError::WouldBlock) => None,
            Err(TryLockError::Poisoned(_)) => unreachable!("taking the fill never panics"),
        };
        let Some(fill) = fill else {
            return;
        };
        let is_first_fill = self.filled.set(fill()).is_ok();
        assert!(is_first_fill, "a scan's queues are filled once");
        // A worker that found the queues still to be filled may have parked,
        // and a push into a queue, unlike a channel send, wakes nobody.
        dispatch::waker::waker_set().notify_all();
    }

    /// The queues, once they are filled.
    fn get(&self) -> Option<&ScanQueues> {
        self.filled.get()
    }
}

/// Whether a scan of `table` has a file whose deleted positions it is still
/// to read: one with positions planning left unread and a row group whose
/// live rows `counted_live_rows` does not count (see
/// [`create_scan_source`]). It is told from the table's metadata, so a scan
/// knows which stages it has before its queues are filled.
pub(crate) fn has_files_awaiting_deletes(
    table: &ParquetTable,
    counted_live_rows: &[Option<usize>],
) -> bool {
    let row_groups = table.row_groups.iter().enumerate();
    row_groups
        .filter(|(index, _)| counted_live_rows.get(*index).copied().flatten().is_none())
        .any(|(_, row_group)| {
            let deletes = row_group.deletes.as_ref();
            deletes.is_some_and(|deletes| !deletes.is_read())
        })
}

/// What a scan of `table` claims, as the factories of three handles on the
/// same queues: the row groups expected to be in memory, what is expected to
/// need a read, and the files whose deleted positions are still to be read.
/// The queues are filled once, by the first worker to build a handle, and no
/// other worker waits for that (see [`LazyScanQueues`]).
///
/// Each row group is pushed into its affinity node's queue of its kind
/// (`node_count` queues of each kind): expected to be in memory when the
/// decompressed cache holds pages of it, expected to need a read otherwise.
/// The kinds share the filter and the Top-N throttle, so a scan is pruned and
/// throttled as one. When `filter` is set, each row group is offered to it on
/// claim and skipped if it returns `false`. When `scan_order` is set (a Top-N
/// boundary on one key), row groups are pushed in that key's order so the
/// most-promising are claimed first and the boundary prunes the rest;
/// otherwise decompressed-cache-covered row groups go first, largest-first
/// within a tie (see [`plain_scan_order`]).
///
/// A row group whose file has deleted positions still to be read is in no
/// queue: it waits with the file's other row groups, as one
/// [`FileAwaitingDeletes`], until whoever claims the file has read them. A
/// file is claimed ahead of every read when its deleted positions are all
/// that a row group of it waits for: the decompressed cache of the pool the
/// scan runs on holds every page of the columns the scan reads of that row
/// group. Pages of the row group's other columns
/// do not count, as its read would still follow. The cache is asked only
/// about a row group it holds some page of, and asking pins nothing and
/// leaves the order it evicts in as it was. Any other file is claimed among
/// the reads: in a Top-N scan where its most promising row group stands in
/// the key's order, and after every row group that waits for nothing
/// otherwise, so a plain scan reads no deleted position before it has to.
///
/// A scan that emits no column and is not asked which rows it emits waits
/// for the deleted positions of no file whose live rows are counted:
/// `counted_live_rows` holds, by row group index, how many rows such a row
/// group emits, and the row group is queued as one that waits for nothing.
/// Any other scan passes none.
pub fn create_scan_source(
    table: &Arc<ParquetTable>,
    projection: Projection,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    outstanding_row_groups: Arc<AtomicUsize>,
    node_count: usize,
    counted_live_rows: &[Option<usize>],
) -> (
    RowGroupInjectorFactory,
    ReadInjectorFactory,
    FilesAwaitingDeletesFactory,
) {
    let table = table.clone();
    let counted_live_rows = counted_live_rows.to_vec();
    let fill: FillScanQueues = Box::new(move || {
        fill_scan_queues(
            &table,
            projection,
            filter,
            scan_order,
            outstanding_row_groups,
            node_count,
            memory_ctx().page_caches(),
            &counted_live_rows,
        )
    });
    let queues = Arc::new(LazyScanQueues {
        fill: Mutex::new(Some(fill)),
        filled: OnceLock::new(),
    });
    (
        RowGroupInjectorFactory {
            queues: queues.clone(),
        },
        ReadInjectorFactory {
            queues: queues.clone(),
        },
        FilesAwaitingDeletesFactory { queues },
    )
}

/// The queues of a scan of `table` (see [`create_scan_source`]), filled as
/// the decompressed cache of `page_caches` stands now.
#[allow(clippy::too_many_arguments)]
fn fill_scan_queues(
    table: &Arc<ParquetTable>,
    projection: Projection,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    outstanding_row_groups: Arc<AtomicUsize>,
    node_count: usize,
    page_caches: &PageCaches,
    counted_live_rows: &[Option<usize>],
) -> ScanQueues {
    let order = match &scan_order {
        Some(order) => steal_order(table, order),
        None => plain_scan_order(table, &projection),
    };
    let is_top_n = scan_order.is_some();

    /// One step of the scan's order.
    enum Claim {
        RowGroup(QueryRowGroupMetadata),
        /// The file at this index of `files`, standing where the first of
        /// its row groups does.
        File(usize),
    }
    let mut claims = Vec::with_capacity(order.len());
    let mut files: Vec<Option<FileAwaitingDeletes>> = Vec::new();
    let mut file_indices: HashMap<*const FileDeletes, usize> = HashMap::new();
    for &index in &order {
        let row_group = QueryRowGroupMetadata::new(table, index, RowSelection::All);
        let row_group = match counted_live_rows.get(index).copied().flatten() {
            Some(live_rows) if row_group.awaits_deleted_rows() => {
                row_group.with_counted_live_rows(live_rows as u64)
            }
            _ => row_group,
        };
        if !row_group.awaits_deleted_rows() {
            claims.push(Claim::RowGroup(row_group));
            continue;
        }
        let deletes = row_group
            .get_metadata()
            .deletes
            .clone()
            .expect("a row group awaits the deleted rows of its file's deletes");
        let file_index = *file_indices
            .entry(Arc::as_ptr(&deletes))
            .or_insert_with(|| {
                claims.push(Claim::File(files.len()));
                files.push(Some(FileAwaitingDeletes {
                    deletes,
                    row_groups: Vec::new(),
                    has_cached_row_groups: false,
                    reservation: None,
                }));
                files.len() - 1
            });
        let file = files[file_index].as_mut().expect("no file is queued yet");
        // One row group settles it for the file, so the cache is asked about
        // the file's row groups only until it holds one of them.
        if !file.has_cached_row_groups {
            let holds_pages = row_group
                .get_metadata()
                .live_decompressed_pages
                .load(Ordering::Relaxed)
                > 0;
            file.has_cached_row_groups = holds_pages
                && RowGroupRequest::would_read_nothing(&row_group, &projection, page_caches);
        }
        file.row_groups.push(row_group);
    }

    let queues = ScanQueues {
        in_memory: (0..node_count).map(|_| Injector::new()).collect(),
        released_in_memory: (0..node_count).map(|_| ReleasedQueue::new()).collect(),
        reads: (0..node_count).map(|_| Injector::new()).collect(),
        released_reads: (0..node_count).map(|_| ReleasedQueue::new()).collect(),
        files_with_cached_row_groups: Injector::new(),
        unreleased_files: AtomicUsize::new(files.len()),
        unreleased_files_with_cached_row_groups: AtomicUsize::new(
            files
                .iter()
                .flatten()
                .filter(|file| file.has_cached_row_groups)
                .count(),
        ),
        unclaimed_row_groups: AtomicUsize::new(order.len()),
        filter,
        speculation: is_top_n.then(|| {
            Arc::new(SpeculationGate {
                outstanding: outstanding_row_groups,
                admitted_claims: AtomicUsize::new(0),
            })
        }),
    };
    let mut files_read_last = Vec::new();
    for claim in claims {
        match claim {
            Claim::RowGroup(row_group) => {
                let metadata = row_group.get_metadata();
                let node = affinity_node(metadata, node_count);
                if metadata.live_decompressed_pages.load(Ordering::Relaxed) > 0 {
                    queues.in_memory[node].push(row_group);
                } else {
                    queues.reads[node].push(NextRead::RowGroup(row_group));
                }
            }
            Claim::File(file_index) => {
                let file = files[file_index].take().expect("a file is queued once");
                if file.has_cached_row_groups {
                    queues.files_with_cached_row_groups.push(file);
                } else if is_top_n {
                    let node = affinity_node(file.row_groups[0].get_metadata(), node_count);
                    queues.reads[node].push(NextRead::FileDeletes(file));
                } else {
                    files_read_last.push(file);
                }
            }
        }
    }
    for file in files_read_last {
        let node = affinity_node(file.row_groups[0].get_metadata(), node_count);
        queues.reads[node].push(NextRead::FileDeletes(file));
    }
    queues
}

impl RootChannelFactory<QueryRowGroupMetadata> for RowGroupInjectorFactory {
    type Receiver = RowGroupInjector;

    /// Runs on the worker thread, so the receiver can snapshot which node's
    /// queue is local to it, and the scan's queues are filled by the first
    /// worker to build a handle on them. `context` is the fetcher's, which
    /// the receiver feeds and reports as.
    fn build(self, context: &dispatch::OperatorBuildContext) -> Self::Receiver {
        self.queues.fill_unless_taken();
        RowGroupInjector {
            numa_node_idx: dispatch::worker::current_node(),
            queues: self.queues,
            custom_stat_sender: context.create_custom_stat_sender(),
        }
    }
}

impl RootChannelFactory<NextRead> for ReadInjectorFactory {
    type Receiver = ReadInjector;

    /// Runs on the worker thread, so the receiver can snapshot which node's
    /// queues are local to it, and the scan's queues are filled by the first
    /// worker to build a handle on them. `context` is the fetcher's, which
    /// the receiver feeds and reports as.
    fn build(self, context: &dispatch::OperatorBuildContext) -> Self::Receiver {
        self.queues.fill_unless_taken();
        ReadInjector {
            numa_node_idx: dispatch::worker::current_node(),
            queues: self.queues,
            custom_stat_sender: context.create_custom_stat_sender(),
        }
    }
}

/// Claim one item of `queue`, a queue of `node`'s or another node's, for a
/// worker of `node`: `None` when the scan is throttled, the queue is empty or
/// another worker was at it, or the item claimed was pruned. A single
/// non-spinning attempt, so a hot loop does not spin on `Steal::Retry`; the
/// next call retries.
fn claim_one<T, C>(
    queues: &ScanQueues,
    queue: &impl ClaimQueue<T>,
    admit: impl FnOnce(T, SpeculationTicket<'_>) -> Option<C>,
) -> Option<C> {
    // This pre-check is a plain load; once the queue drains (every pass
    // for the rest of the query) it avoids an epoch-pinning steal per
    // call.
    if queue.is_empty() {
        return None;
    }
    let ticket = queues.acquire_speculation_ticket()?;
    match queue.steal() {
        Steal::Success(item) => admit(item, ticket),
        // Dropping the ticket releases its reservation; the next call
        // retries.
        Steal::Retry | Steal::Empty => None,
    }
}

/// Claim from the queues of every node, the one of `node` first, until an
/// item is admitted: `None` when the scan is throttled or every queue is
/// drained.
fn claim_from_any_node<T, C>(
    queues: &ScanQueues,
    node_queues: &[impl ClaimQueue<T>],
    node: usize,
    mut admit: impl FnMut(T, SpeculationTicket<'_>) -> Option<C>,
) -> Option<C> {
    let queue_count = node_queues.len();
    // A ticket is acquired only once a non-empty queue is found; a lost
    // steal race or a queue drained under us carries it to the next
    // attempt rather than bouncing the reservation off the gate.
    let mut ticket = None;
    for offset in 0..queue_count {
        let queue = &node_queues[(node + offset) % queue_count];
        while !queue.is_empty() {
            let held = match ticket.take() {
                Some(held) => held,
                None => queues.acquire_speculation_ticket()?,
            };
            match queue.steal() {
                Steal::Success(item) => {
                    // A pruned item released the ticket; keep claiming
                    // (back through the gate) rather than handing the
                    // worker a no-op.
                    if let Some(claimed) = admit(item, held) {
                        return Some(claimed);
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

/// A [`Receiver`] that claims the row groups expected to be in memory from
/// the per-node [`Injector`] queues: its own node's queue on the hot path,
/// other nodes' queues only when its own runs dry.
pub struct RowGroupInjector {
    queues: Arc<LazyScanQueues>,
    /// Index of this worker's node's queue.
    numa_node_idx: usize,
    /// What each row group the scan's filter eliminates is reported through:
    /// the sender of the fetcher this injector feeds. It sends nothing for a
    /// query without live stats.
    custom_stat_sender: dispatch::CustomStatSender,
}

impl RowGroupInjector {
    fn admit(
        &self,
        queues: &ScanQueues,
        row_group: QueryRowGroupMetadata,
        ticket: SpeculationTicket<'_>,
    ) -> Option<QueryRowGroupMetadata> {
        queues.admit_unless_pruned(
            row_group,
            ticket,
            self.numa_node_idx,
            &self.custom_stat_sender,
        )
    }
}

impl Receiver<QueryRowGroupMetadata> for RowGroupInjector {
    /// Queues still to be filled are not empty: the scan's row groups are
    /// on their way into them.
    fn is_empty(&self) -> bool {
        let queues = self.queues.get();
        queues.is_some_and(ScanQueues::has_no_in_memory_row_group)
    }

    /// Pull eagerly from this node's own queue. The injector is the *only*
    /// source of row groups, so it must be reachable from `run_cpu_work` (which
    /// calls `try_recv`), otherwise row groups are claimed only in the worker's
    /// idle branch, one at a time. A pruned row group also returns `None` (it
    /// has been removed; the next call advances).
    fn try_recv(&self) -> Option<QueryRowGroupMetadata> {
        let queues = self.queues.get()?;
        let node = self.numa_node_idx;
        let released = &queues.released_in_memory[node];
        if !released.is_empty() {
            return claim_one(queues, released, |row_group, ticket| {
                self.admit(queues, row_group, ticket)
            });
        }
        claim_one(queues, &queues.in_memory[node], |row_group, ticket| {
            self.admit(queues, row_group, ticket)
        })
    }

    /// Pull on the idle path: drain this node's queue first, then fall back
    /// to other nodes' queues so a node that finished its share keeps its
    /// CPUs busy instead of waiting out the tail.
    fn steal(&self) -> Option<QueryRowGroupMetadata> {
        let queues = self.queues.get()?;
        let node = self.numa_node_idx;
        claim_from_any_node(
            queues,
            &queues.released_in_memory,
            node,
            |row_group, ticket| self.admit(queues, row_group, ticket),
        )
        .or_else(|| {
            claim_from_any_node(queues, &queues.in_memory, node, |row_group, ticket| {
                self.admit(queues, row_group, ticket)
            })
        })
    }
}

/// A [`Receiver`] that claims what a scan asks reads for from the per-node
/// [`Injector`] queues: the row groups whose file's deleted positions were
/// read since the scan started, then the rest in the scan's order.
pub struct ReadInjector {
    queues: Arc<LazyScanQueues>,
    /// Index of this worker's node's queues.
    numa_node_idx: usize,
    /// What each row group the scan's filter eliminates is reported through:
    /// the sender of the fetcher this injector feeds. It sends nothing for a
    /// query without live stats.
    custom_stat_sender: dispatch::CustomStatSender,
}

impl ReadInjector {
    /// Whether a Top-N scan still has a row group expected to be in memory
    /// to claim, or one about to be: no read is claimed until then. Those
    /// row groups are the cheap way to tighten the boundary, and a row group
    /// claimed before it has tightened is read for nothing.
    fn must_wait_for_in_memory_row_groups(queues: &ScanQueues) -> bool {
        queues.speculation.is_some()
            && (queues
                .unreleased_files_with_cached_row_groups
                .load(Ordering::Acquire)
                > 0
                || !queues.has_no_in_memory_row_group())
    }

    /// Admit a claimed read: a row group unless it is pruned, a file unless
    /// all its row groups are. An admitted file keeps the ticket's slot of
    /// the allowance until its row groups are queued.
    fn admit(
        &self,
        queues: &ScanQueues,
        next: NextRead,
        ticket: SpeculationTicket<'_>,
    ) -> Option<NextRead> {
        match next {
            NextRead::RowGroup(row_group) => queues
                .admit_unless_pruned(
                    row_group,
                    ticket,
                    self.numa_node_idx,
                    &self.custom_stat_sender,
                )
                .map(NextRead::RowGroup),
            NextRead::FileDeletes(file) => {
                let mut file = queues.drop_pruned_row_groups(file, &self.custom_stat_sender)?;
                file.reservation = ticket.hold_for_file();
                Some(NextRead::FileDeletes(file))
            }
        }
    }

    fn admit_released(
        &self,
        queues: &ScanQueues,
        row_group: QueryRowGroupMetadata,
        ticket: SpeculationTicket<'_>,
    ) -> Option<NextRead> {
        queues
            .admit_unless_pruned(
                row_group,
                ticket,
                self.numa_node_idx,
                &self.custom_stat_sender,
            )
            .map(NextRead::RowGroup)
    }
}

impl Receiver<NextRead> for ReadInjector {
    /// Queues still to be filled are not empty: what the scan has to ask
    /// reads for is on its way into them.
    fn is_empty(&self) -> bool {
        self.queues.get().is_some_and(|queues| {
            queues.released_reads.iter().all(|queue| queue.is_empty())
                && queues.reads.iter().all(|queue| queue.is_empty())
        })
    }

    /// Claim from this node's own queues. A read must be reachable from the
    /// worker's hot path, otherwise a high-latency remote scan never builds
    /// read-ahead (in-flight reads peak at 1 per worker).
    fn try_recv(&self) -> Option<NextRead> {
        let queues = self.queues.get()?;
        if Self::must_wait_for_in_memory_row_groups(queues) {
            return None;
        }
        let node = self.numa_node_idx;
        let released = &queues.released_reads[node];
        if !released.is_empty() {
            return claim_one(queues, released, |row_group, ticket| {
                self.admit_released(queues, row_group, ticket)
            });
        }
        claim_one(queues, &queues.reads[node], |next, ticket| {
            self.admit(queues, next, ticket)
        })
    }

    /// Claim from the queues of every node, this node's first.
    fn steal(&self) -> Option<NextRead> {
        let queues = self.queues.get()?;
        if Self::must_wait_for_in_memory_row_groups(queues) {
            return None;
        }
        let node = self.numa_node_idx;
        claim_from_any_node(queues, &queues.released_reads, node, |row_group, ticket| {
            self.admit_released(queues, row_group, ticket)
        })
        .or_else(|| {
            claim_from_any_node(queues, &queues.reads, node, |next, ticket| {
                self.admit(queues, next, ticket)
            })
        })
    }
}

/// Factory of a [`RowGroupReads`] over the receiver `row_groups` builds: what
/// a fetcher asks reads for when it is handed row groups alone, as a late
/// materialization's is.
pub struct RowGroupReadsFactory<F>(pub F);

impl<F> RootChannelFactory<NextRead> for RowGroupReadsFactory<F>
where
    F: RootChannelFactory<QueryRowGroupMetadata>,
{
    type Receiver = RowGroupReads<F::Receiver>;

    fn build(self, context: &dispatch::OperatorBuildContext) -> Self::Receiver {
        RowGroupReads(self.0.build(context))
    }
}

/// A [`Receiver`] of row groups as the reads a fetcher asks for.
pub struct RowGroupReads<R>(R);

impl<R: Receiver<QueryRowGroupMetadata>> Receiver<NextRead> for RowGroupReads<R> {
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn try_recv(&self) -> Option<NextRead> {
        self.0.try_recv().map(NextRead::RowGroup)
    }

    fn steal(&self) -> Option<NextRead> {
        self.0.steal().map(NextRead::RowGroup)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::dummy_row_group;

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
            deletes: None,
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

    /// The deletes of a file whose deleted positions are still to be read.
    fn build_unread_deletes() -> Arc<FileDeletes> {
        let blob = crate::types::deletes::DeletedPositionsBlob {
            slice: object_storage::FileSlice {
                file: object_storage::DataFile::local("deleted.bin".into(), 8),
                range: dispatch::io::FileRange::new(0, 8),
            },
            decode: Arc::new(|_, _| Ok(())),
            open_in_place: None,
        };
        let unread = crate::types::deletes::UnreadDeletes::Blob(blob);
        Arc::new(FileDeletes::new(None, Some(unread), None))
    }

    /// A table with a row group per entry of `deletes`, each a row group of
    /// the file whose deletes its entry is.
    fn table_with_deletes(deletes: &[Option<&Arc<FileDeletes>>]) -> Arc<ParquetTable> {
        let row_groups = deletes
            .iter()
            .enumerate()
            .map(|(index, deletes)| {
                Arc::new(RowGroupMetadata {
                    deletes: deletes.cloned(),
                    file_row_group_idx: index,
                    live_decompressed_pages: Arc::default(),
                    ..(*dummy_row_group()).clone()
                })
            })
            .collect();
        Arc::new(ParquetTable::new(row_groups))
    }

    /// The source of a scan of `table` as one worker of a one-node pool
    /// claims from it.
    fn build_scan_source(
        table: &Arc<ParquetTable>,
        filter: Option<RowGroupFilter>,
        scan_order: Option<ScanOrder>,
    ) -> (ReadInjector, FilesAwaitingDeletes) {
        dispatch::memory::init_test_free_pool(0);
        let (_, reads, files) = create_scan_source(
            table,
            Projection::columns([]),
            filter,
            scan_order,
            Arc::default(),
            1,
            &[],
        );
        let files = files.build();
        let reads = ReadInjector {
            queues: reads.queues,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        (reads, files)
    }

    /// What `reads` hands out until it has nothing left, each row group by
    /// its index and each file by the indices of its row groups.
    fn drain_reads(reads: &ReadInjector) -> Vec<Vec<usize>> {
        std::iter::from_fn(|| reads.steal())
            .map(|next| match next {
                NextRead::RowGroup(row_group) => vec![row_group.index()],
                NextRead::FileDeletes(file) => file
                    .row_groups()
                    .iter()
                    .map(QueryRowGroupMetadata::index)
                    .collect(),
            })
            .collect()
    }

    #[test]
    fn a_plain_scan_claims_a_file_awaiting_deletes_after_every_row_group_that_awaits_none() {
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[Some(&deletes), None, Some(&deletes), None]);
        let (reads, _files) = build_scan_source(&table, None, None);

        let claimed = drain_reads(&reads);

        assert_eq!(claimed, vec![vec![1], vec![3], vec![0, 2]]);
    }

    #[test]
    fn a_scan_in_a_keys_order_claims_a_file_awaiting_deletes_where_its_first_row_group_stands() {
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[None, Some(&deletes), None, Some(&deletes)]);
        let order = ScanOrder {
            column_idx: 0,
            descending: false,
        };
        let (reads, _files) = build_scan_source(&table, None, Some(order));

        let claimed = drain_reads(&reads);

        assert_eq!(claimed, vec![vec![0], vec![1, 3], vec![2]]);
    }

    #[test]
    fn a_file_with_a_cached_row_group_is_claimed_ahead_of_the_reads() {
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[None, Some(&deletes), Some(&deletes)]);
        table.row_groups[2]
            .live_decompressed_pages
            .store(1, Ordering::Relaxed);
        let (reads, files) = build_scan_source(&table, None, None);

        let file = files
            .take_file_with_cached_row_groups(&dispatch::CustomStatSender::default())
            .unwrap();
        let claimed = drain_reads(&reads);

        let row_groups: Vec<usize> = file
            .row_groups()
            .iter()
            .map(QueryRowGroupMetadata::index)
            .collect();
        assert_eq!(row_groups, vec![2, 1]);
        assert_eq!(claimed, vec![vec![0]]);
    }

    #[test]
    fn the_row_groups_of_a_released_file_are_claimed_before_the_reads_left() {
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes), None]);
        let order = ScanOrder {
            column_idx: 0,
            descending: false,
        };
        let (reads, files) = build_scan_source(&table, None, Some(order));
        let Some(NextRead::FileDeletes(file)) = reads.steal() else {
            panic!("the file stands first in the key's order");
        };

        files.release(file, &Arc::default());
        let claimed = drain_reads(&reads);

        assert_eq!(claimed, vec![vec![0], vec![1], vec![2]]);
        assert!(!files.has_unreleased_files());
    }

    #[test]
    fn the_cached_row_groups_of_a_released_file_are_claimed_before_those_that_waited_for_nothing() {
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes), None]);
        for cached in [0, 2] {
            table.row_groups[cached]
                .live_decompressed_pages
                .store(1, Ordering::Relaxed);
        }
        let (reads, files) = build_scan_source(&table, None, None);
        let in_memory = RowGroupInjector {
            queues: reads.queues.clone(),
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        let file = files
            .take_file_with_cached_row_groups(&dispatch::CustomStatSender::default())
            .unwrap();

        files.release(file, &Arc::default());
        let claimed_in_memory: Vec<usize> = std::iter::from_fn(|| in_memory.steal())
            .map(|row_group| row_group.index())
            .collect();
        let claimed_reads = drain_reads(&reads);

        assert_eq!(claimed_in_memory, vec![0, 2]);
        assert_eq!(claimed_reads, vec![vec![1]]);
        assert!(Receiver::is_empty(&in_memory) && Receiver::is_empty(&reads));
    }

    #[test]
    fn claiming_the_last_row_group_of_a_scan_wakes_the_pool() {
        let (reads, _files) = build_scan_source(&table_of(2), None, None);
        let waker = dispatch::waker::worker_waker();
        let wakes_with_two_left = waker.wake_count();

        reads.steal().unwrap();
        let wakes_with_one_left = waker.wake_count();
        reads.steal().unwrap();
        let wakes_with_none_left = waker.wake_count();

        assert_eq!(wakes_with_one_left, wakes_with_two_left);
        assert_eq!(wakes_with_none_left, wakes_with_two_left + 1);
    }

    #[test]
    fn a_handle_on_queues_still_to_be_filled_claims_nothing_until_another_worker_fills_them() {
        dispatch::memory::init_test_free_pool(0);
        let table = table_of(2);
        let (_, reads, files) = create_scan_source(
            &table,
            Projection::columns([]),
            None,
            None,
            Arc::default(),
            1,
            &[],
        );
        let reads = ReadInjector {
            queues: reads.queues,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };

        let claimed_before = drain_reads(&reads);
        let was_empty_before = Receiver::is_empty(&reads);
        let files = files.build();
        let claimed_after = drain_reads(&reads);

        assert!(claimed_before.is_empty() && !was_empty_before);
        assert_eq!(claimed_after, vec![vec![0], vec![1]]);
        assert!(Receiver::is_empty(&reads) && !files.has_unreleased_files());
    }

    #[test]
    fn a_released_queue_hands_out_once_each_item_that_workers_push_at_the_same_time() {
        let queue = ReleasedQueue::new();

        std::thread::scope(|scope| {
            for worker in 0..4 {
                let queue = &queue;
                scope.spawn(move || {
                    dispatch::worker::WORKER_IDX.set(worker * 7);
                    for item in 0..500 {
                        queue.push(worker * 1000 + item);
                    }
                });
            }
        });
        let mut claimed = Vec::new();
        while !queue.is_empty() {
            if let Steal::Success(item) = queue.steal() {
                claimed.push(item);
            }
        }

        claimed.sort_unstable();
        let pushed: Vec<usize> = (0..4)
            .flat_map(|worker| (0..500).map(move |item| worker * 1000 + item))
            .collect();
        assert_eq!(claimed, pushed);
        assert!(matches!(queue.steal(), Steal::Empty));
    }

    #[test]
    fn a_file_whose_row_groups_are_all_pruned_is_never_handed_out() {
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes), None]);
        let prune_files_with_deletes: RowGroupFilter =
            Arc::new(|row_group| row_group.deletes.is_none());
        let (reads, files) = build_scan_source(&table, Some(prune_files_with_deletes), None);

        let claimed = drain_reads(&reads);

        assert_eq!(claimed, vec![vec![2]]);
        assert!(!files.has_unreleased_files());
    }

    /// A one-worker pool, whose decompressed cache the scans run on it fill.
    fn test_dispatcher() -> &'static dispatch::DataFlowDispatcher {
        static DISPATCH: std::sync::OnceLock<dispatch::Dispatch> = std::sync::OnceLock::new();
        DISPATCH
            .get_or_init(|| dispatch::Dispatch::spin_up(1, 32, None))
            .dispatcher()
    }

    /// A four-worker pool, for the scans whose workers build their handles
    /// on the scan's queues side by side.
    fn four_worker_dispatcher() -> &'static dispatch::DataFlowDispatcher {
        static DISPATCH: std::sync::OnceLock<dispatch::Dispatch> = std::sync::OnceLock::new();
        DISPATCH
            .get_or_init(|| dispatch::Dispatch::spin_up(4, 32, None))
            .dispatcher()
    }

    #[test]
    fn a_scan_fails_when_its_queues_cannot_be_filled() {
        let without_its_column_chunk = Arc::new(RowGroupMetadata {
            columns: Vec::new(),
            ..(*sized_row_group(1)).clone()
        });
        let table = Arc::new(ParquetTable::new(vec![
            without_its_column_chunk.clone(),
            without_its_column_chunk,
        ]));

        let scanned = crate::table_input(
            four_worker_dispatcher(),
            &table,
            Projection::columns([0]),
            false,
        )
        .collect();

        assert!(scanned.is_err());
    }

    /// A table of one file of one row group with two columns, whose deleted
    /// positions are still to be read, after a scan of the first column alone
    /// left that column's pages in the decompressed cache. The pages are
    /// compressed, as the cache holds none that were stored as they are.
    fn scan_first_column_of_file_awaiting_deletes() -> (tempfile::TempDir, Arc<ParquetTable>) {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("data.parquet");
        let values: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3]));
        let batch = arrow_array::RecordBatch::try_from_iter([
            ("first", values.clone()),
            ("second", values),
        ])
        .unwrap();
        let compressed = parquet::file::properties::WriterProperties::builder()
            .set_compression(parquet::basic::Compression::SNAPPY)
            .build();
        let mut writer = parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            batch.schema(),
            Some(compressed),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let scanned = Arc::new(ParquetTable::from_files(test_dispatcher(), &[path], &[]).unwrap());
        crate::table_input(test_dispatcher(), &scanned, Projection::columns([0]), false)
            .collect()
            .unwrap();
        let row_groups = scanned
            .row_groups
            .iter()
            .map(|row_group| {
                Arc::new(RowGroupMetadata {
                    deletes: Some(build_unread_deletes()),
                    ..(**row_group).clone()
                })
            })
            .collect();
        (dir, Arc::new(ParquetTable::new(row_groups)))
    }

    /// The files awaiting deletes of a scan of `projection` of `table` on
    /// the test pool.
    fn list_files_awaiting_deletes(
        table: &Arc<ParquetTable>,
        projection: Projection,
    ) -> FilesAwaitingDeletes {
        let (_, _, files) =
            create_scan_source(table, projection, None, None, Arc::default(), 1, &[]);
        test_dispatcher()
            .run_on_worker(move || files.build())
            .unwrap()
    }

    #[test]
    fn a_file_with_only_another_columns_pages_in_memory_has_no_cached_row_group() {
        let (_dir, table) = scan_first_column_of_file_awaiting_deletes();

        let files = list_files_awaiting_deletes(&table, Projection::columns([1]));

        assert!(
            files
                .take_file_with_cached_row_groups(&dispatch::CustomStatSender::default())
                .is_none()
        );
    }

    #[test]
    fn a_file_with_the_scanned_columns_pages_in_memory_has_a_cached_row_group() {
        let (_dir, table) = scan_first_column_of_file_awaiting_deletes();

        let files = list_files_awaiting_deletes(&table, Projection::columns([0]));

        assert!(
            files
                .take_file_with_cached_row_groups(&dispatch::CustomStatSender::default())
                .is_some()
        );
    }
}
