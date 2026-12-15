//! Work-stealing source that feeds row groups into the fetching pipeline.
//!
//! [`create_scan_source`] pre-loads every row group from a [`ParquetTable`]
//! into shared [`Injector`] queues, one per NUMA node for the row groups
//! expected to be in memory and one per node for those expected to need a
//! read. Each worker gets a [`RowGroupInjector`] over each kind (via
//! [`RootChannelFactory`]), which claims row groups from its node's queue on
//! demand: the in-memory ones when the worker has no other work, and the
//! others for its fetcher to ask for ahead of the worker's CPU work.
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
//!
//! A row group of a file whose deleted positions are still to be read is in
//! none of those queues. It waits with the file's other row groups, as one
//! [`FileAwaitingDeletes`], in the queues of the files whose positions are
//! stored the same way: in a blob, or in Parquet files. A [`FileInjector`]
//! claims from them for the stage that reads positions stored that way (see
//! [`crate::reading::deleted_positions`]), and takes the row groups back once
//! the positions are read, to say which of them the scan still reads.

use crate::types::deletes::{FileDeletes, UnreadDeletes};
use crate::types::deletion_bitmap::DeletionBitmap;
use crate::types::metadata::{QueryRowGroupMetadata, RowGroupMetadata, RowSelection};
use crate::types::projection::Projection;
use crate::types::requests::RowGroupRequest;
use crate::types::table::ParquetTable;
use arrow_array::{ArrayRef, Scalar};
use crossbeam_deque::{Injector, Steal};
use dispatch::io::OpenFile;
use dispatch::memory::PageCaches;
use dispatch::{Receiver, RootChannelFactory};
use std::cmp::{Ordering as CmpOrdering, Reverse};
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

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

/// The NUMA node a file whose deleted positions are still to be read is
/// assigned to, by a hash of the file's identity: the same node query after
/// query. The file's row groups are handed on by the worker that finishes
/// reading the positions, so they stay on its node.
fn file_affinity_node(file: &OpenFile, node_count: usize) -> usize {
    let mut hasher = DefaultHasher::new();
    file.hash(&mut hasher);
    (hasher.finish() % node_count as u64) as usize
}

/// A data file some of whose deleted positions are still to be read, with
/// the row groups of it a scan reads, which wait for them. Whoever claims it
/// is the only one to read the positions.
pub struct FileAwaitingDeletes {
    deletes: Arc<FileDeletes>,
    /// The file's row groups the scan reads, in the order it claims them.
    row_groups: Vec<QueryRowGroupMetadata>,
    /// Whether the decompressed cache held, when the scan was planned, every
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

    /// Whether the decompressed cache held, when the scan was planned, every
    /// page of the columns the scan reads of any of the row groups.
    pub fn has_cached_row_groups(&self) -> bool {
        self.has_cached_row_groups
    }
}

/// How the deleted positions a file still has to have read are stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeleteStorage {
    Blob,
    ParquetFiles,
}

impl DeleteStorage {
    fn of(unread: &UnreadDeletes) -> Self {
        match unread {
            UnreadDeletes::Blob(_) => Self::Blob,
            UnreadDeletes::ParquetFiles(_) => Self::ParquetFiles,
        }
    }
}

/// A queue per NUMA node.
type NodeQueues<T> = Vec<Injector<T>>;

fn create_node_queues<T>(node_count: usize) -> NodeQueues<T> {
    (0..node_count).map(|_| Injector::new()).collect()
}

fn are_all_empty<T>(queues: &NodeQueues<T>) -> bool {
    queues.iter().all(|queue| queue.is_empty())
}

/// The files of a scan whose deleted positions are still to be read and are
/// stored one way, by the node each is assigned to.
struct FileQueues {
    /// The files with a row group whose every page of the columns the scan
    /// reads was in the decompressed cache when the scan was planned. One
    /// small read makes those row groups ready, so these are claimed before
    /// any other file and before any row group expected to need a read.
    with_cached_row_groups: NodeQueues<FileAwaitingDeletes>,
    /// The other files, in the order the scan claims them.
    others: NodeQueues<FileAwaitingDeletes>,
}

impl FileQueues {
    fn new(node_count: usize) -> Self {
        Self {
            with_cached_row_groups: create_node_queues(node_count),
            others: create_node_queues(node_count),
        }
    }

    fn is_empty(&self) -> bool {
        are_all_empty(&self.with_cached_row_groups) && are_all_empty(&self.others)
    }
}

/// Everything a scan of one table still has to claim, shared by its workers.
struct ScanQueues {
    /// The row groups expected to be in memory.
    in_memory: NodeQueues<QueryRowGroupMetadata>,
    /// The row groups expected to need a read, in the order the scan claims
    /// them.
    reads: NodeQueues<QueryRowGroupMetadata>,
    /// The files whose deleted positions are still to be read, from a blob.
    files_awaiting_blobs: FileQueues,
    /// The files whose deleted positions are still to be read, from Parquet
    /// files.
    files_awaiting_parquet_files: FileQueues,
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
/// allowance from its claim until the positions are read, so the scan asks
/// for the positions of no more files than it may claim row groups. Each of
/// the file's row groups the scan still reads counts as outstanding from
/// then on.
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
    /// Row groups neither claimed nor pruned yet, scan-wide: those in a
    /// queue and those waiting for their file's deleted positions (see
    /// [`SpeculationGate::note_claimed`]).
    remaining: AtomicUsize,
}

impl SpeculationGate {
    /// Count one row group as claimed or pruned; broadcast-wake the pool when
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
        if let Some(gate) = &self.speculation {
            gate.note_claimed();
        }
        if self.is_pruned(&row_group, custom_stat_sender) {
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

    /// Whether the row-group filter proves `row_group` holds no matching
    /// row, which is then reported through `custom_stat_sender`.
    fn is_pruned(
        &self,
        row_group: &QueryRowGroupMetadata,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> bool {
        let is_pruned = self
            .filter
            .as_ref()
            .is_some_and(|filter| !filter(row_group.get_metadata()));
        if is_pruned {
            custom_stat_sender.report(ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER, || {
                row_group.row_group_metadata.describe_for_live_stats()
            });
        }
        is_pruned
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

    /// Admit a claimed `file`, less the row groups the row-group filter
    /// proves hold no matching row, each reported through
    /// `custom_stat_sender`. `None` (and the ticket is released) when that is
    /// all of them: the file's deleted positions are then never read. An
    /// admitted file keeps the ticket's slot of the allowance until its
    /// positions are read.
    fn admit_file_unless_pruned(
        &self,
        mut file: FileAwaitingDeletes,
        ticket: SpeculationTicket<'_>,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> Option<FileAwaitingDeletes> {
        file.row_groups.retain(|row_group| {
            let is_pruned = self.is_pruned(row_group, custom_stat_sender);
            if is_pruned && let Some(gate) = &self.speculation {
                gate.note_claimed();
            }
            !is_pruned
        });
        if file.row_groups.is_empty() {
            return None;
        }
        file.reservation = ticket.hold_for_file();
        Some(file)
    }

    fn file_queues(&self, storage: DeleteStorage) -> &FileQueues {
        match storage {
            DeleteStorage::Blob => &self.files_awaiting_blobs,
            DeleteStorage::ParquetFiles => &self.files_awaiting_parquet_files,
        }
    }

    /// Whether something cheaper is left to claim than a row group expected
    /// to need a read, or a file with no cached row group: a file with a
    /// cached row group, whose deleted positions are one small read, and in
    /// a Top-N scan a row group expected to be in memory. Those are the cheap
    /// way to tighten a Top-N scan's boundary, and a row group claimed before
    /// it has tightened is read for nothing.
    fn must_wait_for_cheaper_claims(&self) -> bool {
        !are_all_empty(&self.files_awaiting_blobs.with_cached_row_groups)
            || !are_all_empty(&self.files_awaiting_parquet_files.with_cached_row_groups)
            || (self.speculation.is_some() && !are_all_empty(&self.in_memory))
    }
}

/// The receivers of what a scan of one table claims (see
/// [`create_scan_source`]).
pub struct ScanSource {
    /// Over the row groups expected to be in memory.
    pub row_groups_in_memory: RowGroupInjectorFactory,
    /// Over the row groups expected to need a read.
    pub row_groups_to_read: RowGroupInjectorFactory,
    /// Over the files whose deleted positions are still to be read from a
    /// blob, when the scan has any.
    pub files_awaiting_blobs: Option<FileInjectorFactory>,
    /// Over the files whose deleted positions are still to be read from
    /// Parquet files, when the scan has any.
    pub files_awaiting_parquet_files: Option<FileInjectorFactory>,
}

/// What a scan of `table` claims, as handles on the same queues.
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
/// such queue: it waits with the file's other row groups, as one
/// [`FileAwaitingDeletes`], among the files whose positions are stored the
/// same way, where the first of its row groups stands in the scan's order.
/// A file is claimed ahead of every row group expected to need a read when
/// its deleted positions are all that a row group of it waits for: the
/// decompressed cache of `page_caches`, the caches of the pool the scan runs
/// on, holds every page of the columns the scan reads of that row group.
/// Pages of the row group's other columns do not count, as its read would
/// still follow. The cache is asked only about a row group it holds some page
/// of, and asking pins nothing and leaves the order it evicts in as it was.
pub fn create_scan_source(
    table: &Arc<ParquetTable>,
    projection: Projection,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    outstanding_row_groups: Arc<AtomicUsize>,
    node_count: usize,
    page_caches: &PageCaches,
) -> ScanSource {
    let order = match &scan_order {
        Some(order) => steal_order(table, order),
        None => plain_scan_order(table, &projection),
    };
    let queues = ScanQueues {
        in_memory: create_node_queues(node_count),
        reads: create_node_queues(node_count),
        files_awaiting_blobs: FileQueues::new(node_count),
        files_awaiting_parquet_files: FileQueues::new(node_count),
        filter,
        speculation: scan_order.map(|_| {
            Arc::new(SpeculationGate {
                outstanding: outstanding_row_groups,
                admitted_claims: AtomicUsize::new(0),
                remaining: AtomicUsize::new(order.len()),
            })
        }),
    };

    // The files in the order the first row group of each is claimed.
    let mut files: Vec<FileAwaitingDeletes> = Vec::new();
    let mut file_indices: HashMap<*const FileDeletes, usize> = HashMap::new();
    for &index in &order {
        let row_group = QueryRowGroupMetadata::new(table, index, RowSelection::All);
        let metadata = row_group.get_metadata();
        let holds_pages = metadata.live_decompressed_pages.load(Ordering::Relaxed) > 0;
        let Some(deletes) = metadata
            .deletes
            .as_ref()
            .filter(|deletes| !deletes.is_read())
        else {
            let node = affinity_node(metadata, node_count);
            if holds_pages {
                queues.in_memory[node].push(row_group);
            } else {
                queues.reads[node].push(row_group);
            }
            continue;
        };
        let file_index = *file_indices.entry(Arc::as_ptr(deletes)).or_insert_with(|| {
            files.push(FileAwaitingDeletes {
                deletes: deletes.clone(),
                row_groups: Vec::new(),
                has_cached_row_groups: false,
                reservation: None,
            });
            files.len() - 1
        });
        let file = &mut files[file_index];
        // One row group settles it for the file, so the cache is asked about
        // the file's row groups only until it holds one of them.
        if !file.has_cached_row_groups {
            file.has_cached_row_groups = holds_pages
                && RowGroupRequest::would_read_nothing(&row_group, &projection, page_caches);
        }
        file.row_groups.push(row_group);
    }

    let mut storages = Vec::new();
    for file in files {
        let unread = file.deletes.unread().expect("the file awaits deletes");
        let storage = DeleteStorage::of(unread);
        if !storages.contains(&storage) {
            storages.push(storage);
        }
        let file_queues = queues.file_queues(storage);
        let open_file = &file.row_groups[0].get_metadata().open_file;
        let node = file_affinity_node(open_file, node_count);
        if file.has_cached_row_groups {
            file_queues.with_cached_row_groups[node].push(file);
        } else {
            file_queues.others[node].push(file);
        }
    }

    let queues = Arc::new(queues);
    let create_file_injector = |storage: DeleteStorage| {
        storages.contains(&storage).then(|| FileInjectorFactory {
            queues: queues.clone(),
            storage,
        })
    };
    ScanSource {
        row_groups_in_memory: RowGroupInjectorFactory {
            queues: queues.clone(),
            expected: ExpectedNeed::InMemory,
        },
        row_groups_to_read: RowGroupInjectorFactory {
            queues: queues.clone(),
            expected: ExpectedNeed::Read,
        },
        files_awaiting_blobs: create_file_injector(DeleteStorage::Blob),
        files_awaiting_parquet_files: create_file_injector(DeleteStorage::ParquetFiles),
    }
}

/// What a row group is expected to need before it is decoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExpectedNeed {
    /// Nothing: its pages are expected to be in memory.
    InMemory,
    /// A read.
    Read,
}

/// Factory of each worker's [`RowGroupInjector`] over the row groups of a
/// scan of one kind (see [`create_scan_source`]).
#[derive(Clone)]
pub struct RowGroupInjectorFactory {
    queues: Arc<ScanQueues>,
    expected: ExpectedNeed,
}

impl RootChannelFactory<QueryRowGroupMetadata> for RowGroupInjectorFactory {
    type Receiver = RowGroupInjector;

    /// Runs on the worker thread, so the receiver can snapshot which node's
    /// queue is local to it. `context` is the operator's the receiver feeds
    /// and reports as.
    fn build(self, context: &dispatch::OperatorBuildContext) -> Self::Receiver {
        RowGroupInjector {
            numa_node_idx: dispatch::worker::current_node(),
            queues: self.queues,
            expected: self.expected,
            custom_stat_sender: context.create_custom_stat_sender(),
        }
    }
}

/// Claim one item of `queue`, a queue of the claiming worker's node, for a
/// scan of `queues`: `None` when the scan is throttled, the queue is empty or
/// another worker was at it, or the item claimed was pruned. A single
/// non-spinning attempt, so a hot loop does not spin on `Steal::Retry`; the
/// next call retries.
fn claim_one<T, C>(
    queues: &ScanQueues,
    queue: &Injector<T>,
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
    node_queues: &NodeQueues<T>,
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

/// A [`Receiver`] that claims the row groups of one kind from the per-node
/// [`Injector`] queues: its own node's queue on the hot path, other nodes'
/// queues only when its own runs dry. A row group expected to need a read is
/// handed out only once nothing cheaper is left to claim (see
/// [`ScanQueues::must_wait_for_cheaper_claims`]).
pub struct RowGroupInjector {
    queues: Arc<ScanQueues>,
    expected: ExpectedNeed,
    /// Index of this worker's node's queue.
    numa_node_idx: usize,
    /// What each row group the scan's filter eliminates is reported through:
    /// the sender of the operator this injector feeds. It sends nothing for a
    /// query without live stats.
    custom_stat_sender: dispatch::CustomStatSender,
}

impl RowGroupInjector {
    fn node_queues(&self) -> &NodeQueues<QueryRowGroupMetadata> {
        match self.expected {
            ExpectedNeed::InMemory => &self.queues.in_memory,
            ExpectedNeed::Read => &self.queues.reads,
        }
    }

    /// A receiver that returns nothing has not said its queue is empty (the
    /// throttle may have refused, or another worker may have been at the
    /// queue), so the queues claimed first are themselves asked.
    fn must_wait(&self) -> bool {
        self.expected == ExpectedNeed::Read && self.queues.must_wait_for_cheaper_claims()
    }

    fn admit(
        &self,
        row_group: QueryRowGroupMetadata,
        ticket: SpeculationTicket<'_>,
    ) -> Option<QueryRowGroupMetadata> {
        self.queues.admit_unless_pruned(
            row_group,
            ticket,
            self.numa_node_idx,
            &self.custom_stat_sender,
        )
    }
}

impl Receiver<QueryRowGroupMetadata> for RowGroupInjector {
    fn is_empty(&self) -> bool {
        are_all_empty(self.node_queues())
    }

    /// Pull eagerly from this node's own queue. The injector is the *only*
    /// source of row groups, so it must be reachable from `run_cpu_work` (which
    /// calls `try_recv`), otherwise row groups are claimed only in the worker's
    /// idle branch, one at a time, and a high-latency remote scan never builds
    /// read-ahead (in-flight reads peak at 1 per worker). A pruned row group
    /// also returns `None` (it has been removed; the next call advances).
    fn try_recv(&self) -> Option<QueryRowGroupMetadata> {
        if self.must_wait() {
            return None;
        }
        claim_one(
            &self.queues,
            &self.node_queues()[self.numa_node_idx],
            |row_group, ticket| self.admit(row_group, ticket),
        )
    }

    /// Pull on the idle path: drain this node's queue first, then fall back
    /// to other nodes' queues so a node that finished its share keeps its
    /// CPUs busy instead of waiting out the tail.
    fn steal(&self) -> Option<QueryRowGroupMetadata> {
        if self.must_wait() {
            return None;
        }
        claim_from_any_node(
            &self.queues,
            self.node_queues(),
            self.numa_node_idx,
            |row_group, ticket| self.admit(row_group, ticket),
        )
    }
}

/// Factory of each worker's [`FileInjector`] over the files of a scan whose
/// deleted positions are still to be read and are stored one way (see
/// [`create_scan_source`]).
#[derive(Clone)]
pub struct FileInjectorFactory {
    queues: Arc<ScanQueues>,
    storage: DeleteStorage,
}

impl FileInjectorFactory {
    /// Runs on the worker thread, so the injector can snapshot which node's
    /// queues are local to it. `context` is the operator's the injector
    /// reports as.
    pub fn build(self, context: &dispatch::OperatorBuildContext) -> FileInjector {
        FileInjector {
            numa_node_idx: dispatch::worker::current_node(),
            queues: self.queues,
            storage: self.storage,
            custom_stat_sender: context.create_custom_stat_sender(),
        }
    }
}

/// Claims the files of a scan whose deleted positions are still to be read
/// and are stored one way, for the stage that reads them, and takes each
/// file's row groups back once they are.
pub struct FileInjector {
    queues: Arc<ScanQueues>,
    storage: DeleteStorage,
    /// Index of this worker's node's queues.
    numa_node_idx: usize,
    /// What each row group the scan's filter eliminates is reported through:
    /// the sender of the operator this injector is built for. It sends
    /// nothing for a query without live stats.
    custom_stat_sender: dispatch::CustomStatSender,
}

impl FileInjector {
    /// Whether no file is left to claim.
    pub fn is_empty(&self) -> bool {
        self.queues.file_queues(self.storage).is_empty()
    }

    /// Claim a file, this node's first: one with a cached row group when
    /// there is one, and any other only once nothing cheaper is left to claim
    /// (see [`ScanQueues::must_wait_for_cheaper_claims`]). The row groups the
    /// row-group filter rules out are left out of it, and a file left with
    /// none is passed over. `None` when the scan is throttled or has no file
    /// to hand out for now.
    pub fn claim(&self) -> Option<FileAwaitingDeletes> {
        let queues = &*self.queues;
        let files = queues.file_queues(self.storage);
        let admit = |file, ticket: SpeculationTicket<'_>| {
            queues.admit_file_unless_pruned(file, ticket, &self.custom_stat_sender)
        };
        let node = self.numa_node_idx;
        claim_from_any_node(queues, &files.with_cached_row_groups, node, admit).or_else(|| {
            if queues.must_wait_for_cheaper_claims() {
                return None;
            }
            claim_from_any_node(queues, &files.others, node, admit)
        })
    }

    /// The row groups of `file` the scan still reads, now that `deleted`,
    /// every position deleted from the file, is read: each holds the
    /// positions from here on. A row group the row-group filter rules out by
    /// now is left out. In a Top-N scan each row group handed back counts as
    /// an outstanding claim until it is decoded, and the file gives back its
    /// own slot of the allowance.
    pub fn release_row_groups(
        &self,
        file: FileAwaitingDeletes,
        deleted: &Arc<DeletionBitmap>,
    ) -> Vec<QueryRowGroupMetadata> {
        let FileAwaitingDeletes {
            row_groups,
            reservation,
            ..
        } = file;
        let queues = &*self.queues;
        let released = row_groups
            .into_iter()
            .filter_map(|mut row_group| {
                if let Some(gate) = &queues.speculation {
                    gate.note_claimed();
                }
                if queues.is_pruned(&row_group, &self.custom_stat_sender) {
                    return None;
                }
                if let Some(gate) = &queues.speculation {
                    gate.outstanding.fetch_add(1, Ordering::Relaxed);
                    gate.admitted_claims.fetch_add(1, Ordering::Relaxed);
                }
                row_group.hold_deleted_rows(deleted);
                Some(row_group)
            })
            .collect();
        // The row groups count as outstanding before the file stops to.
        drop(reservation);
        released
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::dummy_row_group;
    use crate::types::columns::TableColumns;
    use crate::types::deletes::{DeletedPositionsBlob, DeletedPositionsFile};
    use std::sync::atomic::AtomicBool;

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

    /// The deletes of a file whose deleted positions are still to be read
    /// from a blob.
    fn build_deletes_in_a_blob() -> Arc<FileDeletes> {
        let blob = DeletedPositionsBlob {
            slice: object_storage::FileSlice {
                file: object_storage::DataFile::local("deleted.bin".into(), 8),
                range: dispatch::io::FileRange::new(0, 8),
            },
            decode: Arc::new(|_, _| Ok(())),
        };
        Arc::new(FileDeletes::new(
            None,
            Some(UnreadDeletes::Blob(blob)),
            None,
        ))
    }

    /// The deletes of a file whose deleted positions are still to be read
    /// from a Parquet file.
    fn build_deletes_in_a_parquet_file() -> Arc<FileDeletes> {
        let file = DeletedPositionsFile {
            file: object_storage::DataFile::local("deleted.parquet".into(), 8),
            columns: TableColumns::by_name(Vec::new()),
            collect: Arc::new(|_, _| Ok(())),
        };
        let unread = UnreadDeletes::ParquetFiles(vec![file]);
        Arc::new(FileDeletes::new(None, Some(unread), None))
    }

    /// A table with a row group of ten rows per entry of `deletes`, each a
    /// row group of the file whose deletes its entry is.
    fn table_with_deletes(deletes: &[Option<&Arc<FileDeletes>>]) -> Arc<ParquetTable> {
        let row_groups = deletes
            .iter()
            .enumerate()
            .map(|(index, deletes)| {
                Arc::new(RowGroupMetadata {
                    deletes: deletes.cloned(),
                    num_rows: 10,
                    file_row_offset: index as u64 * 10,
                    file_row_group_idx: index,
                    live_decompressed_pages: Arc::default(),
                    ..(*dummy_row_group()).clone()
                })
            })
            .collect();
        Arc::new(ParquetTable::new(row_groups))
    }

    /// What one worker of a one-node pool claims of a scan of a table.
    struct ClaimedBy {
        in_memory: RowGroupInjector,
        reads: RowGroupInjector,
        blob_files: Option<FileInjector>,
        parquet_files: Option<FileInjector>,
    }

    fn claim_scan_of(
        table: &Arc<ParquetTable>,
        filter: Option<RowGroupFilter>,
        scan_order: Option<ScanOrder>,
    ) -> ClaimedBy {
        dispatch::memory::init_test_free_pool(0);
        let source = create_scan_source(
            table,
            Projection::columns([]),
            filter,
            scan_order,
            Arc::default(),
            1,
            dispatch::memory::memory_ctx().page_caches(),
        );
        build_injectors(source)
    }

    fn build_injectors(source: ScanSource) -> ClaimedBy {
        let build_row_group_injector = |factory: RowGroupInjectorFactory| RowGroupInjector {
            queues: factory.queues,
            expected: factory.expected,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        let build_file_injector = |factory: FileInjectorFactory| FileInjector {
            queues: factory.queues,
            storage: factory.storage,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        ClaimedBy {
            in_memory: build_row_group_injector(source.row_groups_in_memory),
            reads: build_row_group_injector(source.row_groups_to_read),
            blob_files: source.files_awaiting_blobs.map(build_file_injector),
            parquet_files: source.files_awaiting_parquet_files.map(build_file_injector),
        }
    }

    /// The indices of the row groups `injector` hands out until it has none
    /// left.
    fn drain(injector: &RowGroupInjector) -> Vec<usize> {
        std::iter::from_fn(|| injector.steal())
            .map(|row_group| row_group.index())
            .collect()
    }

    fn list_indices(row_groups: &[QueryRowGroupMetadata]) -> Vec<usize> {
        row_groups
            .iter()
            .map(QueryRowGroupMetadata::index)
            .collect()
    }

    #[test]
    fn a_file_awaiting_deletes_is_claimed_whole_and_none_of_its_row_groups_alone() {
        let deletes = build_deletes_in_a_blob();
        let table = table_with_deletes(&[Some(&deletes), None, Some(&deletes), None]);
        let claimed = claim_scan_of(&table, None, None);

        let row_groups = drain(&claimed.reads);
        let file = claimed.blob_files.unwrap().claim().unwrap();

        assert_eq!(row_groups, vec![1, 3]);
        assert_eq!(list_indices(file.row_groups()), vec![0, 2]);
    }

    #[test]
    fn a_file_is_claimed_by_how_its_deleted_positions_are_stored() {
        let in_a_blob = build_deletes_in_a_blob();
        let in_a_parquet_file = build_deletes_in_a_parquet_file();
        let table = table_with_deletes(&[Some(&in_a_blob), Some(&in_a_parquet_file)]);
        let claimed = claim_scan_of(&table, None, None);

        let blob_file = claimed.blob_files.unwrap().claim().unwrap();
        let parquet_file = claimed.parquet_files.unwrap().claim().unwrap();

        assert_eq!(list_indices(blob_file.row_groups()), vec![0]);
        assert_eq!(list_indices(parquet_file.row_groups()), vec![1]);
    }

    #[test]
    fn a_scan_with_no_file_awaiting_deletes_has_no_file_to_claim() {
        let table = table_with_deletes(&[None, None]);

        let claimed = claim_scan_of(&table, None, None);

        assert!(claimed.blob_files.is_none() && claimed.parquet_files.is_none());
    }

    #[test]
    fn a_scan_in_a_keys_order_claims_files_where_their_first_row_groups_stand() {
        let first = build_deletes_in_a_blob();
        let second = build_deletes_in_a_blob();
        let table = table_with_deletes(&[Some(&second), Some(&first), Some(&second)]);
        let order = ScanOrder {
            column_idx: 0,
            descending: false,
        };
        let claimed = claim_scan_of(&table, None, Some(order));
        let files = claimed.blob_files.unwrap();

        let claimed_files: Vec<Vec<usize>> = std::iter::from_fn(|| files.claim())
            .map(|file| list_indices(file.row_groups()))
            .collect();

        assert_eq!(claimed_files, vec![vec![0, 2], vec![1]]);
        assert!(files.is_empty());
    }

    #[test]
    fn no_read_is_claimed_while_a_file_with_a_cached_row_group_is_left() {
        let deletes = build_deletes_in_a_blob();
        let table = table_with_deletes(&[None, Some(&deletes), Some(&deletes)]);
        table.row_groups[2]
            .live_decompressed_pages
            .store(1, Ordering::Relaxed);
        let claimed = claim_scan_of(&table, None, None);

        let read_before_the_file = claimed.reads.steal();
        let file = claimed.blob_files.unwrap().claim().unwrap();
        let reads_after_the_file = drain(&claimed.reads);

        assert!(read_before_the_file.is_none());
        assert!(file.has_cached_row_groups());
        assert_eq!(list_indices(file.row_groups()), vec![2, 1]);
        assert_eq!(reads_after_the_file, vec![0]);
    }

    #[test]
    fn a_scan_in_a_keys_order_claims_the_row_groups_in_memory_before_a_file_with_none_cached() {
        let deletes = build_deletes_in_a_blob();
        let table = table_with_deletes(&[Some(&deletes), None]);
        table.row_groups[1]
            .live_decompressed_pages
            .store(1, Ordering::Relaxed);
        let order = ScanOrder {
            column_idx: 0,
            descending: false,
        };
        let claimed = claim_scan_of(&table, None, Some(order));
        let files = claimed.blob_files.unwrap();

        let file_before_the_row_group = files.claim();
        let row_groups_in_memory = drain(&claimed.in_memory);
        let file_after_the_row_group = files.claim();

        assert!(file_before_the_row_group.is_none());
        assert_eq!(row_groups_in_memory, vec![1]);
        assert!(file_after_the_row_group.is_some());
    }

    #[test]
    fn a_file_whose_row_groups_are_all_pruned_is_never_handed_out() {
        let deletes = build_deletes_in_a_blob();
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes), None]);
        let prune_files_with_deletes: RowGroupFilter =
            Arc::new(|row_group| row_group.deletes.is_none());
        let claimed = claim_scan_of(&table, Some(prune_files_with_deletes), None);
        let files = claimed.blob_files.unwrap();

        let file = files.claim();

        assert!(file.is_none());
        assert!(files.is_empty());
        assert_eq!(drain(&claimed.reads), vec![2]);
    }

    #[test]
    fn a_files_row_groups_come_back_holding_the_deleted_positions_that_fall_in_them() {
        let deletes = build_deletes_in_a_blob();
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes)]);
        let files = claim_scan_of(&table, None, None).blob_files.unwrap();
        let file = files.claim().unwrap();
        let deleted = Arc::new(DeletionBitmap::from_treemap(&[12].into_iter().collect()));

        let row_groups = files.release_row_groups(file, &deleted);

        assert_eq!(list_indices(&row_groups), vec![0, 1]);
        assert_eq!(row_groups[0].live_rows(), 10);
        assert_eq!(row_groups[1].live_rows(), 9);
    }

    #[test]
    fn a_row_group_pruned_while_its_files_deleted_positions_were_read_does_not_come_back() {
        let deletes = build_deletes_in_a_blob();
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes)]);
        let keeps_only_the_first = Arc::new(AtomicBool::new(false));
        let filter: RowGroupFilter = {
            let keeps_only_the_first = keeps_only_the_first.clone();
            Arc::new(move |row_group| {
                row_group.file_row_group_idx == 0 || !keeps_only_the_first.load(Ordering::Relaxed)
            })
        };
        let files = claim_scan_of(&table, Some(filter), None)
            .blob_files
            .unwrap();
        let file = files.claim().unwrap();

        keeps_only_the_first.store(true, Ordering::Relaxed);
        let row_groups = files.release_row_groups(file, &Arc::default());

        assert_eq!(list_indices(&row_groups), vec![0]);
    }

    #[test]
    fn a_scan_in_a_keys_order_counts_a_released_files_row_groups_as_outstanding() {
        let deletes = build_deletes_in_a_blob();
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes)]);
        let order = ScanOrder {
            column_idx: 0,
            descending: false,
        };
        let outstanding = Arc::new(AtomicUsize::new(0));
        dispatch::memory::init_test_free_pool(0);
        let source = create_scan_source(
            &table,
            Projection::columns([]),
            None,
            Some(order),
            outstanding.clone(),
            1,
            dispatch::memory::memory_ctx().page_caches(),
        );
        let files = build_injectors(source).blob_files.unwrap();

        let file = files.claim().unwrap();
        let outstanding_while_read = outstanding.load(Ordering::Relaxed);
        files.release_row_groups(file, &Arc::default());

        assert_eq!(outstanding_while_read, 1);
        assert_eq!(outstanding.load(Ordering::Relaxed), 2);
    }

    /// A one-worker pool, whose decompressed cache the scans run on it fill.
    fn test_dispatcher() -> &'static dispatch::DataFlowDispatcher {
        static DISPATCH: std::sync::OnceLock<dispatch::Dispatch> = std::sync::OnceLock::new();
        DISPATCH
            .get_or_init(|| dispatch::Dispatch::spin_up(1, 32, None))
            .dispatcher()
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
                    deletes: Some(build_deletes_in_a_blob()),
                    ..(**row_group).clone()
                })
            })
            .collect();
        (dir, Arc::new(ParquetTable::new(row_groups)))
    }

    /// The file awaiting deletes of a scan of `projection` of `table`, a
    /// table of one such file, on the test pool.
    fn claim_file_awaiting_deletes(
        table: &Arc<ParquetTable>,
        projection: Projection,
    ) -> FileAwaitingDeletes {
        let source = create_scan_source(
            table,
            projection,
            None,
            None,
            Arc::default(),
            1,
            test_dispatcher().page_caches(),
        );
        build_injectors(source).blob_files.unwrap().claim().unwrap()
    }

    #[test]
    fn a_file_with_only_another_columns_pages_in_memory_has_no_cached_row_group() {
        let (_dir, table) = scan_first_column_of_file_awaiting_deletes();

        let file = claim_file_awaiting_deletes(&table, Projection::columns([1]));

        assert!(!file.has_cached_row_groups());
    }

    #[test]
    fn a_file_with_the_scanned_columns_pages_in_memory_has_a_cached_row_group() {
        let (_dir, table) = scan_first_column_of_file_awaiting_deletes();

        let file = claim_file_awaiting_deletes(&table, Projection::columns([0]));

        assert!(file.has_cached_row_groups());
    }
}
