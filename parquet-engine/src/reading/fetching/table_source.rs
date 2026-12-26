//! The source of a table scan's work: the queues its workers claim from.
//!
//! [`create_scan_source`] gives each worker's fetcher three sources of work.
//!
//! 1. **Expected in memory**, claimed through an [`InMemoryInjector`], the
//!    fetcher's input: taken on the worker's CPU turn, or when it is idle. A
//!    row group is here when the decompressed cache holds pages of it as the
//!    queues are filled. A data file whose deleted positions are still to be
//!    read is here when one of its row groups is and the cache of deleted
//!    rows seems to keep its deleted rows whole (see [`DeletedRowsKey`]).
//! 2. **Cache misses**: what was taken from 1 and needs a read after all. A
//!    row group with a projected page the decompressed cache does not hold
//!    waits in a queue the fetchers hold. A data file whose deleted rows the
//!    cache of deleted rows does not keep whole waits in a queue here. Every
//!    worker's fetcher takes from both when it asks for a read, row groups
//!    first, before 3.
//! 3. **Expected reads**, claimed through a [`ReadInjector`] the fetcher
//!    holds: taken when the fetcher asks for a read. Every other row group
//!    is here, and every other data file whose deleted positions are still
//!    to be read.
//!
//! Before 2 and 3 a fetcher asks for the delete files it has still to read
//! of a data file it already claimed (see [`super::fetcher`]).
//!
//! What is in 1 is a prediction. Any page the cache holds counts, even of a
//! column the scan does not read, and the pages may be evicted before the
//! claim. A data file's deleted rows may be evicted by then too, or kept for
//! another set of the objects its positions are stored in. Either ends in 2.
//!
//! Sources 1 and 3 each have two queues for every NUMA node (see
//! [`SourceQueues`]).
//!
//! - The planned queue holds what the scan claims, in the scan's order, and
//!   is filled before any worker claims. A row group that waits for no
//!   deleted position is one item. The row groups of a data file whose
//!   deleted positions are still to be read wait together as one item, in
//!   the place and at the node of the first of them in the scan's order.
//! - The queue of row groups with pinned deletes takes the row groups of
//!   such a data file once its deleted rows are at hand, each holding them,
//!   pinned while it waits: found in the cache of deleted rows by the
//!   fetcher that took the data file, or gathered from a read (see
//!   [`ScanDeleteQueues`] and [`crate::reading::deleted_positions`]).
//!   Each goes to that queue of 1 when the decompressed cache holds pages
//!   of it, of 3 otherwise, at its own node whichever worker queued it. A
//!   data file taken from 1 has the first of its row groups with
//!   cached pages handed straight to the worker that took it. The positions
//!   are held by row groups alone, so a scan holds the positions of the data
//!   files it is reading and of no other.
//!
//! An injector's `try_recv` makes one attempt at its worker's node: at the
//! queue of row groups with pinned deletes when it is not empty, at the
//! planned queue otherwise. Its `steal` goes through those queues of every
//! node, then the planned queues of every node, its own node's first each
//! time. A Top-N scan
//! claims nothing of 3 while 1 has anything left at any node; 2 is not held
//! back.
//!
//! A claim builds nothing: it hands out a [`ScanClaim`], and the fetcher
//! that takes the claim builds the metadata a row group is read through.
//! The scan's filter is asked at the claim, so no row group it rejects has
//! metadata built, and none whose claim is dropped untaken. A claimed data
//! file has its row groups offered to the filter first, and the deleted rows
//! of a data file left with no row group are never asked for.
//!
//! The queues are filled when the scan's operators are built, by the first
//! worker to build one of them (see [`LazyScanQueues`]): filling them asks
//! the pool's caches what they hold, which a worker does. No worker waits
//! for them: one that builds meanwhile finds nothing to claim until they are
//! filled.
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
//! A read of a data file's deleted positions that has come back waits here as
//! well, by the node of the worker that asked for it, until a fetcher hands
//! it on to the stages that gather the positions (see
//! [`ScanDeleteQueues::take_fetched_positions_to_hand_on`]).

use crate::reading::deleted_positions::{DeletedRowsKey, FetchedPositions};
use crate::types::deletes::DataFileDeletes;
use crate::types::deletion_bitmap::DeletionBitmap;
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
use dispatch::memory::memory_ctx;
use dispatch::{Receiver, RootChannelFactory};
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, TryLockError};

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

/// A data file whose deleted positions are still to be read, as it
/// waits in a planned queue: its row groups a scan may read, which wait for
/// the positions, are held as their indices in the table.
struct PlannedDataFile {
    deletes: Arc<DataFileDeletes>,
    /// The data file's row groups, in the order the scan claims them.
    row_group_indices: Vec<usize>,
    /// What the cache of deleted rows seemed to keep the data file's deleted
    /// rows by when the scan's queues were filled, for a data file that
    /// waits in what is expected to be in memory: the fetcher of the worker
    /// that claims it takes the rows by it. `None` for a data file that
    /// waits in the expected reads.
    cached_rows_key: Option<DeletedRowsKey>,
}

/// A data file whose deleted positions are still to be read, with
/// the row groups of it the scan's filter did not prune, which wait for a
/// read of them. Whoever takes it off a queue reads the positions for those
/// row groups.
pub struct DataFileAwaitingDeletes {
    deletes: Arc<DataFileDeletes>,
    /// The row groups, in the order the scan claims them.
    row_groups: Vec<QueryRowGroupMetadata>,
    /// The data file's place in a Top-N scan's allowance of outstanding
    /// claims, held until its row groups are queued with its deleted rows.
    reservation: Option<SpeculationReservation>,
    /// The data file's index among the scan's
    /// [planned data files](ScanQueues::planned_data_files).
    file_index: usize,
}

/// What tells the data file of `deletes` from every other data file of a
/// scan's table.
fn identify_file(deletes: &Arc<DataFileDeletes>) -> usize {
    Arc::as_ptr(deletes).addr()
}

impl DataFileAwaitingDeletes {
    pub fn deletes(&self) -> &Arc<DataFileDeletes> {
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

    /// How many rows the data file stores, deleted ones included.
    pub fn get_file_row_count(&self) -> u64 {
        let row_group = self.row_groups.first();
        let row_group = row_group.expect("a file is claimed with a row group left to read");
        row_group.get_metadata().file_row_count
    }
}

/// A data file claimed off a queue with the row groups the scan's filter
/// left it, before the metadata they are read through is built.
///
/// One dropped unbuilt, as an operator that gave up its work drops what it
/// claims, counts the data file's row groups off the scan's: nothing reads
/// their deleted positions and no worker waits for them. The data file's
/// slot of a Top-N scan's allowance goes back with it.
struct ClaimedDataFile {
    queues: Arc<LazyScanQueues>,
    /// The data file's index among the scan's
    /// [planned data files](ScanQueues::planned_data_files).
    file_index: usize,
    /// The indices in the table of the row groups the filter left the data
    /// file, in the order the scan claims them, until a fetcher builds them.
    row_group_indices: Vec<usize>,
    /// The data file's slot of a Top-N scan's allowance of outstanding
    /// claims.
    reservation: Option<SpeculationReservation>,
}

impl ClaimedDataFile {
    /// The data file with the metadata of its row groups, built on the
    /// calling worker.
    fn build(mut self) -> DataFileAwaitingDeletes {
        let queues = self.queues.get();
        let queues = queues.expect("a file is claimed from the queues once they are filled");
        // The row groups leave with the built data file, so the drop counts
        // none.
        let row_group_indices = std::mem::take(&mut self.row_group_indices);
        DataFileAwaitingDeletes {
            deletes: queues.planned_data_files[self.file_index].deletes.clone(),
            row_groups: row_group_indices
                .into_iter()
                .map(|row_group_index| queues.build_claimed_row_group(row_group_index))
                .collect(),
            reservation: self.reservation.take(),
            file_index: self.file_index,
        }
    }
}

impl Drop for ClaimedDataFile {
    fn drop(&mut self) {
        let queues = self.queues.get();
        let queues = queues.expect("a file is claimed from the queues once they are filled");
        let row_group_count = self.row_group_indices.len();
        queues.note_claimed(row_group_count);
        queues.note_deletes_settled(row_group_count);
    }
}

/// What a worker claimed off a scan's queues, as the claim hands it out, with
/// nothing built: the fetcher that takes it builds the metadata its row
/// groups are read through (see [`FetcherInput`]). A claim dropped untaken,
/// as an operator that gave up its work drops what it claims, builds none.
pub struct ScanClaim(ClaimKind);

enum ClaimKind {
    /// The row group at `index` of the table, which waits for no deleted
    /// position, with the queues of its scan: they hold what its metadata is
    /// built from.
    RowGroup {
        queues: Arc<LazyScanQueues>,
        index: usize,
    },
    /// A row group that holds its data file's deleted rows, pinned. Its
    /// metadata was built with the data file's.
    RowGroupWithPinnedDeletes(QueryRowGroupMetadata),
    /// A data file whose deleted positions its row groups wait for.
    DataFileAwaitingDeletes(ClaimedDataFile),
}

impl ScanClaim {
    /// Claim `next`, taken off a planned queue of `scan`, for a worker of
    /// `node`: `None` (and the ticket released) when the row-group filter
    /// [prunes](ScanQueues::prune) the row group, or every row group of the
    /// file. A row group is [admitted](ScanQueues::admit_claim); a file
    /// keeps the ticket's slot of the allowance until its row groups are
    /// queued. `queues` are `scan`'s, filled.
    fn admit_planned(
        scan: &Arc<LazyScanQueues>,
        queues: &ScanQueues,
        next: PlannedItem,
        ticket: SpeculationTicket<'_>,
        node: usize,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> Option<Self> {
        let claimed = match next {
            PlannedItem::RowGroup(index) => {
                queues.note_claimed(1);
                if queues.prune(&queues.table.row_groups[index], custom_stat_sender) {
                    return None;
                }
                queues.admit_claim(ticket, node);
                ClaimKind::RowGroup {
                    queues: scan.clone(),
                    index,
                }
            }
            PlannedItem::DataFileAwaitingDeletes(file_index) => {
                let row_group_indices =
                    queues.prune_claimed_file(file_index, custom_stat_sender)?;
                ClaimKind::DataFileAwaitingDeletes(ClaimedDataFile {
                    queues: scan.clone(),
                    file_index,
                    row_group_indices,
                    reservation: ticket.hold_for_file(),
                })
            }
        };
        Some(Self(claimed))
    }

    /// Claim a row group with pinned deletes for a worker of `node` (see
    /// [`ScanQueues::admit_row_group_with_pinned_deletes_unless_pruned`]).
    fn admit_row_group_with_pinned_deletes(
        queues: &ScanQueues,
        row_group: QueryRowGroupMetadata,
        ticket: SpeculationTicket<'_>,
        node: usize,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> Option<Self> {
        let row_group = queues.admit_row_group_with_pinned_deletes_unless_pruned(
            row_group,
            ticket,
            node,
            custom_stat_sender,
        )?;
        Some(Self(ClaimKind::RowGroupWithPinnedDeletes(row_group)))
    }
}

/// What a fetcher takes, off its input channel or off what is expected to
/// need a read, with the metadata its row groups are read through.
pub enum FetcherInput {
    /// A row group whose projected column chunks are fetched.
    RowGroup(QueryRowGroupMetadata),
    /// A data file whose deleted positions its row groups wait for.
    DataFileAwaitingDeletes(DataFileAwaitingDeletes),
}

impl From<QueryRowGroupMetadata> for FetcherInput {
    fn from(row_group: QueryRowGroupMetadata) -> Self {
        Self::RowGroup(row_group)
    }
}

impl From<ScanClaim> for FetcherInput {
    /// Build, on the calling worker, the metadata the claimed row groups
    /// are read through. A row group whose live rows are counted emits that
    /// many with none of its file's deleted positions read.
    fn from(claim: ScanClaim) -> Self {
        match claim.0 {
            ClaimKind::RowGroup { queues, index } => {
                let queues = queues.get();
                let queues =
                    queues.expect("a row group is claimed from the queues once they are filled");
                Self::RowGroup(queues.build_claimed_row_group(index))
            }
            ClaimKind::RowGroupWithPinnedDeletes(row_group) => Self::RowGroup(row_group),
            ClaimKind::DataFileAwaitingDeletes(data_file) => {
                Self::DataFileAwaitingDeletes(data_file.build())
            }
        }
    }
}

/// What waits in a planned queue (see [`SourceQueues`]).
#[derive(Clone, Copy)]
enum PlannedItem {
    /// The row group at this index of the table, which waits for no deleted
    /// position.
    RowGroup(usize),
    /// The data file at this index of the scan's
    /// [planned data files](ScanQueues::planned_data_files), whose deleted
    /// positions its row groups wait for.
    DataFileAwaitingDeletes(usize),
}

/// A planned queue per NUMA node.
type NodeQueues<T> = Vec<FilledQueue<T>>;

/// A queue a scan's workers claim from.
trait ClaimQueue<T> {
    fn is_empty(&self) -> bool;

    /// One attempt to take an item, which another worker at the queue may
    /// defeat ([`Steal::Retry`]).
    fn steal(&self) -> Steal<T>;
}

/// A queue filled before any worker claims from it, which hands its items
/// out in the order it was filled in.
///
/// A claim is one add to the index the next claim takes: no other claim
/// defeats it, and it writes that index alone of what the queue's workers
/// share. A
/// scan whose filter prunes most of its row groups takes each of them off a
/// queue, on every worker it prunes on, so what a claim costs here is most
/// of what such a row group costs.
struct FilledQueue<T> {
    items: Box<[T]>,
    next_index: NextItemIndex,
}

/// The index of the item the next claim of a [`FilledQueue`] takes, past the
/// last item once every one is claimed: each claim that found none left
/// advanced it too. Every worker at the queue writes it, so it has cache
/// lines to itself.
#[repr(align(128))]
struct NextItemIndex(AtomicUsize);

impl<T> FilledQueue<T> {
    fn new(items: Vec<T>) -> Self {
        Self {
            items: items.into(),
            next_index: NextItemIndex(AtomicUsize::new(0)),
        }
    }
}

impl<T: Copy> ClaimQueue<T> for FilledQueue<T> {
    fn is_empty(&self) -> bool {
        self.next_index.0.load(Ordering::Relaxed) >= self.items.len()
    }

    fn steal(&self) -> Steal<T> {
        let item_index = self.next_index.0.fetch_add(1, Ordering::Relaxed);
        match self.items.get(item_index) {
            Some(item) => Steal::Success(*item),
            None => Steal::Empty,
        }
    }
}

/// How many parts a [`PinnedDeletesQueue`] is in.
const PINNED_DELETES_QUEUE_PARTS: usize = 16;

/// A queue that a scan's workers push to as well as claim from: the row
/// groups of data files whose deletes are at hand, each holding its data
/// file's deleted rows.
///
/// Many workers queue the row groups of data files at the same moment, each
/// pushing a data file's one after the other, and pushes to one [`Injector`]
/// retry against one another until most of a push is retries. So the queue
/// is in parts: a worker pushes to the part its index falls on, and a claim
/// looks through the parts starting at the claiming worker's own.
///
/// A scan with no data file whose deleted positions are still to be read
/// queues none: its queues have no part and stay empty.
struct PinnedDeletesQueue<T> {
    parts: Box<[Injector<T>]>,
    queued: QueuedCount,
}

/// How many items are in the parts of a [`PinnedDeletesQueue`] or about to be
/// pushed to one, for a claim to find the queue empty by one load. Every
/// worker at the queue writes it, so it has cache lines to itself.
#[repr(align(128))]
struct QueuedCount(AtomicUsize);

impl<T> PinnedDeletesQueue<T> {
    fn new(part_count: usize) -> Self {
        Self {
            parts: (0..part_count).map(|_| Injector::new()).collect(),
            queued: QueuedCount(AtomicUsize::new(0)),
        }
    }

    /// The part the calling thread pushes to and claims from first.
    fn own_part(&self) -> usize {
        dispatch::worker::WORKER_IDX.get() % self.parts.len()
    }

    fn push(&self, item: T) {
        assert!(
            !self.parts.is_empty(),
            "a scan pushes row groups with pinned deletes to a queue in parts"
        );
        // Counted before it is pushed, so the count is never below what the
        // parts hold: a claim may look for an item that is not there yet,
        // and never misses one that is.
        self.queued.0.fetch_add(1, Ordering::Release);
        self.parts[self.own_part()].push(item);
    }
}

impl<T> ClaimQueue<T> for PinnedDeletesQueue<T> {
    fn is_empty(&self) -> bool {
        self.queued.0.load(Ordering::Acquire) == 0
    }

    fn steal(&self) -> Steal<T> {
        if self.parts.is_empty() {
            return Steal::Empty;
        }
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

/// One of the two sources of work a scan plans when it starts: what is
/// expected to be in memory, or what is expected to need a read. It has two
/// queues for each NUMA node.
struct SourceQueues {
    /// What the scan queued for each node when it started, in the order the
    /// scan claims it: row groups with no deletes, and data files awaiting
    /// deletes, a data file standing where the first of its row groups does.
    planned: NodeQueues<PlannedItem>,
    /// Row groups of a data file whose deletes are at hand, each holding
    /// its data file's deleted rows, pinned while it waits. Claimed before
    /// what is planned, so the pin is short.
    row_groups_with_pinned_deletes: Vec<PinnedDeletesQueue<QueryRowGroupMetadata>>,
}

impl SourceQueues {
    /// Claim from the queues of `node` for a worker of it: a row group with
    /// pinned deletes when the node has one, the next planned item
    /// otherwise. One attempt at one queue (see [`claim_one`]), so a queue
    /// of row groups with pinned deletes that is not empty is the only one
    /// tried, whatever comes of it. `queues` are the queues of `scan` this
    /// source is one of.
    fn claim_from_own_node(
        &self,
        scan: &Arc<LazyScanQueues>,
        queues: &ScanQueues,
        node: usize,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> Option<ScanClaim> {
        let pinned_deletes_queue = &self.row_groups_with_pinned_deletes[node];
        if !pinned_deletes_queue.is_empty() {
            return claim_one(queues, pinned_deletes_queue, |row_group, ticket| {
                ScanClaim::admit_row_group_with_pinned_deletes(
                    queues,
                    row_group,
                    ticket,
                    node,
                    custom_stat_sender,
                )
            });
        }
        claim_one(queues, &self.planned[node], |next, ticket| {
            ScanClaim::admit_planned(scan, queues, next, ticket, node, custom_stat_sender)
        })
    }

    /// Claim for a worker of `node` from the queues of every node: a row
    /// group with pinned deletes of any node before a planned item of any,
    /// and within each the queue of `node` first (see
    /// [`claim_from_any_node`]). `queues` are the queues of `scan` this
    /// source is one of.
    fn claim_from_every_node(
        &self,
        scan: &Arc<LazyScanQueues>,
        queues: &ScanQueues,
        node: usize,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> Option<ScanClaim> {
        claim_from_any_node(
            queues,
            &self.row_groups_with_pinned_deletes,
            node,
            |row_group, ticket| {
                ScanClaim::admit_row_group_with_pinned_deletes(
                    queues,
                    row_group,
                    ticket,
                    node,
                    custom_stat_sender,
                )
            },
        )
        .or_else(|| {
            claim_from_any_node(queues, &self.planned, node, |next, ticket| {
                ScanClaim::admit_planned(scan, queues, next, ticket, node, custom_stat_sender)
            })
        })
    }

    /// Whether no node has a planned item left to claim.
    fn is_planned_empty(&self) -> bool {
        self.planned.iter().all(|queue| queue.is_empty())
    }

    /// Whether no node has a row group with pinned deletes to claim for now.
    fn is_pinned_deletes_queue_empty(&self) -> bool {
        self.row_groups_with_pinned_deletes
            .iter()
            .all(|queue| queue.is_empty())
    }

    /// Whether `node` has nothing to claim for now, planned or with pinned
    /// deletes.
    fn is_empty_at(&self, node: usize) -> bool {
        self.planned[node].is_empty() && self.row_groups_with_pinned_deletes[node].is_empty()
    }
}

/// Everything a scan of one table still has to claim, shared by its workers.
/// A row group is queued as its index in the table, on its own or with the
/// other row groups of a file that waits in a queue.
struct ScanQueues {
    /// The table the queued indices are row groups of.
    table: Arc<ParquetTable>,
    /// The columns the scan reads of every row group.
    projection: Arc<Projection>,
    /// The node each row group of the table is assigned to (see
    /// [`assign_affinity_nodes`]).
    affinity_nodes: Vec<usize>,
    /// By row group index, how many rows a row group emits whose live rows
    /// are counted in place of reading its file's deleted positions (see
    /// [`create_scan_source`]).
    counted_live_rows: Vec<Option<usize>>,
    /// What is expected to be in memory: the row groups the decompressed
    /// cache holds pages of, and the data files with such a row group whose
    /// deleted rows the cache of deleted rows seemed to keep.
    expected_in_memory: SourceQueues,
    /// What is expected to need a read: every other row group, and every
    /// other data file whose deleted positions are still to be read.
    expected_reads: SourceQueues,
    /// The data files that wait whole in the planned queues of
    /// `expected_in_memory` and `expected_reads`.
    planned_data_files: Vec<PlannedDataFile>,
    /// The data files claimed from `expected_in_memory` whose deleted rows
    /// the cache of deleted rows did not keep whole when a fetcher came to
    /// take them, each with the row groups the filter left it. A fetcher
    /// takes these after the row-group cache misses and before anything in
    /// `expected_reads`: at least one row group of each had cached pages
    /// when the scan was queued.
    deleted_rows_cache_misses: Injector<DataFileAwaitingDeletes>,
    /// The reads of deleted positions that have come back and wait to be
    /// handed on to the stages that gather the positions, oldest first, by
    /// the node of the worker that asked for them; none for a scan no row
    /// group of which waits for its file's deleted rows.
    ///
    /// A read is not handed on while its node has an in-memory row group to
    /// take, and a worker of any node may be the one to take the last of
    /// those, which wakes no other worker. So no read is left to the workers
    /// of its node alone: whichever worker takes that row group comes to the
    /// read itself (see
    /// [`ScanDeleteQueues::take_fetched_positions_to_hand_on`]).
    ///
    /// - A worker that sends the row group on did work, so it has turns
    ///   until one finds nothing else to do and hands the read on.
    /// - A worker whose claim prunes the row group on its CPU turn goes on
    ///   to the read in that turn.
    /// - A worker whose claim prunes it as it steals, with nothing else to
    ///   do, wakes itself for one more turn (see [`InMemoryInjector::steal`]).
    fetched_positions_by_node: Vec<Injector<FetchedPositions>>,
    /// The row groups that still wait for their file's deleted rows: the
    /// count when the queues were filled, less each one that has taken them
    /// since or was pruned (see [`ScanQueues::note_deletes_settled`]).
    row_groups_awaiting_deletes: AtomicUsize,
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
    /// Count `row_groups` row groups as claimed or pruned, and wake the pool
    /// when the last one goes. A worker can park without having finished its
    /// pipeline while a row group is left: it found the queues not empty and
    /// then nothing to claim, because another worker took the row group in
    /// between or a Top-N scan's throttle turned it away. Neither the drain
    /// nor the finish cascade wakes such a worker on its own: a claim sends
    /// it nothing, and the finish protocol needs *every* worker to run its
    /// own finalization. Without this wake the query hangs with the pool
    /// parked one step short of done.
    fn note_claimed(&self, row_groups: usize) {
        let unclaimed = &self.unclaimed_row_groups;
        if row_groups > 0 && unclaimed.fetch_sub(row_groups, Ordering::Relaxed) == row_groups {
            dispatch::waker::waker_set().notify_all();
        }
    }

    /// The metadata the row group at `row_group_index` of the table is read
    /// through. A row group whose live rows are counted emits that many with
    /// none of its file's deleted positions read.
    fn build_claimed_row_group(&self, row_group_index: usize) -> QueryRowGroupMetadata {
        let row_group = QueryRowGroupMetadata::new(
            &self.table,
            row_group_index,
            RowSelection::All,
            self.projection.clone(),
        );
        let counted_live_rows = self.counted_live_rows.get(row_group_index);
        match counted_live_rows.copied().flatten() {
            Some(live_rows) if row_group.awaits_deleted_rows() => {
                row_group.with_counted_live_rows(live_rows as u64)
            }
            _ => row_group,
        }
    }

    /// The deleted rows of `data_file_awaiting_deletes`, claimed from what is
    /// expected to be in memory, when the cache of deleted rows keeps them
    /// whole: every position deleted from the data file, pinned for as long
    /// as the bitmap is held.
    fn find_cached_deleted_rows(
        &self,
        data_file_awaiting_deletes: &DataFileAwaitingDeletes,
    ) -> Option<Arc<DeletionBitmap>> {
        let planned_data_file = &self.planned_data_files[data_file_awaiting_deletes.file_index];
        let cached_rows_key = planned_data_file.cached_rows_key.as_ref();
        let cached_rows_key = cached_rows_key
            .expect("a data file expected in memory waits with what keeps its deleted rows");
        let deleted_rows = cached_rows_key.find_whole(memory_ctx().deleted_rows_cache())?;
        Some(Arc::new(deleted_rows))
    }

    /// Queue `data_file_awaiting_deletes`, whose deleted rows the cache of
    /// deleted rows does not keep whole, with its row groups among the
    /// deleted-rows cache misses, for a fetcher to read its deleted
    /// positions. It keeps its slot of the allowance until they are read.
    /// One worker near `node`, the calling worker's, is woken for it.
    fn queue_deleted_rows_cache_miss(
        &self,
        data_file_awaiting_deletes: DataFileAwaitingDeletes,
        node: usize,
    ) {
        self.deleted_rows_cache_misses
            .push(data_file_awaiting_deletes);
        // A push into a queue, unlike a channel send, wakes nobody.
        dispatch::waker::waker_set().notify_one_near(node);
    }

    /// Queue the row groups of `data_file_awaiting_deletes` now that
    /// `deleted_rows`, every position deleted from it, is at hand: each
    /// holds the positions from here on, and goes to its node's
    /// `row_groups_with_pinned_deletes` of what is expected to be in memory
    /// when the decompressed cache holds pages of it, of the expected reads
    /// otherwise. One worker is woken near each
    /// node that is handed a row group, and a worker that claims one wakes
    /// the next while more wait (see
    /// [`Self::admit_row_group_with_pinned_deletes_unless_pruned`]).
    fn queue_row_groups_with_pinned_deletes(
        &self,
        data_file_awaiting_deletes: DataFileAwaitingDeletes,
        deleted_rows: &Arc<DeletionBitmap>,
    ) {
        let DataFileAwaitingDeletes {
            row_groups,
            reservation,
            ..
        } = data_file_awaiting_deletes;
        let row_group_count = row_groups.len();
        let mut nodes_to_notify =
            vec![false; self.expected_reads.row_groups_with_pinned_deletes.len()];
        for mut row_group in row_groups {
            row_group.hold_deleted_rows(deleted_rows);
            let metadata = row_group.get_metadata();
            let node = self.affinity_nodes[row_group.index()];
            if metadata.live_decompressed_pages.load(Ordering::Relaxed) > 0 {
                self.expected_in_memory.row_groups_with_pinned_deletes[node].push(row_group);
            } else {
                self.expected_reads.row_groups_with_pinned_deletes[node].push(row_group);
            }
            nodes_to_notify[node] = true;
        }
        // The row groups are queued before they stop counting as waiting,
        // so the scan never looks drained in between.
        self.note_deletes_settled(row_group_count);
        drop(reservation);
        // A push into a queue, unlike a channel send, wakes nobody.
        for (node, should_notify) in nodes_to_notify.into_iter().enumerate() {
            if should_notify {
                dispatch::waker::waker_set().notify_one_near(node);
            }
        }
    }

    /// Claim a row group with pinned deletes, one that holds its data
    /// file's deleted rows: `None` (and the ticket released) when the
    /// row-group filter [prunes](Self::prune) it. While more of them wait at
    /// `node`, the claiming worker's, one more worker is woken for them:
    /// queuing a data file's row groups wakes one worker near a node however
    /// many of them the node is handed.
    fn admit_row_group_with_pinned_deletes_unless_pruned(
        &self,
        row_group: QueryRowGroupMetadata,
        ticket: SpeculationTicket<'_>,
        node: usize,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> Option<QueryRowGroupMetadata> {
        self.note_claimed(1);
        if self.prune(row_group.get_metadata(), custom_stat_sender) {
            return None;
        }
        self.admit_claim(ticket, node);
        let (in_memory, reads) = (&self.expected_in_memory, &self.expected_reads);
        if !(in_memory.row_groups_with_pinned_deletes[node].is_empty()
            && reads.row_groups_with_pinned_deletes[node].is_empty())
        {
            dispatch::waker::waker_set().notify_one_near(node);
        }
        Some(row_group)
    }

    /// Whether the row-group filter proves `row_group` holds no matching
    /// row, which is reported through `custom_stat_sender`.
    fn prune(
        &self,
        row_group: &RowGroupMetadata,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> bool {
        let is_pruned = self
            .filter
            .as_ref()
            .is_some_and(|filter| !filter(row_group));
        if is_pruned {
            custom_stat_sender.report(ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER, || {
                row_group.describe_for_live_stats()
            });
        }
        is_pruned
    }

    /// Admit a claimed row group: its ticket becomes the claim's outstanding
    /// count. `node` is the claiming worker's.
    fn admit_claim(&self, ticket: SpeculationTicket<'_>, node: usize) {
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

    /// The indices in the table of the row groups the row-group filter does
    /// not [prune](Self::prune) of the data file at `file_index` of the
    /// scan's planned data files, as the data file is claimed. `None` when
    /// it prunes them all: the data file's deleted positions are then never
    /// read.
    fn prune_claimed_file(
        &self,
        file_index: usize,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> Option<Vec<usize>> {
        let file = &self.planned_data_files[file_index];
        let queued_row_groups = file.row_group_indices.iter().copied();
        let kept_row_groups: Vec<usize> = queued_row_groups
            .filter(|&row_group_index| {
                !self.prune(&self.table.row_groups[row_group_index], custom_stat_sender)
            })
            .collect();
        let pruned_row_groups = file.row_group_indices.len() - kept_row_groups.len();
        self.note_claimed(pruned_row_groups);
        self.note_deletes_settled(pruned_row_groups);
        (!kept_row_groups.is_empty()).then_some(kept_row_groups)
    }

    /// Count `row_groups` fewer row groups as waiting for their file's
    /// deleted rows: each holds them from here on, or was pruned. No row
    /// group starts to wait once the queues are filled, so the count only
    /// falls. The pool is woken when it runs out, for the workers that found
    /// nothing to claim while it had not: every worker then owes its finish.
    fn note_deletes_settled(&self, row_groups: usize) {
        let awaited = &self.row_groups_awaiting_deletes;
        if row_groups > 0 && awaited.fetch_sub(row_groups, Ordering::AcqRel) == row_groups {
            dispatch::waker::waker_set().notify_all();
        }
    }
}

/// One worker's handle onto a table scan's queues, for what reading deleted
/// positions needs of them: taking a data file whose deleted rows the cache
/// did not keep whole, queueing a data file's row groups once its deleted
/// rows are at hand, and keeping the reads of positions that have come back
/// until they are handed on.
pub struct ScanDeleteQueues {
    queues: Arc<LazyScanQueues>,
    /// Index of this worker's node's queues.
    numa_node_idx: usize,
}

impl ScanQueues {
    /// Whether the scan's claims are throttled while a Top-N boundary converges.
    fn is_top_n_throttled(&self) -> bool {
        self.speculation.is_some()
    }

    /// Whether the queues of what is expected to be in memory have nothing
    /// left to claim for now: a row group that waits for a read of its
    /// file's deleted positions is in no queue yet.
    fn are_in_memory_queues_empty(&self) -> bool {
        self.expected_in_memory.is_planned_empty()
            && self.expected_in_memory.is_pinned_deletes_queue_empty()
    }

    /// Whether `node` has something expected in memory left to claim,
    /// planned or with pinned deletes.
    fn has_in_memory_work_at(&self, node: usize) -> bool {
        !self.expected_in_memory.is_empty_at(node)
    }

    /// Take the oldest read of deleted positions that waits at `node`.
    fn take_fetched_positions(&self, node: usize) -> Option<FetchedPositions> {
        loop {
            match self.fetched_positions_by_node[node].steal() {
                Steal::Success(fetched) => return Some(fetched),
                Steal::Empty => return None,
                Steal::Retry => {}
            }
        }
    }

    /// The nodes a worker of `node` hands reads of deleted positions on
    /// from, as the queues stand, its own first. None while its own node
    /// has an in-memory row group to take, which goes before the positions
    /// of one more file are decoded: the worker that found none may only
    /// have lost it to another. Nor a node that has one, whose reads are
    /// taken first by its own workers or by this one.
    ///
    /// A Top-N scan hands on from every node whatever is queued: its
    /// throttle may refuse a worker a row group that is queued, and a file
    /// whose positions wait holds a slot of the allowance the throttle
    /// counts.
    fn find_nodes_to_hand_on_from(&self, node: usize) -> impl Iterator<Item = usize> + '_ {
        let is_top_n_throttled = self.is_top_n_throttled();
        let is_own_node_held = !is_top_n_throttled && self.has_in_memory_work_at(node);
        let node_count = self.fetched_positions_by_node.len();
        (0..node_count)
            .filter(move |_| !is_own_node_held)
            .map(move |offset| (node + offset) % node_count)
            .filter(move |&candidate| is_top_n_throttled || !self.has_in_memory_work_at(candidate))
    }

    /// Whether a worker of `node` has a read of deleted positions to hand
    /// on, as the queues stand: one waits at a node it hands reads on from.
    fn can_hand_on_fetched_positions(&self, node: usize) -> bool {
        self.find_nodes_to_hand_on_from(node)
            .any(|candidate| !self.fetched_positions_by_node[candidate].is_empty())
    }
}

impl ScanDeleteQueues {
    /// The deleted rows of `data_file_awaiting_deletes`, claimed from what is
    /// expected to be in memory, when the cache of deleted rows keeps them
    /// whole (see [`ScanQueues::find_cached_deleted_rows`]). The data
    /// file's row groups are then
    /// [queued with them](Self::queue_row_groups_with_pinned_deletes), and
    /// otherwise the data file is
    /// [queued for a read](Self::queue_deleted_rows_cache_miss).
    pub fn find_cached_deleted_rows(
        &self,
        data_file_awaiting_deletes: &DataFileAwaitingDeletes,
    ) -> Option<Arc<DeletionBitmap>> {
        let queues = self.queues.get();
        let queues = queues.expect("a file is claimed from the queues once they are filled");
        queues.find_cached_deleted_rows(data_file_awaiting_deletes)
    }

    /// Queue `data_file_awaiting_deletes`, claimed from what is expected to
    /// be in memory, among the deleted-rows cache misses: the cache of
    /// deleted rows does not keep its deleted rows whole, so a fetcher is to
    /// read its deleted positions (see
    /// [`ScanQueues::queue_deleted_rows_cache_miss`]).
    pub fn queue_deleted_rows_cache_miss(
        &self,
        data_file_awaiting_deletes: DataFileAwaitingDeletes,
    ) {
        let queues = self.queues.get();
        let queues = queues.expect("a file is claimed from the queues once they are filled");
        queues.queue_deleted_rows_cache_miss(data_file_awaiting_deletes, self.numa_node_idx);
    }

    /// Take a data file claimed from what is expected to be in memory whose
    /// deleted rows the cache of deleted rows did not keep whole when a
    /// fetcher came to take them, to read its deleted positions for the row
    /// groups the filter left it.
    pub fn take_deleted_rows_cache_miss(&self) -> Option<DataFileAwaitingDeletes> {
        let queues = self.queues.get()?;
        loop {
            match queues.deleted_rows_cache_misses.steal() {
                Steal::Success(data_file_awaiting_deletes) => {
                    return Some(data_file_awaiting_deletes);
                }
                Steal::Empty => return None,
                Steal::Retry => {}
            }
        }
    }

    /// Queue the row groups of `data_file_awaiting_deletes` now that
    /// `deleted_rows`, every position deleted from it, is at hand (see
    /// [`ScanQueues::queue_row_groups_with_pinned_deletes`]).
    pub fn queue_row_groups_with_pinned_deletes(
        &self,
        data_file_awaiting_deletes: DataFileAwaitingDeletes,
        deleted_rows: &Arc<DeletionBitmap>,
    ) {
        let queues = self.queues.get();
        let queues = queues.expect("a file is claimed from the queues once they are filled");
        queues.queue_row_groups_with_pinned_deletes(data_file_awaiting_deletes, deleted_rows);
    }

    /// Queue `fetched`, a read of deleted positions that has come back to
    /// this worker, at its node, for a fetcher to hand on.
    pub(crate) fn queue_fetched_positions(&self, fetched: FetchedPositions) {
        let queues = self.queues.get();
        let queues = queues.expect("a file is claimed from the queues once they are filled");
        queues.fetched_positions_by_node[self.numa_node_idx].push(fetched);
        // A push into a queue, unlike a channel send, wakes nobody.
        dispatch::waker::waker_set().notify_one_near(self.numa_node_idx);
    }

    /// Take the oldest read of deleted positions that has come back to a
    /// worker of this one's node, to hand it on, or with none waiting
    /// there, one that has come back to a worker of the next node in turn
    /// that has one. Unless the scan is a Top-N scan, none is taken while
    /// this worker's node has an in-memory row group to take, nor is a read
    /// of a node that has one (see
    /// [`ScanQueues::find_nodes_to_hand_on_from`]). Queues still to be
    /// filled hold no read.
    pub(crate) fn take_fetched_positions_to_hand_on(&self) -> Option<FetchedPositions> {
        let queues = self.queues.get()?;
        queues
            .find_nodes_to_hand_on_from(self.numa_node_idx)
            .find_map(|node| queues.take_fetched_positions(node))
    }

    /// Whether a read of deleted positions that has come back, to a worker
    /// of any node, still waits to be handed on.
    pub(crate) fn has_fetched_positions_to_hand_on(&self) -> bool {
        let queues = self.queues.get();
        queues.is_some_and(|queues| {
            queues
                .fetched_positions_by_node
                .iter()
                .any(|queue| !queue.is_empty())
        })
    }

    /// Whether the scan's claims are throttled while a Top-N boundary
    /// converges.
    pub fn is_top_n_throttled(&self) -> bool {
        self.queues.is_top_n_throttled
    }

    /// Whether this worker's node has something expected in memory left to
    /// claim, planned or with pinned deletes. Queues still to be filled have
    /// none to take yet.
    pub fn has_in_memory_work_at_own_node(&self) -> bool {
        let queues = self.queues.get();
        queues.is_some_and(|queues| queues.has_in_memory_work_at(self.numa_node_idx))
    }

    /// Whether a row group still waits for its file's deleted rows: no
    /// worker is done while one does, as any of them may be the one to read
    /// the positions it turns out to need. Queues still to be filled may
    /// hold such a row group.
    pub fn has_row_groups_awaiting_deletes(&self) -> bool {
        self.queues
            .get()
            .is_none_or(|queues| queues.row_groups_awaiting_deletes.load(Ordering::Acquire) > 0)
    }
}

/// Factory of each worker's [`InMemoryInjector`] over what a scan expects
/// to be in memory (see [`create_scan_source`]).
#[derive(Clone)]
pub struct InMemoryInjectorFactory {
    queues: Arc<LazyScanQueues>,
}

/// Factory of each worker's [`ReadInjector`] over what a scan expects to
/// need a read (see [`create_scan_source`]).
#[derive(Clone)]
pub struct ReadInjectorFactory {
    queues: Arc<LazyScanQueues>,
}

/// Factory of each worker's [`ScanDeleteQueues`], its handle onto a scan's
/// queues for reading deleted positions (see [`create_scan_source`]).
#[derive(Clone)]
pub struct ScanDeleteQueuesFactory {
    queues: Arc<LazyScanQueues>,
}

impl ScanDeleteQueuesFactory {
    /// Runs on the worker thread, so the handle can snapshot which node's
    /// queues are local to it, and the scan's queues are filled by the
    /// first worker to build a handle on them.
    pub(crate) fn build(&self) -> ScanDeleteQueues {
        self.queues.try_fill_once();
        ScanDeleteQueues {
            queues: self.queues.clone(),
            numa_node_idx: dispatch::worker::current_node(),
        }
    }
}

/// A scan's queues, filled once by the first worker to build a handle on
/// them: filling asks the pool's cache of deleted rows what it holds, which
/// only a worker can.
///
/// Two fields so that no worker waits for the one filling. `fill` goes to one
/// worker; until it is done the others see `filled` empty, find nothing to
/// claim and the scan unfinished, and are woken when it is set. A `LazyLock`
/// would block them instead.
struct LazyScanQueues {
    /// Fills the queues; taken by the one worker that runs it.
    fill: Mutex<Option<FillScanQueues>>,
    filled: OnceLock<ScanQueues>,
    /// Whether the scan's claims are throttled while a Top-N boundary
    /// converges: known from the scan's order, so before the queues, which
    /// hold the throttle, are filled.
    is_top_n_throttled: bool,
}

type FillScanQueues = Box<dyn FnOnce() -> ScanQueues + Send>;

impl LazyScanQueues {
    /// Fill the queues on the calling worker, unless a worker has taken that
    /// on before it.
    fn try_fill_once(&self) {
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

/// The source of a table scan's work (see [`create_scan_source`]): the
/// factories of each worker's handles onto the scan's one set of queues.
pub struct ScanSource {
    /// What is expected to be in memory: the input of each worker's fetcher.
    pub in_memory_injector: InMemoryInjectorFactory,
    /// What is expected to need a read: what each worker's fetcher takes
    /// when it asks for a read.
    pub read_injector: ReadInjectorFactory,
    /// What reading deleted positions needs of the queues.
    pub delete_queues: ScanDeleteQueuesFactory,
    /// The row groups a Top-N scan has claimed and not yet cut into decode
    /// ranges, which its claims are throttled against (see
    /// [`SpeculationGate`]). `None` for any other scan.
    pub outstanding_row_groups: Option<Arc<AtomicUsize>>,
}

/// Whether a scan of `table` has a file whose deleted positions it is still
/// to read: one with deleted positions and a row group whose
/// live rows `counted_live_rows` does not count (see
/// [`create_scan_source`]). It is told from the table's metadata, so a scan
/// knows which stages it has before its queues are filled.
pub(crate) fn has_data_files_awaiting_deletes(
    table: &ParquetTable,
    counted_live_rows: &[Option<usize>],
) -> bool {
    let mut row_groups = table.row_groups.iter().enumerate();
    row_groups.any(|(index, row_group)| {
        find_awaited_deletes(row_group, index, counted_live_rows).is_some()
    })
}

/// The deletes of the file of `row_group`, the row group at `index` of a
/// scan's table, when the scan reads the row group only once it has read the
/// file's deleted positions: the file has some, and
/// `counted_live_rows` does not count the row group's live rows.
fn find_awaited_deletes<'a>(
    row_group: &'a RowGroupMetadata,
    index: usize,
    counted_live_rows: &[Option<usize>],
) -> Option<&'a Arc<DataFileDeletes>> {
    let deletes = row_group.deletes.as_ref()?;
    let is_counted = counted_live_rows.get(index).copied().flatten().is_some();
    (!is_counted).then_some(deletes)
}

/// What a scan of `table` claims, as the factories of three handles on the
/// same queues (see [`ScanSource`]): what is expected to be in memory, what
/// is expected to need a read, and what reading deleted positions needs of
/// the queues. The queues are filled once, by the first worker to build a
/// handle, and no other worker waits for that (see [`LazyScanQueues`]).
///
/// Each row group that waits for no deleted position has its index pushed
/// into its affinity node's planned queue of one of the two sources
/// (`node_count` queues of each): expected to be in memory when the
/// decompressed cache holds pages of it, expected to need a read otherwise.
/// The sources share the filter and the Top-N throttle, so a scan is pruned
/// and throttled as one. When `filter` is set, each row group is offered to it on
/// claim and skipped if it returns `false`. When `scan_order` is set (a Top-N
/// boundary on one key), row groups are pushed in that key's order so the
/// most-promising are claimed first and the boundary prunes the rest;
/// otherwise decompressed-cache-covered row groups go first, largest-first
/// within a tie (see [`plain_scan_order`]).
///
/// The row groups of a file with deleted positions still to be read wait
/// together, as one item of a planned queue, where the first of them stands
/// in the scan's order:
///
/// - In what is expected to be in memory, when the decompressed cache holds
///   pages of one of them and the cache of deleted rows of the pool the scan
///   runs on seems to keep the file's deleted rows whole (see
///   [`DeletedRowsKey::peek_is_cached_whole`]), which is asked once for such a
///   file, pins nothing and leaves the order the caches evict in as it was.
///   The fetcher of the worker that claims the file asks the cache for the
///   rows (see [`ScanQueues::find_cached_deleted_rows`]), and queues the
///   file's row groups with them.
/// - In the expected reads otherwise. Whoever claims the file reads the
///   positions.
///
/// Either claim offers the file's row groups to the filter first, and asks
/// for the deleted rows of no file it is left with no row group of.
///
/// A scan that emits no column and is not asked which rows it emits waits
/// for the deleted positions of no file whose live rows are counted:
/// `counted_live_rows` holds, by row group index, how many rows such a row
/// group emits, and the row group is queued as one that waits for nothing.
/// Any other scan passes none.
///
/// A Top-N scan also gets the count its claims are throttled against: the
/// row groups it has claimed and not yet cut into decode ranges (see
/// [`SpeculationGate`]).
pub fn create_scan_source(
    table: &Arc<ParquetTable>,
    projection: Projection,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    node_count: usize,
    counted_live_rows: &[Option<usize>],
) -> ScanSource {
    let table = table.clone();
    let counted_live_rows = counted_live_rows.to_vec();
    let outstanding_row_groups = scan_order.is_some().then(|| Arc::new(AtomicUsize::new(0)));
    let outstanding_of_gate = outstanding_row_groups.clone();
    let fill: FillScanQueues = Box::new(move || {
        fill_scan_queues(
            &table,
            projection,
            filter,
            scan_order,
            outstanding_of_gate,
            node_count,
            counted_live_rows,
        )
    });
    let queues = Arc::new(LazyScanQueues {
        fill: Mutex::new(Some(fill)),
        filled: OnceLock::new(),
        is_top_n_throttled: outstanding_row_groups.is_some(),
    });
    ScanSource {
        in_memory_injector: InMemoryInjectorFactory {
            queues: queues.clone(),
        },
        read_injector: ReadInjectorFactory {
            queues: queues.clone(),
        },
        delete_queues: ScanDeleteQueuesFactory { queues },
        outstanding_row_groups,
    }
}

/// The queues of a scan of `table` (see [`create_scan_source`]), filled as
/// the caches of the pool stand now.
fn fill_scan_queues(
    table: &Arc<ParquetTable>,
    projection: Projection,
    filter: Option<RowGroupFilter>,
    scan_order: Option<ScanOrder>,
    outstanding_row_groups: Option<Arc<AtomicUsize>>,
    node_count: usize,
    counted_live_rows: Vec<Option<usize>>,
) -> ScanQueues {
    let order = match &scan_order {
        Some(order) => steal_order(table, order),
        None => plain_scan_order(table, &projection),
    };
    let projection = Arc::new(projection);
    let affinity_nodes = assign_affinity_nodes(table, node_count);
    // Read in the table's order, the order the row groups' metadata lies in
    // memory in; the scan's order visits it at random.
    let is_expected_in_memory: Vec<bool> = table
        .row_groups
        .iter()
        .map(|row_group| row_group.live_decompressed_pages.load(Ordering::Relaxed) > 0)
        .collect();
    let awaited_deletes: Vec<Option<&Arc<DataFileDeletes>>> = table
        .row_groups
        .iter()
        .enumerate()
        .map(|(index, row_group)| find_awaited_deletes(row_group, index, &counted_live_rows))
        .collect();

    // What the scan claims, in its order: a row group, or a file standing
    // where the first of its row groups does.
    let mut planned_items = Vec::with_capacity(order.len());
    let mut planned_data_files: Vec<PlannedDataFile> = Vec::new();
    let mut file_indices: HashMap<usize, usize> = HashMap::new();
    let mut row_groups_awaiting_deletes = 0;
    for &index in &order {
        let Some(deletes) = awaited_deletes[index] else {
            planned_items.push(PlannedItem::RowGroup(index));
            continue;
        };
        row_groups_awaiting_deletes += 1;
        if let Some(&file_index) = file_indices.get(&identify_file(deletes)) {
            planned_data_files[file_index].row_group_indices.push(index);
            continue;
        }
        file_indices.insert(identify_file(deletes), planned_data_files.len());
        planned_items.push(PlannedItem::DataFileAwaitingDeletes(
            planned_data_files.len(),
        ));
        planned_data_files.push(PlannedDataFile {
            deletes: deletes.clone(),
            row_group_indices: vec![index],
            cached_rows_key: None,
        });
    }
    // The caches are asked only about a file with a row group the scan
    // expects in memory, and once for the file.
    for file in &mut planned_data_files {
        let mut row_groups = file.row_group_indices.iter();
        if row_groups.any(|&index| is_expected_in_memory[index]) {
            let open_file = &table.row_groups[file.row_group_indices[0]].open_file;
            let key = DeletedRowsKey::new(open_file, &file.deletes);
            let deleted_rows_cache = memory_ctx().deleted_rows_cache();
            file.cached_rows_key =
                Some(key).filter(|key| key.peek_is_cached_whole(deleted_rows_cache));
        }
    }

    let mut in_memory: Vec<Vec<PlannedItem>> = vec![Vec::new(); node_count];
    let mut reads: Vec<Vec<PlannedItem>> = vec![Vec::new(); node_count];
    for planned_item in planned_items {
        let (first_row_group, waits_in_memory) = match planned_item {
            PlannedItem::RowGroup(index) => (index, is_expected_in_memory[index]),
            PlannedItem::DataFileAwaitingDeletes(file_index) => {
                let file = &planned_data_files[file_index];
                (file.row_group_indices[0], file.cached_rows_key.is_some())
            }
        };
        let node_queues = if waits_in_memory {
            &mut in_memory
        } else {
            &mut reads
        };
        node_queues[affinity_nodes[first_row_group]].push(planned_item);
    }

    // A row group that awaits deleted rows is queued once they are at hand.
    let pinned_deletes_queue_parts = if row_groups_awaiting_deletes == 0 {
        0
    } else {
        PINNED_DELETES_QUEUE_PARTS
    };
    let build_pinned_deletes_queues = || {
        let queues = (0..node_count).map(|_| PinnedDeletesQueue::new(pinned_deletes_queue_parts));
        queues.collect()
    };
    // A read of deleted positions comes back only to a scan with a row
    // group that awaits them.
    let fetched_positions_queue_count = if row_groups_awaiting_deletes == 0 {
        0
    } else {
        node_count
    };
    ScanQueues {
        table: table.clone(),
        projection,
        affinity_nodes,
        counted_live_rows,
        expected_in_memory: SourceQueues {
            planned: in_memory.into_iter().map(FilledQueue::new).collect(),
            row_groups_with_pinned_deletes: build_pinned_deletes_queues(),
        },
        expected_reads: SourceQueues {
            planned: reads.into_iter().map(FilledQueue::new).collect(),
            row_groups_with_pinned_deletes: build_pinned_deletes_queues(),
        },
        planned_data_files,
        deleted_rows_cache_misses: Injector::new(),
        fetched_positions_by_node: (0..fetched_positions_queue_count)
            .map(|_| Injector::new())
            .collect(),
        row_groups_awaiting_deletes: AtomicUsize::new(row_groups_awaiting_deletes),
        unclaimed_row_groups: AtomicUsize::new(order.len()),
        filter,
        speculation: outstanding_row_groups.map(|outstanding| {
            Arc::new(SpeculationGate {
                outstanding,
                admitted_claims: AtomicUsize::new(0),
            })
        }),
    }
}

impl RootChannelFactory<ScanClaim> for InMemoryInjectorFactory {
    type Receiver = InMemoryInjector;

    /// Runs on the worker thread, so the receiver can snapshot which node's
    /// queue is local to it, and the scan's queues are filled by the first
    /// worker to build a handle on them. `context` is the fetcher's, which
    /// the receiver feeds and reports as.
    fn build(self, context: &dispatch::OperatorBuildContext) -> Self::Receiver {
        self.queues.try_fill_once();
        InMemoryInjector {
            numa_node_idx: dispatch::worker::current_node(),
            queues: self.queues,
            custom_stat_sender: context.create_custom_stat_sender(),
        }
    }
}

impl RootChannelFactory<ScanClaim> for ReadInjectorFactory {
    type Receiver = ReadInjector;

    /// Runs on the worker thread, so the receiver can snapshot which node's
    /// queues are local to it, and the scan's queues are filled by the first
    /// worker to build a handle on them. `context` is the fetcher's, which
    /// the receiver feeds and reports as.
    fn build(self, context: &dispatch::OperatorBuildContext) -> Self::Receiver {
        self.queues.try_fill_once();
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
    // for the rest of the query) it avoids a write to what the queue's
    // workers share per call.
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

/// A [`Receiver`] that claims what a scan expects to be in memory: a row
/// group, or a file whose deleted rows seemed cached. It claims from its own
/// node's queues on the hot path, from other nodes' queues only when its
/// own run dry (see [`SourceQueues`]).
pub struct InMemoryInjector {
    queues: Arc<LazyScanQueues>,
    /// Index of this worker's node's queue.
    numa_node_idx: usize,
    /// What each row group the scan's filter eliminates is reported through:
    /// the sender of the fetcher this injector feeds. It sends nothing for a
    /// query without live stats.
    custom_stat_sender: dispatch::CustomStatSender,
}

impl Receiver<ScanClaim> for InMemoryInjector {
    /// Queues still to be filled are not empty: the scan's row groups are
    /// on their way into them.
    fn is_empty(&self) -> bool {
        let queues = self.queues.get();
        queues.is_some_and(ScanQueues::are_in_memory_queues_empty)
    }

    /// Pull eagerly from this node's own queue. The injector is the *only*
    /// source of row groups, so it must be reachable from `run_cpu_work` (which
    /// calls `try_recv`), otherwise row groups are claimed only in the worker's
    /// idle branch, one at a time. A pruned row group also returns `None`:
    /// the next call takes the queue's next.
    ///
    /// A file whose deleted rows the cache of deleted rows seemed to keep is
    /// claimed here as any file is: the cache is asked nothing until a
    /// fetcher takes the claim.
    fn try_recv(&self) -> Option<ScanClaim> {
        let queues = self.queues.get()?;
        queues.expected_in_memory.claim_from_own_node(
            &self.queues,
            queues,
            self.numa_node_idx,
            &self.custom_stat_sender,
        )
    }

    /// Pull on the idle path: drain this node's queue first, then fall back
    /// to other nodes' queues so a node that finished its share keeps its
    /// CPUs busy instead of waiting out the tail.
    ///
    /// A steal that hands nothing back may have taken a node's last
    /// in-memory row group off its queue, pruned. A read of deleted
    /// positions that was held for that row group can then be handed on,
    /// by a fetcher whose turn is over: it found the read held, and a
    /// pruned claim wakes nobody. So a worker that steals nothing and has
    /// such a read to hand on wakes itself for one more turn, which hands
    /// it on. A read that is still held asks for no turn: the worker that
    /// takes the row group it is held for comes to it.
    fn steal(&self) -> Option<ScanClaim> {
        let queues = self.queues.get()?;
        let claimed = queues.expected_in_memory.claim_from_every_node(
            &self.queues,
            queues,
            self.numa_node_idx,
            &self.custom_stat_sender,
        );
        if claimed.is_none() && queues.can_hand_on_fetched_positions(self.numa_node_idx) {
            let this_worker = dispatch::worker::WORKER_IDX.get();
            dispatch::waker::waker_set().notify_worker(this_worker);
        }
        claimed
    }
}

/// A [`Receiver`] that claims what a scan expects to need a read: a row
/// group, or a file whose deleted positions are still to be read. The row
/// groups whose file's deleted rows came to hand since the scan started go
/// first, then the rest in the scan's order (see [`SourceQueues`]).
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
    /// Whether a Top-N scan still has something expected to be in memory to
    /// claim, at any node: no expected read is claimed until then. What is
    /// in memory is the cheap way to tighten the boundary, and a row group
    /// claimed before it has tightened is read for nothing.
    fn must_wait_for_in_memory_work(queues: &ScanQueues) -> bool {
        queues.is_top_n_throttled() && !queues.are_in_memory_queues_empty()
    }
}

impl Receiver<ScanClaim> for ReadInjector {
    /// Queues still to be filled are not empty: what the scan has to ask
    /// reads for is on its way into them.
    fn is_empty(&self) -> bool {
        self.queues.get().is_some_and(|queues| {
            queues.expected_reads.is_pinned_deletes_queue_empty()
                && queues.expected_reads.is_planned_empty()
        })
    }

    /// Claim from this node's own queues. A read must be reachable from the
    /// worker's hot path, otherwise a high-latency remote scan never builds
    /// read-ahead (in-flight reads peak at 1 per worker).
    fn try_recv(&self) -> Option<ScanClaim> {
        let queues = self.queues.get()?;
        if Self::must_wait_for_in_memory_work(queues) {
            return None;
        }
        queues.expected_reads.claim_from_own_node(
            &self.queues,
            queues,
            self.numa_node_idx,
            &self.custom_stat_sender,
        )
    }

    /// Claim from the queues of every node, this node's first.
    fn steal(&self) -> Option<ScanClaim> {
        let queues = self.queues.get()?;
        if Self::must_wait_for_in_memory_work(queues) {
            return None;
        }
        queues.expected_reads.claim_from_every_node(
            &self.queues,
            queues,
            self.numa_node_idx,
            &self.custom_stat_sender,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reading::deleted_positions::{DataFileWithDeletesBeingRead, DeletedRowsKey};
    use crate::test_utils::{build_unread_deletes, dummy_row_group, read_bitmap_of};
    use crate::types::columns::TableColumns;
    use crate::types::deletes::DeleteFile;
    use crate::types::deletion_bitmap_builder::DeletionBitmapBuilder;
    use crate::types::metadata::FileLeafStatistics;
    use crate::types::table::scalar_lt;
    use arrow_array::{
        BinaryViewArray, BooleanArray, Date32Array, Decimal64Array, Decimal128Array, Float64Array,
        Int64Array, StringViewArray, TimestampMicrosecondArray, UInt64Array,
    };
    use arrow_schema::{DataType, Field, Schema};
    use dispatch::io::{LocalFile, ReadAheadBudget, RemoteFile};
    use dispatch::memory::{RingCache, SlabAllocator, memory_ctx};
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
                pages: 0..0,
            }],
            statistics: Arc::default(),
            num_rows: 0,
            file_row_offset: 0,
            file_row_count: 0,
            deletes: None,
            file_row_group_idx: 0,
            page_locations: Arc::from([]),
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
                        file_row_count: 0,
                        deletes: None,
                        file_row_group_idx,
                        page_locations: Arc::from([]),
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

    /// A table of `row_groups_per_run` row groups of each of `files`, in turn,
    /// then of each of them once more, so every file has two runs of row
    /// groups.
    fn table_of_files(files: &[OpenFile], row_groups_per_run: usize) -> Arc<ParquetTable> {
        let dummy = dummy_row_group();
        let row_groups = files
            .iter()
            .chain(files)
            .enumerate()
            .flat_map(|(run, open_file)| {
                let dummy = dummy.clone();
                (0..row_groups_per_run).map(move |index_in_run| {
                    Arc::new(RowGroupMetadata {
                        open_file: open_file.clone(),
                        file_row_group_idx: (run / files.len()) * row_groups_per_run + index_in_run,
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

    /// A scan's handle for reading deleted positions as a worker of the
    /// first node builds it, the scan's queues filled if no handle was built
    /// before.
    fn build_delete_queues_of_first_node(
        delete_queues: &ScanDeleteQueuesFactory,
    ) -> ScanDeleteQueues {
        delete_queues.queues.try_fill_once();
        ScanDeleteQueues {
            queues: delete_queues.queues.clone(),
            numa_node_idx: 0,
        }
    }

    /// What one worker of a one-node pool claims of a scan of the first
    /// column of `table`, none of whose files awaits deletes: the row groups
    /// expected to be in memory, then those expected to need a read, each in
    /// the order it claims them.
    fn claim_row_groups(
        table: &Arc<ParquetTable>,
        filter: Option<RowGroupFilter>,
    ) -> [Vec<QueryRowGroupMetadata>; 2] {
        dispatch::memory::init_test_free_pool(0);
        let ScanSource {
            in_memory_injector: in_memory,
            read_injector: reads,
            delete_queues,
            ..
        } = create_scan_source(table, Projection::columns([0]), filter, None, 1, &[]);
        let _delete_queues = build_delete_queues_of_first_node(&delete_queues);
        let in_memory = InMemoryInjector {
            queues: in_memory.queues,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        let reads = ReadInjector {
            queues: reads.queues,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        let expect_row_group = |next| match next {
            FetcherInput::RowGroup(row_group) => row_group,
            FetcherInput::DataFileAwaitingDeletes(_) => {
                panic!("no file of the table awaits deletes")
            }
        };
        let claimed_in_memory = std::iter::from_fn(|| take_fetcher_input(&in_memory));
        let claimed_reads = std::iter::from_fn(|| take_fetcher_input(&reads));
        [
            claimed_in_memory.map(expect_row_group).collect(),
            claimed_reads.map(expect_row_group).collect(),
        ]
    }

    /// What a fetcher takes of the next claim on `source`, the way it
    /// claims with nothing else to do: the claim with its metadata built.
    fn take_fetcher_input(source: &impl Receiver<ScanClaim>) -> Option<FetcherInput> {
        source.steal().map(FetcherInput::from)
    }

    #[test]
    fn row_groups_are_claimed_in_scan_order_each_as_the_tables_own() {
        let table = Arc::new(ParquetTable::new(vec![
            sized_row_group(10),
            sized_row_group(30),
            sized_row_group(20),
        ]));

        let [_, claimed] = claim_row_groups(&table, None);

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

        let claimed = claim_row_groups(&table, None);

        let claimed_indices: [Vec<usize>; 2] =
            claimed.map(|claimed| claimed.iter().map(|row_group| row_group.index()).collect());
        assert_eq!(claimed_indices, [vec![2], vec![1, 0]]);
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

        let [_, claimed] = claim_row_groups(&table, Some(rejects_the_largest));

        let claimed_indices: Vec<usize> =
            claimed.iter().map(|row_group| row_group.index()).collect();
        assert_eq!(claimed_indices, vec![2, 0]);
    }

    /// A bitmap of no deleted position.
    fn build_empty_bitmap() -> DeletionBitmap {
        read_bitmap_of(&roaring::RoaringTreemap::new())
    }

    /// A table with a row group per entry of `deletes`, each a row group of
    /// the file whose deletes its entry is.
    fn table_with_deletes(deletes: &[Option<&Arc<DataFileDeletes>>]) -> Arc<ParquetTable> {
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
    /// claims from it, its queues filled as the caches of the calling
    /// thread's pool stand.
    fn build_scan_source_with_current_caches(
        table: &Arc<ParquetTable>,
        scan_order: Option<ScanOrder>,
    ) -> (InMemoryInjector, ReadInjector, ScanDeleteQueues) {
        let ScanSource {
            read_injector: reads,
            delete_queues,
            ..
        } = create_scan_source(table, Projection::columns([]), None, scan_order, 1, &[]);
        let delete_queues = build_delete_queues_of_first_node(&delete_queues);
        let in_memory = InMemoryInjector {
            queues: reads.queues.clone(),
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        let reads = ReadInjector {
            queues: reads.queues,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        (in_memory, reads, delete_queues)
    }

    /// The source of a scan of `table` as one worker of a one-node pool
    /// whose caches hold nothing claims from it.
    fn build_scan_source_with_fresh_caches(
        table: &Arc<ParquetTable>,
        filter: Option<RowGroupFilter>,
        scan_order: Option<ScanOrder>,
    ) -> (ReadInjector, ScanDeleteQueues) {
        dispatch::memory::init_test_free_pool(0);
        let ScanSource {
            read_injector: reads,
            delete_queues,
            ..
        } = create_scan_source(table, Projection::columns([]), filter, scan_order, 1, &[]);
        let delete_queues = build_delete_queues_of_first_node(&delete_queues);
        let reads = ReadInjector {
            queues: reads.queues,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        (reads, delete_queues)
    }

    /// The row groups `in_memory` hands a worker's fetcher until it has
    /// nothing left. A file it hands out has its row groups queued with its
    /// deleted rows where the cache keeps them whole, so those in memory
    /// follow as row groups, and is queued among the deleted-rows cache
    /// misses where it does not.
    fn drain_in_memory_row_groups(
        in_memory: &InMemoryInjector,
        delete_queues: &ScanDeleteQueues,
    ) -> Vec<QueryRowGroupMetadata> {
        let claimed = std::iter::from_fn(|| take_fetcher_input(in_memory));
        claimed
            .filter_map(|next| match next {
                FetcherInput::RowGroup(row_group) => Some(row_group),
                FetcherInput::DataFileAwaitingDeletes(data_file_awaiting_deletes) => {
                    match delete_queues.find_cached_deleted_rows(&data_file_awaiting_deletes) {
                        Some(deleted_rows) => delete_queues.queue_row_groups_with_pinned_deletes(
                            data_file_awaiting_deletes,
                            &deleted_rows,
                        ),
                        None => {
                            delete_queues.queue_deleted_rows_cache_miss(data_file_awaiting_deletes)
                        }
                    }
                    None
                }
            })
            .collect()
    }

    /// What `reads` hands out until it has nothing left, each row group by
    /// its index and each file by the indices of its row groups.
    fn drain_reads(reads: &ReadInjector) -> Vec<Vec<usize>> {
        std::iter::from_fn(|| take_fetcher_input(reads))
            .map(|next| match next {
                FetcherInput::RowGroup(row_group) => vec![row_group.index()],
                FetcherInput::DataFileAwaitingDeletes(data_file_awaiting_deletes) => {
                    data_file_awaiting_deletes
                        .row_groups()
                        .iter()
                        .map(QueryRowGroupMetadata::index)
                        .collect()
                }
            })
            .collect()
    }

    #[test]
    fn a_plain_scan_claims_a_file_awaiting_deletes_where_its_first_row_group_stands() {
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[None, Some(&deletes), None, Some(&deletes)]);
        let (reads, _delete_queues) = build_scan_source_with_fresh_caches(&table, None, None);

        let claimed = drain_reads(&reads);

        assert_eq!(claimed, vec![vec![0], vec![1, 3], vec![2]]);
    }

    #[test]
    fn a_scan_in_a_keys_order_claims_a_file_awaiting_deletes_where_its_first_row_group_stands() {
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[None, Some(&deletes), None, Some(&deletes)]);
        let order = ScanOrder {
            column_idx: 0,
            descending: false,
        };
        let (reads, _delete_queues) =
            build_scan_source_with_fresh_caches(&table, None, Some(order));

        let claimed = drain_reads(&reads);

        assert_eq!(claimed, vec![vec![0], vec![1, 3], vec![2]]);
    }

    #[test]
    fn the_row_groups_queued_with_pinned_deletes_are_claimed_before_the_reads_left() {
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes), None]);
        let order = ScanOrder {
            column_idx: 0,
            descending: false,
        };
        let (reads, delete_queues) = build_scan_source_with_fresh_caches(&table, None, Some(order));
        let Some(FetcherInput::DataFileAwaitingDeletes(data_file_awaiting_deletes)) =
            take_fetcher_input(&reads)
        else {
            panic!("the file stands first in the key's order");
        };

        delete_queues.queue_row_groups_with_pinned_deletes(
            data_file_awaiting_deletes,
            &Arc::new(build_empty_bitmap()),
        );
        let claimed = drain_reads(&reads);

        assert_eq!(claimed, vec![vec![0], vec![1], vec![2]]);
        assert!(!delete_queues.has_row_groups_awaiting_deletes());
    }

    #[test]
    fn the_cached_row_groups_queued_with_pinned_deletes_are_claimed_before_those_that_waited_for_nothing()
     {
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes), None]);
        for cached in [0, 2] {
            table.row_groups[cached]
                .live_decompressed_pages
                .store(1, Ordering::Relaxed);
        }
        let (reads, delete_queues) = build_scan_source_with_fresh_caches(&table, None, None);
        let in_memory = InMemoryInjector {
            queues: reads.queues.clone(),
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        let Some(FetcherInput::DataFileAwaitingDeletes(data_file_awaiting_deletes)) =
            take_fetcher_input(&reads)
        else {
            panic!("the file stands first among the reads");
        };

        delete_queues.queue_row_groups_with_pinned_deletes(
            data_file_awaiting_deletes,
            &Arc::new(build_empty_bitmap()),
        );
        let claimed_in_memory: Vec<usize> = drain_in_memory_row_groups(&in_memory, &delete_queues)
            .iter()
            .map(QueryRowGroupMetadata::index)
            .collect();
        let claimed_reads = drain_reads(&reads);

        assert_eq!(claimed_in_memory, vec![0, 2]);
        assert_eq!(claimed_reads, vec![vec![1]]);
        assert!(Receiver::is_empty(&in_memory) && Receiver::is_empty(&reads));
    }

    #[test]
    fn a_row_groups_metadata_is_built_when_a_fetcher_takes_its_claim_and_not_before() {
        let table = table_of(1);
        let (reads, _delete_queues) = build_scan_source_with_fresh_caches(&table, None, None);
        let holders_before_the_claim = Arc::strong_count(&table.row_groups[0]);

        let claim = reads.steal().unwrap();
        let holders_of_a_claim = Arc::strong_count(&table.row_groups[0]);
        let _taken = FetcherInput::from(claim);
        let holders_once_taken = Arc::strong_count(&table.row_groups[0]);

        assert_eq!(holders_of_a_claim, holders_before_the_claim);
        assert_eq!(holders_once_taken, holders_before_the_claim + 1);
    }

    #[test]
    fn claiming_the_last_row_group_of_a_scan_wakes_the_pool() {
        let (reads, _delete_queues) = build_scan_source_with_fresh_caches(&table_of(2), None, None);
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
        let ScanSource {
            read_injector: reads,
            delete_queues,
            ..
        } = create_scan_source(&table, Projection::columns([]), None, None, 1, &[]);
        let reads = ReadInjector {
            queues: reads.queues,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };

        let claimed_before = drain_reads(&reads);
        let was_empty_before = Receiver::is_empty(&reads);
        let delete_queues = build_delete_queues_of_first_node(&delete_queues);
        let claimed_after = drain_reads(&reads);

        assert!(claimed_before.is_empty() && !was_empty_before);
        assert_eq!(claimed_after, vec![vec![0], vec![1]]);
        assert!(Receiver::is_empty(&reads) && !delete_queues.has_row_groups_awaiting_deletes());
    }

    #[test]
    fn a_pinned_deletes_queue_hands_out_once_each_item_that_workers_push_at_the_same_time() {
        let queue = PinnedDeletesQueue::new(PINNED_DELETES_QUEUE_PARTS);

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
        let (reads, delete_queues) =
            build_scan_source_with_fresh_caches(&table, Some(prune_files_with_deletes), None);

        let claimed = drain_reads(&reads);

        assert_eq!(claimed, vec![vec![2]]);
        assert!(!delete_queues.has_row_groups_awaiting_deletes());
    }

    #[test]
    fn a_claimed_file_holds_the_row_groups_the_filter_keeps_alone() {
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes), Some(&deletes)]);
        let prune_the_second: RowGroupFilter =
            Arc::new(|row_group| row_group.file_row_group_idx != 1);
        let (reads, _delete_queues) =
            build_scan_source_with_fresh_caches(&table, Some(prune_the_second), None);

        let claimed = take_fetcher_input(&reads);

        let Some(FetcherInput::DataFileAwaitingDeletes(data_file_awaiting_deletes)) = claimed
        else {
            panic!("the file is all the scan has to claim");
        };
        let row_groups: Vec<usize> = data_file_awaiting_deletes
            .row_groups()
            .iter()
            .map(QueryRowGroupMetadata::index)
            .collect();
        assert_eq!(row_groups, vec![0, 2]);
        assert!(
            data_file_awaiting_deletes
                .row_groups()
                .iter()
                .all(|row_group| {
                    row_group.awaits_deleted_rows()
                        && Arc::ptr_eq(
                            &row_group.row_group_metadata,
                            &table.row_groups[row_group.index()],
                        )
                })
        );
    }

    #[test]
    fn a_row_group_whose_live_rows_are_counted_is_claimed_with_no_deleted_position_read() {
        dispatch::memory::init_test_free_pool(0);
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes)]);
        let ScanSource {
            read_injector: reads,
            delete_queues,
            ..
        } = create_scan_source(
            &table,
            Projection::columns([]),
            None,
            None,
            1,
            &[None, Some(3)],
        );
        let _delete_queues = build_delete_queues_of_first_node(&delete_queues);
        let reads = ReadInjector {
            queues: reads.queues,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };

        let claimed = [take_fetcher_input(&reads), take_fetcher_input(&reads)];

        let [
            Some(FetcherInput::DataFileAwaitingDeletes(data_file_awaiting_deletes)),
            Some(FetcherInput::RowGroup(counted)),
        ] = claimed
        else {
            panic!("the file that awaits deletes and the counted row group are claimed apart");
        };
        assert_eq!((counted.index(), counted.live_rows()), (1, 3));
        assert!(!counted.awaits_deleted_rows());
        assert_eq!(data_file_awaiting_deletes.row_groups().len(), 1);
        assert_eq!(data_file_awaiting_deletes.row_groups()[0].index(), 0);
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

    /// The deletes of a file whose deleted positions are still to be read
    /// from the Parquet files named `names`.
    fn build_deletes_in_parquet_files(names: &[&str]) -> Arc<DataFileDeletes> {
        let files = names.iter().map(|name| DeleteFile {
            file: object_storage::DataFile::local((*name).into(), 8),
            columns: TableColumns::by_name(Vec::new()),
            collect: Arc::new(|_, _| Ok(())),
        });
        Arc::new(DataFileDeletes::DeleteFiles(files.collect()))
    }

    /// Keep no deleted row, in the cache of deleted rows of the calling
    /// thread's pool, as the rows the positions `deletes` stores
    /// delete from the file of the tables of [`table_with_deletes`].
    fn cache_deleted_rows(deletes: &DataFileDeletes) {
        let data_file = &dummy_row_group().open_file;
        let key = DeletedRowsKey::new(data_file, deletes);
        let mut allocator = SlabAllocator::new(true);
        let gathered = DeletionBitmapBuilder::new(64, &mut allocator);
        key.cache_deleted_rows(memory_ctx().deleted_rows_cache(), &gathered.encode());
    }

    /// Have a scan expect the row groups of `table` at `indices` in memory.
    fn mark_in_memory(table: &ParquetTable, indices: &[usize]) {
        for &index in indices {
            let pages = &table.row_groups[index].live_decompressed_pages;
            pages.store(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn a_file_waits_in_memory_only_with_a_row_group_in_memory_and_its_deleted_rows_kept() {
        dispatch::memory::init_test_free_pool(8);
        let cases = [(true, true), (true, false), (false, true), (false, false)];
        for (has_deleted_rows_cached, has_row_group_in_memory) in cases {
            let deletes = build_deletes_in_parquet_files(&["positions.parquet"]);
            let table = table_with_deletes(&[Some(&deletes), Some(&deletes)]);
            if has_row_group_in_memory {
                mark_in_memory(&table, &[1]);
            }
            if has_deleted_rows_cached {
                cache_deleted_rows(&deletes);
            }

            let (in_memory, reads, _delete_queues) =
                build_scan_source_with_current_caches(&table, None);

            let waits_in_memory = !Receiver::is_empty(&in_memory);
            assert_eq!(
                waits_in_memory,
                has_deleted_rows_cached && has_row_group_in_memory
            );
            assert_eq!(Receiver::is_empty(&reads), waits_in_memory);
            memory_ctx().deleted_rows_cache().clear();
        }
    }

    #[test]
    fn a_file_in_memory_reaches_a_fetcher_as_its_row_groups_holding_the_deleted_rows_kept() {
        dispatch::memory::init_test_free_pool(8);
        let deletes = build_deletes_in_parquet_files(&["positions.parquet"]);
        let table = table_with_deletes(&[Some(&deletes), None, Some(&deletes), Some(&deletes)]);
        mark_in_memory(&table, &[0, 3]);
        cache_deleted_rows(&deletes);
        let (in_memory, reads, delete_queues) = build_scan_source_with_current_caches(&table, None);

        let claimed_in_memory = drain_in_memory_row_groups(&in_memory, &delete_queues);
        let claimed_reads: Vec<FetcherInput> =
            std::iter::from_fn(|| take_fetcher_input(&reads)).collect();

        let list_row_group = |row_group: &QueryRowGroupMetadata| {
            (row_group.index(), row_group.awaits_deleted_rows())
        };
        let in_memory: Vec<(usize, bool)> = claimed_in_memory.iter().map(list_row_group).collect();
        let reads: Vec<(usize, bool)> = claimed_reads
            .iter()
            .map(|next| match next {
                FetcherInput::RowGroup(row_group) => list_row_group(row_group),
                FetcherInput::DataFileAwaitingDeletes(_) => {
                    panic!("the file's deleted rows are kept")
                }
            })
            .collect();
        assert_eq!(in_memory, vec![(0, false), (3, false)]);
        assert_eq!(reads, vec![(2, false), (1, false)]);
        assert!(!delete_queues.has_row_groups_awaiting_deletes());
    }

    #[test]
    fn a_file_whose_deleted_rows_are_kept_for_only_some_of_its_objects_waits_among_the_reads() {
        dispatch::memory::init_test_free_pool(8);
        let deletes_before = build_deletes_in_parquet_files(&["first.parquet"]);
        let deletes = build_deletes_in_parquet_files(&["first.parquet", "second.parquet"]);
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes)]);
        mark_in_memory(&table, &[0, 1]);
        cache_deleted_rows(&deletes_before);
        let (_, reads, _delete_queues) = build_scan_source_with_current_caches(&table, None);

        let claimed = take_fetcher_input(&reads);

        let Some(FetcherInput::DataFileAwaitingDeletes(data_file_awaiting_deletes)) = claimed
        else {
            panic!("the file's second object is still to be read");
        };
        assert_eq!(data_file_awaiting_deletes.row_groups().len(), 2);
    }

    #[test]
    fn a_file_in_memory_whose_deleted_rows_the_cache_let_go_of_waits_whole_for_a_fetcher() {
        dispatch::memory::init_test_free_pool(8);
        let deletes = build_deletes_in_parquet_files(&["positions.parquet"]);
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes)]);
        mark_in_memory(&table, &[0]);
        cache_deleted_rows(&deletes);
        let (in_memory, reads, delete_queues) = build_scan_source_with_current_caches(&table, None);
        memory_ctx().deleted_rows_cache().clear();

        let claimed_before_the_read = drain_in_memory_row_groups(&in_memory, &delete_queues);
        let is_scan_drained = !delete_queues.has_row_groups_awaiting_deletes();
        let data_file_awaiting_deletes = delete_queues.take_deleted_rows_cache_miss().unwrap();
        let row_groups_left_to_the_fetcher = data_file_awaiting_deletes.row_groups().len();
        delete_queues.queue_row_groups_with_pinned_deletes(
            data_file_awaiting_deletes,
            &Arc::new(build_empty_bitmap()),
        );
        let claimed_once_queued = drain_in_memory_row_groups(&in_memory, &delete_queues);

        assert!(claimed_before_the_read.is_empty() && !is_scan_drained);
        assert_eq!(row_groups_left_to_the_fetcher, 2);
        assert_eq!(claimed_once_queued.len(), 1);
        assert_eq!(claimed_once_queued[0].index(), 0);
        assert_eq!(drain_reads(&reads), vec![vec![1]]);
        assert!(!delete_queues.has_row_groups_awaiting_deletes());
    }

    #[test]
    fn a_file_in_memory_whose_row_groups_are_all_pruned_is_left_to_no_fetcher() {
        dispatch::memory::init_test_free_pool(8);
        let deletes = build_deletes_in_parquet_files(&["positions.parquet"]);
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes)]);
        mark_in_memory(&table, &[0]);
        cache_deleted_rows(&deletes);
        let prune_every_row_group: RowGroupFilter = Arc::new(|_| false);
        let ScanSource {
            in_memory_injector: in_memory,
            delete_queues,
            ..
        } = create_scan_source(
            &table,
            Projection::columns([]),
            Some(prune_every_row_group),
            None,
            1,
            &[],
        );
        let delete_queues = build_delete_queues_of_first_node(&delete_queues);
        let in_memory = InMemoryInjector {
            queues: in_memory.queues,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };

        let claimed = in_memory.steal();

        assert!(claimed.is_none());
        assert!(delete_queues.take_deleted_rows_cache_miss().is_none());
        assert!(!delete_queues.has_row_groups_awaiting_deletes());
    }

    #[test]
    fn a_scan_in_a_keys_order_leaves_no_more_files_to_the_fetchers_than_its_allowance() {
        dispatch::memory::init_test_free_pool(8);
        let files_deletes: Vec<Arc<DataFileDeletes>> = (0..SPECULATION_ALLOWANCE_FLOOR + 2)
            .map(|_| build_deletes_in_parquet_files(&["positions.parquet"]))
            .collect();
        let deletes: Vec<Option<&Arc<DataFileDeletes>>> = files_deletes.iter().map(Some).collect();
        let table = table_with_deletes(&deletes);
        let every_row_group: Vec<usize> = (0..deletes.len()).collect();
        mark_in_memory(&table, &every_row_group);
        cache_deleted_rows(&files_deletes[0]);
        let order = ScanOrder {
            column_idx: 0,
            descending: false,
        };
        let (in_memory, _reads, delete_queues) =
            build_scan_source_with_current_caches(&table, Some(order));
        memory_ctx().deleted_rows_cache().clear();

        let claimed_in_memory = drain_in_memory_row_groups(&in_memory, &delete_queues);
        let left_to_the_fetchers: Vec<DataFileAwaitingDeletes> =
            std::iter::from_fn(|| delete_queues.take_deleted_rows_cache_miss()).collect();

        assert!(claimed_in_memory.is_empty());
        assert_eq!(left_to_the_fetchers.len(), SPECULATION_ALLOWANCE_FLOOR);
    }

    #[test]
    fn a_file_in_memory_claimed_and_dropped_is_left_to_no_fetcher_and_awaited_by_no_worker() {
        dispatch::memory::init_test_free_pool(8);
        let deletes = build_deletes_in_parquet_files(&["positions.parquet"]);
        let table = table_with_deletes(&[Some(&deletes), Some(&deletes)]);
        mark_in_memory(&table, &[0]);
        cache_deleted_rows(&deletes);
        let (in_memory, reads, delete_queues) = build_scan_source_with_current_caches(&table, None);
        // A claim that asked the cache for the file's deleted rows would
        // find none and leave the file to a fetcher.
        memory_ctx().deleted_rows_cache().clear();

        drop(in_memory.steal().unwrap());

        assert!(delete_queues.take_deleted_rows_cache_miss().is_none());
        assert!(!delete_queues.has_row_groups_awaiting_deletes());
        assert!(Receiver::is_empty(&in_memory) && Receiver::is_empty(&reads));
    }

    #[test]
    fn a_file_in_memory_claimed_and_dropped_gives_back_its_slot_of_a_top_n_scans_allowance() {
        dispatch::memory::init_test_free_pool(8);
        let files_deletes: Vec<Arc<DataFileDeletes>> = (0..SPECULATION_ALLOWANCE_FLOOR + 2)
            .map(|_| build_deletes_in_parquet_files(&["positions.parquet"]))
            .collect();
        let deletes: Vec<Option<&Arc<DataFileDeletes>>> = files_deletes.iter().map(Some).collect();
        let table = table_with_deletes(&deletes);
        let every_row_group: Vec<usize> = (0..deletes.len()).collect();
        mark_in_memory(&table, &every_row_group);
        cache_deleted_rows(&files_deletes[0]);
        let order = ScanOrder {
            column_idx: 0,
            descending: false,
        };
        let (in_memory, _reads, _delete_queues) =
            build_scan_source_with_current_caches(&table, Some(order));

        let claimed_and_dropped = std::iter::from_fn(|| in_memory.steal()).count();

        assert_eq!(claimed_and_dropped, SPECULATION_ALLOWANCE_FLOOR + 2);
    }

    #[test]
    fn a_scan_in_a_keys_order_claims_no_more_files_awaiting_deletes_than_its_allowance() {
        let files_deletes: Vec<Arc<DataFileDeletes>> = (0..SPECULATION_ALLOWANCE_FLOOR + 2)
            .map(|_| build_unread_deletes())
            .collect();
        let deletes: Vec<Option<&Arc<DataFileDeletes>>> = files_deletes.iter().map(Some).collect();
        let table = table_with_deletes(&deletes);
        let order = ScanOrder {
            column_idx: 0,
            descending: false,
        };
        let (reads, delete_queues) = build_scan_source_with_fresh_caches(&table, None, Some(order));

        let mut claimed: Vec<FetcherInput> =
            std::iter::from_fn(|| take_fetcher_input(&reads)).collect();
        let Some(FetcherInput::DataFileAwaitingDeletes(data_file_awaiting_deletes)) = claimed.pop()
        else {
            panic!("every file's deleted positions are still to be read");
        };
        delete_queues.queue_row_groups_with_pinned_deletes(
            data_file_awaiting_deletes,
            &Arc::new(build_empty_bitmap()),
        );
        let claimed_once_queued = drain_reads(&reads);

        assert_eq!(claimed.len(), SPECULATION_ALLOWANCE_FLOOR - 1);
        assert_eq!(
            claimed_once_queued,
            vec![vec![SPECULATION_ALLOWANCE_FLOOR - 1]]
        );
    }

    /// A scan, as one worker of a one-node pool with fresh caches claims
    /// from it, of two in-memory row groups its filter prunes at their
    /// claim and of a file whose deleted positions are still to be read:
    /// what the scan expects in memory, the worker's handle for reading
    /// deleted positions, and a read of the file's positions that has come
    /// back, which the in-memory row groups hold while it is kept.
    fn build_scan_with_a_read_held_for_prunable_row_groups()
    -> (InMemoryInjector, ScanDeleteQueues, FetchedPositions) {
        dispatch::memory::init_test_free_pool(0);
        let deletes = build_unread_deletes();
        let table = table_with_deletes(&[None, None, Some(&deletes)]);
        mark_in_memory(&table, &[0, 1]);
        let keep_files_with_deletes: RowGroupFilter =
            Arc::new(|row_group| row_group.deletes.is_some());
        let ScanSource {
            in_memory_injector: in_memory,
            read_injector: reads,
            delete_queues,
            ..
        } = create_scan_source(
            &table,
            Projection::columns([]),
            Some(keep_files_with_deletes),
            None,
            1,
            &[],
        );
        let delete_queues = build_delete_queues_of_first_node(&delete_queues);
        let in_memory = InMemoryInjector {
            queues: in_memory.queues,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        let reads = ReadInjector {
            queues: reads.queues,
            numa_node_idx: 0,
            custom_stat_sender: dispatch::CustomStatSender::default(),
        };
        let Some(FetcherInput::DataFileAwaitingDeletes(data_file_awaiting_deletes)) =
            take_fetcher_input(&reads)
        else {
            panic!("the file is the scan's one expected read");
        };
        let DataFileDeletes::Blob(blob) = deletes.as_ref() else {
            panic!("the file's deleted positions are in a blob");
        };
        let key = DeletedRowsKey::new(data_file_awaiting_deletes.open_file(), &deletes);
        let read_ahead_charge = ReadAheadBudget::of_bytes(1).charge(0);
        let fetched = FetchedPositions::Blob {
            blob: blob.clone(),
            bytes: Vec::new(),
            data_file_with_deletes_being_read: DataFileWithDeletesBeingRead::new(
                data_file_awaiting_deletes,
                read_ahead_charge,
                key,
            ),
        };
        (in_memory, delete_queues, fetched)
    }

    #[test]
    fn an_idle_steal_that_prunes_the_row_groups_a_read_is_held_for_wakes_its_worker() {
        let (in_memory, delete_queues, fetched) =
            build_scan_with_a_read_held_for_prunable_row_groups();
        delete_queues.queue_fetched_positions(fetched);
        let was_held = delete_queues.take_fetched_positions_to_hand_on().is_none();
        let wake_count_before = dispatch::waker::worker_waker().wake_count();

        let stolen = in_memory.steal();

        let wake_count_after = dispatch::waker::worker_waker().wake_count();
        assert!(was_held && stolen.is_none());
        assert_eq!(wake_count_after, wake_count_before + 1);
        assert!(delete_queues.take_fetched_positions_to_hand_on().is_some());
    }

    #[test]
    fn an_idle_steal_that_prunes_wakes_no_worker_with_no_read_to_hand_on() {
        let (in_memory, _delete_queues, _fetched) =
            build_scan_with_a_read_held_for_prunable_row_groups();
        let wake_count_before = dispatch::waker::worker_waker().wake_count();

        let stolen = in_memory.steal();

        assert!(stolen.is_none());
        assert_eq!(
            dispatch::waker::worker_waker().wake_count(),
            wake_count_before
        );
    }

    #[test]
    fn a_filled_queue_hands_out_its_items_in_the_order_it_was_filled_in() {
        let queue = FilledQueue::new(vec![7, 3, 5]);

        let claimed: Vec<usize> = std::iter::from_fn(|| queue.steal().success()).collect();

        assert_eq!(claimed, vec![7, 3, 5]);
        assert!(queue.is_empty());
    }

    #[test]
    fn a_filled_queue_hands_out_once_each_item_that_workers_claim_at_the_same_time() {
        let queue = FilledQueue::new((0..2000).collect());

        let mut claimed: Vec<usize> = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..4)
                .map(|_| scope.spawn(|| std::iter::from_fn(|| queue.steal().success()).collect()))
                .collect();
            let claimed_by_each = workers.into_iter().map(|worker| worker.join().unwrap());
            claimed_by_each
                .flat_map(|claimed: Vec<usize>| claimed)
                .collect()
        });

        claimed.sort_unstable();
        assert_eq!(claimed, (0..2000).collect::<Vec<usize>>());
    }
}
