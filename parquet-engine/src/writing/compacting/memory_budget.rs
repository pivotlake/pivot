//! The memory a compaction holds, counted against one limit.
//!
//! The pool hands out memory in blocks, and a block is held whole for as
//! long as anything in it is. So what the compaction keeps from being
//! reused is counted in whole blocks (see [`BlockBudget`]), and by its size
//! only while it is not a block of the compaction's yet:
//!
//! | held as | counted as | from | until |
//! |---|---|---|---|
//! | a column chunk asked of its file, compressed | the footer's size | the request for it | each page leaves the [`DecompressGate`](crate::writing::compacting::read::pipeline::decompress_gate::DecompressGate) |
//! | a page on its way to be decompressed and to its cutter | the page header's decompressed size | the page leaves the `DecompressGate` | the page arrives at its [`ReleasedRowsCutter`](crate::writing::compacting::read::pipeline::released_rows_cutter::ReleasedRowsCutter) |
//! | a decompressed page or dictionary page that a cut range, a decoder or decoded values hold | the cache blocks it lies in, whole | the cutter pins it to cut rows of it | nothing holds the page's bytes any more |
//! | decoded values that are on their way | the most their type lets them own | their rows are cut for the decoders | they arrive at the compacter |
//! | decoded values, dictionaries that copy their entries, rows in output order, a leaf copied to be encoded, encoded pages | the blocks their allocators took, whole | the allocator takes the block | the last thing in the block is dropped |
//!
//! A decompressed page that waits in the cache for its rows to be cut is
//! not counted: nothing holds it, and the cache gives its memory to
//! whatever needs it. The row order of the output row groups being read is
//! not counted either: it is a few megabytes at most.
//!
//! A decompressed page's bytes carry the pins of the blocks they lie in
//! (see [`CountedPageBytes`](crate::writing::compacting::read::pipeline::counted_page_bytes::CountedPageBytes)).
//! The decoded values of a string column point into its pages and its
//! dictionary, so those blocks stay counted until the last array of them
//! is dropped.
//!
//! # Who asks for room
//!
//! The `ReleasedRowsCutter` does, for the rows it is about to cut for the
//! decoders: for every block their pages lie in that the compaction does
//! not pin yet, and for the most their decoded values can own. That is
//! where the cost is known: which block a page lies in is only decided
//! when it is decompressed. The cutter gets all of it or none. Without
//! room it keeps nothing pinned and the rows stay uncut until memory is
//! given back.
//!
//! The compacter forecasts nothing. It releases rows to be decompressed
//! while the budget is within its limit, in output order, and the next
//! merged batch only once the one it released before is cut: no more is
//! ever released than one merged batch that its cutters have not asked
//! the budget for.
//!
//! # What goes ahead without room
//!
//! - Rows the compacter marked as *required*: those the output cannot go
//!   on without (see
//!   [`CompactionRead`](crate::writing::compacting::read::compaction_read::CompactionRead)).
//!   Their cutter pins and counts what they take without asking, since
//!   nothing else would give memory back.
//! - What the write half holds. It is counted when its allocators take the
//!   blocks, whatever the limit says: its rows are already decoded, and
//!   encoding them is what gives their memory back. The read sees those
//!   blocks as held, so it slows down to the encoding and to the storage.
//! - A chunk the output cannot go on without, and a page on its way to its
//!   cutter: both are counted without asking.
//! - A decompressed page the cache does not hold, which could not be found
//!   again: its cutter pins it as it arrives.
//!
//! An output row group is *in flight* from when the read has sent it on in
//! every column until its last column chunks are stored. A row group in
//! flight is being encoded or stored, which gives its memory back without
//! anything more from the read.
//!
//! Pins are dropped on any thread, so the count is shared between
//! threads. Giving memory back wakes the compaction worker, where the
//! compacter may be waiting for room, and which wakes the cutters that
//! were refused.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use dispatch::memory::{BlockBudget, BlockPin};
use dispatch::waker::WakerSet;

/// How much memory a compaction may hold, and how much it holds now.
pub(super) struct MemoryBudget {
    /// The count of what is held, in whole blocks of the pool. The
    /// compaction's allocators are charged to it.
    pub(super) blocks: Arc<BlockBudget>,
    limit_bytes: usize,
    /// How many output row groups the read has sent on in every column
    /// and whose last column chunks are not stored yet.
    output_row_groups_in_flight: AtomicUsize,
    /// The worker the compacter runs on, woken when a row group is in
    /// flight no more.
    compaction_worker: usize,
    waker_set: WakerSet,
}

impl MemoryBudget {
    /// A budget of `limit_bytes` with nothing held, for a compacter on
    /// `compaction_worker`, a worker that `waker_set` wakes.
    pub(super) fn new(
        waker_set: WakerSet,
        limit_bytes: usize,
        compaction_worker: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            blocks: BlockBudget::new(limit_bytes, waker_set.clone(), compaction_worker),
            limit_bytes,
            output_row_groups_in_flight: AtomicUsize::new(0),
            compaction_worker,
            waker_set,
        })
    }

    /// Count `bytes` more as held, by their size.
    pub(super) fn add(&self, bytes: usize) {
        self.blocks.add_bytes(bytes);
    }

    /// Count `bytes` more as held, by their size, if that does not pass
    /// the limit. Returns whether they were counted.
    pub(super) fn try_add(&self, bytes: usize) -> bool {
        self.blocks.try_add_bytes(bytes)
    }

    /// Count `bytes` fewer as held.
    pub(super) fn subtract(&self, bytes: usize) {
        self.blocks.subtract_bytes(bytes);
    }

    /// Pin the block of the pool that `bytes` lie in, whatever the limit
    /// says. The block is counted as held, whole, until its last pin is
    /// dropped.
    pub(super) fn pin_block_of(&self, bytes: &[u8]) -> BlockPin {
        let block = BlockBudget::find_block_of(bytes);
        self.blocks
            .pin_block(block.expect("what a compaction holds of a page lies in the pool"))
    }

    /// Pin the block of the pool that `bytes` lie in if it is pinned
    /// already, or if the limit has room for one more block. `None` if it
    /// has not.
    pub(super) fn try_pin_block_of(&self, bytes: &[u8]) -> Option<BlockPin> {
        let block = BlockBudget::find_block_of(bytes);
        self.blocks
            .try_pin_block(block.expect("what a compaction holds of a page lies in the pool"))
    }

    /// Whether `bytes` more can be held without passing the limit.
    pub(super) fn has_room_for(&self, bytes: usize) -> bool {
        self.blocks.has_room_within(bytes, self.limit_bytes)
    }

    /// Whether `bytes` more can be held without passing half the limit.
    ///
    /// This is the test for releasing more rows of a read in one go than
    /// were asked for: they are decoded before the output gets to them.
    pub(super) fn has_room_ahead_for(&self, bytes: usize) -> bool {
        self.blocks.has_room_within(bytes, self.limit_bytes / 2)
    }

    /// Record that the read has sent an output row group on in every
    /// column. The row group is in flight until the
    /// [`RowGroupInFlight`] of its last encoded column chunks is dropped.
    pub(super) fn record_output_row_group_sent(&self) {
        self.output_row_groups_in_flight
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Whether an output row group is being encoded or stored. While one
    /// is, memory is on its way to being given back.
    pub(super) fn has_output_row_group_in_flight(&self) -> bool {
        self.output_row_groups_in_flight.load(Ordering::Relaxed) > 0
    }

    /// What ends an output row group being in flight when it is dropped,
    /// for whoever stores the row group's last encoded column chunks to
    /// hold until they are stored.
    pub(super) fn end_row_group_in_flight_on_drop(self: &Arc<Self>) -> RowGroupInFlight {
        RowGroupInFlight {
            budget: self.clone(),
        }
    }
}

/// Held with the last encoded column chunks of an output row group until
/// they are stored. Dropping it ends the row group being in flight, which
/// lets the compaction's read go ahead without room in its budget again
/// (see the module).
pub struct RowGroupInFlight {
    budget: Arc<MemoryBudget>,
}

impl Drop for RowGroupInFlight {
    fn drop(&mut self) {
        self.budget
            .output_row_groups_in_flight
            .fetch_sub(1, Ordering::Relaxed);
        self.budget
            .waker_set
            .notify_worker(self.budget.compaction_worker);
    }
}
