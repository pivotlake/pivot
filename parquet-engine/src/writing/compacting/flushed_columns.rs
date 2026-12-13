//! The count of columns that have been written out.

use std::sync::atomic::{AtomicUsize, Ordering};

use dispatch::waker::WakerSet;

/// How many columns have been written out since the compaction started.
///
/// A column here is one column of the output row groups that are written
/// together, so a table column is counted once for each such set of row
/// groups.
///
/// Whoever writes columns out raises the count. The
/// [`PositionedColumnFetcher`](super::positioned_column_fetcher::PositionedColumnFetcher)
/// reads it to decide when to ask for the next column.
pub struct FlushedColumns {
    count: AtomicUsize,
    /// The worker whose fetcher asks for columns.
    fetcher_worker: usize,
    wakers: WakerSet,
}

impl FlushedColumns {
    /// A count of zero, read by the fetcher of `fetcher_worker`.
    pub(super) fn new(fetcher_worker: usize, wakers: WakerSet) -> Self {
        Self {
            count: AtomicUsize::new(0),
            fetcher_worker,
            wakers,
        }
    }

    /// Records that one more column has been written out, and wakes the
    /// fetcher's worker so that it asks for the next column.
    pub fn add_flushed_column(&self) {
        self.count.fetch_add(1, Ordering::Release);
        self.wakers.notify_worker(self.fetcher_worker);
    }

    /// How many columns have been written out so far.
    pub(super) fn count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }
}
