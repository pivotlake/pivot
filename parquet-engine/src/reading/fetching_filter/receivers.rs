//! [`InMemoryInjectorWithUnfinishedRowGroups`]: the receiver a fetcher takes row groups
//! from, in a scan with a `FetchingFilter`.

use super::state::FetchingFilterState;
use crate::reading::fetching::ScanClaim;
use dispatch::{MpscReceiver, OperatorBuildContext, Receiver, RootChannelFactory};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// A worker takes a row group nobody has read only while it has fewer
/// unfinished row groups than this.
///
/// Only the worker that took a row group checks its conditions. A row
/// group that waits for a read costs its worker nothing until the read
/// comes. Without a limit, a worker with many such row groups keeps
/// taking more, and checks them all alone at the end while the other
/// workers idle. The limit also bounds the rows a worker keeps between
/// reads.
///
/// A worker at the limit has no row group to take, so its fetcher asks
/// for the reads its waiting row groups need.
const MAX_UNFINISHED_ROW_GROUPS_OF_A_WORKER: usize = 8;

/// What a fetcher takes the row groups it expects to be in memory from.
/// It has two sources:
///
/// - The scan's in-memory injector, which hands out row groups nobody has
///   read yet and that have pages in the page cache.
/// - The row groups this worker's `FetchingFilter` sends back for their
///   next read.
///
/// The fetcher treats both the same way. It looks for the read's columns
/// in the page cache. A read that is all there is decoded at once. A read
/// that is not waits among the worker's cache misses, and is asked for
/// once the fetcher has no row group left to take from here.
///
/// So a next read that is in the page cache is decoded before a read that
/// has to decompress pages. Decompressing a page may evict another from
/// the cache, and this order keeps it from evicting a page that a next
/// read is about to use.
///
/// In an ordinary scan, a row group is done once a fetcher has taken it.
/// Here the `FetchingFilter` may send it back for another read, and the
/// fetchers must not finish before that. So this receiver is not empty
/// while the scan has an unfinished row group.
///
/// `Injector` is the in-memory injector's factory at first. Once the
/// worker builds its operators, it is the in-memory injector itself.
pub(super) struct InMemoryInjectorWithUnfinishedRowGroups<Injector> {
    pub(super) in_memory_injector: Injector,
    /// Receives the row groups sent back for their next read. Each value
    /// is a row group's index in the table.
    pub(super) row_groups_needing_more_columns: MpscReceiver<usize>,
    /// How many row groups of the scan are unfinished, over all workers
    /// (see `FetchingFilterState::unfinished_row_groups`).
    pub(super) unfinished_row_groups: Arc<AtomicUsize>,
    /// This worker's state. It tells how many row groups the worker has
    /// started and not finished. The fetcher that owns this receiver runs
    /// on the state's worker, so the lock is never waited for.
    pub(super) state: Arc<Mutex<FetchingFilterState>>,
}

impl<Factory: RootChannelFactory<ScanClaim>> RootChannelFactory<ScanClaim>
    for InMemoryInjectorWithUnfinishedRowGroups<Factory>
{
    type Receiver = InMemoryInjectorWithUnfinishedRowGroups<Factory::Receiver>;

    fn build(self, context: &OperatorBuildContext) -> Self::Receiver {
        InMemoryInjectorWithUnfinishedRowGroups {
            in_memory_injector: self.in_memory_injector.build(context),
            row_groups_needing_more_columns: self.row_groups_needing_more_columns,
            unfinished_row_groups: self.unfinished_row_groups,
            state: self.state,
        }
    }
}

impl<Injector: Receiver<ScanClaim>> Receiver<ScanClaim>
    for InMemoryInjectorWithUnfinishedRowGroups<Injector>
{
    /// Returns false while any row group of the scan is unfinished, on
    /// any worker.
    ///
    /// A fetcher finishes only when its receiver is empty. So this keeps
    /// every fetcher running while a row group may still come back for
    /// another read.
    fn is_empty(&self) -> bool {
        self.in_memory_injector.is_empty()
            && self.unfinished_row_groups.load(Ordering::Acquire) == 0
    }

    /// Hands out a row group that needs more columns before one nobody has
    /// read. The rows kept from its earlier reads hold memory until the
    /// row group is finished.
    ///
    /// Hands out a row group nobody has read only while this worker has
    /// fewer than [`MAX_UNFINISHED_ROW_GROUPS_OF_A_WORKER`] unfinished.
    fn try_recv(&self) -> Option<ScanClaim> {
        if let Some(row_group_index) = self.row_groups_needing_more_columns.try_recv() {
            return Some(ScanClaim::of_row_group(row_group_index));
        }
        if self.has_most_unfinished_row_groups_allowed() {
            return None;
        }
        self.in_memory_injector.try_recv()
    }

    /// Only a row group nobody has read can be stolen, under the same
    /// limit as in `try_recv`. A row group that needs more columns stays with
    /// the worker whose state holds its rows.
    fn steal(&self) -> Option<ScanClaim> {
        if self.has_most_unfinished_row_groups_allowed() {
            return None;
        }
        self.in_memory_injector.steal()
    }
}

impl<Injector> InMemoryInjectorWithUnfinishedRowGroups<Injector> {
    /// Returns whether this worker has as many unfinished row groups as a
    /// worker may have (see [`MAX_UNFINISHED_ROW_GROUPS_OF_A_WORKER`]).
    fn has_most_unfinished_row_groups_allowed(&self) -> bool {
        let state = self.state.lock().expect("no holder of the state panics");
        state.reads.len() >= MAX_UNFINISHED_ROW_GROUPS_OF_A_WORKER
    }
}
