//! [`ReadInjectorWithNextReads`]: the receiver a fetcher takes its reads
//! from, in a scan with a `FetchingFilter`.

use crate::reading::fetching::ScanClaim;
use dispatch::{MpscReceiver, OperatorBuildContext, Receiver, RootChannelFactory};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// What a fetcher takes its reads from. It has two sources:
///
/// - The scan's read injector, which hands out row groups nobody has read
///   yet.
/// - The row groups this worker's `FetchingFilter` sends back for their
///   next read.
///
/// In an ordinary scan, a row group is done once a fetcher has taken it.
/// Here the `FetchingFilter` may send it back for another read, and the
/// fetchers must not finish before that. So this receiver is not empty
/// while the scan has an unfinished row group.
///
/// `Injector` is the read injector's factory at first. Once the worker
/// builds its operators, it is the read injector itself.
pub(super) struct ReadInjectorWithNextReads<Injector> {
    pub(super) read_injector: Injector,
    /// Receives the row groups sent back for their next read. Each value
    /// is a row group's index in the table.
    pub(super) row_groups_due_next_read: MpscReceiver<usize>,
    /// How many row groups of the scan are unfinished, over all workers
    /// (see `FetchingFilterState::unfinished_row_groups`).
    pub(super) unfinished_row_groups: Arc<AtomicUsize>,
}

impl<Factory: RootChannelFactory<ScanClaim>> RootChannelFactory<ScanClaim>
    for ReadInjectorWithNextReads<Factory>
{
    type Receiver = ReadInjectorWithNextReads<Factory::Receiver>;

    fn build(self, context: &OperatorBuildContext) -> Self::Receiver {
        ReadInjectorWithNextReads {
            read_injector: self.read_injector.build(context),
            row_groups_due_next_read: self.row_groups_due_next_read,
            unfinished_row_groups: self.unfinished_row_groups,
        }
    }
}

impl<Injector: Receiver<ScanClaim>> Receiver<ScanClaim> for ReadInjectorWithNextReads<Injector> {
    /// Returns false while any row group of the scan is unfinished, on
    /// any worker.
    ///
    /// A fetcher finishes only when its receiver is empty. So this keeps
    /// every fetcher running while a row group may still come back for
    /// another read.
    fn is_empty(&self) -> bool {
        self.read_injector.is_empty() && self.unfinished_row_groups.load(Ordering::Acquire) == 0
    }

    /// Hands out a row group due its next read before one nobody has
    /// read. The rows kept from its earlier reads hold memory until the
    /// row group is finished.
    fn try_recv(&self) -> Option<ScanClaim> {
        let due_next_read = self.row_groups_due_next_read.try_recv();
        due_next_read
            .map(ScanClaim::of_row_group)
            .or_else(|| self.read_injector.try_recv())
    }

    /// Only a row group nobody has read can be stolen. A row group due its
    /// next read stays with the worker whose state holds its rows.
    fn steal(&self) -> Option<ScanClaim> {
        self.read_injector.steal()
    }
}
