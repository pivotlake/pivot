//! [`ReadsToIndex`]: what an indexer takes the reads of row groups from,
//! in a scan with a `FetchingFilter`.

use crate::RowGroupBuffer;
use dispatch::{ChannelFactory, MpscReceiver, Receiver};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// The input of one worker's indexer. It has two sources:
///
/// - `first_reads`: the first read of each row group, which a
///   `FetchedRowGroupGate` sends. Any worker may take one.
/// - `later_reads`: the later reads of the row groups this worker has
///   started, which its `FetchingFilter` sends.
///
/// In an ordinary scan, an indexer is done once the stage before it is
/// done and has nothing left to send. Here a `FetchingFilter` may still
/// send a later read of a row group long after that. So this receiver is
/// not empty while the scan has an unfinished row group.
///
/// `FirstReads` is the channel's factory at first. Once the worker builds
/// its operators, it is the channel's receiver.
pub(super) struct ReadsToIndex<FirstReads> {
    pub(super) first_reads: FirstReads,
    pub(super) later_reads: MpscReceiver<RowGroupBuffer>,
    /// How many row groups of the scan are unfinished, over all workers
    /// (see `FetchingFilterState::unfinished_row_groups`).
    pub(super) unfinished_row_groups: Arc<AtomicUsize>,
}

impl<Factory: ChannelFactory<RowGroupBuffer>> ChannelFactory<RowGroupBuffer>
    for ReadsToIndex<Factory>
{
    type Sender = Factory::Sender;
    type Receiver = ReadsToIndex<Factory::Receiver>;

    fn build(self) -> (Self::Sender, Self::Receiver) {
        let (sender, first_reads) = self.first_reads.build();
        let receiver = ReadsToIndex {
            first_reads,
            later_reads: self.later_reads,
            unfinished_row_groups: self.unfinished_row_groups,
        };
        (sender, receiver)
    }
}

impl<FirstReads: Receiver<RowGroupBuffer>> Receiver<RowGroupBuffer> for ReadsToIndex<FirstReads> {
    /// Returns false while any row group of the scan is unfinished, on
    /// any worker.
    ///
    /// An indexer finishes only when its receiver is empty. So this keeps
    /// every indexer running while a later read may still come.
    fn is_empty(&self) -> bool {
        self.first_reads.is_empty() && self.unfinished_row_groups.load(Ordering::Acquire) == 0
    }

    /// Hands out a later read before a first read. The rows kept from a
    /// row group's earlier reads hold memory until the row group is
    /// finished.
    fn try_recv(&self) -> Option<RowGroupBuffer> {
        let later_read = self.later_reads.try_recv();
        later_read.or_else(|| self.first_reads.try_recv())
    }

    /// Only a first read can be stolen. A later read stays with the
    /// worker whose state holds the row group's rows.
    fn steal(&self) -> Option<RowGroupBuffer> {
        self.first_reads.steal()
    }
}
