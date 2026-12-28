//! Builds the metadata a table scan's row groups are read through.

use super::table_source::scan_queues::LazyScanQueues;
use crate::reading::fetching_filter::FetchingFilterState;
use crate::types::metadata::QueryRowGroupMetadata;
use std::sync::{Arc, Mutex};

/// Builds the [`QueryRowGroupMetadata`] of a row group that a fetcher took
/// by its index in the table. The metadata names the columns and the rows
/// the fetcher reads. Each worker's fetcher has its own builder.
pub(crate) enum QueryRowGroupMetadataBuilder {
    /// An ordinary scan. Each row group is read once: every row, with the
    /// scan's columns.
    WholeRowGroups(Arc<LazyScanQueues>),
    /// A scan with a [`FetchingFilter`](crate::reading::fetching_filter).
    /// A row group is read in several reads, and the worker's state says
    /// which columns and rows the next one brings.
    ///
    /// The state belongs to this worker. Its only other user is the
    /// worker's `FetchingFilter`, which never runs at the same time as the
    /// fetcher, so the lock is never waited for.
    FetchingFilterReads(Arc<Mutex<FetchingFilterState>>),
}

impl QueryRowGroupMetadataBuilder {
    /// Returns the metadata for the next read of the row group at
    /// `row_group_index`.
    pub(super) fn build(&self, row_group_index: usize) -> QueryRowGroupMetadata {
        match self {
            Self::WholeRowGroups(queues) => queues.build_claimed_row_group(row_group_index),
            Self::FetchingFilterReads(state) => {
                let mut state = state.lock().expect("no holder of the state panics");
                state.start_read(row_group_index)
            }
        }
    }
}
