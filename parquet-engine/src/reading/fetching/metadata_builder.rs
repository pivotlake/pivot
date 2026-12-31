//! Builds the metadata a table scan's row groups are read through.

use super::table_source::scan_queues::LazyScanQueues;
use crate::types::metadata::QueryRowGroupMetadata;
use std::sync::Arc;

/// Builds the [`QueryRowGroupMetadata`] of a row group that a fetcher took
/// by its index in the table. The metadata names the columns and the rows
/// the fetcher reads. Each worker's fetcher has its own builder.
pub(crate) enum QueryRowGroupMetadataBuilder {
    /// An ordinary scan. Each row group is read once: every row, with the
    /// scan's columns.
    WholeRowGroups(Arc<LazyScanQueues>),
}

impl QueryRowGroupMetadataBuilder {
    /// Returns the metadata for the read of the row group at
    /// `row_group_index`.
    pub(super) fn build(&self, row_group_index: usize) -> QueryRowGroupMetadata {
        match self {
            Self::WholeRowGroups(queues) => queues.build_claimed_row_group(row_group_index),
        }
    }
}
