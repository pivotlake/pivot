//! What a table scan queues and what its workers claim of it: a row group, or
//! a data file whose deleted positions are still to be read, with the row
//! groups that wait for them.

use super::speculation::SpeculationReservation;
use crate::reading::deleted_positions::DeletedRowsKey;
use crate::types::deletes::DataFileDeletes;
use crate::types::metadata::QueryRowGroupMetadata;
use dispatch::io::{OpenFile, ReadAheadCharge};
use std::sync::Arc;

/// A data file whose deleted positions are still to be read, as it
/// waits in a planned queue: its row groups a scan may read, which wait for
/// the positions, are held as their indices in the table.
pub(super) struct PlannedDataFile {
    pub(super) deletes: Arc<DataFileDeletes>,
    /// The data file's row groups, in the order the scan claims them.
    pub(super) row_group_indices: Vec<usize>,
    /// What the cache of deleted rows seemed to keep the data file's deleted
    /// rows by when the scan's queues were filled, for a data file that
    /// waits in what is expected to be in memory: the fetcher of the worker
    /// that claims it takes the rows by it. `None` for a data file that
    /// waits in the expected reads.
    pub(super) cached_rows_key: Option<DeletedRowsKey>,
}

/// A data file whose deleted positions are still to be read, with
/// the row groups of it the scan's filter did not prune, which wait for a
/// read of them. Whoever takes it off a queue reads the positions for those
/// row groups, and the metadata each is read through is built once the
/// positions are read.
///
/// One dropped with its row groups, as an operator that gave up its work
/// drops what it claims, gives back the data file's slot of a Top-N scan's
/// allowance. Its row groups stay counted among those that wait for
/// deleted rows: a scan one worker's operators give up is given up by
/// every worker's, and an operator that gave up its work finishes
/// whatever the count.
pub struct DataFileAwaitingDeletes {
    pub(super) deletes: Arc<DataFileDeletes>,
    /// The data file, as the caches identify it.
    pub(super) open_file: OpenFile,
    /// How many rows the data file stores, deleted ones included.
    pub(super) file_row_count: u64,
    /// The indices in the table of the row groups, in the order the scan
    /// claims them, until they are queued with the data file's deleted
    /// rows: the metadata each is read through is built with those.
    pub(super) row_group_indices: Vec<usize>,
    /// The data file's place in a Top-N scan's allowance of outstanding
    /// claims, held until its row groups are queued with its deleted rows.
    pub(super) reservation: Option<SpeculationReservation>,
    /// What the data file counts against the read-ahead budget of the worker
    /// that reads its deletes, held until its row groups are queued. `None`
    /// until a fetcher asks for its deletes.
    pub(super) read_ahead_charge: Option<ReadAheadCharge>,
    /// The data file's index among the scan's
    /// [planned data files](super::scan_queues::ScanQueues::planned_data_files).
    pub(super) file_index: usize,
}

impl DataFileAwaitingDeletes {
    pub fn deletes(&self) -> &Arc<DataFileDeletes> {
        &self.deletes
    }

    /// The data file, as the caches identify it.
    pub fn open_file(&self) -> &OpenFile {
        &self.open_file
    }

    /// How many rows the data file stores, deleted ones included.
    pub fn get_file_row_count(&self) -> u64 {
        self.file_row_count
    }

    /// Hold `read_ahead_charge`, what the data file counts against the
    /// read-ahead budget of the worker that reads its deletes, until its row
    /// groups are queued.
    pub(crate) fn hold_read_ahead_charge(&mut self, read_ahead_charge: ReadAheadCharge) {
        assert!(
            self.read_ahead_charge.is_none(),
            "a data file's deletes are charged once"
        );
        self.read_ahead_charge = Some(read_ahead_charge);
    }
}

/// What a fetcher takes, off its input channel or off what is expected to
/// need a read.
pub enum FetcherInput {
    /// A row group whose projected column chunks are fetched, as the
    /// metadata it is read through.
    RowGroup(QueryRowGroupMetadata),
    /// A data file whose deleted positions its row groups wait for: the
    /// metadata they are read through is built once the positions are read.
    DataFileAwaitingDeletes(DataFileAwaitingDeletes),
}

impl From<QueryRowGroupMetadata> for FetcherInput {
    fn from(row_group: QueryRowGroupMetadata) -> Self {
        Self::RowGroup(row_group)
    }
}

/// What waits in a planned queue (see [`SourceQueues`]).
///
/// [`SourceQueues`]: super::claim_queues::SourceQueues
#[derive(Clone, Copy)]
pub(super) enum PlannedItem {
    /// The row group at this index of the table, which waits for no deleted
    /// position.
    RowGroup(usize),
    /// The data file at this index of the scan's
    /// [planned data files](super::scan_queues::ScanQueues::planned_data_files),
    /// whose deleted positions its row groups wait for.
    DataFileAwaitingDeletes(usize),
}
