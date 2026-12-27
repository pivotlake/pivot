use crate::types::metadata::QueryRowGroupMetadata;
use crate::types::projection::Projection;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Decides which columns a row group, by its index in the table, is read for
/// when a worker claims it.
type ChooseFirstColumns = Box<dyn Fn(usize) -> Arc<Projection> + Send + Sync>;

/// The progress of a scan that can read a row group more than once: first some
/// of its columns, then others for the rows they leave to read.
///
/// Such a scan is not over when its queues run empty, because a row group may
/// still come back. It is over once every row group is finished.
pub struct RepeatedReads {
    choose_first_columns: ChooseFirstColumns,
    /// By row group, how many rows its latest read has still to emit. Several
    /// workers can decode a row group, so they come out on any of them.
    rows_to_emit: Vec<AtomicUsize>,
    /// The row groups that may still be read again.
    unfinished_row_groups: AtomicUsize,
}

impl RepeatedReads {
    pub(crate) fn new(row_group_count: usize, choose_first_columns: ChooseFirstColumns) -> Self {
        Self {
            choose_first_columns,
            rows_to_emit: (0..row_group_count).map(|_| AtomicUsize::new(0)).collect(),
            unfinished_row_groups: AtomicUsize::new(row_group_count),
        }
    }

    pub(super) fn choose_first_columns(&self, row_group: usize) -> Arc<Projection> {
        (self.choose_first_columns)(row_group)
    }

    /// Expects the rows of `read`, before any of them is decoded. A row group
    /// with none is finished.
    pub(crate) fn start_read(&self, read: &QueryRowGroupMetadata) {
        let rows = read.count_selected_live_rows();
        self.rows_to_emit[read.row_group_index].store(rows, Ordering::Relaxed);
        if rows == 0 {
            self.finish_row_group();
        }
    }

    /// Counts `rows` emitted rows of `row_group`. Returns whether they were the
    /// last ones of its latest read.
    pub(crate) fn count_emitted_rows(&self, row_group: usize, rows: usize) -> bool {
        self.rows_to_emit[row_group].fetch_sub(rows, Ordering::AcqRel) == rows
    }

    /// Finishes the row group of `read`, a started read none of whose rows will
    /// be emitted.
    pub(crate) fn abandon_read(&self, read: &QueryRowGroupMetadata) {
        if self.rows_to_emit[read.row_group_index].swap(0, Ordering::Relaxed) > 0 {
            self.finish_row_group();
        }
    }

    /// Counts a row group that is not read again. The last one wakes every
    /// worker, because each has to finish its own part of the scan.
    pub(crate) fn finish_row_group(&self) {
        if self.unfinished_row_groups.fetch_sub(1, Ordering::AcqRel) == 1 {
            dispatch::waker::waker_set().notify_all();
        }
    }

    pub(super) fn is_every_row_group_finished(&self) -> bool {
        self.unfinished_row_groups.load(Ordering::Acquire) == 0
    }
}
