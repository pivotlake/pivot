//! Scan for a projection with no data columns.
//!
//! The page-driven read pipeline is column-driven: with zero projected columns
//! it fetches nothing, produces no pages, and emits nothing. This source instead
//! emits one batch per row group straight from each row group's `num_rows` — no
//! IO, no decode — chunked to [`RECORD_BATCH_SIZE`] so a downstream `LIMIT` can
//! reject most of them after the first chunk.
//!
//! Row groups are emitted in the order a plain scan claims them, those with
//! pages in the decompressed cache first (see [`plain_scan_order`]). The rows
//! a `LIMIT` keeps are the first emitted, and the `Materialize` above it reads
//! their columns, so rows from a row group that is in memory spare that read.
//!
//! Row-group/row-index metadata columns are appended only when requested: a
//! late-materialized plain `LIMIT` (whose narrow scan has no sort/filter key)
//! needs them for the downstream `Materialize`; any other zero-column scan (a
//! row count) gets plain empty-schema rows.
//!
//! # Deleted rows
//!
//! A file whose deleted positions planning left to the scan is counted
//! without them when the table's metadata says how many there are and
//! nothing asks which rows they are: the file's rows less that many are
//! emitted (see [`count_live_rows_per_row_group`]). Otherwise the positions
//! are read first ([`awaits_deleted_positions`] tells which it is): the row
//! groups go through the scan's fetcher, which reads them, followed by the
//! stages that decode a Parquet file of deleted positions. Those stages work
//! on pages, and the fetcher read none of a row group of the table, so a
//! [`FetchedRowGroupRouter`] takes each such row group past them to the
//! [`LiveRowEmitter`] that ends the chain, which emits its live rows.

use dispatch::{
    Built, BuiltNullary, BuiltUnary, OperatorBuildContext, OperatorIO, Unary, UnaryFactory,
};
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_schema::Schema;
use crossbeam_deque::{Injector, Steal};
use dispatch::{
    DataFlowDispatcher, Nullary, NullaryFactory, NullaryResult, RECORD_BATCH_SIZE,
    RecordBatchOperatorSpec, Sender, WorkStatus,
};

use crate::RowGroupFilter;
use crate::reading::fetching::plain_scan_order;
use crate::reading::record_batch_metadata::{with_row_group_metadata, with_row_group_positions};
use crate::types::deletes::FileDeletes;
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use crate::types::projection::Projection;
use crate::types::requests::RowGroupBuffer;
use crate::types::table::ParquetTable;

/// How many rows each row group of `table` emits, by its index, when that is
/// known with no deleted position read beyond those already read: `None`
/// when a file's deleted positions are still to be read and the table's
/// metadata does not say how many there are, or `table` is short of a row
/// group of such a file, whose share of them is not known.
///
/// Which of a file's rows are deleted is not known here, only how many: they
/// are taken off the file's row groups in order, so the rows emitted per row
/// group add up to the file's live rows and say nothing of where those are.
fn count_live_rows_per_row_group(table: &ParquetTable) -> Option<Vec<usize>> {
    /// A file whose deleted positions are still to be read.
    struct CountedFile {
        /// The rows of the file's row groups in the table.
        stored_rows: u64,
        /// The deleted rows not yet taken off a row group.
        deleted_rows_left: u64,
    }
    let unread_deletes = |index: usize| -> Option<&Arc<FileDeletes>> {
        table.row_groups[index]
            .deletes
            .as_ref()
            .filter(|deletes| !deletes.is_read())
    };
    let mut files: HashMap<*const FileDeletes, CountedFile> = HashMap::new();
    for (index, row_group) in table.row_groups.iter().enumerate() {
        let Some(deletes) = unread_deletes(index) else {
            continue;
        };
        let deleted_rows = deletes.deleted_row_count()?;
        files
            .entry(Arc::as_ptr(deletes))
            .or_insert(CountedFile {
                stored_rows: 0,
                deleted_rows_left: deleted_rows,
            })
            .stored_rows += row_group.num_rows as u64;
    }
    for (index, _) in table.row_groups.iter().enumerate() {
        if let Some(deletes) = unread_deletes(index) {
            let file = &files[&Arc::as_ptr(deletes)];
            if file.stored_rows != deletes.stored_row_count
                || file.deleted_rows_left > file.stored_rows
            {
                return None;
            }
        }
    }
    let live_rows = table
        .row_groups
        .iter()
        .enumerate()
        .map(|(index, row_group)| {
            let stored_rows = row_group.num_rows as u64;
            let deleted_rows = match unread_deletes(index) {
                Some(deletes) => {
                    let file = files
                        .get_mut(&Arc::as_ptr(deletes))
                        .expect("every such file was counted");
                    let deleted_rows = file.deleted_rows_left.min(stored_rows);
                    file.deleted_rows_left -= deleted_rows;
                    deleted_rows
                }
                None => row_group.count_deleted_rows(),
            };
            (stored_rows - deleted_rows) as usize
        })
        .collect();
    Some(live_rows)
}

/// Whether a scan of `table` with no data column has deleted positions to
/// read before it can emit its rows: when a file's are still to be read and
/// the scan is asked which rows it emits (`add_row_group_metadata`), may
/// leave row groups out (`filter`), or cannot count the file's live rows
/// from the table's metadata.
pub(crate) fn awaits_deleted_positions(
    table: &ParquetTable,
    filter: &Option<RowGroupFilter>,
    add_row_group_metadata: bool,
) -> bool {
    let has_unread_deletes = table.row_groups.iter().any(|row_group| {
        row_group
            .deletes
            .as_ref()
            .is_some_and(|deletes| !deletes.is_read())
    });
    has_unread_deletes
        && (add_row_group_metadata
            || filter.is_some()
            || count_live_rows_per_row_group(table).is_none())
}

/// Build a scan that emits the rows of an empty (zero-data-column) projection
/// of a `table` that [awaits no deleted position](awaits_deleted_positions).
pub(crate) fn empty_projection_scan(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    filter: Option<RowGroupFilter>,
    add_row_group_metadata: bool,
) -> RecordBatchOperatorSpec {
    let n = dispatcher.worker_count();
    let live_rows = count_live_rows_per_row_group(table)
        .expect("a scan that awaits no deleted position counts every row group's live rows");
    let row_groups = Arc::new(Injector::new());
    for idx in plain_scan_order(table, &Projection::columns([])) {
        row_groups.push(CountedRowGroup {
            row_group: QueryRowGroupMetadata::new(table, idx, RowSelection::All),
            live_rows: live_rows[idx],
        });
    }
    let factories = (0..n).map(|_| EmptyProjectionScanFactory {
        row_groups: row_groups.clone(),
        filter: filter.clone(),
        add_row_group_metadata,
    });
    RecordBatchOperatorSpec::from_nullary(dispatcher, factories)
}

/// A row group with how many of its rows are emitted.
struct CountedRowGroup {
    row_group: QueryRowGroupMetadata,
    live_rows: usize,
}

/// Per-worker factory for [`EmptyProjectionScan`]. Workers share one
/// work-stealing queue of row groups, so each row group is emitted exactly once.
struct EmptyProjectionScanFactory {
    row_groups: Arc<Injector<CountedRowGroup>>,
    filter: Option<RowGroupFilter>,
    add_row_group_metadata: bool,
}

impl NullaryFactory<RecordBatch> for EmptyProjectionScanFactory {
    type Nullary = EmptyProjectionScan;
    fn build_nullary(self) -> BuiltNullary<EmptyProjectionScan> {
        Built::new(EmptyProjectionScan {
            row_groups: self.row_groups,
            filter: self.filter,
            add_row_group_metadata: self.add_row_group_metadata,
        })
    }
}

struct EmptyProjectionScan {
    row_groups: Arc<Injector<CountedRowGroup>>,
    filter: Option<RowGroupFilter>,
    add_row_group_metadata: bool,
}

/// A batch of `rows` rows and no column. Zero data columns + an explicit row
/// count; never fails.
fn build_empty_rows(rows: usize) -> RecordBatch {
    RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .expect("empty batch")
}

/// Hand `send` the `live_rows` rows `row_group` emits, in batches of no
/// column, with the row-group/row-index metadata columns when
/// `add_row_group_metadata` asks for them.
fn emit_live_rows<E>(
    row_group: &QueryRowGroupMetadata,
    live_rows: usize,
    add_row_group_metadata: bool,
    mut send: impl FnMut(RecordBatch) -> Result<(), E>,
) -> Result<(), E> {
    if add_row_group_metadata && row_group.may_hold_deleted_rows() {
        // The surviving rows by position, since the deleted ones leave gaps.
        let positions: Vec<u32> = (0..row_group.num_rows() as u32)
            .filter(|row| !row_group.is_deleted(*row))
            .collect();
        for chunk in positions.chunks(RECORD_BATCH_SIZE) {
            send(with_row_group_positions(
                build_empty_rows(chunk.len()),
                row_group.index(),
                UInt32Array::from(chunk.to_vec()),
            ))?;
        }
        return Ok(());
    }
    let mut offset = 0;
    while offset < live_rows {
        let chunk = (live_rows - offset).min(RECORD_BATCH_SIZE);
        let empty = build_empty_rows(chunk);
        send(if add_row_group_metadata {
            with_row_group_metadata(empty, row_group.index(), offset)
        } else {
            empty
        })?;
        offset += chunk;
    }
    Ok(())
}

impl Nullary<RecordBatch> for EmptyProjectionScan {
    fn run(
        &mut self,
        sender: &mut dyn Sender<RecordBatch>,
        _io: &mut dispatch::OperatorIO,
    ) -> NullaryResult<WorkStatus> {
        let CountedRowGroup {
            row_group,
            live_rows,
        } = match self.row_groups.steal() {
            Steal::Success(row_group) => row_group,
            Steal::Empty | Steal::Retry => return Ok(WorkStatus::Pending),
        };
        // A pruned row group contributes no rows; skip without emitting.
        if let Some(filter) = &self.filter
            && !filter(row_group.get_metadata())
        {
            return Ok(WorkStatus::Ran);
        }
        emit_live_rows(
            &row_group,
            live_rows,
            self.add_row_group_metadata,
            |batch| sender.send(batch),
        )?;
        Ok(WorkStatus::Ran)
    }

    fn finish(&mut self, _sender: &mut dyn Sender<RecordBatch>) -> NullaryResult<bool> {
        Ok(self.row_groups.is_empty())
    }
}

/// Builds each worker's [`FetchedRowGroupRouter`].
pub(crate) struct FetchedRowGroupRouterFactory {
    /// The queue the worker's [`LiveRowEmitter`] takes from.
    pub(crate) row_groups_to_emit: Arc<Injector<QueryRowGroupMetadata>>,
}

impl UnaryFactory<RowGroupBuffer, RowGroupBuffer> for FetchedRowGroupRouterFactory {
    type Unary = FetchedRowGroupRouter;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(FetchedRowGroupRouter {
            row_groups_to_emit: self.row_groups_to_emit,
        })
    }
}

/// Splits what a fetcher hands on in a scan of no data column. A row group of
/// a Parquet file of deleted positions goes on to the stages that decode it.
/// A row group of the table, of which the fetcher read nothing and which it
/// handed on once the positions deleted from its file were held, has no page
/// for those stages: it goes to the worker's [`LiveRowEmitter`], past them.
pub(crate) struct FetchedRowGroupRouter {
    row_groups_to_emit: Arc<Injector<QueryRowGroupMetadata>>,
}

impl Unary<RowGroupBuffer, RowGroupBuffer> for FetchedRowGroupRouter {
    fn consume(
        &mut self,
        fetched: RowGroupBuffer,
        sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        if fetched.metadata.delete_file().is_some() {
            sender.send(fetched)?;
        } else {
            self.row_groups_to_emit.push(fetched.metadata);
        }
        Ok(())
    }
}

/// Builds each worker's [`LiveRowEmitter`].
pub(crate) struct LiveRowEmitterFactory {
    /// The queue the worker's [`FetchedRowGroupRouter`] fills.
    pub(crate) row_groups_to_emit: Arc<Injector<QueryRowGroupMetadata>>,
    pub(crate) add_row_group_metadata: bool,
}

impl UnaryFactory<RecordBatch, RecordBatch> for LiveRowEmitterFactory {
    type Unary = LiveRowEmitter;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(LiveRowEmitter {
            row_groups_to_emit: self.row_groups_to_emit,
            add_row_group_metadata: self.add_row_group_metadata,
        })
    }
}

/// Ends the chain of a scan of no data column that goes through the fetcher:
/// emits the live rows of each row group its worker's
/// [`FetchedRowGroupRouter`] hands it. The decode before it emits nothing:
/// it decodes only files of deleted positions, whose batches are collected.
///
/// The router is upstream on the same worker, so it has handed over its last
/// row group by the time this is asked to finish.
pub(crate) struct LiveRowEmitter {
    row_groups_to_emit: Arc<Injector<QueryRowGroupMetadata>>,
    add_row_group_metadata: bool,
}

impl Unary<RecordBatch, RecordBatch> for LiveRowEmitter {
    fn consume(
        &mut self,
        _batch: RecordBatch,
        _sender: &mut dyn Sender<RecordBatch>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        unreachable!("a scan of no data column decodes no batch of the table")
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<RecordBatch>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        let row_group = loop {
            match self.row_groups_to_emit.steal() {
                Steal::Success(row_group) => break row_group,
                Steal::Empty => return Ok(WorkStatus::Pending),
                Steal::Retry => {}
            }
        };
        emit_live_rows(
            &row_group,
            row_group.live_rows() as usize,
            self.add_row_group_metadata,
            |batch| sender.send(batch),
        )?;
        Ok(WorkStatus::Ran)
    }

    fn has_pending_work(&self) -> bool {
        !self.row_groups_to_emit.is_empty()
    }

    fn finish(&mut self, _sender: &mut dyn Sender<RecordBatch>) -> dispatch::UnaryResult<bool> {
        Ok(self.row_groups_to_emit.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reading::record_batch_metadata::{global_row_group, row_index};
    use crate::test_utils::{deleted_rows, dummy_row_group};
    use crate::types::metadata::RowGroupMetadata;
    use dispatch::Dispatch;

    /// A table of row groups holding `rows` rows each, with the `deleted`
    /// rows of each marked deleted.
    fn table_of_row_groups(rows: &[i64], deleted: &[&[u32]]) -> Arc<ParquetTable> {
        let dummy = dummy_row_group();
        let row_groups = rows
            .iter()
            .zip(deleted)
            .enumerate()
            .map(|(index, (rows, deleted))| {
                Arc::new(RowGroupMetadata {
                    num_rows: *rows,
                    deletes: deleted_rows(0, deleted),
                    file_row_group_idx: index,
                    live_decompressed_pages: Arc::default(),
                    ..(*dummy).clone()
                })
            })
            .collect();
        Arc::new(ParquetTable::new(row_groups))
    }

    #[test]
    fn deleted_rows_are_left_out_of_the_count() {
        let dispatch = Dispatch::spin_up(1, 32, None);
        let table = table_of_row_groups(&[5, 4], &[&[1, 3], &[]]);

        let batches = empty_projection_scan(dispatch.dispatcher(), &table, None, false)
            .collect()
            .unwrap();

        let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(rows, 7);
    }

    #[test]
    fn a_row_group_with_cached_pages_is_emitted_first() {
        let dispatch = Dispatch::spin_up(1, 32, None);
        let table = table_of_row_groups(&[5, 4, 3], &[&[], &[], &[]]);
        table.row_groups[2]
            .live_decompressed_pages
            .store(1, std::sync::atomic::Ordering::Relaxed);

        let batches = empty_projection_scan(dispatch.dispatcher(), &table, None, true)
            .collect()
            .unwrap();

        let first_row_group = global_row_group(&batches[0])
            .values()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap()
            .value(0);
        assert_eq!(first_row_group, 2);
    }

    #[test]
    fn deleted_rows_leave_gaps_in_the_row_indices() {
        let dispatch = Dispatch::spin_up(1, 32, None);
        let table = table_of_row_groups(&[5], &[&[1, 3]]);

        let batches = empty_projection_scan(dispatch.dispatcher(), &table, None, true)
            .collect()
            .unwrap();

        let positions: Vec<u32> = batches
            .iter()
            .flat_map(|batch| row_index(batch).values().to_vec())
            .collect();
        assert_eq!(positions, vec![0, 2, 4]);
    }
}
