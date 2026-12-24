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
//! without them when it is known how many there are and nothing asks which
//! rows they are: the file's rows less that many are emitted (see
//! [`count_live_rows_per_row_group`]), which the table's metadata may say.
//! Otherwise the file's deleted rows are gathered first
//! ([`count_rows_to_emit`] tells which it is), as any scan gathers them,
//! and those of no file that is counted: the row groups go through the
//! scan's fetcher, which reads the positions of the files that are not, or
//! finds their deleted rows in the cache of deleted rows (see
//! [`crate::reading::deleted_positions`]), and nothing of a row group, and
//! hands each row group to the [`LiveRowEmitter`] that ends the chain, which
//! emits its live rows, counted or left by the rows gathered.

use dispatch::{
    Built, BuiltNullary, BuiltUnary, OperatorBuildContext, OperatorIO, Unary, UnaryFactory,
};
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_schema::Schema;
use crossbeam_deque::{Injector, Steal};
use dispatch::memory::memory_ctx;
use dispatch::{
    DataFlowDispatcher, Nullary, NullaryFactory, NullaryResult, RECORD_BATCH_SIZE,
    RecordBatchOperatorSpec, Sender, WorkStatus,
};

use crate::RowGroupFilter;
use crate::reading::deleted_positions::DeletedRowsKey;
use crate::reading::fetching::plain_scan_order;
use crate::reading::record_batch_metadata::{with_row_group_metadata, with_row_group_positions};
use crate::types::deletes::FileDeletes;
use crate::types::metadata::{QueryRowGroupMetadata, RowGroupMetadata, RowSelection};
use crate::types::projection::Projection;
use crate::types::requests::RowGroupBuffer;
use crate::types::table::ParquetTable;

/// How many rows each row group of `table` emits, by its index, where that
/// is known with no deleted position read beyond those already read. `None`
/// for each row group of a file whose deleted positions are still to be read
/// when the table's metadata does not say how many there are, or `table` is
/// short of a row group of the file, whose share of them is not known.
///
/// Which of a file's rows are deleted is not known here, only how many: they
/// are taken off the file's row groups in order, so the rows emitted per row
/// group add up to the file's live rows and say nothing of where those are.
fn count_live_rows_per_row_group(table: &ParquetTable) -> Vec<Option<usize>> {
    /// A file whose deleted positions are still to be read.
    struct CountedFile {
        /// The rows of the file's row groups in the table.
        stored_rows: u64,
        /// The deleted rows not yet taken off a row group, when it is known
        /// how many the file has.
        deleted_rows_left: Option<u64>,
    }
    let mut files: HashMap<*const FileDeletes, CountedFile> = HashMap::new();
    for row_group in &table.row_groups {
        let Some(deletes) = find_unread_deletes(row_group) else {
            continue;
        };
        let file = match files.entry(Arc::as_ptr(deletes)) {
            Entry::Occupied(file) => file.into_mut(),
            Entry::Vacant(file) => file.insert(CountedFile {
                stored_rows: 0,
                deleted_rows_left: deletes.deleted_row_count(),
            }),
        };
        file.stored_rows += row_group.num_rows as u64;
    }
    for row_group in &table.row_groups {
        if let Some(deletes) = find_unread_deletes(row_group) {
            let file = files
                .get_mut(&Arc::as_ptr(deletes))
                .expect("every such file was counted");
            let is_whole = file.stored_rows == row_group.file_row_count;
            file.deleted_rows_left = file
                .deleted_rows_left
                .filter(|deleted_rows| is_whole && *deleted_rows <= file.stored_rows);
        }
    }
    table
        .row_groups
        .iter()
        .map(|row_group| {
            let stored_rows = row_group.num_rows as u64;
            let deleted_rows = match find_unread_deletes(row_group) {
                Some(deletes) => {
                    let file = files
                        .get_mut(&Arc::as_ptr(deletes))
                        .expect("every such file was counted");
                    let deleted_rows_left = file.deleted_rows_left.as_mut()?;
                    let deleted_rows = (*deleted_rows_left).min(stored_rows);
                    *deleted_rows_left -= deleted_rows;
                    deleted_rows
                }
                None => row_group.count_deleted_rows(),
            };
            Some((stored_rows - deleted_rows) as usize)
        })
        .collect()
}

/// The deletes of `row_group`'s file, when some of its deleted positions are
/// still to be read.
fn find_unread_deletes(row_group: &RowGroupMetadata) -> Option<&Arc<FileDeletes>> {
    row_group
        .deletes
        .as_ref()
        .filter(|deletes| deletes.has_unread_positions())
}

impl ParquetTable {
    /// How many rows a scan of the whole table returns, counted with nothing
    /// read: each row group's rows less its deleted ones. Where some of a
    /// file's deleted positions are still to be read, its deleted rows are
    /// as many as the table's metadata counts, or, when it does not count
    /// them, as many as the cache of deleted rows of the pool keeps of the
    /// file (see [`DeletedRowsKey::find_whole`]), a position named more than
    /// once counted once. The cache is asked once for the file, whose row
    /// groups a table holds one after another, and pins nothing past the
    /// count. It is the cache of the pool whose worker this is asked on.
    ///
    /// `None` when the cache does not keep the deleted rows of such a file
    /// whole: only a scan, which reads them, counts the rows they leave.
    pub fn count_live_rows_from_caches(&self) -> Option<i64> {
        let are_of_one_file_awaiting_deletes =
            |row_group: &Arc<RowGroupMetadata>, next: &Arc<RowGroupMetadata>| {
                let deletes = find_unread_deletes(row_group);
                let deletes_of_next = find_unread_deletes(next);
                deletes
                    .zip(deletes_of_next)
                    .is_some_and(|(deletes, of_next)| Arc::ptr_eq(deletes, of_next))
            };
        self.row_groups
            .chunk_by(are_of_one_file_awaiting_deletes)
            .map(count_live_rows_with_caches)
            .sum()
    }
}

/// The live rows of `row_groups`: one row group with no deleted position
/// left to read, or the row groups a table holds of one file with some (see
/// [`ParquetTable::count_live_rows_from_caches`]).
fn count_live_rows_with_caches(row_groups: &[Arc<RowGroupMetadata>]) -> Option<i64> {
    let first = &row_groups[0];
    let Some(deletes) = find_unread_deletes(first) else {
        return Some(first.num_rows - first.count_deleted_rows() as i64);
    };
    let stored_rows: u64 = row_groups
        .iter()
        .map(|row_group| row_group.num_rows as u64)
        .sum();
    // The metadata's count is of the whole file: it says nothing of how
    // many of the rows of some of its row groups are deleted.
    let is_whole = stored_rows == first.file_row_count;
    let counted_rows = deletes
        .deleted_row_count()
        .filter(|deleted_rows| is_whole && *deleted_rows <= stored_rows);
    let deleted_rows = match counted_rows {
        Some(deleted_rows) => deleted_rows,
        None => {
            let key = DeletedRowsKey::new(&first.open_file, deletes)?;
            let deleted = key.find_whole(memory_ctx().deleted_rows_cache())?;
            // Row groups that follow one another in the file are counted as
            // one stretch of its positions.
            let do_touch = |row_group: &Arc<RowGroupMetadata>, next: &Arc<RowGroupMetadata>| {
                row_group.file_positions().end == next.file_positions().start
            };
            row_groups
                .chunk_by(do_touch)
                .map(|touching| {
                    let start = touching[0].file_positions().start;
                    let end = touching[touching.len() - 1].file_positions().end;
                    deleted.count_deleted_in(start..end)
                })
                .sum()
        }
    };
    Some((stored_rows - deleted_rows) as i64)
}

/// How many rows a scan of `table` with no data column emits of each row
/// group, by its index, where it has no deleted position to read first:
/// `None` for each row group of a file whose positions it reads before it
/// emits the file's rows. It reads those still to be read of a file when it
/// is asked which rows it emits (`add_row_group_metadata`), may leave row
/// groups out (`filter`), or cannot count the file's live rows (see
/// [`count_live_rows_per_row_group`]).
pub(crate) fn count_rows_to_emit(
    table: &ParquetTable,
    filter: &Option<RowGroupFilter>,
    add_row_group_metadata: bool,
) -> Vec<Option<usize>> {
    if add_row_group_metadata || filter.is_some() {
        let count_unless_positions_are_unread = |row_group: &Arc<RowGroupMetadata>| {
            let stored_rows = row_group.num_rows as u64;
            find_unread_deletes(row_group)
                .is_none()
                .then(|| (stored_rows - row_group.count_deleted_rows()) as usize)
        };
        return table
            .row_groups
            .iter()
            .map(count_unless_positions_are_unread)
            .collect();
    }
    count_live_rows_per_row_group(table)
}

/// Build a scan that emits the rows of an empty (zero-data-column) projection
/// of `table`: `live_rows` of each row group, by its index, as
/// [`count_rows_to_emit`] counted them.
pub(crate) fn empty_projection_scan(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    filter: Option<RowGroupFilter>,
    add_row_group_metadata: bool,
    live_rows: Vec<usize>,
) -> RecordBatchOperatorSpec {
    let n = dispatcher.worker_count();
    let row_groups = Arc::new(Injector::new());
    let no_columns = Arc::new(Projection::columns([]));
    for idx in plain_scan_order(table, &no_columns) {
        row_groups.push(CountedRowGroup {
            row_group: QueryRowGroupMetadata::new(
                table,
                idx,
                RowSelection::All,
                no_columns.clone(),
            ),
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
        let rows = 0..row_group.num_rows() as u32;
        let mut deleted = row_group.deleted_rows_in(rows.clone()).peekable();
        let positions: Vec<u32> = rows
            .filter(|row| deleted.next_if_eq(row).is_none())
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

/// Builds each worker's [`LiveRowEmitter`].
pub(crate) struct LiveRowEmitterFactory {
    pub(crate) add_row_group_metadata: bool,
}

impl UnaryFactory<RowGroupBuffer, RecordBatch> for LiveRowEmitterFactory {
    type Unary = LiveRowEmitter;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(LiveRowEmitter {
            add_row_group_metadata: self.add_row_group_metadata,
        })
    }
}

/// Ends the chain of a scan of no data column that has deleted positions to
/// read: emits the live rows of each row group its fetcher sends on, which
/// holds the positions deleted from its file when there are any, or the
/// count of its live rows when the file's positions were left unread.
pub(crate) struct LiveRowEmitter {
    add_row_group_metadata: bool,
}

impl Unary<RowGroupBuffer, RecordBatch> for LiveRowEmitter {
    fn consume(
        &mut self,
        row_group: RowGroupBuffer,
        sender: &mut dyn Sender<RecordBatch>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let row_group = &row_group.metadata;
        emit_live_rows(
            row_group,
            row_group.live_rows() as usize,
            self.add_row_group_metadata,
            |batch| sender.send(batch),
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reading::record_batch_metadata::{global_row_group, row_index};
    use crate::test_utils::{deleted_rows, dummy_row_group};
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
                    file_row_count: *rows as u64,
                    deletes: deleted_rows(0, deleted),
                    file_row_group_idx: index,
                    page_locations: Arc::from([]),
                    live_decompressed_pages: Arc::default(),
                    ..(*dummy).clone()
                })
            })
            .collect();
        Arc::new(ParquetTable::new(row_groups))
    }

    /// The scan of no column of `table`, none of whose deleted positions is
    /// still to be read.
    fn scan_no_column(
        dispatcher: &DataFlowDispatcher,
        table: &Arc<ParquetTable>,
        add_row_group_metadata: bool,
    ) -> RecordBatchOperatorSpec {
        let live_rows = count_rows_to_emit(table, &None, add_row_group_metadata);
        let live_rows = live_rows
            .into_iter()
            .map(|live_rows| live_rows.expect("no deleted position is still to be read"))
            .collect();
        empty_projection_scan(dispatcher, table, None, add_row_group_metadata, live_rows)
    }

    #[test]
    fn deleted_rows_are_left_out_of_the_count() {
        let dispatch = Dispatch::spin_up(1, 32, None);
        let table = table_of_row_groups(&[5, 4], &[&[1, 3], &[]]);

        let batches = scan_no_column(dispatch.dispatcher(), &table, false)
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

        let batches = scan_no_column(dispatch.dispatcher(), &table, true)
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

        let batches = scan_no_column(dispatch.dispatcher(), &table, true)
            .collect()
            .unwrap();

        let positions: Vec<u32> = batches
            .iter()
            .flat_map(|batch| row_index(batch).values().to_vec())
            .collect();
        assert_eq!(positions, vec![0, 2, 4]);
    }
}
