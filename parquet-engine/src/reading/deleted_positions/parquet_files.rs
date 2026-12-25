//! Gathering the deleted positions a file has in Parquet files: cutting each
//! such file into its row groups, and the stage that takes the positions
//! out of each batch decoded of them.
//!
//! A data file may have several Parquet files of positions, each of several
//! row groups, decoded on different workers. Every row group counts as one
//! part of the data file's [`FileDeletesInProgress`], gathered once its last
//! row is collected.

use super::{FileDeletesInProgress, PositionsFileDecoding, wrap_read_error};
use crate::metadata::footer_len_from_tail;
use crate::reading::fetching::{ScanDeleteQueues, ScanDeleteQueuesFactory};
use crate::reading::record_batch_metadata::global_row_group;
use crate::types::deletes::{
    CollectDeletedPositions, DeleteError, DeletedPositionsFile, FileDeletes,
};
use crate::types::metadata::{QueryRowGroupMetadata, RowGroupMetadata, RowSelection};
use crate::types::page_locations::FilePageLocations;
use crate::types::requests::{RowGroupBuffer, RowGroupRequest};
use crate::types::table::{
    Error as TableError, ParquetTable, parse_footer_thrift, row_groups_from_metadata,
};
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use bytes::Bytes;
use dispatch::io::{OpenFile, OperatorIO, ReadData};
use dispatch::memory::SlabAllocator;
use dispatch::{Built, BuiltUnary, OperatorBuildContext, Sender, Unary, UnaryFactory};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// A row group of a Parquet file of positions that is being decoded.
struct DecodingRowGroup {
    /// The rows whose positions are not collected yet.
    rows_left: AtomicUsize,
    collect: CollectDeletedPositions,
    /// The deletes of the data file the row group's positions belong to.
    shared_deleted_positions: Arc<FileDeletesInProgress>,
}

/// How many parts the row groups of a [`DecodingRowGroups`] are kept in.
const DECODING_ROW_GROUP_PARTS: usize = 64;

/// The row groups of Parquet files of positions a scan is decoding, by the
/// index each goes through the decode stages by: its own among the row
/// groups of every such file of the scan, which those stages tell row groups
/// apart by.
///
/// Every worker's collector looks a row group up as it turns to a batch of
/// it, so the row groups are kept in parts, each behind a lock of its own:
/// two workers wait on each other only when their row groups fall in one
/// part.
pub(crate) struct DecodingRowGroups {
    next_index: AtomicUsize,
    parts: Box<[DecodingRowGroupsPart]>,
}

/// The row groups of one part of a [`DecodingRowGroups`], by index.
type DecodingRowGroupsPart = Mutex<HashMap<usize, Arc<DecodingRowGroup>>>;

impl Default for DecodingRowGroups {
    fn default() -> Self {
        Self {
            next_index: AtomicUsize::new(0),
            parts: (0..DECODING_ROW_GROUP_PARTS)
                .map(|_| Mutex::default())
                .collect(),
        }
    }
}

impl DecodingRowGroups {
    fn find_part(&self, index: usize) -> &DecodingRowGroupsPart {
        &self.parts[index % self.parts.len()]
    }

    /// Take `row_group` in under an index no other row group has.
    fn insert(&self, row_group: DecodingRowGroup) -> usize {
        let index = self.next_index.fetch_add(1, Ordering::Relaxed);
        let mut part = self.find_part(index).lock().unwrap();
        part.insert(index, Arc::new(row_group));
        index
    }

    fn get(&self, index: usize) -> Arc<DecodingRowGroup> {
        self.find_part(index).lock().unwrap()[&index].clone()
    }

    fn remove(&self, index: usize) {
        self.find_part(index).lock().unwrap().remove(&index);
    }
}

/// How many columns the Parquet files of deleted positions of `table` are
/// read by, as many for each of them; `None` when no file of `table` has
/// its positions in Parquet files.
pub(crate) fn count_positions_file_columns(table: &ParquetTable) -> Option<usize> {
    let mut column_counts = table
        .row_groups()
        .iter()
        .filter_map(|row_group| match row_group.deletes.as_deref()? {
            FileDeletes::ParquetFiles(files) => Some(files),
            FileDeletes::Blob(_) => None,
        })
        .flatten()
        .map(|file| file.columns.columns().len());
    let column_count = column_counts.next()?;
    assert!(
        column_counts.all(|other| other == column_count),
        "the Parquet files of deleted positions of a table are read by the same columns"
    );
    Some(column_count)
}

/// The row groups with any row of `positions_file`, the Parquet file whose
/// whole content is `bytes`, read from `open_positions_file`: each as a
/// fetcher sends a row group on, built from the bytes in hand, and taken in
/// by `decoding` as one whose positions go to `shared_deleted_positions`. A
/// row group with no row has no page for a stage to see and no position to
/// gather.
///
/// Each row group skips the decompressed cache: what is kept of the file is
/// the positions gathered from it, in the cache of deleted rows (see
/// [`super::cache`]), and a scan that finds them there reads none of the
/// file's pages.
pub(super) fn cut_into_row_groups(
    positions_file: &DeletedPositionsFile,
    open_positions_file: OpenFile,
    bytes: Vec<u8>,
    decoding: &PositionsFileDecoding,
    shared_deleted_positions: &Arc<FileDeletesInProgress>,
) -> Result<Vec<RowGroupBuffer>, DeleteError> {
    let wrap_table_error = |error: TableError| wrap_read_error(&positions_file.file, error);
    let bytes = Bytes::from(bytes);
    let row_groups =
        parse_row_groups(&bytes, open_positions_file, positions_file).map_err(wrap_table_error)?;
    let file_table = ParquetTable::new(row_groups);
    (0..file_table.row_groups().len())
        .filter(|&index| file_table.row_groups()[index].num_rows > 0)
        .map(|index| {
            let mut row_group = QueryRowGroupMetadata::new(
                &file_table,
                index,
                RowSelection::All,
                decoding.file_projection.clone(),
            )
            .skip_decompressed_cache();
            row_group.row_group_index = decoding.row_groups.insert(DecodingRowGroup {
                rows_left: AtomicUsize::new(row_group.num_rows() as usize),
                collect: positions_file.collect.clone(),
                shared_deleted_positions: shared_deleted_positions.clone(),
            });
            build_row_group_buffer(row_group, &bytes)
        })
        .collect::<Result<Vec<_>, TableError>>()
        .map_err(wrap_table_error)
}

/// The row groups of `file`, the Parquet file whose whole content is
/// `bytes`, read from `open_file`.
fn parse_row_groups(
    bytes: &Bytes,
    open_file: OpenFile,
    file: &DeletedPositionsFile,
) -> Result<Vec<Arc<RowGroupMetadata>>, TableError> {
    let footer_length = footer_len_from_tail(bytes)?;
    let Some(footer_start) = bytes.len().checked_sub(8 + footer_length) else {
        return Err(TableError::InvalidFooter(format!(
            "footer length {footer_length} exceeds file size {}",
            bytes.len()
        )));
    };
    let footer = parse_footer_thrift(&bytes[footer_start..bytes.len() - 8])?;
    // Every row of the file is read, so its offset indexes are left unread.
    let page_locations = FilePageLocations::without_offset_indexes(&footer);
    let row_groups = row_groups_from_metadata(footer, page_locations, open_file, &file.columns)?;
    Ok(row_groups.into_iter().map(Arc::new).collect())
}

/// `row_group`, of the file whose whole content is `file_bytes`, as a
/// fetcher sends a row group on: the pages of its projection out of
/// `file_bytes`, every one of them, as a row group that skips the
/// decompressed cache takes none from it.
fn build_row_group_buffer(
    row_group: QueryRowGroupMetadata,
    file_bytes: &Bytes,
) -> Result<RowGroupBuffer, TableError> {
    let request = RowGroupRequest::from(row_group);
    let resolved = request
        .file_ranges()
        .map(|range| {
            let end = range
                .offset
                .checked_add(range.len)
                .filter(|end| *end <= file_bytes.len());
            let Some(end) = end else {
                return Err(TableError::InvalidFooter(format!(
                    "a column chunk at offset {} of {} bytes is past the end of the file",
                    range.offset, range.len
                )));
            };
            Ok(ReadData {
                offset: range.offset,
                bytes: vec![file_bytes.slice(range.offset..end)],
            })
        })
        .collect::<Result<Vec<_>, TableError>>()?;
    Ok(request.into_row_group_buffer_of(resolved, None))
}

/// Builds one worker's [`DeletedPositionsCollector`].
pub(crate) struct DeletedPositionsCollectorFactory {
    pub(crate) delete_queues: ScanDeleteQueuesFactory,
    pub(crate) decoding_row_groups: Arc<DecodingRowGroups>,
}

impl UnaryFactory<RecordBatch, RowGroupBuffer> for DeletedPositionsCollectorFactory {
    type Unary = DeletedPositionsCollector;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(DeletedPositionsCollector {
            latest_row_group: None,
            delete_queues: self.delete_queues.build(),
            decoding_row_groups: self.decoding_row_groups,
            allocator: None,
        })
    }
}

/// Takes the deleted positions out of each batch a
/// [`Decoder`](crate::reading::decoding::Decoder) decoded of a Parquet file
/// of positions, into those of the data file they are deleted from. A batch
/// names its row group in the column the decoder adds after the file's own
/// (see [`global_row_group`]), and holds at least one row: a decoder sends
/// no batch without one. It sends nothing on: a data file whose positions
/// are all gathered is released to the scan's fetchers.
pub(crate) struct DeletedPositionsCollector {
    /// The row group of the latest batch, under its index: a worker mostly
    /// takes one row group's batches one after another. `None` before the
    /// first batch and once the row group's last row is collected.
    latest_row_group: Option<(usize, Arc<DecodingRowGroup>)>,
    delete_queues: ScanDeleteQueues,
    decoding_row_groups: Arc<DecodingRowGroups>,
    /// Carves the ring memory each file's deleted positions are held in.
    allocator: Option<SlabAllocator>,
}

impl DeletedPositionsCollector {
    /// The row group of index `row_group_index`, which a batch just named.
    fn find_row_group(&mut self, row_group_index: usize) -> Arc<DecodingRowGroup> {
        match &self.latest_row_group {
            Some((index, row_group)) if *index == row_group_index => row_group.clone(),
            _ => {
                let row_group = self.decoding_row_groups.get(row_group_index);
                self.latest_row_group = Some((row_group_index, row_group.clone()));
                row_group
            }
        }
    }
}

impl Unary<RecordBatch, RowGroupBuffer> for DeletedPositionsCollector {
    fn consume(
        &mut self,
        batch: RecordBatch,
        _sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let row_group_index = global_row_group(&batch)
            .values()
            .as_primitive::<UInt32Type>()
            .value(0) as usize;
        let row_group = self.find_row_group(row_group_index);
        let bitmap_builder = row_group
            .shared_deleted_positions
            .get_or_create_bitmap_builder(&mut self.allocator)
            .map_err(dispatch::UnaryError::Operator)?;
        (row_group.collect)(&batch, bitmap_builder).map_err(dispatch::UnaryError::Operator)?;
        // The positions are collected before their rows count as such: the
        // last row of the data file's last row group releases the file.
        let rows = batch.num_rows();
        if row_group.rows_left.fetch_sub(rows, Ordering::AcqRel) == rows {
            self.latest_row_group = None;
            self.decoding_row_groups.remove(row_group_index);
            row_group
                .shared_deleted_positions
                .finish_part(&self.delete_queues, &mut self.allocator)
                .map_err(dispatch::UnaryError::Operator)?;
        }
        Ok(())
    }
}
