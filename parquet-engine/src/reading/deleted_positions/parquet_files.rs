//! Gathering the deleted positions a data file has in delete files: cutting
//! each delete file into its row groups, and the stage that takes the
//! positions out of each batch decoded of them.
//!
//! A data file may have several delete files, each of several row groups,
//! decoded on different workers. A delete file counts its rows whose
//! positions are not collected yet, over all its row groups, and the data
//! file's [`DataFileDeletesInProgress`] counts the delete files with any
//! such row left.

use super::{DataFileDeletesInProgress, DeleteFileDecoding, wrap_read_error};
use crate::metadata::footer_len_from_tail;
use crate::reading::fetching::{ScanDeleteQueues, ScanDeleteQueuesFactory};
use crate::reading::record_batch_metadata::global_row_group;
use crate::types::deletes::{CollectDeletedPositions, DataFileDeletes, DeleteError, DeleteFile};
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
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

/// A delete file whose row groups are being decoded.
struct DecodingDeleteFile {
    /// The rows whose positions are not collected yet, over all its row
    /// groups.
    rows_left: AtomicUsize,
    /// Where its row groups are among the scan's [`DecodingRowGroups`].
    row_group_indices: Range<usize>,
    collect: CollectDeletedPositions,
    /// The deletes of the data file the delete file's positions belong to.
    shared_deleted_positions: Arc<DataFileDeletesInProgress>,
}

/// How many parts the row groups of a [`DecodingRowGroups`] are kept in.
const DECODING_ROW_GROUP_PARTS: usize = 64;

/// The row groups of delete files a scan is decoding, by the index each
/// goes through the decode stages by: its own among the row groups of every
/// delete file of the scan, which those stages tell row groups apart by.
/// Each is kept as the delete file it is a row group of.
///
/// Every worker's collector looks a row group up as it turns to a batch of
/// it, so the row groups are kept in parts, each behind a lock of its own:
/// two workers wait on each other only when their row groups fall in one
/// part.
pub(crate) struct DecodingRowGroups {
    next_index: AtomicUsize,
    parts: Box<[DecodingRowGroupsPart]>,
}

/// The row groups of one part of a [`DecodingRowGroups`], by index, each as
/// its delete file.
type DecodingRowGroupsPart = Mutex<HashMap<usize, Arc<DecodingDeleteFile>>>;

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

    /// Set aside `row_group_count` indices in a row that no other row
    /// group has, for the row groups of one delete file.
    fn reserve_indices(&self, row_group_count: usize) -> Range<usize> {
        let first = self
            .next_index
            .fetch_add(row_group_count, Ordering::Relaxed);
        first..first + row_group_count
    }

    /// Take `delete_file` in under the index of each of its row groups.
    fn insert(&self, delete_file: DecodingDeleteFile) {
        let delete_file = Arc::new(delete_file);
        for index in delete_file.row_group_indices.clone() {
            let mut part = self.find_part(index).lock().unwrap();
            part.insert(index, delete_file.clone());
        }
    }

    /// The delete file of the row group of `index`.
    fn get(&self, index: usize) -> Arc<DecodingDeleteFile> {
        self.find_part(index).lock().unwrap()[&index].clone()
    }

    /// Let go of the row groups of `indices`, those of one delete file.
    fn remove(&self, indices: Range<usize>) {
        for index in indices {
            self.find_part(index).lock().unwrap().remove(&index);
        }
    }
}

/// How many columns the delete files of `table` are read by, as many for
/// each of them; `None` when no data file of `table` has its positions in
/// delete files.
pub(crate) fn count_delete_file_columns(table: &ParquetTable) -> Option<usize> {
    let mut column_counts = table
        .row_groups()
        .iter()
        .filter_map(|row_group| match row_group.deletes.as_deref()? {
            DataFileDeletes::DeleteFiles(delete_files) => Some(delete_files),
            DataFileDeletes::Blob(_) => None,
        })
        .flatten()
        .map(|delete_file| delete_file.columns.columns().len());
    let column_count = column_counts.next()?;
    assert!(
        column_counts.all(|other| other == column_count),
        "the delete files of a table are read by the same columns"
    );
    Some(column_count)
}

/// The row groups with any row of `delete_file`, whose whole content is
/// `bytes`, read from `open_delete_file`: each as a
/// fetcher sends a row group on, built from the bytes in hand, and taken in
/// by `decoding` as one of a delete file whose positions go to
/// `shared_deleted_positions`. A row group with no row has no page for a
/// stage to see and no position to gather, and a delete file with no such
/// row group is taken in as nothing.
///
/// Each row group skips the decompressed cache: what is kept of the delete
/// file is the positions gathered from it, in the cache of deleted rows (see
/// [`super::cache`]), and a scan that finds them there reads none of the
/// delete file's pages.
pub(super) fn cut_into_row_groups(
    delete_file: &DeleteFile,
    open_delete_file: OpenFile,
    bytes: Vec<u8>,
    decoding: &DeleteFileDecoding,
    shared_deleted_positions: &Arc<DataFileDeletesInProgress>,
) -> Result<Vec<RowGroupBuffer>, DeleteError> {
    let wrap_table_error = |error: TableError| wrap_read_error(&delete_file.file, error);
    let bytes = Bytes::from(bytes);
    let row_groups =
        parse_row_groups(&bytes, open_delete_file, delete_file).map_err(wrap_table_error)?;
    let delete_file_table = ParquetTable::new(row_groups);
    let indices_in_file: Vec<usize> = (0..delete_file_table.row_groups().len())
        .filter(|&index| delete_file_table.row_groups()[index].num_rows > 0)
        .collect();
    if indices_in_file.is_empty() {
        return Ok(Vec::new());
    }
    let row_count: usize = indices_in_file
        .iter()
        .map(|&index| delete_file_table.row_groups()[index].num_rows as usize)
        .sum();
    let row_group_indices = decoding.row_groups.reserve_indices(indices_in_file.len());
    decoding.row_groups.insert(DecodingDeleteFile {
        rows_left: AtomicUsize::new(row_count),
        row_group_indices: row_group_indices.clone(),
        collect: delete_file.collect.clone(),
        shared_deleted_positions: shared_deleted_positions.clone(),
    });
    indices_in_file
        .into_iter()
        .zip(row_group_indices)
        .map(|(index_in_file, row_group_index)| {
            let mut row_group = QueryRowGroupMetadata::new(
                &delete_file_table,
                index_in_file,
                RowSelection::All,
                decoding.file_projection.clone(),
            )
            .skip_decompressed_cache();
            row_group.row_group_index = row_group_index;
            build_row_group_buffer(row_group, &bytes)
        })
        .collect::<Result<Vec<_>, TableError>>()
        .map_err(wrap_table_error)
}

/// The row groups of `delete_file`, whose whole content is `bytes`, read
/// from `open_delete_file`.
fn parse_row_groups(
    bytes: &Bytes,
    open_delete_file: OpenFile,
    delete_file: &DeleteFile,
) -> Result<Vec<Arc<RowGroupMetadata>>, TableError> {
    let footer_length = footer_len_from_tail(bytes)?;
    let Some(footer_start) = bytes.len().checked_sub(8 + footer_length) else {
        return Err(TableError::InvalidFooter(format!(
            "footer length {footer_length} exceeds file size {}",
            bytes.len()
        )));
    };
    let footer = parse_footer_thrift(&bytes[footer_start..bytes.len() - 8])?;
    // Every row of the delete file is read, so its offset indexes are left
    // unread.
    let page_locations = FilePageLocations::without_offset_indexes(&footer);
    let row_groups = row_groups_from_metadata(
        footer,
        page_locations,
        open_delete_file,
        &delete_file.columns,
    )?;
    Ok(row_groups.into_iter().map(Arc::new).collect())
}

/// `row_group`, of the delete file whose whole content is `file_bytes`, as a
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
            latest_delete_file: None,
            delete_queues: self.delete_queues.build(),
            decoding_row_groups: self.decoding_row_groups,
            allocator: None,
        })
    }
}

/// Takes the deleted positions out of each batch a
/// [`Decoder`](crate::reading::decoding::Decoder) decoded of a delete file,
/// into those of the data file they are deleted from. A batch names its row
/// group in the column the decoder adds after the delete file's own (see
/// [`global_row_group`]), and holds at least one row: a decoder sends no
/// batch without one. It sends nothing on: the row groups of a data file
/// whose positions are all gathered are queued for the scan's fetchers.
pub(crate) struct DeletedPositionsCollector {
    /// The delete file of the latest batch, with the indices of its row
    /// groups: a worker mostly takes one delete file's batches one after
    /// another. `None` before the first batch and once this worker collects
    /// the delete file's last row.
    ///
    /// The reference is weak, so that a worker that collected an earlier
    /// batch of a delete file keeps neither it nor the positions gathered
    /// for its data file alive once another worker collects its last row.
    latest_delete_file: Option<(Range<usize>, Weak<DecodingDeleteFile>)>,
    delete_queues: ScanDeleteQueues,
    decoding_row_groups: Arc<DecodingRowGroups>,
    /// Carves the ring memory each data file's deleted positions are held
    /// in.
    allocator: Option<SlabAllocator>,
}

impl DeletedPositionsCollector {
    /// The delete file of the row group of index `row_group_index`, which
    /// a batch just named.
    fn find_delete_file(&mut self, row_group_index: usize) -> Arc<DecodingDeleteFile> {
        match &self.latest_delete_file {
            Some((row_group_indices, delete_file))
                if row_group_indices.contains(&row_group_index) =>
            {
                // A batch of a row group is yet to be collected, so its
                // delete file has a row left and is still among the scan's
                // decoding row groups.
                delete_file
                    .upgrade()
                    .expect("a delete file with a row left to collect is still being decoded")
            }
            _ => {
                let delete_file = self.decoding_row_groups.get(row_group_index);
                let row_group_indices = delete_file.row_group_indices.clone();
                self.latest_delete_file = Some((row_group_indices, Arc::downgrade(&delete_file)));
                delete_file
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
        let delete_file = self.find_delete_file(row_group_index);
        let bitmap_builder = delete_file
            .shared_deleted_positions
            .get_or_create_bitmap_builder(&mut self.allocator)
            .map_err(dispatch::UnaryError::Operator)?;
        (delete_file.collect)(&batch, bitmap_builder).map_err(dispatch::UnaryError::Operator)?;
        // The positions are collected before their rows count as such, so
        // every position is in before the data file's row groups are
        // queued: the last row of the last of the data file's delete files
        // queues them.
        let rows = batch.num_rows();
        if delete_file.rows_left.fetch_sub(rows, Ordering::AcqRel) == rows {
            self.latest_delete_file = None;
            self.decoding_row_groups
                .remove(delete_file.row_group_indices.clone());
            delete_file
                .shared_deleted_positions
                .count_delete_file_as_collected(&self.delete_queues, &mut self.allocator)
                .map_err(dispatch::UnaryError::Operator)?;
        }
        Ok(())
    }
}
