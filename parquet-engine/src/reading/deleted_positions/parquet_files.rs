//! Gathering the deleted positions a file has in Parquet files: cutting each
//! such file into its row groups, and the stage that decodes their ranges
//! and takes the positions out of each batch it decodes.
//!
//! A data file may have several Parquet files of positions, each of several
//! row groups, decoded on different workers. Every row group counts as one
//! part of the data file's [`GatheredPositions`], gathered once its last row
//! is collected.

use super::{GatheredPositions, PositionsFileDecoding, fail_to_read};
use crate::metadata::footer_len_from_tail;
use crate::reading::decoding::{Decoder, DeletedRowDelivery, WorkerAllocator};
use crate::reading::fetching::{FilesAwaitingDeletes, FilesAwaitingDeletesFactory};
use crate::reading::range_cutter::DecodeRange;
use crate::types::deletes::{
    CollectDeletedPositions, DeleteError, DeletedPositionsFile, UnreadDeletes,
};
use crate::types::metadata::{QueryRowGroupMetadata, RowGroupMetadata, RowSelection};
use crate::types::page_locations::FilePageLocations;
use crate::types::requests::{RowGroupBuffer, RowGroupRequest};
use crate::types::table::{
    Error as TableError, ParquetTable, parse_footer_thrift, row_groups_from_metadata,
};
use bytes::Bytes;
use dispatch::io::{OpenFile, OperatorIO, ReadData};
use dispatch::memory::SlabAllocator;
use dispatch::{
    Built, BuiltUnary, OperatorBuildContext, RECORD_BATCH_SIZE, Sender, Unary, UnaryFactory,
    WorkStatus,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// A row group of a Parquet file of positions that is being decoded.
struct DecodingRowGroup {
    /// The rows whose positions are not collected yet.
    rows_left: AtomicUsize,
    collect: CollectDeletedPositions,
    /// The positions of the data file the row group's are deleted from.
    gathered: Arc<GatheredPositions>,
}

/// How many parts the row groups of a [`DecodingRowGroups`] are kept in.
const DECODING_ROW_GROUP_PARTS: usize = 64;

/// The row groups of Parquet files of positions a scan is decoding, by the
/// index each goes through the decode stages by: its own among the row
/// groups of every such file of the scan, which those stages tell row groups
/// apart by.
///
/// Every worker's decoder looks a row group up as it turns to a range of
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
/// its positions in Parquet files still to be read.
pub(crate) fn count_positions_file_columns(table: &ParquetTable) -> Option<usize> {
    let mut column_counts = table
        .row_groups()
        .iter()
        .filter_map(|row_group| row_group.deletes.as_ref()?.unread())
        .filter_map(|unread| match unread {
            UnreadDeletes::ParquetFiles(files) => Some(files),
            UnreadDeletes::Blob(_) => None,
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

/// The row groups with any row of `file`, the Parquet file whose whole
/// content is `bytes`, read from `open_file`: each as a fetcher sends a row
/// group on, built from the bytes in hand, and taken in by `decoding` as one
/// whose positions go to `gathered`. A row group with no row has no page for
/// a stage to see and no position to gather.
///
/// Each row group skips the decompressed cache: what is kept of the file is
/// the positions gathered from it, in the cache of deleted rows (see
/// [`super::cache`]), and a scan that finds them there reads none of the
/// file's pages.
pub(super) fn cut_into_row_groups(
    file: &DeletedPositionsFile,
    open_file: OpenFile,
    bytes: Vec<u8>,
    decoding: &PositionsFileDecoding,
    gathered: &Arc<GatheredPositions>,
) -> Result<Vec<RowGroupBuffer>, DeleteError> {
    let fail = |error: TableError| fail_to_read(&file.file, error);
    let bytes = Bytes::from(bytes);
    let row_groups = parse_row_groups(&bytes, open_file, file).map_err(fail)?;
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
                collect: file.collect.clone(),
                gathered: gathered.clone(),
            });
            build_row_group_buffer(row_group, &bytes)
        })
        .collect::<Result<Vec<_>, TableError>>()
        .map_err(fail)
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

/// Builds one worker's [`PositionsRangeDecoder`].
pub(crate) struct PositionsRangeDecoderFactory {
    pub(crate) files: FilesAwaitingDeletesFactory,
    pub(crate) decoding: Arc<DecodingRowGroups>,
    /// The worker's allocator for the batches it decodes.
    pub(crate) batch_allocator: Arc<WorkerAllocator>,
}

impl UnaryFactory<DecodeRange, RowGroupBuffer> for PositionsRangeDecoderFactory {
    type Unary = PositionsRangeDecoder;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(PositionsRangeDecoder {
            decoder: Decoder::new(
                RECORD_BATCH_SIZE,
                false,
                DeletedRowDelivery::Dropped,
                self.batch_allocator,
            ),
            decoded_row_group: None,
            files: self.files.build(),
            decoding: self.decoding,
            allocator: None,
        })
    }
}

/// Decodes the ranges of the row groups of Parquet files of positions, a
/// batch at a time as a [`Decoder`] does, and takes the deleted positions out
/// of each batch as it is decoded, into those of the data file they are
/// deleted from. It sends nothing on: a data file whose positions are all
/// gathered is released to the scan's fetchers.
pub(crate) struct PositionsRangeDecoder {
    decoder: Decoder,
    /// The row group the decoder's range is of, under its index; `None`
    /// before the first range.
    decoded_row_group: Option<(usize, Arc<DecodingRowGroup>)>,
    files: FilesAwaitingDeletes,
    decoding: Arc<DecodingRowGroups>,
    /// Carves the ring memory each file's deleted positions are held in.
    allocator: Option<SlabAllocator>,
}

impl PositionsRangeDecoder {
    /// Decode one batch of the range being decoded and take its positions.
    /// Returns whether a batch was decoded.
    fn decode_and_collect(&mut self) -> dispatch::UnaryResult<bool> {
        let Some((batch, row_group_index)) = self.decoder.decode_batch()? else {
            return Ok(false);
        };
        let row_group = self
            .decoded_row_group
            .as_ref()
            .filter(|(index, _)| *index == row_group_index)
            .map(|(_, row_group)| row_group)
            .expect("a batch is of the row group whose range is being decoded");
        let deleted = row_group
            .gathered
            .start_or_continue(&mut self.allocator)
            .map_err(dispatch::UnaryError::Operator)?;
        (row_group.collect)(&batch, deleted).map_err(dispatch::UnaryError::Operator)?;
        // The positions are collected before their rows count as such: the
        // last row of the data file's last row group releases the file.
        let rows = batch.num_rows();
        if row_group.rows_left.fetch_sub(rows, Ordering::AcqRel) == rows {
            self.decoding.remove(row_group_index);
            row_group
                .gathered
                .finish_part(&self.files, &mut self.allocator)
                .map_err(dispatch::UnaryError::Operator)?;
        }
        Ok(true)
    }
}

impl Unary<DecodeRange, RowGroupBuffer> for PositionsRangeDecoder {
    fn consume(
        &mut self,
        range: DecodeRange,
        _sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let row_group_index = range.metadata().row_group_index;
        let is_decoded_row_group = self
            .decoded_row_group
            .as_ref()
            .is_some_and(|(index, _)| *index == row_group_index);
        if !is_decoded_row_group {
            self.decoded_row_group = Some((row_group_index, self.decoding.get(row_group_index)));
        }
        self.decoder.start_range(range)?;
        self.decode_and_collect()?;
        Ok(())
    }

    fn ready_for_more_work(&mut self) -> bool {
        !self.decoder.is_decoding()
    }

    fn run(
        &mut self,
        _sender: &mut dyn Sender<RowGroupBuffer>,
        _io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<WorkStatus> {
        if self.decode_and_collect()? {
            Ok(WorkStatus::Ran)
        } else {
            Ok(WorkStatus::Pending)
        }
    }

    fn finish(&mut self, _sender: &mut dyn Sender<RowGroupBuffer>) -> dispatch::UnaryResult<bool> {
        Ok(self.decoder.finish_ranges())
    }
}
