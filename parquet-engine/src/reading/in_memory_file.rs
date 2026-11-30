//! Decoding a small Parquet file whose bytes are already in memory, on the
//! worker that holds them.
//!
//! A scan's stages are operators of a dataflow, and a worker cannot run a
//! dataflow of its own from inside one. A file a scan needs whole before it
//! goes on, such as the rows a table format deleted from a data file, is
//! decoded here instead: the same stages, each fed what the one before it
//! produced, start to finish on the calling worker.

use crate::metadata::footer_len_from_tail;
use crate::reading::decoding::{Decoder, WorkerAllocator};
use crate::reading::decompressor::Decompressor;
use crate::reading::indexer::Indexer;
use crate::reading::range_cutter::RangeCutter;
use crate::types::columns::TableColumns;
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use crate::types::projection::Projection;
use crate::types::requests::RowGroupRequest;
use crate::types::table::{Error as TableError, ParquetTable, row_groups_from_footer};
use arrow_array::RecordBatch;
use bytes::Bytes;
use crossbeam_deque::{Injector, Steal};
use dispatch::io::{OpenFile, OperatorIO, ReadData};
use dispatch::{RECORD_BATCH_SIZE, Unary, WorkStatus};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

/// Take everything a stage sent to `sent`, in the order sent.
fn drain<T>(sent: &Injector<T>) -> Vec<T> {
    let mut items = Vec::new();
    loop {
        match sent.steal() {
            Steal::Success(item) => items.push(item),
            Steal::Empty => return items,
            Steal::Retry => {}
        }
    }
}

/// One worker's decoder of files held in memory. It keeps the slab
/// allocators its stages decode into, so the files it decodes share them.
pub(crate) struct InMemoryFileDecoder {
    dictionary_allocator: Arc<WorkerAllocator>,
    batch_allocator: Arc<WorkerAllocator>,
}

impl InMemoryFileDecoder {
    pub(crate) fn new() -> Self {
        Self {
            dictionary_allocator: Arc::new(WorkerAllocator::new()),
            batch_allocator: Arc::new(WorkerAllocator::new()),
        }
    }

    /// Every row of the Parquet file whose whole content is `bytes`, read by
    /// `columns`, in file order. `open_file` is the file the bytes were read
    /// from, which its pages are cached under.
    pub(crate) fn decode(
        &self,
        bytes: Bytes,
        open_file: OpenFile,
        columns: &TableColumns,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<Vec<RecordBatch>> {
        let invalid = |message: String| crate::op_err(TableError::InvalidFooter(message));
        let footer_length = footer_len_from_tail(&bytes).map_err(crate::op_err)?;
        let Some(footer_start) = bytes.len().checked_sub(8 + footer_length) else {
            return Err(invalid(format!(
                "footer length {footer_length} exceeds file size {}",
                bytes.len()
            )));
        };
        let footer = &bytes[footer_start..bytes.len() - 8];
        let row_groups = row_groups_from_footer(footer, open_file, columns)
            .map_err(crate::op_err)?
            .into_iter()
            .map(Arc::new)
            .collect::<Vec<_>>();
        if row_groups.is_empty() {
            return Ok(Vec::new());
        }
        let table = ParquetTable::new(row_groups);
        let projection = Projection::all(table.schema().fields().len());

        let mut indexer = Indexer::default();
        let mut decompressor = Decompressor::default();
        let mut range_cutter = RangeCutter::new(
            projection.clone(),
            Arc::default(),
            Arc::new(AtomicUsize::new(table.row_groups().len())),
            self.dictionary_allocator.clone(),
            // A file decoded here is none of the query's row groups, so
            // nothing about it is reported to the query's live stats.
            dispatch::CustomStatSender::default(),
        );
        let mut decoder = Decoder::new(RECORD_BATCH_SIZE, false, self.batch_allocator.clone());
        // Each stage sends into a queue that keeps the order sent.
        let mut batches = Injector::new();
        for index in 0..table.row_groups().len() {
            let row_group = QueryRowGroupMetadata::new(&table, index, RowSelection::All);
            let request = RowGroupRequest::from(row_group, &projection);
            let resolved = request
                .file_ranges()
                .map(|range| {
                    let end = range.offset.checked_add(range.len);
                    let Some(end) = end.filter(|end| *end <= bytes.len()) else {
                        return Err(invalid(format!(
                            "a column chunk at offset {} of {} bytes is past the end of the file",
                            range.offset, range.len
                        )));
                    };
                    Ok(ReadData {
                        offset: range.offset,
                        bytes: vec![bytes.slice(range.offset..end)],
                    })
                })
                .collect::<dispatch::UnaryResult<Vec<_>>>()?;
            let buffer = request.into_row_group_buffer_of(resolved, None);

            let mut compressed_pages = Injector::new();
            indexer.consume(buffer, &mut compressed_pages, io)?;
            let mut pages = Injector::new();
            // The indexer sends dictionary pages last, for a channel that
            // hands out the last sent first.
            for page in drain(&compressed_pages).into_iter().rev() {
                decompressor.consume(page, &mut pages, io)?;
            }
            let mut ranges = Injector::new();
            for page in drain(&pages) {
                range_cutter.consume(page, &mut ranges, io)?;
            }
            for range in drain(&ranges) {
                decoder.consume(range, &mut batches, io)?;
                while !decoder.ready_for_more_work() {
                    if decoder.run(&mut batches, io)? == WorkStatus::Pending {
                        return Err(invalid(
                            "a row group's pages hold fewer rows than its footer records"
                                .to_string(),
                        ));
                    }
                }
            }
        }
        if !range_cutter.finish(&mut Injector::new())? {
            return Err(invalid(
                "a row group's pages do not cover its rows".to_string(),
            ));
        }
        decoder.finish(&mut batches)?;
        Ok(drain(&batches))
    }
}
