//! Splits raw column buffers into individual compressed pages and sends them in an order
//! optimised for downstream decoding.
//!
//! The Indexer sits between IO (which delivers whole column chunks, or pages already
//! resolved straight from the decompressed cache - see
//! [`CachedColumnChunk`]) and the Decompressor
//! (which expects individual pages). For each column it walks its parts in file
//! order: a `Compressed` part's raw bytes are Thrift-parsed into pages same as
//! always; a `Decompressed` part is already one whole decompressed page, so it
//! becomes a `CompressedPage` directly, no parsing needed. When filtered indices are
//! present it attaches a [`FilterMask`] to each data page so the decoder knows which
//! rows to keep.
//!
//! ## Emission order
//!
//! Non-key compaction uses a shared FIFO. Send dictionaries first and data
//! pages in file order. Other scans use worker-local LIFO queues and send
//! pages in reverse priority order. In both cases interleave columns by row
//! count so the decoder can start as soon as the first rows are available.

use crate::thrift::general::{CompressionCodec, Encoding, PageType};
use crate::thrift::headers::{DataPageHeader, PageHeader};
use crate::thrift::parquet_thrift::{ParquetError, ThriftReadInputProtocol};
use crate::types::filter_mask::FilterMask;
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use crate::types::page::CompressedPage;
use crate::types::page_locations::SelectedPage;
use crate::types::requests::{CachedColumnChunk, ColumnBuffer, RowGroupBuffer};
use bytes::Bytes;
use dispatch::DefaultUnaryFactory;
use dispatch::Sender;
use dispatch::Unary;
use dispatch::memory::{MultiBufferReader, ReaderPosition};

pub type IndexerFactory = DefaultUnaryFactory<Indexer<false>>;
pub(super) type FifoIndexerFactory = DefaultUnaryFactory<Indexer<true>>;

/// Running position while emitting one column's pages: how many data pages (and
/// their rows) have been emitted so far. Threaded across all of a column's parts
/// so `page_idx` and filter-mask row offsets stay continuous regardless of which
/// parts came pre-resolved from the decompressed cache.
#[derive(Default)]
struct PageCursor {
    data_page_idx: usize,
    row_offset: u32,
}

impl PageCursor {
    /// This page's `(page_idx, row_offset)`, then advance past it if it's a data
    /// page (dictionary pages don't count).
    fn advance(&mut self, header: &PageHeader) -> (usize, u32) {
        let at = (self.data_page_idx, self.row_offset);
        if header.r#type == PageType::DATA_PAGE {
            self.data_page_idx += 1;
            self.row_offset += header.data_page_num_values() as u32;
        }
        at
    }
}

/// A page's body, either still compressed (needs the decompressor) or already
/// decompressed (a decompressed-cache hit, resolved before this row group's IO was
/// even issued).
enum PagePayload {
    Compressed(Vec<Bytes>),
    Decompressed(Vec<Bytes>),
}

/// Carries the context for emitting one column's pages: the column's
/// identity and codec, the query's view of the row group, the worker that
/// claimed it, and the running [`PageCursor`] threaded across the column's
/// parts.
struct ColumnPageBuilder<'a> {
    col_idx: usize,
    codec: CompressionCodec,
    query_row_group_metadata: QueryRowGroupMetadata,
    worker_id: usize,
    cursor: PageCursor,
    /// The data pages read, when the read left some of the chunk's out.
    selected_pages: &'a [SelectedPage],
}

impl ColumnPageBuilder<'_> {
    /// Build one `CompressedPage`, attaching the current query's filter mask
    /// and advancing the cursor.
    fn build_page(
        &mut self,
        file_offset: usize,
        span: usize,
        header: PageHeader,
        payload: PagePayload,
    ) -> CompressedPage {
        // The pages left out before this one hold rows too.
        if let Some(page) = self.selected_pages.get(self.cursor.data_page_idx) {
            self.cursor.row_offset = page.rows.start;
        }
        let (page_idx, row_offset) = self.cursor.advance(&header);
        // Masks use absolute input positions. Only boundary pages of a
        // contiguous range need a mask when the offset index is available.
        let filter_mask = (header.r#type == PageType::DATA_PAGE)
            .then(|| {
                let page_end = row_offset + header.data_page_num_values() as u32;
                match self.query_row_group_metadata.selection() {
                    RowSelection::All => None,
                    RowSelection::Range(rows) => (row_offset < rows.start || page_end > rows.end)
                        .then(|| FilterMask::for_row_range(row_offset, page_end, rows)),
                    RowSelection::Indices(indices) => {
                        Some(FilterMask::new(row_offset, page_end, indices))
                    }
                }
            })
            .flatten();
        let (data, decompressed) = match payload {
            PagePayload::Compressed(bytes) => (bytes, None),
            PagePayload::Decompressed(bytes) => (Vec::new(), Some(bytes)),
        };

        CompressedPage {
            // This is the claimer, not necessarily this worker: the indexer
            // often runs on a stealing sibling, but the decode must return to
            // the worker that claimed the row group (it owns the decoder
            // state and the claim accounting).
            worker_id: self.worker_id,
            codec: self.codec,
            row_group: self.query_row_group_metadata.clone(),
            column_idx: self.col_idx,
            file_offset,
            span,
            page_idx,
            first_row: row_offset,
            data,
            decompressed,
            filter_mask,
            header,
        }
    }

    /// Walk a `Compressed` part's raw byte stream and Thrift-parse it into pages,
    /// appending each to `pages`. Each iteration reads a page header, then slices out
    /// the compressed payload via [`MultiBufferReader::copy_out_buffers`] (zero-copy).
    fn parse_compressed_pages(
        &mut self,
        part_offset: usize,
        buffers: &[Bytes],
        pages: &mut Vec<CompressedPage>,
    ) -> Result<(), ParquetError> {
        let mut position = ReaderPosition::default();
        let buffers_length = buffers.len();
        let mut reader = MultiBufferReader::new(buffers, &mut position);
        loop {
            // Bytes consumed so far = this page's offset within the part, which the
            // part's own file offset turns into the page's absolute file offset.
            let page_start = reader.consumed();
            let header = {
                let mut prot = ThriftReadInputProtocol::new(&mut reader);
                PageHeader::read_thrift_without_stats(&mut prot)?
            };
            let data = reader.copy_out_buffers(header.compressed_page_size as usize);
            let span = reader.consumed() - page_start;

            pages.push(self.build_page(
                part_offset + page_start,
                span,
                header,
                PagePayload::Compressed(data),
            ));

            if reader.remaining_in_cur() == 0
                && reader.position().buffer_index == buffers_length - 1
            {
                break;
            }
        }
        Ok(())
    }
}

/// Build one column's pages, in file order, from its resolved parts.
///
/// A column the file has no chunk for gets one stand-in data page spanning
/// every row of the row group, carrying no bytes: it moves through the
/// pipeline like any page, so the row group's ranges become ready and the
/// column's decoder emits a NULL per row.
fn build_column_pages(
    col_idx: usize,
    query_row_group_metadata: QueryRowGroupMetadata,
    column: ColumnBuffer,
    selected_pages: &[SelectedPage],
    worker_id: usize,
) -> Result<Vec<CompressedPage>, ParquetError> {
    let (codec, parts) = match column {
        ColumnBuffer::Resolved { codec, parts } => (codec, parts),
        ColumnBuffer::Absent => {
            let mut builder = ColumnPageBuilder {
                col_idx,
                codec: CompressionCodec::UNCOMPRESSED,
                query_row_group_metadata,
                worker_id,
                cursor: PageCursor::default(),
                selected_pages,
            };
            let rows = builder.query_row_group_metadata.num_rows().max(0) as i32;
            let header = PageHeader {
                r#type: PageType::DATA_PAGE,
                uncompressed_page_size: 0,
                compressed_page_size: 0,
                crc: None,
                data_page_header: Some(DataPageHeader {
                    num_values: rows,
                    encoding: Encoding::PLAIN,
                    definition_level_encoding: Encoding::RLE,
                    repetition_level_encoding: Encoding::RLE,
                    statistics: None,
                }),
                index_page_header: None,
                dictionary_page_header: None,
                data_page_header_v2: None,
            };
            return Ok(vec![builder.build_page(
                0,
                0,
                header,
                PagePayload::Decompressed(Vec::new()),
            )]);
        }
    };
    let mut builder = ColumnPageBuilder {
        col_idx,
        codec,
        query_row_group_metadata,
        worker_id,
        cursor: PageCursor::default(),
        selected_pages,
    };
    let mut pages = Vec::with_capacity(128);
    for part in parts {
        match part {
            CachedColumnChunk::Compressed { offset, bytes } => {
                builder.parse_compressed_pages(offset, &bytes, &mut pages)?
            }
            CachedColumnChunk::Decompressed {
                offset,
                span,
                header,
                data,
            } => pages.push(builder.build_page(
                offset,
                span,
                *header,
                PagePayload::Decompressed(data),
            )),
        }
    }
    // The index says which rows each page of a partial read holds. A wrong
    // entry can shift every value after it or leave the decoder waiting for a
    // row we never requested, so check it against the header of every page.
    if !selected_pages.is_empty() {
        for page in pages
            .iter()
            .filter(|page| page.header.r#type == PageType::DATA_PAGE)
        {
            let expected_end = selected_pages.get(page.page_idx).map(|page| page.rows.end);
            let end = page.first_row + page.header.data_page_num_values() as u32;
            if Some(end) != expected_end {
                return Err(ParquetError::General(format!(
                    "column {col_idx} offset index expects page to end at row {expected_end:?}, header gives {end}"
                )));
            }
        }
    }
    // The range cutter waits for dictionaries because pages can arrive out
    // of order. Here we still have the entire read and can detect a missing one.
    if !pages
        .iter()
        .any(|page| page.header.r#type == PageType::DICTIONARY_PAGE)
        && pages.iter().any(|page| {
            page.header.data_page_header.as_ref().is_some_and(|header| {
                matches!(
                    header.encoding,
                    Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY
                )
            })
        })
    {
        return Err(ParquetError::General(format!(
            "column {col_idx} contains dictionary-encoded data without a dictionary page"
        )));
    }
    Ok(pages)
}

/// Splits a [`RowGroupBuffer`] into individual [`CompressedPage`]s.
#[derive(Default)]
pub struct Indexer<const FIFO: bool> {}

impl<const FIFO: bool> Unary<RowGroupBuffer, CompressedPage> for Indexer<FIFO> {
    fn consume(
        &mut self,
        buffer: RowGroupBuffer,
        sender: &mut dyn Sender<CompressedPage>,
        _io: &mut dispatch::OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        // The buffer is in projection order. Only partial reads need to
        // look up the corresponding file leaf in the offset index.
        let metadata = &buffer.metadata;
        let partial_read_leaves = match metadata.selection() {
            RowSelection::All => None,
            RowSelection::Range(_) | RowSelection::Indices(_) => Some(metadata.projected_leaves()),
        };
        let mut pages_per_column: Vec<_> = buffer
            .columns
            .into_iter()
            .enumerate()
            .map(|(col_idx, column)| {
                // Without an offset index the reader fetched the whole chunk.
                let selected_pages = partial_read_leaves
                    .as_ref()
                    .and_then(|leaves| metadata.selected_pages(leaves[col_idx]))
                    .map_or(Vec::new(), |pages| pages.data_pages);
                build_column_pages(
                    col_idx,
                    metadata.clone(),
                    column,
                    &selected_pages,
                    buffer.worker_id,
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(crate::op_err)?;

        let mut dict_pages: Vec<_> = pages_per_column
            .iter_mut()
            .flat_map(|pages| {
                pages
                    .extract_if(..pages.len(), |p| {
                        p.header.r#type == PageType::DICTIONARY_PAGE
                    })
                    .collect::<Vec<_>>()
            })
            .collect();

        // Give dictionaries priority over the data pages that need them.
        // FIFO takes the first page sent. A local LIFO worker takes the last.
        if FIFO {
            for dictionary in dict_pages.drain(..) {
                sender.send(dictionary)?;
            }
            // The interleaving loop takes the last page of each column.
            for pages in &mut pages_per_column {
                pages.reverse();
            }
        }

        // The decoder needs rows from every projected column to emit a batch.
        // If we decompress all of A before starting B, the first pages of A
        // may already be cold in the CPU cache by the time B is ready.
        //
        // Keep the columns roughly in sync by picking the one with the fewest
        // values sent so far. Counting pages would let a column with many
        // rows per page run far ahead of one with only a few.
        let mut rows_emitted = vec![0u64; pages_per_column.len()];

        while let Some(col) = (0..pages_per_column.len())
            .filter(|i| !pages_per_column[*i].is_empty())
            .min_by_key(|i| rows_emitted[*i])
        {
            let page = pages_per_column[col].pop().unwrap();
            rows_emitted[col] += page.header.data_page_num_values() as u64;
            sender.send(page)?;
        }

        // Only LIFO queues still have dictionaries to send.
        for page in dict_pages {
            sender.send(page)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reading::decoding::tests::{i32_schema, make_test_table};
    use crate::test_utils::first_row_group_metadata;
    use crate::thrift::general::Encoding;
    use crate::thrift::headers::{
        DataPageHeader as ThriftDataPageHeader, DictionaryPageHeader as ThriftDictionaryPageHeader,
    };
    use crate::thrift::parquet_thrift::{ThriftCompactOutputProtocol, WriteThrift};
    use bytes::Bytes;
    use dispatch::test_utils::run_unary;

    /// Serialize a dispatch `PageHeader` to Thrift compact bytes.
    fn serialize_header(header: &PageHeader) -> Vec<u8> {
        let mut buf = Vec::new();
        {
            let mut prot = ThriftCompactOutputProtocol::new(&mut buf);
            header.write_thrift(&mut prot).unwrap();
        }
        buf
    }

    /// Build a data page header for serialization.
    fn data_page_header(num_values: i32, compressed_size: i32) -> PageHeader {
        PageHeader {
            r#type: PageType::DATA_PAGE,
            uncompressed_page_size: compressed_size,
            compressed_page_size: compressed_size,
            crc: None,
            data_page_header: Some(ThriftDataPageHeader {
                num_values,
                encoding: Encoding::PLAIN,
                definition_level_encoding: Encoding::RLE,
                repetition_level_encoding: Encoding::RLE,
                statistics: None,
            }),
            index_page_header: None,
            dictionary_page_header: None,
            data_page_header_v2: None,
        }
    }

    /// Build a dictionary page header for serialization.
    fn dict_page_header(num_values: i32, compressed_size: i32) -> PageHeader {
        PageHeader {
            r#type: PageType::DICTIONARY_PAGE,
            uncompressed_page_size: compressed_size,
            compressed_page_size: compressed_size,
            crc: None,
            data_page_header: None,
            index_page_header: None,
            dictionary_page_header: Some(ThriftDictionaryPageHeader {
                num_values,
                encoding: Encoding::PLAIN_DICTIONARY,
                is_sorted: None,
            }),
            data_page_header_v2: None,
        }
    }

    /// Concatenate serialized page headers + payloads into a single `Compressed` part.
    fn make_column_buffer(pages: &[(PageHeader, Vec<u8>)]) -> Vec<CachedColumnChunk> {
        let mut buf = Vec::new();
        for (header, payload) in pages {
            buf.extend_from_slice(&serialize_header(header));
            buf.extend_from_slice(payload);
        }
        vec![CachedColumnChunk::Compressed {
            offset: 0,
            bytes: vec![Bytes::from(buf)],
        }]
    }

    fn make_row_group_buffer(
        columns: Vec<Vec<CachedColumnChunk>>,
        selection: RowSelection,
    ) -> RowGroupBuffer {
        let table = make_test_table(i32_schema(&["key", "price"][..columns.len()]), 20);
        RowGroupBuffer {
            metadata: first_row_group_metadata(&table, selection),
            columns: columns
                .into_iter()
                .map(|parts| ColumnBuffer::Resolved {
                    codec: CompressionCodec::SNAPPY,
                    parts,
                })
                .collect(),
            worker_id: 0,
            read_ahead_charge: None,
        }
    }

    fn table_with_two_price_pages() -> std::sync::Arc<crate::types::table::ParquetTable> {
        use crate::types::page_locations::PageLocation;
        use std::sync::Arc;

        let mut table = make_test_table(i32_schema(&["key", "price"]), 15);
        let groups = &mut Arc::get_mut(&mut table).unwrap().row_groups;
        let group = Arc::get_mut(&mut groups[0]).unwrap();
        group.columns[1].pages = 0..2;
        group.page_locations = [0, 10]
            .map(|first_row| PageLocation {
                offset: u64::from(first_row),
                compressed_size: 10,
                first_row,
            })
            .into();
        table
    }

    #[test]
    fn a_partial_read_masks_only_the_rows_outside_the_requested_range() {
        let table = table_with_two_price_pages();
        let parts = make_column_buffer(&[(data_page_header(5, 1), vec![0])]);
        let mut buffer = make_row_group_buffer(vec![parts], RowSelection::All);
        buffer.metadata = QueryRowGroupMetadata::new(
            &table,
            0,
            RowSelection::Range(12..14),
            std::sync::Arc::new(dispatch::Projection::columns([1])),
        );

        let pages = run_unary(Indexer::<true>::default(), vec![buffer]);

        assert_eq!(pages[0].first_row, 10);
        assert_eq!(pages[0].filter_mask.as_ref().unwrap().rows(), 2);
    }

    /// Single data page → 1 CompressedPage with correct column_idx, page_idx, and payload.
    #[test]
    fn test_single_data_page() {
        let payload = vec![1u8, 2, 3, 4, 5];
        let header = data_page_header(10, payload.len() as i32);
        let col = make_column_buffer(&[(header, payload.clone())]);
        let buffer = make_row_group_buffer(vec![col], RowSelection::All);

        let pages = run_unary(Indexer::<false> {}, vec![buffer]);

        assert_eq!(pages.len(), 1);
        let page = &pages[0];
        assert_eq!(page.column_idx, 0);
        assert_eq!(page.page_idx, 0);
        assert_eq!(page.header.r#type, PageType::DATA_PAGE);
        assert_eq!(page.header.data_page_num_values(), 10);
        let data: Vec<u8> = page.data.iter().flat_map(|b| b.to_vec()).collect();
        assert_eq!(data, payload);
        assert!(page.filter_mask.is_none());
    }

    /// Three data pages → all 3 emitted with correct page_idx and payload.
    /// Note: .pop() reverses order within a column, so pages come out last-first.
    #[test]
    fn test_multiple_data_pages() {
        let payloads: Vec<Vec<u8>> = vec![vec![10, 11], vec![20, 21, 22], vec![30]];
        let pages: Vec<_> = payloads
            .iter()
            .map(|p| (data_page_header(5, p.len() as i32), p.clone()))
            .collect();
        let col = make_column_buffer(&pages);
        let buffer = make_row_group_buffer(vec![col], RowSelection::All);

        let pages = run_unary(Indexer::<false> {}, vec![buffer]);

        assert_eq!(pages.len(), 3);
        let mut page_indices: Vec<usize> = pages.iter().map(|p| p.page_idx).collect();
        page_indices.sort();
        assert_eq!(page_indices, vec![0, 1, 2]);
        for page in &pages {
            assert_eq!(page.header.r#type, PageType::DATA_PAGE);
            let data: Vec<u8> = page.data.iter().flat_map(|b| b.to_vec()).collect();
            assert_eq!(data, payloads[page.page_idx]);
        }
    }

    #[test]
    fn fifo_sends_the_dictionary_then_data_pages_in_file_order() {
        let column = make_column_buffer(&[
            (dict_page_header(2, 1), vec![1]),
            (data_page_header(5, 1), vec![2]),
            (data_page_header(5, 1), vec![3]),
        ]);
        let buffer = make_row_group_buffer(vec![column], RowSelection::All);

        let pages = run_unary(Indexer::<true>::default(), vec![buffer]);

        assert_eq!(pages.len(), 3);
        assert_eq!(pages[0].header.r#type, PageType::DICTIONARY_PAGE);
        assert_eq!([pages[1].page_idx, pages[2].page_idx], [0, 1]);
    }

    /// Dict page + 2 data pages → dict page sent last (LIFO: received first).
    #[test]
    fn test_dict_pages_sent_last() {
        let dict_payload = vec![0xDD];
        let data_payload_0 = vec![0xA0];
        let data_payload_1 = vec![0xA1];
        let col = make_column_buffer(&[
            (dict_page_header(3, dict_payload.len() as i32), dict_payload),
            (
                data_page_header(10, data_payload_0.len() as i32),
                data_payload_0,
            ),
            (
                data_page_header(10, data_payload_1.len() as i32),
                data_payload_1,
            ),
        ]);
        let buffer = make_row_group_buffer(vec![col], RowSelection::All);

        let pages = run_unary(Indexer::<false> {}, vec![buffer]);

        assert_eq!(pages.len(), 3);
        assert_eq!(pages[0].header.r#type, PageType::DATA_PAGE);
        assert_eq!(pages[1].header.r#type, PageType::DATA_PAGE);
        assert_eq!(pages[2].header.r#type, PageType::DICTIONARY_PAGE);
    }

    /// Two columns, each with 1 data page → pages interleaved by column.
    #[test]
    fn test_two_columns_interleaved() {
        let col_a = make_column_buffer(&[(data_page_header(100, 2), vec![0xAA, 0xAA])]);
        let col_b = make_column_buffer(&[(data_page_header(100, 2), vec![0xBB, 0xBB])]);
        let buffer = make_row_group_buffer(vec![col_a, col_b], RowSelection::All);

        let pages = run_unary(Indexer::<false> {}, vec![buffer]);

        assert_eq!(pages.len(), 2);
        let col_ids: Vec<usize> = pages.iter().map(|p| p.column_idx).collect();
        assert!(col_ids.contains(&0));
        assert!(col_ids.contains(&1));
    }

    /// Two columns with unequal pages: col A has 2 pages (50 rows each), col B has 1 page
    /// (100 rows). Min-rows-emitted interleaving: A(50), B(100), A(50).
    #[test]
    fn test_interleave_unequal_pages() {
        let col_a = make_column_buffer(&[
            (data_page_header(50, 1), vec![0xA0]),
            (data_page_header(50, 1), vec![0xA1]),
        ]);
        let col_b = make_column_buffer(&[(data_page_header(100, 1), vec![0xB0])]);
        let buffer = make_row_group_buffer(vec![col_a, col_b], RowSelection::All);

        let pages = run_unary(Indexer::<false> {}, vec![buffer]);

        assert_eq!(pages.len(), 3);
        let col_ids: Vec<usize> = pages.iter().map(|p| p.column_idx).collect();
        assert_eq!(col_ids, vec![0, 1, 0]);
    }

    /// With an index selection, data pages get a FilterMask; dict pages don't.
    #[test]
    fn test_filter_mask_on_data_pages_only() {
        let col = make_column_buffer(&[
            (dict_page_header(3, 1), vec![0xDD]),
            (data_page_header(10, 1), vec![0xAA]),
        ]);
        let buffer = make_row_group_buffer(vec![col], RowSelection::Indices(vec![2, 5].into()));

        let pages = run_unary(Indexer::<false> {}, vec![buffer]);

        assert_eq!(pages.len(), 2);
        let data_page = pages
            .iter()
            .find(|p| p.header.r#type == PageType::DATA_PAGE)
            .unwrap();
        let dict_page = pages
            .iter()
            .find(|p| p.header.r#type == PageType::DICTIONARY_PAGE)
            .unwrap();
        assert!(data_page.filter_mask.is_some());
        assert_eq!(data_page.filter_mask.as_ref().unwrap().rows(), 2);
        assert!(dict_page.filter_mask.is_none());
    }

    #[test]
    fn test_no_filter_mask_without_indices() {
        let col = make_column_buffer(&[(data_page_header(10, 2), vec![0xAA, 0xBB])]);
        let buffer = make_row_group_buffer(vec![col], RowSelection::All);

        let pages = run_unary(Indexer::<false> {}, vec![buffer]);

        assert_eq!(pages.len(), 1);
        assert!(pages[0].filter_mask.is_none());
    }

    #[test]
    fn test_dict_does_not_increment_page_idx() {
        let col = make_column_buffer(&[
            (dict_page_header(3, 1), vec![0xDD]),
            (data_page_header(5, 1), vec![0xA0]),
            (data_page_header(5, 1), vec![0xA1]),
        ]);
        let buffer = make_row_group_buffer(vec![col], RowSelection::All);

        let pages = run_unary(Indexer::<false> {}, vec![buffer]);

        let mut data_page_indices: Vec<usize> = pages
            .iter()
            .filter(|p| p.header.r#type == PageType::DATA_PAGE)
            .map(|p| p.page_idx)
            .collect();
        data_page_indices.sort();
        assert_eq!(data_page_indices, vec![0, 1]);
    }

    /// A `Decompressed` part (a decompressed-cache hit) becomes a `CompressedPage`
    /// with no parsing: its bytes flow through as `decompressed`, not `data`.
    #[test]
    fn test_decompressed_part_skips_parsing() {
        let header = data_page_header(7, 0);
        let data = vec![Bytes::from(vec![9u8, 9, 9])];
        let col = vec![CachedColumnChunk::Decompressed {
            offset: 42,
            span: 20,
            header: Box::new(header),
            data: data.clone(),
        }];
        let buffer = make_row_group_buffer(vec![col], RowSelection::All);

        let pages = run_unary(Indexer::<false> {}, vec![buffer]);

        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].file_offset, 42);
        assert_eq!(pages[0].span, 20);
        assert!(pages[0].data.is_empty());
        assert_eq!(pages[0].decompressed, Some(data));
    }

    /// `page_idx` and filter-mask row offsets stay continuous across a
    /// `Compressed` part followed by a `Decompressed` one in the same column.
    #[test]
    fn test_cursor_continuous_across_mixed_parts() {
        let payload = vec![0xA0];
        let mut parts =
            make_column_buffer(&[(data_page_header(10, payload.len() as i32), payload)]);
        parts.push(CachedColumnChunk::Decompressed {
            offset: 1000,
            span: 5,
            header: Box::new(data_page_header(10, 0)),
            data: vec![Bytes::from(vec![1u8])],
        });
        let buffer = make_row_group_buffer(vec![parts], RowSelection::Indices(vec![15].into()));

        let pages = run_unary(Indexer::<false> {}, vec![buffer]);

        assert_eq!(pages.len(), 2);
        let mut by_idx: Vec<_> = pages.iter().collect();
        by_idx.sort_by_key(|p| p.page_idx);
        assert_eq!(by_idx[0].page_idx, 0);
        assert_eq!(by_idx[1].page_idx, 1);
        // Row 15 falls in the second page's [10, 20) range, not the first's [0, 10).
        assert!(by_idx[0].filter_mask.as_ref().unwrap().all_false());
        assert_eq!(by_idx[1].filter_mask.as_ref().unwrap().rows(), 1);
    }
}
