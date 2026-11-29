//! Cuts each row group's rows into [`DecodeRange`]s as its pages arrive.
//!
//! One cutter runs on every worker, fed the decompressed pages of the row
//! groups that worker claimed. It collects them in a [`CollectedPages`],
//! and as soon as every column has the pages covering the next range,
//! emits that range as a job carrying those pages for the decoders. The
//! jobs go out in row order, so the worker's own decoder follows the row
//! group as one stream while idle peers take the ranges it has not
//! reached.

pub(crate) mod collected_pages;
pub(crate) mod row_group_pages;
pub use row_group_pages::DecodeRange;

use crate::reading::decoding::{ScanEqualityPredicate, WorkerAllocator};
use crate::types::metadata::ReadKey;
use crate::types::page::DecompressedPage;
use crate::types::projection::Projection;
use collected_pages::CollectedPages;
use dispatch::BuildContext;
use dispatch::{Built, BuiltUnary};
use dispatch::{Sender, Unary, UnaryFactory};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

/// Factory for creating [`RangeCutter`] instances, one per worker thread.
pub struct RangeCutterFactory {
    /// Which columns are decoded, of a row group whose read names no
    /// column of its own.
    pub projection: Projection,
    /// Pushed-down equality predicates for dictionary pruning (may be empty).
    pub eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    /// The scan's claimed-but-not-yet-decoded row-group count, shared with
    /// the row-group injector, which throttles the speculative claims of an
    /// unarmed Top-N scan against it. A row group counts until its last
    /// range is decoded, on whichever worker; one that is pruned or empty
    /// is released here.
    pub outstanding_row_groups: Arc<AtomicUsize>,
    /// The worker's allocator for the dictionaries it builds.
    pub allocator: Arc<WorkerAllocator>,
}

impl UnaryFactory<DecompressedPage, DecodeRange> for RangeCutterFactory {
    type Unary = RangeCutter;

    fn build_unary(self, _context: &mut BuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(RangeCutter::new(
            self.projection,
            self.eq_predicates,
            self.outstanding_row_groups,
            self.allocator,
        ))
    }
}

/// Collects the pages of this worker's row groups and emits their
/// [`DecodeRange`]s, each of a fixed number of rows.
pub struct RangeCutter {
    collected_pages: CollectedPages,
}

impl RangeCutter {
    pub fn new(
        projection: Projection,
        eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
        outstanding_row_groups: Arc<AtomicUsize>,
        allocator: Arc<WorkerAllocator>,
    ) -> Self {
        Self {
            collected_pages: CollectedPages::for_scan(
                projection,
                eq_predicates,
                outstanding_row_groups,
                allocator,
            ),
        }
    }

    /// Emits the ranges that became ready, closing the row group after its
    /// last one.
    fn emit_ready_ranges(
        &mut self,
        read_key: ReadKey,
        sender: &mut dyn Sender<DecodeRange>,
    ) -> dispatch::UnaryResult<()> {
        let pages = self.collected_pages.pages_of(read_key);
        for index in pages.count_cut_ranges()..pages.ready_ranges() {
            sender.send(pages.cut_range(index))?;
        }
        if pages.count_cut_ranges() == pages.range_count() {
            self.collected_pages.close(read_key);
        }
        Ok(())
    }
}

impl Unary<DecompressedPage, DecodeRange> for RangeCutter {
    fn consume(
        &mut self,
        page: DecompressedPage,
        output: &mut dyn Sender<DecodeRange>,
        _io: &mut dispatch::OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        match self.collected_pages.collect_page(page)? {
            Some(read_key) => self.emit_ready_ranges(read_key, output),
            None => Ok(()),
        }
    }

    fn finish(&mut self, _output: &mut dyn Sender<DecodeRange>) -> dispatch::UnaryResult<bool> {
        Ok(!self.collected_pages.has_open_reads())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reading::decoding::tests::{
        cut, encode_i32s, i32_schema, make_data_page, make_rle_data_page, make_test_table,
        new_cutter, row_number_pages,
    };
    use crate::thrift::headers::PageHeader;
    use crate::types::metadata::{
        ColumnChunkMeta, QueryRowGroupMetadata, RowGroupMetadata, RowSelection,
    };
    use crate::types::page::DecompressedPageType;
    use crate::types::table::ParquetTable;
    use arrow_array::{ArrayRef, Int32Array, Scalar};
    use bytes::Bytes;
    use dispatch::memory::init_test_free_pool;
    use dispatch::test_utils::{feed_unary, run_unary_to_completion};
    use std::sync::atomic::Ordering;

    /// A table over one dictionary encoded `Int32` column.
    fn i32_dictionary_table(num_rows: i64) -> Arc<ParquetTable> {
        let file = dispatch::io::LocalFile::new(std::fs::File::open("/dev/null").unwrap()).unwrap();
        Arc::new(ParquetTable::new(vec![Arc::new(RowGroupMetadata {
            open_file: dispatch::io::OpenFile::Local(file),
            schema: i32_schema(&["a"]),
            columns: vec![ColumnChunkMeta {
                codec: crate::thrift::general::CompressionCodec::SNAPPY,
                dictionary_page_offset: Some(0),
                data_page_offset: 0,
                total_compressed_size: 0,
                total_uncompressed_size: 0,
                max_def_level: 0,
                physical_type: 0,
                fixed_len_byte_width: None,
                data_pages_all_dictionary: true,
                absent: false,
            }],
            statistics: Arc::default(),
            num_rows,
            file_row_offset: 0,
            deleted_rows: None,
            file_row_group_idx: 0,
            live_decompressed_pages: Arc::new(AtomicUsize::new(0)),
        })]))
    }

    fn i32_dict_page(metadata: QueryRowGroupMetadata, entries: &[i32]) -> DecompressedPage {
        let header = PageHeader::for_dict_page(entries.len() as i32);
        DecompressedPage {
            cache_key: None,
            worker_id: 0,
            query_row_group_metadata: metadata,
            column_idx: 0,
            idx: 0,
            first_row: 0,
            data: DecompressedPageType::Dict {
                header: header.dictionary_page_header.unwrap(),
                data: vec![Bytes::from(encode_i32s(entries))],
            },
        }
    }

    fn i32_eq_predicate(value: i32) -> ScanEqualityPredicate {
        ScanEqualityPredicate {
            column_idx: 0,
            path: Vec::new(),
            value: Scalar::new(Arc::new(Int32Array::from(vec![value])) as ArrayRef),
        }
    }

    fn range_starts(ranges: &[DecodeRange]) -> Vec<u32> {
        ranges.iter().map(|range| range.rows().start).collect()
    }

    #[test]
    fn a_row_group_is_cut_into_ranges_in_row_order() {
        init_test_free_pool(4);
        let table = make_test_table(i32_schema(&["a"]), 40_000);
        let metadata = QueryRowGroupMetadata::new(&table, 0, RowSelection::All);

        let ranges = cut(&table, row_number_pages(&metadata, 40_000, 20_000));

        assert_eq!(range_starts(&ranges), vec![0, 16_384, 32_768]);
        assert_eq!(ranges[2].rows(), 32_768..40_000);
    }

    /// The second page arrives first: no range is ready until the first
    /// page fills the gap, then every range is.
    #[test]
    fn a_range_waits_for_the_pages_before_it() {
        init_test_free_pool(4);
        let table = make_test_table(i32_schema(&["a"]), 40_000);
        let metadata = QueryRowGroupMetadata::new(&table, 0, RowSelection::All);
        let mut pages = row_number_pages(&metadata, 40_000, 20_000);
        let first_page = pages.remove(0);
        let mut cutter = new_cutter(&table, Vec::new());

        let before = feed_unary(&mut cutter, pages);
        let ranges = feed_unary(&mut cutter, vec![first_page]);

        assert!(before.is_empty());
        assert_eq!(range_starts(&ranges), vec![0, 16_384, 32_768]);
    }

    #[test]
    fn a_range_waits_for_every_column() {
        init_test_free_pool(4);
        let table = make_test_table(i32_schema(&["a", "b"]), 3);
        let metadata = QueryRowGroupMetadata::new(&table, 0, RowSelection::All);
        let page_a = make_data_page(metadata.clone(), 0, encode_i32s(&[10, 20, 30]), 3, 0, 0);
        let page_b = make_data_page(metadata, 1, encode_i32s(&[40, 50, 60]), 3, 0, 0);
        let mut cutter = new_cutter(&table, Vec::new());

        let after_one = feed_unary(&mut cutter, vec![page_a]);
        let after_both = feed_unary(&mut cutter, vec![page_b]);

        assert!(after_one.is_empty());
        assert_eq!(after_both.len(), 1);
    }

    #[test]
    fn a_page_arriving_after_the_last_range_is_dropped() {
        init_test_free_pool(4);
        let table = make_test_table(i32_schema(&["a"]), 3);
        let metadata = QueryRowGroupMetadata::new(&table, 0, RowSelection::All);
        let page = make_data_page(metadata.clone(), 0, encode_i32s(&[10, 20, 30]), 3, 0, 0);
        let late_page = make_data_page(metadata, 0, encode_i32s(&[99]), 1, 1, 3);

        let ranges = cut(&table, vec![page, late_page]);

        assert_eq!(ranges.len(), 1);
    }

    /// The scan's outstanding count is released once the row group's last
    /// range is decoded.
    #[test]
    fn the_outstanding_count_is_released_after_the_last_range_is_decoded() {
        init_test_free_pool(4);
        let table = make_test_table(i32_schema(&["a"]), 3);
        let metadata = QueryRowGroupMetadata::new(&table, 0, RowSelection::All);
        let page = make_data_page(metadata, 0, encode_i32s(&[10, 20, 30]), 3, 0, 0);
        let outstanding = Arc::new(AtomicUsize::new(1));
        let cutter = RangeCutter::new(
            Projection::all_from_schema(table.schema()),
            Arc::new(Vec::new()),
            outstanding.clone(),
            Arc::new(WorkerAllocator::new()),
        );

        let mut ranges = run_unary_to_completion(cutter, vec![page]);

        let before_decode = outstanding.load(Ordering::Relaxed);
        ranges.remove(0).decoded();
        assert_eq!((before_decode, outstanding.load(Ordering::Relaxed)), (1, 0));
    }

    /// A dictionary that excludes the pushed-down constant prunes the row
    /// group as soon as it arrives, and no range is emitted.
    #[test]
    fn a_dictionary_excluding_the_constant_prunes_the_row_group() {
        init_test_free_pool(4);
        let table = i32_dictionary_table(3);
        let metadata = QueryRowGroupMetadata::new(&table, 0, RowSelection::All);
        let dict = i32_dict_page(metadata.clone(), &[10, 20]);
        let cutter = RangeCutter::new(
            Projection::all_from_schema(table.schema()),
            Arc::new(vec![i32_eq_predicate(5)]),
            Arc::new(AtomicUsize::new(1)),
            Arc::new(WorkerAllocator::new()),
        );

        let ranges = run_unary_to_completion(cutter, vec![dict]);

        assert!(ranges.is_empty());
        assert!(metadata.is_pruned());
    }

    /// The footer records no dictionary page, yet the chunk has one and a
    /// data page indexing it overtakes it: the range waits for the
    /// dictionary and carries it.
    #[test]
    fn a_range_waits_for_a_dictionary_the_footer_does_not_record() {
        init_test_free_pool(4);
        let table = make_test_table(i32_schema(&["a"]), 3);
        let metadata = QueryRowGroupMetadata::new(&table, 0, RowSelection::All);
        let page = make_rle_data_page(metadata.clone(), 0, &[1, 0, 1], 0);
        let dict = i32_dict_page(metadata, &[10, 20]);
        let mut cutter = new_cutter(&table, Vec::new());

        let before = feed_unary(&mut cutter, vec![page]);
        let ranges = feed_unary(&mut cutter, vec![dict]);

        assert!(before.is_empty());
        assert_eq!(ranges.len(), 1);
        assert!(ranges[0].column(0).dictionary.is_some());
    }
}
