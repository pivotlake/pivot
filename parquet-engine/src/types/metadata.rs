//! Metadata types that describe Parquet row groups and their column chunks.
//!
//! These structs sit between the raw Parquet file metadata and the rest of the
//! query engine. [`RowGroupMetadata`] captures the static, file-level
//! information for a single row group (offsets, sizes, schema), while
//! [`QueryRowGroupMetadata`] augments it with per-query state such as the set
//! of row indices that survived predicate filtering. [`ColumnChunkMeta`] holds
//! the byte-level layout of an individual column chunk needed by the
//! decompressor to locate pages on disk.

use crate::thrift::general::CompressionCodec;
use crate::types::leaves::{plan_leaves, resolve_output_reads};
use crate::types::page_locations::{LeafPages, PageLocation};
use crate::types::table::ParquetTable;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, ArrowNativeTypeOp, Scalar, downcast_primitive_array};
use arrow_schema::{DataType, SchemaRef};
use dispatch::Projection;
use dispatch::io::OpenFile;
use roaring::RoaringTreemap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// One entry per leaf in column-chunk order, shared by every row group in the
/// file. Each leaf holds one bound array indexed by file-local row-group index.
pub(crate) type FileStatistics = Vec<Option<FileLeafStatistics>>;

/// One leaf column's statistics across a file's row groups. Every field is
/// indexed by file-local row group position.
pub(crate) struct FileLeafStatistics {
    /// Lower bounds, one element per row group, null where a row group recorded
    /// none. `None` when the leaf's Arrow type has no decodable bound, which
    /// simply leaves it out of range pruning.
    pub(crate) min: Option<ArrayRef>,
    /// Upper bounds, on the same terms as `min`.
    pub(crate) max: Option<ArrayRef>,
    /// Whether each row group's lower bound is a value the row group really
    /// holds, rather than only a bound below every value.
    pub(crate) min_is_exact: Vec<bool>,
    /// Whether each row group's upper bound is exact, on the same terms.
    pub(crate) max_is_exact: Vec<bool>,
    pub(crate) null_counts: Vec<Option<i64>>,
    pub(crate) distinct_counts: Vec<Option<i64>>,
}

/// One row group's view of its file's statistics for a single leaf. Bounds come
/// out as single-value [`Scalar<ArrayRef>`], the shape the planner uses for SQL
/// constants, so a pushdown predicate compares a query constant against them
/// without further conversion.
pub struct ColumnStatistics<'a> {
    row_group: usize,
    min: Option<&'a ArrayRef>,
    max: Option<&'a ArrayRef>,
    min_is_exact: bool,
    max_is_exact: bool,
    pub null_count: Option<i64>,
    pub distinct_count: Option<i64>,
}

impl<'a> ColumnStatistics<'a> {
    /// This row group's lower bound, or `None` where the writer recorded none
    /// (an all-null column, or statistics omitted). A present bound is valid but
    /// may be conservative rather than the true extremum.
    pub fn min(&self) -> Option<Scalar<ArrayRef>> {
        self.bound(self.min)
    }

    /// This row group's upper bound, on the same terms as [`Self::min`].
    pub fn max(&self) -> Option<Scalar<ArrayRef>> {
        self.bound(self.max)
    }

    /// This row group's smallest value, or `None` where the lower bound is
    /// missing or only bounds the values from below.
    pub fn exact_min(&self) -> Option<Scalar<ArrayRef>> {
        self.min().filter(|_| self.min_is_exact)
    }

    /// This row group's largest value, on the same terms as [`Self::exact_min`].
    pub fn exact_max(&self) -> Option<Scalar<ArrayRef>> {
        self.max().filter(|_| self.max_is_exact)
    }

    /// How this row group's lower and upper bound each order against
    /// `constant`, a single value. The bounds are read in place from the file's
    /// columns of bounds. `None` where a bound is missing, the constant is null,
    /// or the bounds are not fixed-width values, strings or binary values of the
    /// constant's type.
    pub fn order_bounds_against(
        &self,
        constant: &dyn Array,
    ) -> Option<(std::cmp::Ordering, std::cmp::Ordering)> {
        if constant.is_null(0) {
            return None;
        }
        Some((
            self.order_bound_against(self.min?.as_ref(), constant)?,
            self.order_bound_against(self.max?.as_ref(), constant)?,
        ))
    }

    /// How this row group's value in a leaf's column of bounds orders against
    /// `constant`.
    fn order_bound_against(
        &self,
        bounds: &dyn Array,
        constant: &dyn Array,
    ) -> Option<std::cmp::Ordering> {
        if bounds.is_null(self.row_group) || bounds.data_type() != constant.data_type() {
            return None;
        }
        downcast_primitive_array!(
            (bounds, constant) => {
                Some(bounds.value(self.row_group).compare(constant.value(0)))
            }
            // Strings and binary values order by their bytes.
            (DataType::Utf8View, DataType::Utf8View) => Some(
                bounds.as_string_view().value(self.row_group).as_bytes()
                    .cmp(constant.as_string_view().value(0).as_bytes()),
            ),
            (DataType::Utf8, DataType::Utf8) => Some(
                bounds.as_string::<i32>().value(self.row_group).as_bytes()
                    .cmp(constant.as_string::<i32>().value(0).as_bytes()),
            ),
            (DataType::BinaryView, DataType::BinaryView) => Some(
                bounds.as_binary_view().value(self.row_group)
                    .cmp(constant.as_binary_view().value(0)),
            ),
            (DataType::Binary, DataType::Binary) => Some(
                bounds.as_binary::<i32>().value(self.row_group)
                    .cmp(constant.as_binary::<i32>().value(0)),
            ),
            _ => None
        )
    }

    /// Slice this row group's own value out of a leaf's column of bounds.
    fn bound(&self, column: Option<&'a ArrayRef>) -> Option<Scalar<ArrayRef>> {
        let column = column?;
        (!column.is_null(self.row_group)).then(|| Scalar::new(column.slice(self.row_group, 1)))
    }
}

/// Byte-level layout of a single column chunk within a row group.
///
/// Used by the decompressor to seek directly to the dictionary and data pages
/// on disk without re-parsing Parquet footer metadata at read time.
#[derive(Clone)]
pub struct ColumnChunkMeta {
    /// Compression codec of every page in this chunk, from the footer. Whether
    /// the engine can decompress it is checked when a page is actually read,
    /// so a chunk in an unsupported codec is fine as long as row-group pruning
    /// or the projection keeps its pages from being decoded.
    pub codec: CompressionCodec,
    /// Offset of the dictionary page, if the column uses dictionary encoding.
    pub dictionary_page_offset: Option<i64>,
    /// Offset of the first data page.
    pub data_page_offset: i64,
    /// Total size of all compressed pages in this column chunk (bytes).
    pub total_compressed_size: i64,
    /// What those pages hold decoded (bytes), before compression.
    pub total_uncompressed_size: i64,
    /// Maximum definition level for this column (indicates nesting / nullability depth).
    pub max_def_level: i16,
    /// The chunk's Parquet physical type id, disambiguating storages that
    /// share an arrow type (e.g. a decimal chunk may be INT32, INT64, or
    /// FIXED_LEN_BYTE_ARRAY).
    pub physical_type: i32,
    /// The schema's `type_length` for a FIXED_LEN_BYTE_ARRAY leaf: the byte
    /// width of each value.
    pub fixed_len_byte_width: Option<i32>,
    /// True when this chunk has a dictionary page and every one of its data
    /// pages is dictionary-encoded (per the footer's `encoding_stats`). Only
    /// then is it sound to prune the whole row group when the dictionary does
    /// not contain a pushed-down equality constant — otherwise a non-dictionary
    /// data page could hold a matching value absent from the dictionary.
    pub data_pages_all_dictionary: bool,
    /// True for a leaf the file has no chunk for: a declared column the file
    /// predates (see [`ColumnResolution::ByFieldId`]). Nothing is read for it;
    /// every row decodes as NULL.
    ///
    /// [`ColumnResolution::ByFieldId`]: crate::ColumnResolution::ByFieldId
    pub absent: bool,
    /// Which of the file's page locations are this chunk's data pages (see
    /// [`RowGroupMetadata::list_pages`]). Empty when the file has no offset
    /// index for the chunk.
    pub pages: Range<u32>,
}

impl ColumnChunkMeta {
    /// The chunk of a leaf the file has no chunk for. Its layout fields are
    /// placeholders: no reader dereferences them, because the leaf is never
    /// fetched. `max_def_level` is one, the level of an optional leaf, since an
    /// absent column is nullable by construction.
    pub fn absent() -> Self {
        Self {
            codec: CompressionCodec::UNCOMPRESSED,
            dictionary_page_offset: None,
            data_page_offset: 0,
            total_compressed_size: 0,
            total_uncompressed_size: 0,
            max_def_level: 1,
            physical_type: 0,
            fixed_len_byte_width: None,
            data_pages_all_dictionary: false,
            absent: true,
            pages: 0..0,
        }
    }
}

/// Static, file-level metadata for a single Parquet row group.
///
/// One instance exists per row group across all files that make up a
/// [`ParquetTable`]. It is cheaply shared (`Arc`) because multiple concurrent
/// queries may reference the same row group.
#[derive(Clone)]
pub struct RowGroupMetadata {
    /// The open file holding this row group's bytes (local file or remote
    /// object) — what the fetcher reads from and the compressed cache keys on.
    pub open_file: OpenFile,
    /// Arrow schema describing the columns in this row group.
    pub schema: SchemaRef,
    /// Per-column-chunk byte layout (offsets and sizes).
    pub columns: Vec<ColumnChunkMeta>,
    /// The whole file's statistics, shared by every row group in it and read at
    /// this row group's `file_row_group_idx`.
    pub(crate) statistics: Arc<FileStatistics>,
    /// The data pages of every column chunk of the file, as its offset
    /// indexes list them, shared by every row group in it. Each chunk's
    /// `pages` says which are its own.
    pub(crate) page_locations: Arc<[PageLocation]>,
    /// Total number of rows in this row group, deleted ones included.
    pub num_rows: i64,
    /// The position in the file of this row group's first row: how many rows
    /// the row groups before it hold.
    pub file_row_offset: u64,
    /// The rows a table format's row-level deletes removed from the file, by
    /// position in the file, shared as decoded by every row group of the
    /// file that may hold any; `None` for a row group holding none. The file
    /// still holds them: the scan decodes them and drops them before a batch
    /// leaves the decoder, and a count or bound read from the footer
    /// discounts them.
    pub deleted_rows: Option<Arc<RoaringTreemap>>,
    /// Index of this row group within its Parquet file. Note that this should
    /// not be conflated with the row group's *global* index, which is simply
    /// its position in the table's flat `row_groups` list.
    pub file_row_group_idx: usize,
    /// How many of this row group's pages are currently resident in the
    /// decompressed cache. The cache itself maintains it (a clone rides on every
    /// cached page, incremented on insert and decremented when the page leaves);
    /// the scan feed reads it to hand out cache-covered row groups first, so a
    /// repeated scan consumes what's already decompressed before its own churn
    /// can evict it.
    pub live_decompressed_pages: Arc<AtomicUsize>,
}

impl RowGroupMetadata {
    /// The data pages of the column chunk of `leaf`, in file order: where
    /// each is in the file and which row of the row group it starts at.
    /// Empty when the file has no offset index for the chunk, and for a
    /// leaf the file has no chunk for.
    pub fn list_pages(&self, leaf: usize) -> &[PageLocation] {
        let pages = &self.columns[leaf].pages;
        &self.page_locations[pages.start as usize..pages.end as usize]
    }

    /// How a scan's custom stats name this row group in a query's live
    /// stats: where its file is (see
    /// [`OpenFile::location`](dispatch::io::OpenFile::location)) and its
    /// index within that file.
    pub fn describe_for_live_stats(&self) -> serde_json::Value {
        serde_json::json!({
            "file": self.open_file.location(),
            "row_group": self.file_row_group_idx,
        })
    }

    /// How many of this row group's rows a scan returns: those not deleted.
    pub fn live_rows(&self) -> i64 {
        self.num_rows - self.count_deleted_in(0..self.num_rows as u32) as i64
    }

    /// This row group's rows as positions in the file.
    pub fn file_positions(&self) -> Range<u64> {
        self.file_row_offset..self.file_row_offset + self.num_rows as u64
    }

    /// How many of this row group's `rows` are deleted.
    pub fn count_deleted_in(&self, rows: Range<u32>) -> u64 {
        self.deleted_rows.as_ref().map_or(0, |deleted| {
            deleted.range_cardinality(self.file_positions_of(rows))
        })
    }

    /// The deleted rows among this row group's `rows`, ascending. The treemap
    /// keeps a 32-bit bitmap per block of `1 << 32` positions, so the rows
    /// are walked block by block.
    pub fn deleted_rows_in(&self, rows: Range<u32>) -> impl Iterator<Item = u32> + '_ {
        const BLOCK: u64 = 1 << 32;
        let file_row_offset = self.file_row_offset;
        let positions = self.file_positions_of(rows);
        let (start, end) = (positions.start, positions.end);
        self.deleted_rows
            .iter()
            .flat_map(|deleted| deleted.bitmaps())
            .map(|(block, bitmap)| (block as u64 * BLOCK, bitmap))
            .filter(move |(block, _)| *block < end && block + BLOCK > start)
            .flat_map(move |(block, bitmap)| {
                let first = start.max(block) - block;
                let last = end.min(block + BLOCK) - 1 - block;
                bitmap
                    .range(first as u32..=last as u32)
                    .map(move |position| (block + position as u64 - file_row_offset) as u32)
            })
    }

    /// Whether this row group's `row` is deleted.
    pub fn is_deleted(&self, row: u32) -> bool {
        debug_assert!((row as i64) < self.num_rows);
        self.deleted_rows
            .as_ref()
            .is_some_and(|deleted| deleted.contains(self.file_row_offset + row as u64))
    }

    /// This row group's `rows` as positions in the file.
    fn file_positions_of(&self, rows: Range<u32>) -> Range<u64> {
        debug_assert!(rows.end as i64 <= self.num_rows);
        self.file_row_offset + rows.start as u64..self.file_row_offset + rows.end as u64
    }

    /// This row group's statistics for the top-level column `column`, if the
    /// file recorded any for it. Chunks are per leaf, so the column is resolved
    /// to its first leaf. Callers that need a nested field's statistics resolve
    /// that field to its own leaf instead.
    pub fn column_statistics(&self, column: usize) -> Option<ColumnStatistics<'_>> {
        self.leaf_statistics(super::leaves::first_leaf(self.schema.fields(), column))
    }

    /// Whether the top-level column `column` can hold a NULL in this row group.
    /// A `REQUIRED` column cannot; an `OPTIONAL` one (writers like DuckDB mark
    /// every column `OPTIONAL` even when no value is ever NULL) is refined by
    /// the chunk's `null_count` statistic when the schema is flat enough to map
    /// fields to leaves. Nested fields (a shredded variant) span several leaves,
    /// so the field-to-chunk mapping does not hold and the answer stays
    /// conservative.
    pub fn column_may_hold_nulls(&self, column: usize) -> bool {
        if !self.schema.field(column).is_nullable() {
            return false;
        }
        if self.columns.len() != self.schema.fields().len() {
            return true;
        }
        self.leaf_statistics(column)
            .and_then(|stats| stats.null_count)
            .is_none_or(|null_count| null_count > 0)
    }

    /// This row group's statistics for the chunk at `leaf`, a raw column-chunk
    /// index. For pruning by a leaf that isn't a column's first (a shredded
    /// variant path's typed leaf); resolve the index against this row group's
    /// own schema, since leaf positions differ per file.
    ///
    /// `None` means the file recorded nothing for that leaf in any of its row
    /// groups. A leaf the file records elsewhere but not here comes back with
    /// every field empty, which reads the same to every caller.
    pub fn leaf_statistics(&self, leaf: usize) -> Option<ColumnStatistics<'_>> {
        let leaf = self.statistics.get(leaf)?.as_ref()?;
        Some(ColumnStatistics {
            row_group: self.file_row_group_idx,
            min: leaf.min.as_ref(),
            max: leaf.max.as_ref(),
            min_is_exact: leaf.min_is_exact[self.file_row_group_idx],
            max_is_exact: leaf.max_is_exact[self.file_row_group_idx],
            null_count: leaf.null_counts[self.file_row_group_idx],
            distinct_count: leaf.distinct_counts[self.file_row_group_idx],
        })
    }
}

/// Which rows of a row group are read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowSelection {
    /// Every row of the row group.
    All,
    /// Contiguous input positions within the row group, excluding the end.
    Range(Range<u32>),
    /// The sorted row indices that survived predicate evaluation, shared
    /// by every page and range of the row group.
    Indices(Arc<[u32]>),
}

/// One allocation per read, shared by its pages and decode ranges.
/// A second read of the same row group gets independent state.
#[derive(Default)]
struct ReadRequest {
    /// A dictionary ruled out the request, so decompression can stop.
    pruned: AtomicBool,
    /// The cutter has emitted the last range or pruned the request.
    closed: AtomicBool,
}

/// How many times a [`DecodeGate`] has opened further, over all gates. Whoever
/// holds reads back for their gates looks at them again only when this has
/// moved, instead of asking every gate on every turn.
static DECODE_GATE_OPENINGS: AtomicUsize = AtomicUsize::new(0);

/// Record that a [`DecodeGate`] now allows more rows than before. Call it
/// after the gate's own state is updated, and before waking the workers.
pub(crate) fn note_decode_gate_opened() {
    DECODE_GATE_OPENINGS.fetch_add(1, Ordering::Release);
}

/// The count of gate openings so far (see [`note_decode_gate_opened`]).
pub(crate) fn count_decode_gate_openings() -> usize {
    DECODE_GATE_OPENINGS.load(Ordering::Acquire)
}

/// Lets whoever takes a read's rows hold back the decoding of those it is
/// not ready for. The pages wait as they were read, which takes far less
/// memory than their decoded rows.
pub(crate) trait DecodeGate: Send + Sync {
    /// Where the rows that may be decoded now, together, from `first_row` of
    /// the read's row group on, end: a row after `first_row`, which may lie
    /// past the read's last row. `None` while `first_row` has to wait. Once
    /// a row is given an end, it keeps that end.
    fn find_end_of_rows_to_decode_from(&self, first_row: u32) -> Option<u32>;
}

/// Row-group metadata augmented with per-query filtering state.
///
/// Wraps a shared [`RowGroupMetadata`] and the [`RowSelection`] describing
/// which of the row group's rows are read through it.
#[derive(Clone)]
pub struct QueryRowGroupMetadata {
    /// The underlying static row-group metadata.
    pub row_group_metadata: Arc<RowGroupMetadata>,
    /// The rows read through this metadata.
    selection: RowSelection,
    /// The table columns read through this metadata.
    projection: Arc<Projection>,
    /// The row group's global index — its position in the table's flat
    /// `row_groups` list, which is how the materializer addresses it back.
    pub row_group_index: usize,
    /// Position in the producer's request queue when reads share a release order.
    /// Ordinary scans have no release order and ignore this field.
    pub(crate) request_number: usize,
    request: Arc<ReadRequest>,
    /// Holds back the decoding of this read's rows. `None` for a read whose
    /// rows are decoded as its pages arrive.
    decode_gate: Option<Arc<dyn DecodeGate>>,
}

impl QueryRowGroupMetadata {
    /// Metadata for reading the columns `projection` of the `selection` of
    /// row group `index`.
    pub fn new(
        table: &ParquetTable,
        index: usize,
        selection: RowSelection,
        projection: Arc<Projection>,
    ) -> Self {
        Self {
            row_group_metadata: table.row_groups[index].clone(),
            selection,
            projection,
            row_group_index: index,
            request_number: 0,
            request: Arc::default(),
            decode_gate: None,
        }
    }

    /// Have `gate` decide when this read's rows are decoded.
    pub(crate) fn gate_decoding(&mut self, gate: Arc<dyn DecodeGate>) {
        self.decode_gate = Some(gate);
    }

    /// Whether something holds back the decoding of this read's rows.
    pub(crate) fn waits_to_be_decoded(&self) -> bool {
        self.decode_gate.is_some()
    }

    /// Whether this read selects a small part of its row group's rows. A
    /// consumer that takes a row group's rows in order is through with such
    /// a read soon after it starts on it, while a read over most of the row
    /// group lasts as long as the row group does.
    pub(crate) fn selects_few_of_its_rows(&self) -> bool {
        match &self.selection {
            RowSelection::Range(rows) => (rows.len() as i64) * 8 < self.num_rows(),
            RowSelection::All | RowSelection::Indices(_) => false,
        }
    }

    /// Whether the first rows this read selects may be decoded now.
    pub(crate) fn allows_decoding_its_first_rows(&self) -> bool {
        let first_row = match &self.selection {
            RowSelection::Range(rows) => rows.start,
            RowSelection::All | RowSelection::Indices(_) => 0,
        };
        self.find_end_of_rows_to_decode_from(first_row).is_some()
    }

    /// Where the rows of this read that may be decoded now, together, from
    /// `first_row` on, end (see
    /// [`DecodeGate::find_end_of_rows_to_decode_from`]). Nothing holds back a
    /// read without a gate.
    pub(crate) fn find_end_of_rows_to_decode_from(&self, first_row: u32) -> Option<u32> {
        match &self.decode_gate {
            Some(gate) => gate.find_end_of_rows_to_decode_from(first_row),
            None => Some(u32::MAX),
        }
    }

    /// Identifies a read while it is alive. All clones share the allocation.
    /// The cutter and decoder each hold a clone for as long as they use the
    /// ID, so a reused address can never match an earlier read.
    pub(crate) fn request_id(&self) -> usize {
        Arc::as_ptr(&self.request).addr()
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.request.closed.load(Ordering::Relaxed)
    }

    pub(crate) fn mark_closed(&self) {
        self.request.closed.store(true, Ordering::Relaxed);
    }

    /// The rows read through this metadata.
    pub fn selection(&self) -> &RowSelection {
        &self.selection
    }

    /// The table columns read through this metadata.
    pub fn projection(&self) -> &Arc<Projection> {
        &self.projection
    }

    /// Whether this row group has been pruned (no row can match a pushed-down
    /// predicate), so its remaining pages need not be decompressed or decoded.
    pub fn is_pruned(&self) -> bool {
        self.request.pruned.load(Ordering::Relaxed)
    }

    /// Mark this row group pruned. Visible (best-effort) to every page sharing
    /// this metadata — in particular to the decompressor handling later pages.
    pub fn mark_pruned(&self) {
        self.request.pruned.store(true, Ordering::Relaxed);
    }

    /// Get the corresponding RowGroupMetadata from the table
    pub fn get_metadata(&self) -> &RowGroupMetadata {
        &self.row_group_metadata
    }

    pub fn num_rows(&self) -> i64 {
        self.row_group_metadata.num_rows
    }

    pub fn columns(&self) -> &[ColumnChunkMeta] {
        &self.row_group_metadata.columns
    }

    pub fn index(&self) -> usize {
        self.row_group_index
    }

    /// Distinct file leaf indices in the order the reader fetches them.
    pub fn projected_leaves(&self) -> Vec<usize> {
        let fields = self.get_metadata().schema.fields();
        let reads = resolve_output_reads(fields, self, self.projection());
        plan_leaves(&reads).file_leaves
    }

    /// With an offset index a contiguous selection only needs the pages
    /// it overlaps. Otherwise read the full chunk and filter in the indexer.
    pub fn selected_pages(&self, leaf: usize) -> Option<LeafPages> {
        match self.selection() {
            RowSelection::Range(rows) => LeafPages::for_rows(self.get_metadata(), leaf, rows),
            _ => None,
        }
    }

    /// The compressed bytes of the chunks a read of the projection fetches.
    /// A nested column counts every leaf chunk under it, and a pushed
    /// extract counts the leaves it reads.
    pub fn compute_projected_bytes(&self) -> usize {
        self.projected_leaves()
            .iter()
            .map(|&leaf| match self.selected_pages(leaf) {
                Some(pages) => pages.file_ranges().map(|range| range.len).sum(),
                None => self.columns()[leaf].total_compressed_size as usize,
            })
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Fields, Schema};

    fn chunk_of(total_compressed_size: i64) -> ColumnChunkMeta {
        ColumnChunkMeta {
            codec: CompressionCodec::SNAPPY,
            dictionary_page_offset: None,
            data_page_offset: 0,
            total_compressed_size,
            total_uncompressed_size: total_compressed_size,
            max_def_level: 0,
            physical_type: 0,
            fixed_len_byte_width: None,
            data_pages_all_dictionary: false,
            absent: false,
            pages: 0..0,
        }
    }

    #[test]
    fn projected_bytes_count_the_leaf_chunks_of_the_projected_columns() {
        let point = Fields::from(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
        ]);
        let table = ParquetTable::new(vec![Arc::new(RowGroupMetadata {
            schema: Arc::new(Schema::new(vec![
                Field::new("point", DataType::Struct(point), false),
                Field::new("label", DataType::Int64, false),
            ])),
            columns: vec![chunk_of(10), chunk_of(20), chunk_of(300)],
            ..(*crate::test_utils::dummy_row_group()).clone()
        })]);
        let point = Arc::new(Projection::columns([0]));
        let label = Arc::new(Projection::columns([1]));
        let read_of_point = QueryRowGroupMetadata::new(&table, 0, RowSelection::All, point);
        let read_of_label = QueryRowGroupMetadata::new(&table, 0, RowSelection::All, label);

        let point_bytes = read_of_point.compute_projected_bytes();
        let label_bytes = read_of_label.compute_projected_bytes();

        assert_eq!(point_bytes, 30);
        assert_eq!(label_bytes, 300);
    }

    #[test]
    fn a_row_group_straddling_a_treemap_block_sees_its_rows_from_both_sides() {
        const BLOCK: u64 = 1 << 32;
        let row_group = RowGroupMetadata {
            num_rows: 6,
            file_row_offset: BLOCK - 2,
            deleted_rows: Some(Arc::new(RoaringTreemap::from_iter([
                BLOCK - 1,
                BLOCK + 1,
                BLOCK + 5,
            ]))),
            ..(*crate::test_utils::dummy_row_group()).clone()
        };

        let deleted: Vec<u32> = row_group.deleted_rows_in(0..6).collect();

        assert_eq!(deleted, vec![1, 3]);
        assert_eq!(row_group.live_rows(), 4);
        assert_eq!(row_group.count_deleted_in(2..6), 1);
        assert!(row_group.is_deleted(3) && !row_group.is_deleted(2));
    }
}
