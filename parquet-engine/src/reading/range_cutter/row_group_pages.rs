//! The decode ranges of a row group, and the pages they are cut from.
//!
//! The worker that claimed a row group collects its decompressed pages in a
//! [`RowGroupPages`] as they come back from the decompressor, and cuts a
//! [`DecodeRange`] job as soon as the pages covering the next range have
//! arrived. A job carries the pages it decodes from, shared with the
//! neighbouring range where a page straddles the two, so any worker can
//! decode it without reaching back into the collection. A page lives as
//! long as a job holds it.

use crate::reading::decoding::DecodePlan;
use crate::reading::decoding::RowGroupDecoder;
use crate::reading::decoding::leaf_decoders::SharedDictionary;
use crate::thrift::general::Encoding;
use crate::thrift::headers::DataPageHeader;
use crate::types::metadata::{QueryRowGroupMetadata, RowSelection};
use crate::types::page::DataPage;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// Rows per decode range. A range is the unit another worker can take over,
/// and a worker taking one over skips into its first page of every column,
/// so a range must be large enough for that skip to stay a small fraction
/// of its decode.
pub const DECODE_RANGE_ROWS: u32 = 16 * 1024;

/// A data page's payload, or only its header when every row of the page was
/// filtered out.
pub enum PageContent {
    Data(DataPage),
    Skipped(DataPageHeader),
}

impl PageContent {
    /// Whether the page's values are indices into a dictionary, so decoding
    /// it needs the dictionary.
    pub fn is_dictionary_encoded(&self) -> bool {
        match self {
            PageContent::Data(page) => matches!(
                page.header.encoding,
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
            ),
            PageContent::Skipped(_) => false,
        }
    }
}

/// A decompressed data page.
pub struct StoredPage {
    /// The page's index within its column chunk.
    pub idx: usize,
    /// The row group row of the page's first value.
    pub first_row: u32,
    /// The page's values, which are its row group rows.
    pub rows: u32,
    pub content: PageContent,
}

impl StoredPage {
    /// The row group rows the page spans.
    pub fn row_span(&self) -> Range<u32> {
        self.first_row..self.first_row + self.rows
    }

    fn overlaps(&self, rows: &Range<u32>) -> bool {
        self.first_row < rows.end && rows.start < self.first_row + self.rows
    }
}

/// What a range decodes one leaf from.
pub struct RangeColumn {
    /// The leaf's dictionary, built once by the cutter, when its chunk has
    /// one.
    pub dictionary: Option<SharedDictionary>,
    /// The pages holding the range's rows, in page order.
    pub pages: Vec<Arc<StoredPage>>,
}

/// A range of a row group's rows to decode, with everything the decode
/// needs. The job is one pointer wide: it moves through a work-stealing
/// channel and every steal copies it.
pub struct DecodeRange(Box<RangeContents>);

struct RangeContents {
    metadata: QueryRowGroupMetadata,
    plan: Arc<DecodePlan>,
    /// The rows to decode, counted the way the decoder emits them: row group
    /// rows for a whole row group, surviving rows for an index selection.
    rows: Range<u32>,
    /// One entry per decoded leaf, in decode order.
    columns: Vec<RangeColumn>,
    /// The row group's ranges still to decode, shared by all of them.
    ranges_left: Arc<AtomicUsize>,
    /// The scan's count of row groups claimed but not yet decoded, released
    /// with the row group's last range.
    outstanding_row_groups: Option<Arc<AtomicUsize>>,
    /// The decoder that stopped where a later range of the read begins, left
    /// here by whichever worker decoded the range before. Used for a read
    /// whose ranges are let through one after another, each on whichever
    /// worker is free: that worker goes on from the open page instead of
    /// skipping to the range from the top of it.
    kept_decoder: Arc<Mutex<Option<RowGroupDecoder>>>,
}

impl DecodeRange {
    pub(crate) fn kept_decoder(&self) -> &Arc<Mutex<Option<RowGroupDecoder>>> {
        &self.0.kept_decoder
    }

    pub fn metadata(&self) -> &QueryRowGroupMetadata {
        &self.0.metadata
    }

    pub(crate) fn plan(&self) -> &Arc<DecodePlan> {
        &self.0.plan
    }

    pub fn rows(&self) -> Range<u32> {
        self.0.rows.clone()
    }

    pub fn column(&self, leaf: usize) -> &RangeColumn {
        &self.0.columns[leaf]
    }

    /// The counter of the row group's ranges still to decode; zero once
    /// every range is decoded, on whichever worker.
    pub fn ranges_left(&self) -> &Arc<AtomicUsize> {
        &self.0.ranges_left
    }

    /// Records the range as decoded, and the row group with it when this was
    /// its last range.
    pub fn decoded(self) {
        if self.0.ranges_left.fetch_sub(1, Ordering::AcqRel) == 1
            && let Some(outstanding) = &self.0.outstanding_row_groups
        {
            outstanding.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

struct ColumnPages {
    dictionary: Option<SharedDictionary>,
    /// Whether a data page of the column is dictionary encoded. Such a
    /// column's ranges are not ready until its dictionary has arrived,
    /// whatever the footer says about a dictionary page.
    needs_dictionary: bool,
    /// Indexed by page number; `None` until the page arrives, and again
    /// once the last range over it has been cut.
    pages: Vec<Option<Arc<StoredPage>>>,
    /// Number of requested pages received without a gap from the first.
    contiguous_pages: usize,
    /// Exclusive input row position reached by those pages.
    contiguous_end_row: u32,
}

/// The pages of one row group as they arrive, and the ranges cut from them.
pub(crate) struct RowGroupPages {
    metadata: QueryRowGroupMetadata,
    plan: Arc<DecodePlan>,
    columns: Vec<ColumnPages>,
    /// The decode ranges, in decoded-row terms (see [`DecodeRange::rows`]).
    ranges: Vec<Range<u32>>,
    /// Per range, how many row group rows every column must have contiguous
    /// pages for before the range can be decoded.
    rows_needed: Vec<u32>,
    /// The rows of a read whose decoding is held back that are in no range
    /// yet: its gate says where each range ends when it lets the range's
    /// first row through. Empty for any other read, whose ranges are all
    /// known from the start.
    rows_waiting_for_the_gate: Range<u32>,
    /// The ranges still to decode. The rows waiting for the gate count as
    /// one, so the count reaches zero only with the read's last range.
    ranges_left: Arc<AtomicUsize>,
    outstanding_row_groups: Option<Arc<AtomicUsize>>,
    /// Shared by every range cut (see [`RangeContents::kept_decoder`]).
    kept_decoder: Arc<Mutex<Option<RowGroupDecoder>>>,
}

impl RowGroupPages {
    /// An empty collection for `metadata`, decoded by `plan`. The row group
    /// counts in `outstanding_row_groups` until its last range is decoded.
    pub(crate) fn new(
        metadata: QueryRowGroupMetadata,
        plan: Arc<DecodePlan>,
        outstanding_row_groups: Option<Arc<AtomicUsize>>,
    ) -> Self {
        let row_group_rows = metadata.num_rows().max(0) as u32;
        let split_ranges = |rows: Range<u32>| {
            let ranges: Vec<Range<u32>> = rows
                .clone()
                .step_by(DECODE_RANGE_ROWS as usize)
                .map(|start| start..start.saturating_add(DECODE_RANGE_ROWS).min(rows.end))
                .collect();
            let rows_needed = ranges.iter().map(|range| range.end).collect();
            (ranges, rows_needed)
        };
        let selected_rows = match metadata.selection() {
            RowSelection::All => 0..row_group_rows,
            RowSelection::Range(rows) => rows.clone(),
            RowSelection::Indices(indices) => 0..indices.len() as u32,
        };
        // A read whose decoding is held back is cut where its gate says, as
        // the gate lets its rows through.
        let (ranges, rows_needed, rows_waiting_for_the_gate) = match metadata.selection() {
            _ if metadata.waits_to_be_decoded() => (Vec::new(), Vec::new(), selected_rows),
            RowSelection::All | RowSelection::Range(_) => {
                let (ranges, rows_needed) = split_ranges(selected_rows);
                (ranges, rows_needed, 0..0)
            }
            // The surviving rows of a row group are decoded as one range:
            // their masks address pages by row group position, so the whole
            // row group has to be in place.
            RowSelection::Indices(indices) if indices.is_empty() => (Vec::new(), Vec::new(), 0..0),
            RowSelection::Indices(_) => (vec![selected_rows], vec![row_group_rows], 0..0),
        };
        let ranges_to_come = if rows_waiting_for_the_gate.is_empty() {
            ranges.len()
        } else {
            1
        };
        let columns = (0..plan.leaf_count())
            .map(|_| ColumnPages {
                dictionary: None,
                needs_dictionary: false,
                pages: Vec::new(),
                contiguous_pages: 0,
                contiguous_end_row: 0,
            })
            .collect();
        Self {
            metadata,
            plan,
            columns,
            ranges_left: Arc::new(AtomicUsize::new(ranges_to_come)),
            ranges,
            rows_needed,
            rows_waiting_for_the_gate,
            outstanding_row_groups,
            kept_decoder: Arc::default(),
        }
    }

    pub(crate) fn metadata(&self) -> &QueryRowGroupMetadata {
        &self.metadata
    }

    /// How many ranges the read is known to have. More may follow while
    /// [`Self::has_rows_waiting_for_the_gate`].
    pub(crate) fn range_count(&self) -> usize {
        self.ranges.len()
    }

    /// Whether rows of the read are in no range yet, because its gate has
    /// not let them through.
    pub(crate) fn has_rows_waiting_for_the_gate(&self) -> bool {
        !self.rows_waiting_for_the_gate.is_empty()
    }

    /// Adds the ranges of the rows the read's gate lets through now.
    pub(crate) fn add_ranges_the_gate_lets_through(&mut self) {
        while !self.rows_waiting_for_the_gate.is_empty() {
            let first_row = self.rows_waiting_for_the_gate.start;
            let Some(end) = self.metadata.find_end_of_rows_to_decode_from(first_row) else {
                break;
            };
            assert!(end > first_row, "a gate lets at least one row through");
            let last_row_waiting = self.rows_waiting_for_the_gate.end;
            // The surviving rows of an index selection stay one range.
            let (end, rows_needed) = match self.metadata.selection() {
                RowSelection::Indices(_) => {
                    (last_row_waiting, self.metadata.num_rows().max(0) as u32)
                }
                RowSelection::All | RowSelection::Range(_) => {
                    let end = end.min(last_row_waiting);
                    (end, end)
                }
            };
            self.ranges.push(first_row..end);
            self.rows_needed.push(rows_needed);
            self.rows_waiting_for_the_gate.start = end;
            // The rows still waiting keep the count they stood for; this
            // range gets its own.
            if !self.rows_waiting_for_the_gate.is_empty() {
                self.ranges_left.fetch_add(1, Ordering::AcqRel);
            }
        }
    }

    /// Keeps the built dictionary of `column`.
    pub(crate) fn insert_dictionary(&mut self, column: usize, dictionary: SharedDictionary) {
        self.columns[column].dictionary = Some(dictionary);
    }

    /// Keeps a data page of `column`.
    pub(crate) fn insert_page(
        &mut self,
        column: usize,
        idx: usize,
        first_row: u32,
        rows: u32,
        content: PageContent,
    ) {
        let pages = &mut self.columns[column];
        if pages.pages.len() <= idx {
            pages.pages.resize_with(idx + 1, || None);
        }
        assert!(pages.pages[idx].is_none(), "a page arrives once");
        if content.is_dictionary_encoded() {
            pages.needs_dictionary = true;
        }
        pages.pages[idx] = Some(Arc::new(StoredPage {
            idx,
            first_row,
            rows,
            content,
        }));
        while let Some(Some(next)) = pages.pages.get(pages.contiguous_pages) {
            // A partial read may begin well into the input row group.
            pages.contiguous_end_row = next.row_span().end;
            pages.contiguous_pages += 1;
        }
    }

    /// How many ranges, from the first, every column has the pages for.
    pub(crate) fn ready_ranges(&self) -> usize {
        let rows_ready = self
            .columns
            .iter()
            .map(|pages| {
                if pages.needs_dictionary && pages.dictionary.is_none() {
                    0
                } else {
                    pages.contiguous_end_row
                }
            })
            .min()
            .unwrap_or(0);
        self.rows_needed
            .iter()
            .take_while(|&&needed| needed <= rows_ready)
            .count()
    }

    /// Cuts range `index`, which must be ready, forgetting the pages no
    /// later range needs: from here on only the ranges cut over them keep
    /// them alive.
    pub(crate) fn cut_range(&mut self, index: usize) -> DecodeRange {
        let rows = self.ranges[index].clone();
        let last_range =
            index + 1 == self.ranges.len() && self.rows_waiting_for_the_gate.is_empty();
        let whole_row_group = matches!(self.metadata.selection(), RowSelection::Indices(_));
        let columns = self
            .columns
            .iter_mut()
            .map(|column| {
                let mut pages = Vec::new();
                for slot in column.pages.iter_mut() {
                    let Some(page) = slot else { continue };
                    if !whole_row_group && !page.overlaps(&rows) {
                        continue;
                    }
                    pages.push(page.clone());
                    if last_range || page.row_span().end <= rows.end {
                        *slot = None;
                    }
                }
                RangeColumn {
                    dictionary: column.dictionary.clone(),
                    pages,
                }
            })
            .collect();
        DecodeRange(Box::new(RangeContents {
            metadata: self.metadata.clone(),
            plan: self.plan.clone(),
            rows,
            columns,
            ranges_left: self.ranges_left.clone(),
            outstanding_row_groups: self.outstanding_row_groups.clone(),
            kept_decoder: self.kept_decoder.clone(),
        }))
    }

    /// How many pages of `column` the collection still holds.
    #[cfg(test)]
    pub(crate) fn held_pages(&self, column: usize) -> usize {
        self.columns[column].pages.iter().flatten().count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reading::decoding::tests::{i32_schema, make_test_table};
    use crate::thrift::general::Encoding;
    use crate::thrift::headers::PageHeader;
    use crate::types::projection::Projection;
    use crate::types::table::ParquetTable;

    fn pages_of(table: &Arc<ParquetTable>) -> RowGroupPages {
        let metadata = crate::test_utils::first_row_group_metadata(table, RowSelection::All);
        let plan =
            DecodePlan::new(&metadata, &Projection::all_from_schema(table.schema()), &[]).unwrap();
        RowGroupPages::new(metadata, Arc::new(plan), None)
    }

    fn data_page(rows: u32) -> PageContent {
        encoded_page(rows, Encoding::PLAIN)
    }

    fn encoded_page(rows: u32, encoding: Encoding) -> PageContent {
        let header = PageHeader::for_data_page(rows as i32, encoding);
        PageContent::Data(DataPage {
            header: header.data_page_header.unwrap(),
            data: Vec::new(),
            filter_mask: None,
        })
    }

    #[test]
    fn a_range_is_ready_once_every_column_has_contiguous_pages_over_it() {
        let mut pages = pages_of(&make_test_table(i32_schema(&["a", "b"]), 40_000));
        pages.insert_page(0, 1, 20_000, 20_000, data_page(20_000));
        pages.insert_page(1, 0, 0, 40_000, data_page(40_000));

        let before = pages.ready_ranges();
        pages.insert_page(0, 0, 0, 20_000, data_page(20_000));
        let after = pages.ready_ranges();

        assert_eq!((before, after), (0, 3));
    }

    /// The footer of this table records no dictionary page: the pages
    /// themselves say the column needs one.
    #[test]
    fn a_dictionary_encoded_column_is_not_ready_before_its_dictionary() {
        let mut pages = pages_of(&make_test_table(i32_schema(&["a", "b"]), 1_000));
        pages.insert_page(
            0,
            0,
            0,
            1_000,
            encoded_page(1_000, Encoding::RLE_DICTIONARY),
        );
        pages.insert_page(1, 0, 0, 1_000, data_page(1_000));

        let before = pages.ready_ranges();
        pages.insert_dictionary(0, Arc::new(0u8));
        let after = pages.ready_ranges();

        assert_eq!((before, after), (0, 1));
    }

    /// Two pages over three ranges: the first page spans the first two
    /// ranges, the second page the last two. A range takes the pages over
    /// it, and the collection forgets a page with the last range over it.
    #[test]
    fn a_range_takes_its_pages_and_the_last_range_over_a_page_forgets_it() {
        let mut pages = pages_of(&make_test_table(i32_schema(&["a"]), 40_000));
        pages.insert_page(0, 0, 0, 20_000, data_page(20_000));
        pages.insert_page(0, 1, 20_000, 20_000, data_page(20_000));

        let first = pages.cut_range(0);
        let held_after_first = pages.held_pages(0);
        let second = pages.cut_range(1);
        let held_after_second = pages.held_pages(0);
        let third = pages.cut_range(2);

        assert_eq!(first.column(0).pages.len(), 1);
        assert_eq!(second.column(0).pages.len(), 2);
        assert_eq!(third.column(0).pages.len(), 1);
        assert_eq!(
            (held_after_first, held_after_second, pages.held_pages(0)),
            (2, 1, 0)
        );
    }

    #[test]
    fn the_row_group_counts_as_decoded_with_its_last_range() {
        let mut pages = pages_of(&make_test_table(i32_schema(&["a"]), 20_000));
        pages.insert_page(0, 0, 0, 20_000, data_page(20_000));
        let ranges: Vec<DecodeRange> = (0..pages.range_count())
            .map(|i| pages.cut_range(i))
            .collect();
        let left = ranges[0].ranges_left().clone();

        for range in ranges {
            range.decoded();
        }

        assert_eq!(left.load(Ordering::Relaxed), 0);
    }
}
