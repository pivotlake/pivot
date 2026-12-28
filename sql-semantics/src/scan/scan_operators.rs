//! What pivot promises about the operators of a scan.
//!
//! A chain that sends its own requests for rows puts its scan together from these. They return
//! every row that was requested.

use crate::pipeline::channels;
#[cfg(verus_only)]
use crate::pipeline::channels::WorkerIdOutputSpec;
use crate::pipeline::operator::{self};
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, Taken, is_proved, items_sent, items_taken, sends_rows,
};
#[cfg(verus_only)]
use crate::scan::parquet_table::{Table, read_types};
#[cfg(verus_only)]
use crate::scan::predicate::conditions_of;
#[cfg(verus_only)]
use crate::scan::table_reads::{
    ReadRequest, Request, RequestedRow, can_be_read, number_rows, passing_rows_arrive_once,
};
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::value::Row;
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use parquet_engine::QueryRowGroupMetadata;
use parquet_engine::{
    DecodeRange, Decoder, DecoderFactory, DecompressedPage, RangeCutter, RangeCutterFactory,
    WorkerAllocator,
};
#[cfg(verus_only)]
use std::ops::Range;
use vstd::prelude::*;

verus! {

/// A decompressed page. It names the worker that read it.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExDecompressedPage(DecompressedPage);

#[verifier::assume_external_impl]
impl channels::WorkerIdOutputSpecImpl for DecompressedPage {
    uninterp spec fn worker(&self) -> int;
}

pub trait PageOfRequest {
    spec fn request(&self) -> Request;

    /// Which of the pages read for the request this is.
    spec fn index(&self) -> int;

    /// How many pages are read for the request.
    spec fn page_count(&self) -> nat;
}

impl PageOfRequest for DecompressedPage {
    uninterp spec fn request(&self) -> Request;

    uninterp spec fn index(&self) -> int;

    uninterp spec fn page_count(&self) -> nat;
}

/// Some rows of a request, with the pages they are in.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExDecodeRange(DecodeRange);

pub trait RowsToDecode {
    spec fn request(&self) -> Request;

    /// Which of the requested rows the first one is.
    spec fn first_row(&self) -> int;

    spec fn requested_rows(&self) -> Seq<Row>;
}

impl RowsToDecode for DecodeRange {
    uninterp spec fn request(&self) -> Request;

    uninterp spec fn first_row(&self) -> int;

    uninterp spec fn requested_rows(&self) -> Seq<Row>;
}

pub assume_specification[ DecodeRange::metadata ](range: &DecodeRange) -> (read:
    &QueryRowGroupMetadata)
    ensures
        read.request() == range.request(),
;

/// Which of the requested rows these are.
pub assume_specification[ DecodeRange::rows_of_request ](range: &DecodeRange) -> (rows: Range<u32>)
    ensures
        rows.start == range.first_row(),
        rows.end == range.first_row() + range.requested_rows().len(),
;

pub open spec fn rows_of_range(range: DecodeRange) -> Seq<RequestedRow> {
    number_rows(range.request(), range.first_row(), range.requested_rows())
}

pub open spec fn rows_of_ranges(ranges: Seq<DecodeRange>) -> Seq<RequestedRow> {
    ranges.map_values(|range: DecodeRange| rows_of_range(range)).flatten_alt()
}

/// The requests at least one page arrived of.
pub open spec fn requests_of_pages(pages: Seq<DecompressedPage>) -> Seq<Request> {
    pages.map_values(|page: DecompressedPage| page.request())
}

pub open spec fn are_same_page(first: DecompressedPage, second: DecompressedPage) -> bool {
    &&& first.worker() == second.worker()
    &&& first.request() == second.request()
    &&& first.index() == second.index()
}

/// Whether the page `index` of what `worker` read for `request` is there.
pub open spec fn has_page(
    pages: Seq<DecompressedPage>,
    worker: int,
    request: Request,
    index: int,
) -> bool {
    exists|i: int|
        0 <= i < pages.len() && (#[trigger] pages[i]).worker() == worker && pages[i].request()
            == request && pages[i].index() == index
}

/// Whether no page is missing of a request another page arrived of.
pub open spec fn have_all_pages(pages: Seq<DecompressedPage>) -> bool {
    forall|i: int, index: int|
        0 <= i < pages.len() && 0 <= index < pages[i].page_count() ==> #[trigger] has_page(
            pages,
            pages[i].worker(),
            pages[i].request(),
            index,
        )
}

/// Whether `pages` are pages read for `requests`, where `requests[w]` are those of
/// worker `w`. Each is there at most once, and all are when `is_finished`.
pub open spec fn are_pages_of(
    pages: Seq<DecompressedPage>,
    requests: Seq<Seq<Request>>,
    is_finished: bool,
) -> bool {
    &&& forall|i: int|
        0 <= i < pages.len() ==> {
            let page = #[trigger] pages[i];
            &&& 0 <= page.worker() < requests.len()
            &&& requests[page.worker()].contains(page.request())
            &&& page.page_count() > 0
        }
    &&& forall|i: int, j: int|
        0 <= i < j < pages.len() ==> !are_same_page(#[trigger] pages[i], #[trigger] pages[j])
    &&& is_finished ==> {
        &&& have_all_pages(pages)
        &&& forall|w: int, i: int|
            0 <= w < requests.len() && 0 <= i < requests[w].len() ==> #[trigger] has_page(
                pages,
                w,
                #[trigger] requests[w][i],
                0,
            )
    }
}

/// The slabs of pivot's memory that an operator of a scan writes to.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExWorkerAllocator(WorkerAllocator);

pub assume_specification[ WorkerAllocator::new ]() -> WorkerAllocator
;

/// Cuts the rows of each request into ranges. A range is sent once all pages it needs have
/// arrived.
#[verifier::external_type_specification]
pub struct ExRangeCutterFactory(RangeCutterFactory);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRangeCutter(RangeCutter);

/// What a range cutter does with the pages that one worker read. It can leave out a row group in
/// which no row passes `conditions`.
pub open spec fn cuts_requests(conditions: Seq<Expression>) -> OperatorDefinition<
    DecompressedPage,
    DecodeRange,
> {
    OperatorDefinition {
        // No page comes twice.
        accepts: |earlier: Seq<DecompressedPage>, page: DecompressedPage|
            {
                &&& can_be_read(page.request())
                &&& forall|i: int|
                    0 <= i < earlier.len() ==> (#[trigger] earlier[i]).worker() == page.worker()
                        && !are_same_page(earlier[i], page)
            },
        allows: |history: Seq<Taken<DecompressedPage, DecodeRange>>, is_finished: bool|
            {
                let pages = items_taken(history);
                passing_rows_arrive_once(
                    rows_of_ranges(items_sent(history)).to_multiset(),
                    requests_of_pages(pages),
                    conditions,
                    is_finished && have_all_pages(pages),
                )
            },
    }
}

#[verifier::assume_external_impl]
impl operator::UnaryFactorySpecImpl<DecompressedPage, DecodeRange> for RangeCutterFactory {
    open spec fn definition(&self) -> OperatorDefinition<DecompressedPage, DecodeRange> {
        cuts_requests(conditions_of(self.eq_predicates@))
    }

    /// A count is for a scan of pivot.
    open spec fn can_build(&self) -> bool {
        self.outstanding_row_groups is None
    }
}

pub axiom fn range_cutter_is_proved()
    ensures
        is_proved::<DecompressedPage, DecodeRange, RangeCutter>(),
;

/// Decodes the rows of each range.
#[verifier::external_type_specification]
pub struct ExDecoderFactory(DecoderFactory);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExDecoder(Decoder);

/// What a decoder does: it sends the rows of each range.
pub open spec fn decodes_ranges() -> OperatorDefinition<DecodeRange, RecordBatch> {
    sends_rows(
        |range: DecodeRange| true,
        |range: DecodeRange| range.requested_rows(),
        |range: DecodeRange|
            read_types(range.request().columns, range.request().table.column_types()),
    )
}

#[verifier::assume_external_impl]
impl operator::UnaryFactorySpecImpl<DecodeRange, RecordBatch> for DecoderFactory {
    open spec fn definition(&self) -> OperatorDefinition<DecodeRange, RecordBatch> {
        decodes_ranges()
    }

    /// The metadata would add two columns.
    open spec fn can_build(&self) -> bool {
        self.batch_size > 0 && !self.add_row_group_metadata && !self.drop_failing_rows
    }
}

pub axiom fn decoder_is_proved()
    ensures
        is_proved::<DecodeRange, RecordBatch, Decoder>(),
;

} // verus!
