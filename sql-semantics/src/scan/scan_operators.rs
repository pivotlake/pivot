//! What pivot promises about a scan.
//!
//! A chain can use pivot's whole scan, which takes conditions and leaves out rows that fail
//! them. Or it sends its own requests for rows, and puts the scan together from the
//! operators between a request and the batches. Those return every row that was requested.

#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, has_columns, pick_columns};
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, WorkerIdOutputSpec, sends_types, worker_count};
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, Taken, builds, is_proved, items_sent, items_taken, sends_rows,
};
#[cfg(verus_only)]
use crate::query::{rows_of_workers, table_rows};
use crate::scan::request_injector::{AnsweredRequest, RequestInjector, RequestSender};
#[cfg(verus_only)]
use crate::scan::request_injector::{RequestPlan, are_handed_out};
use crate::scan::scan_condition::ScanCondition;
#[cfg(verus_only)]
use crate::scan::scan_condition::condition_expressions;
use crate::scan::table_reads::{ReadRequest, Request};
#[cfg(verus_only)]
use crate::scan::table_reads::{
    RequestedRow, arrive_once, can_be_read, number_rows, view_requests,
};
#[cfg(verus_only)]
use crate::sql::operator::{filter, project, read_columns};
#[cfg(verus_only)]
use crate::sql::value::Row;
use arrow_array::RecordBatch;
use dispatch::{UnaryFactory, WorkerIdOutput};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// A decompressed page. It names the worker that read it.
pub trait Page: WorkerIdOutput {
    spec fn request(&self) -> Request;

    /// Which of the pages read for the request this is.
    spec fn index(&self) -> int;

    /// How many pages are read for the request.
    spec fn page_count(&self) -> nat;
}

/// Some rows of a request, with the pages they are in.
pub trait DecodeRange: Sized + 'static {
    spec fn request(&self) -> Request;

    /// Which of the requested rows the first one is.
    spec fn first_row(&self) -> int;

    spec fn rows(&self) -> Seq<Row>;

    fn read_request(&self) -> (request: AnsweredRequest)
        ensures
            request@ == self.request(),
    ;

    fn read_first_row(&self) -> (first_row: u32)
        ensures
            first_row == self.first_row(),
    ;
}

pub open spec fn rows_of_range<R: DecodeRange>(range: R) -> Seq<RequestedRow> {
    number_rows(range.request(), range.first_row(), range.rows())
}

pub open spec fn rows_of_ranges<R: DecodeRange>(ranges: Seq<R>) -> Seq<RequestedRow> {
    ranges.map_values(|range: R| rows_of_range(range)).flatten_alt()
}

/// The requests at least one page arrived of.
pub open spec fn requests_of_pages<P: Page>(pages: Seq<P>) -> Seq<Request> {
    pages.map_values(|page: P| page.request())
}

pub open spec fn are_same_page<P: Page>(first: P, second: P) -> bool {
    &&& first.worker() == second.worker()
    &&& first.request() == second.request()
    &&& first.index() == second.index()
}

/// Whether the page `index` of what `worker` read for `request` is there.
pub open spec fn has_page<P: Page>(
    pages: Seq<P>,
    worker: int,
    request: Request,
    index: int,
) -> bool {
    exists|i: int|
        0 <= i < pages.len() && (#[trigger] pages[i]).worker() == worker && pages[i].request()
            == request && pages[i].index() == index
}

/// Whether no page is missing of a request another page arrived of.
pub open spec fn have_all_pages<P: Page>(pages: Seq<P>) -> bool {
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
pub open spec fn are_pages_of<P: Page>(
    pages: Seq<P>,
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

/// What the range cutter of one worker does: it cuts the rows of each request into
/// ranges. A range is sent once all pages it needs have arrived.
pub open spec fn cuts_requests<P: Page, R: DecodeRange>(worker: int) -> OperatorDefinition<P, R> {
    OperatorDefinition {
        // No page comes twice.
        accepts: |earlier: Seq<P>, page: P|
            {
                &&& page.worker() == worker
                &&& can_be_read(page.request())
                &&& forall|i: int|
                    0 <= i < earlier.len() ==> !are_same_page(#[trigger] earlier[i], page)
            },
        allows: |history: Seq<Taken<P, R>>, is_finished: bool|
            {
                let pages = items_taken(history);
                arrive_once(
                    rows_of_ranges(items_sent(history)).to_multiset(),
                    requests_of_pages(pages),
                    is_finished && have_all_pages(pages),
                )
            },
    }
}

/// What the page decoder does: it sends the rows of each range. The columns of the table have
/// `column_types`.
pub open spec fn decodes_ranges<R: DecodeRange>(column_types: Seq<Type>) -> OperatorDefinition<
    R,
    RecordBatch,
> {
    sends_rows(
        |range: R| true,
        |range: R| range.rows(),
        |range: R| pick_columns(column_types, range.request().columns),
    )
}

/// A table that can be scanned, and the operators of its scan.
pub trait Table: Sized {
    type Page: Page + Send + 'static;

    type Range: DecodeRange + Send + 'static;

    type RangeCutterFactory: UnaryFactory<Self::Page, Self::Range>;

    type DecoderFactory: UnaryFactory<Self::Range, RecordBatch>;

    /// The rows of each row group. Only proofs use it.
    spec fn row_groups(&self) -> Seq<Seq<Row>>;

    /// The type of each column, the same in all row groups. Only proofs use it.
    spec fn column_types(&self) -> Seq<Type>;

    /// How many workers scan the table.
    spec fn worker_count(&self) -> nat;

    fn count_row_groups(&self) -> (count: usize)
        ensures
            count == self.row_groups().len(),
    ;

    fn count_rows(&self, row_group: usize) -> (count: u32)
        requires
            row_group < self.row_groups().len(),
        ensures
            count == self.row_groups()[row_group as int].len(),
    ;

    fn count_workers(&self) -> (count: usize)
        ensures
            count == self.worker_count(),
            count > 0,
    ;

    /// Reads `columns` of all rows, except that it may leave out rows that fail one of
    /// `conditions`. It does so where it can tell without looking at each row, so an operator
    /// after the scan still has to check them.
    fn scan(&self, columns: Vec<usize>, conditions: Vec<ScanCondition>) -> (rows: BoxedChain<
        RecordBatch,
    >)
        requires
            columns.len() > 0,
            has_columns(self.column_types(), columns@),
            forall|row_group: int, row: int|
                0 <= row_group < self.row_groups().len() && 0 <= row
                    < self.row_groups()[row_group].len() ==> has_columns(
                    #[trigger] self.row_groups()[row_group][row],
                    columns@,
                ),
            forall|row_group: int, row: int, i: int|
                0 <= row_group < self.row_groups().len() && 0 <= row
                    < self.row_groups()[row_group].len() && 0 <= i < conditions.len()
                    ==> #[trigger] conditions[i].can_compare(
                    pick_columns(#[trigger] self.row_groups()[row_group][row], columns@),
                ),
        ensures
            rows.worker_count() == self.worker_count(),
            sends_types(rows, pick_columns(self.column_types(), columns@)),
            forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
                rows.can_send(sent, is_finished) ==> {
                    let all = project(table_rows(self.row_groups()), read_columns(columns@));
                    let needed = filter(all, condition_expressions(conditions@));
                    &&& sent.len() == self.worker_count()
                    &&& rows_of_workers(sent).subset_of(all)
                    &&& is_finished ==> needed.subset_of(rows_of_workers(sent))
                },
    ;

    /// The injector for a scan that begins with `initial_requests`, and what each worker
    /// sends its own requests into. `can_follow` says which those can be.
    fn create_injector(
        &self,
        initial_requests: Vec<ReadRequest>,
        can_follow: Ghost<spec_fn(Request) -> bool>,
    ) -> (created: (RequestInjector, Vec<RequestSender>))
        requires
            forall|i: int|
                0 <= i < initial_requests.len() ==> can_be_read(
                    #[trigger] view_requests(initial_requests@, self.row_groups())[i],
                ),
            view_requests(initial_requests@, self.row_groups()).no_duplicates(),
        ensures
            ({
                let (injector, senders) = created;
                let plan = RequestPlan {
                    table: self.row_groups(),
                    initial_requests: view_requests(initial_requests@, self.row_groups()),
                    can_follow: can_follow@,
                };
                &&& injector.requests().len() == self.worker_count()
                &&& are_handed_out(plan, injector.requests())
                &&& senders.len() == self.worker_count()
                &&& forall|w: int|
                    0 <= w < senders.len() ==> {
                        let sender = #[trigger] senders[w];
                        &&& sender.plan() == plan
                        &&& sender.requests() == injector.requests()[w]
                        &&& sender.sent() == Seq::<Request>::empty()
                        &&& !sender.closed()
                    }
            }),
    ;

    /// Reads what the requests ask for, up to the decompressed pages.
    fn read_pages(&self, injector: RequestInjector) -> (pages: BoxedChain<Self::Page>)
        requires
            injector.requests().len() == self.worker_count(),
        ensures
            pages.worker_count() == self.worker_count(),
            forall|sent: Seq<Seq<Self::Page>>, is_finished: bool| #[trigger]
                pages.can_send(sent, is_finished) ==> are_pages_of(
                    sent.flatten_alt(),
                    injector.requests(),
                    is_finished,
                ),
    ;

    /// The range cutter of each worker.
    fn create_range_cutters(&self) -> (factories: Vec<Self::RangeCutterFactory>)
        ensures
            is_proved::<
                Self::Page,
                Self::Range,
                <Self::RangeCutterFactory as UnaryFactory<Self::Page, Self::Range>>::Unary,
            >(),
            factories.len() == self.worker_count(),
            forall|w: int|
                0 <= w < factories.len() ==> builds(#[trigger] factories[w], cuts_requests(w)),
    ;

    /// The page decoder of each worker.
    fn create_decoders(&self) -> (factories: Vec<Self::DecoderFactory>)
        ensures
            is_proved::<
                Self::Range,
                RecordBatch,
                <Self::DecoderFactory as UnaryFactory<Self::Range, RecordBatch>>::Unary,
            >(),
            factories.len() == self.worker_count(),
            forall|w: int|
                0 <= w < factories.len() ==> builds(
                    #[trigger] factories[w],
                    decodes_ranges(self.column_types()),
                ),
    ;
}

} // verus!
