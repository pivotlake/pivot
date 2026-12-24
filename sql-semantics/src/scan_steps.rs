//! What pivot promises about a scan: the steps from the requests for rows of a table
//! to the batches that hold them.
//!
//! The scan has to leave out all it does to skip rows: it has no predicate that
//! prunes a row group by its dictionary, and the table has no deleted rows.

use crate::batch::Batch;
use crate::chain::{Chain, ReturnsToWorker, StepFactory};
use crate::request_injector::{RequestInjector, RequestSender};
#[cfg(verus_only)]
use crate::request_injector::{RequestPlan, are_handed_out};
use crate::step::{SendsRows, Step, StepDefinition};
#[cfg(verus_only)]
use crate::step::{Taken, items_sent, items_taken};
use crate::table_reads::{ReadRequest, Request};
#[cfg(verus_only)]
use crate::table_reads::{RequestedRow, arrive_once, can_be_read, number_rows, view_requests};
#[cfg(verus_only)]
use crate::value::Row;
use vstd::prelude::*;

verus! {

/// A decompressed page. It names the worker that read it.
pub trait Page: ReturnsToWorker {
    spec fn request(&self) -> Request;

    /// Which of the pages read for the request this is.
    spec fn index(&self) -> int;

    /// How many pages are read for the request.
    spec fn page_count(&self) -> nat;
}

/// Some rows of a request, with the pages they are in.
pub trait DecodeRange: Sized {
    spec fn request(&self) -> Request;

    /// Which of the requested rows the first one is.
    spec fn first_row(&self) -> int;

    spec fn rows(&self) -> Seq<Row>;

    fn read_row_group(&self) -> (row_group: usize)
        ensures
            row_group == self.request().row_group,
    ;

    fn read_first_column(&self) -> (column: usize)
        ensures
            self.request().columns.len() > 0 ==> column == self.request().columns[0],
    ;

    fn read_first_row(&self) -> (first_row: u32)
        ensures
            first_row == self.first_row(),
    ;

    fn count_requested_rows(&self) -> (row_count: u32)
        ensures
            row_count == self.request().positions.len(),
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
pub ghost struct CutsRequests {
    pub worker: int,
}

impl<P: Page, R: DecodeRange> StepDefinition<P, R> for CutsRequests {
    /// No page comes twice.
    open spec fn accepts(&self, earlier: Seq<P>, page: P) -> bool {
        &&& page.worker() == self.worker
        &&& can_be_read(page.request())
        &&& forall|i: int|
            0 <= i < earlier.len() ==> !are_same_page(#[trigger] earlier[i], page)
    }

    open spec fn allows(&self, history: Seq<Taken<P, R>>, is_finished: bool) -> bool {
        let pages = items_taken(history);
        arrive_once(
            rows_of_ranges(items_sent(history)).to_multiset(),
            requests_of_pages(pages),
            is_finished && have_all_pages(pages),
        )
    }
}

/// What the page decoder does: it sends the rows of each range.
pub open spec fn decodes_ranges<R: DecodeRange>() -> SendsRows<R> {
    SendsRows { domain: |range: R| true, rows_of: |range: R| range.rows() }
}

/// A table that can be scanned, and the steps of its scan.
pub trait Table: Sized {
    type Page: Page + Send + 'static;

    type Range: DecodeRange + Send + 'static;

    type Batch: Batch + Send + 'static;

    type RangeCutter: Step<Self::Page, Self::Range, CutsRequests> + 'static;

    type Decoder: Step<Self::Range, Self::Batch, SendsRows<Self::Range>> + 'static;

    /// The rows of each row group. Only proofs use it.
    spec fn row_groups(&self) -> Seq<Seq<Row>>;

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
    ;

    /// The injector for a scan that begins with `first_requests`, and what each worker
    /// sends its own requests into. `can_follow` says which those can be.
    fn create_injector(
        &self,
        first_requests: Vec<ReadRequest>,
        can_follow: Ghost<spec_fn(Request) -> bool>,
    ) -> (created: (RequestInjector, Vec<RequestSender>))
        requires
            forall|i: int|
                0 <= i < first_requests.len() ==> can_be_read(
                    #[trigger] view_requests(first_requests@, self.row_groups())[i],
                ),
            view_requests(first_requests@, self.row_groups()).no_duplicates(),
        ensures
            ({
                let (injector, senders) = created;
                let plan = RequestPlan {
                    table: self.row_groups(),
                    first_requests: view_requests(first_requests@, self.row_groups()),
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
                    }
            }),
    ;

    /// Reads what the requests ask for, up to the decompressed pages.
    fn read_pages(&self, injector: RequestInjector) -> (pages: Chain<Self::Page>)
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
    fn create_range_cutters(&self) -> (factories: Vec<StepFactory<Self::RangeCutter>>)
        ensures
            factories.len() == self.worker_count(),
            forall|w: int|
                0 <= w < factories.len() ==> (#[trigger] factories[w]).creates(
                    CutsRequests { worker: w },
                ),
    ;

    /// The page decoder of each worker.
    fn create_decoders(&self) -> (factories: Vec<StepFactory<Self::Decoder>>)
        ensures
            factories.len() == self.worker_count(),
            forall|w: int|
                0 <= w < factories.len() ==> (#[trigger] factories[w]).creates(
                    decodes_ranges::<Self::Range>(),
                ),
    ;
}

} // verus!
