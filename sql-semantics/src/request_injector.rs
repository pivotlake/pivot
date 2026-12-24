//! The queue a scan takes its reads from. A step that handles rows can send more
//! requests into it while the query runs.
//!
//! None of the functions here has a proof, except those of [`MarkHandled`]: what they
//! `ensure` is a promise about their code.

#[cfg(not(verus_only))]
use crate::parquet_scan::{count_rows, create_read};
#[cfg(verus_only)]
use crate::step::Taken;
use crate::step::{OperatorIO, Sender, Step, StepDefinition, StepError};
#[cfg(verus_only)]
use crate::table_reads::can_be_read;
use crate::table_reads::{ReadRequest, Request};
use crate::value::Row;
#[cfg(not(verus_only))]
use crossbeam_queue::SegQueue;
#[cfg(not(verus_only))]
use dispatch::{OperatorBuildContext, Receiver, RootChannelFactory};
#[cfg(not(verus_only))]
use parquet_engine::{ParquetTable, QueryRowGroupMetadata};
#[cfg(not(verus_only))]
use std::sync::Arc;
#[cfg(not(verus_only))]
use std::sync::atomic::{AtomicUsize, Ordering};
use vstd::prelude::*;

#[cfg(not(verus_only))]
struct SharedRequests {
    table: Arc<ParquetTable>,
    /// Sent before the query runs. Any worker takes them.
    first_requests: SegQueue<QueryRowGroupMetadata>,
    by_worker: Vec<WorkerRequests>,
}

/// What only one worker uses.
#[cfg(not(verus_only))]
#[derive(Default)]
struct WorkerRequests {
    /// Sent by the worker while the query runs.
    requests: SegQueue<QueryRowGroupMetadata>,
    /// The rows of the requests it took or sent that it did not handle yet. A row two
    /// requests ask for counts twice.
    rows_left: AtomicUsize,
}

verus! {

/// Which requests a scan can get.
pub ghost struct RequestPlan {
    /// The rows of each row group of the table to read.
    pub table: Seq<Seq<Row>>,
    /// Sent before the query runs.
    pub first_requests: Seq<Request>,
    /// Whether a worker may send the request while the query runs.
    pub can_follow: spec_fn(Request) -> bool,
}

/// Whether `requests[w]` can be all that worker `w` reads until the query ends: the
/// first requests it takes and those it sends itself.
pub open spec fn are_handed_out(plan: RequestPlan, requests: Seq<Seq<Request>>) -> bool {
    &&& forall|w: int, i: int|
        0 <= w < requests.len() && 0 <= i < requests[w].len() ==> {
            let request = #[trigger] requests[w][i];
            &&& request.table == plan.table
            &&& can_be_read(request)
            &&& plan.first_requests.contains(request) || (plan.can_follow)(request)
        }
    &&& forall|request: Request| #[trigger]
        plan.first_requests.contains(request) ==> {
            &&& exists|w: int| 0 <= w < requests.len() && #[trigger] requests[w].contains(request)
            &&& forall|v: int, w: int|
                0 <= v < w < requests.len() ==> !(#[trigger] requests[v].contains(request)
                    && #[trigger] requests[w].contains(request))
        }
}

/// The requests of a query for rows of one table.
#[verifier::external_body]
pub struct RequestInjector {
    #[cfg(not(verus_only))]
    shared: Arc<SharedRequests>,
}

impl RequestInjector {
    /// All that each worker reads until the query ends. This never changes: it has the
    /// requests from the start that a worker only sends later.
    pub uninterp spec fn requests(&self) -> Seq<Seq<Request>>;
}

/// What the steps of one worker send requests into. Only that worker reads them.
#[verifier::external_body]
pub struct RequestSender {
    #[cfg(not(verus_only))]
    shared: Arc<SharedRequests>,
    #[cfg(not(verus_only))]
    worker: usize,
}

impl RequestSender {
    pub uninterp spec fn plan(&self) -> RequestPlan;

    /// All that the worker reads until the query ends.
    pub uninterp spec fn requests(&self) -> Seq<Request>;

    /// The requests sent so far.
    pub uninterp spec fn sent(&self) -> Seq<Request>;

    /// Sends a request from a step that is handling rows. Later the worker may be done
    /// reading, and the query fails.
    #[verifier::external_body]
    pub fn send(&mut self, request: ReadRequest)
        requires
            ({
                let viewed = request.view_in(old(self).plan().table);
                &&& can_be_read(viewed)
                &&& (old(self).plan().can_follow)(viewed)
                &&& !old(self).plan().first_requests.contains(viewed)
                &&& !old(self).sent().contains(viewed)
            }),
        ensures
            final(self).plan() == old(self).plan(),
            final(self).requests() == old(self).requests(),
            ({
                let viewed = request.view_in(old(self).plan().table);
                &&& final(self).sent() == old(self).sent().push(viewed)
                &&& final(self).requests().contains(viewed)
            }),
    {
        trusted_body!({
            let read = create_read(&self.shared.table, request);
            let WorkerRequests { requests, rows_left } = &self.shared.by_worker[self.worker];
            let left_before = rows_left.fetch_add(count_rows(&read) as usize, Ordering::Relaxed);
            assert!(left_before > 0, "a request is sent while handling rows");
            requests.push(read);
        })
    }

    /// What counts the rows that come back for the worker's requests.
    #[verifier::external_body]
    pub fn count_handled_rows(&self) -> HandledRows {
        trusted_body!(HandledRows { shared: self.shared.clone(), worker: self.worker })
    }
}

/// Counts the rows a worker is done with, so that it knows when to stop reading.
#[verifier::external_body]
pub struct HandledRows {
    #[cfg(not(verus_only))]
    shared: Arc<SharedRequests>,
    #[cfg(not(verus_only))]
    worker: usize,
}

impl HandledRows {
    /// Notes that the worker is done with `row_count` rows that came back, and has sent
    /// all requests they lead to.
    #[verifier::external_body]
    fn add(&self, row_count: u32) {
        trusted_body!({
            let rows_left = &self.shared.by_worker[self.worker].rows_left;
            let left_before = rows_left.fetch_sub(row_count as usize, Ordering::Relaxed);
            assert!(row_count as usize <= left_before, "a row is handled once");
        })
    }
}

/// An item with some of the rows that came back.
pub trait HoldsRows {
    fn count_rows(&self) -> u32;
}

/// A step that sends requests for the rows it gets, or none. It has to be the one that
/// gets the rows: the worker stops reading once this handled all it read.
///
/// If it is around another step, the scan never ends or the query fails.
pub struct MarkHandled<U> {
    step: U,
    handled_rows: HandledRows,
}

impl<U> MarkHandled<U> {
    pub closed spec fn step(&self) -> U {
        self.step
    }

    pub fn wrap(step: U, handled_rows: HandledRows) -> (wrapped: Self)
        ensures
            wrapped.step() == step,
    {
        MarkHandled { step, handled_rows }
    }
}

impl<I: HoldsRows, O, D: StepDefinition<I, O>, U: Step<I, O, D>> Step<I, O, D> for MarkHandled<U> {
    open spec fn definition(&self) -> D {
        self.step().definition()
    }

    open spec fn invariant(&self) -> bool {
        self.step().invariant()
    }

    open spec fn history(&self) -> Seq<Taken<I, O>> {
        self.step().history()
    }

    open spec fn is_ready(&self) -> bool {
        self.step().is_ready()
    }

    proof fn sends_what_is_defined(&self) {
        self.step.sends_what_is_defined();
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.step.ready_for_more_work()
    }

    fn consume<S: Sender<O>>(
        &mut self,
        item: I,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), StepError> {
        let row_count = item.count_rows();
        self.step.consume(item, sender, io)?;
        self.handled_rows.add(row_count);
        Ok(())
    }

    fn run<S: Sender<O>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<bool, StepError> {
        self.step.run(sender, io)
    }

    fn finish<S: Sender<O>>(&mut self, sender: &mut S) -> Result<bool, StepError> {
        self.step.finish(sender)
    }
}

} // verus!
#[cfg(not(verus_only))]
impl RequestInjector {
    /// The injector of a scan of `table` that begins with `first_requests`, and what
    /// each worker sends its own requests into.
    pub(crate) fn create(
        table: Arc<ParquetTable>,
        first_requests: Vec<ReadRequest>,
        worker_count: usize,
    ) -> (Self, Vec<RequestSender>) {
        let first_requests = first_requests
            .into_iter()
            .map(|request| create_read(&table, request))
            .collect::<Vec<_>>();
        let shared = Arc::new(SharedRequests {
            table,
            first_requests: SegQueue::new(),
            by_worker: (0..worker_count).map(|_| Default::default()).collect(),
        });
        for read in first_requests {
            shared.first_requests.push(read);
        }
        let senders = (0..worker_count).map(|worker| RequestSender {
            shared: shared.clone(),
            worker,
        });
        let senders = senders.collect();
        (Self { shared }, senders)
    }

    pub(crate) fn table(&self) -> &ParquetTable {
        &self.shared.table
    }

    /// What the fetcher of `worker` takes its reads from.
    pub(crate) fn create_receiver(&self, worker: usize) -> RequestReceiver {
        RequestReceiver {
            shared: self.shared.clone(),
            worker,
        }
    }
}

#[cfg(not(verus_only))]
pub(crate) struct RequestReceiver {
    shared: Arc<SharedRequests>,
    worker: usize,
}

#[cfg(not(verus_only))]
impl RootChannelFactory<QueryRowGroupMetadata> for RequestReceiver {
    type Receiver = Self;

    fn build(self, _context: &OperatorBuildContext) -> Self {
        self
    }
}

#[cfg(not(verus_only))]
impl Receiver<QueryRowGroupMetadata> for RequestReceiver {
    /// Whether the worker is done reading: it has nothing left that could make it send
    /// another request. Dispatch takes an empty source as one that is done.
    fn is_empty(&self) -> bool {
        let rows_left = &self.shared.by_worker[self.worker].rows_left;
        self.shared.first_requests.is_empty() && rows_left.load(Ordering::Relaxed) == 0
    }

    /// The worker's own requests come first, so that it gets done with the row groups
    /// it has begun.
    fn try_recv(&self) -> Option<QueryRowGroupMetadata> {
        let WorkerRequests {
            requests,
            rows_left,
        } = &self.shared.by_worker[self.worker];
        requests.pop().or_else(|| {
            let read = self.shared.first_requests.pop()?;
            rows_left.fetch_add(count_rows(&read) as usize, Ordering::Relaxed);
            Some(read)
        })
    }

    fn steal(&self) -> Option<QueryRowGroupMetadata> {
        None
    }
}
