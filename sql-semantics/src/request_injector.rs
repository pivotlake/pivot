//! The queue a scan takes its reads from. A step that handles rows can send more
//! requests into it while the query runs.
//!
//! None of the functions here has a proof: what they `ensure` is a promise about their
//! code.

#[cfg(not(verus_only))]
use crate::parquet_scan::{count_rows, create_read};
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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
    /// How many of the first requests it took.
    taken: AtomicUsize,
    /// Whether it sends no more requests.
    is_closed: AtomicBool,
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

/// The first requests among `requests`, which are all that one worker reads.
pub open spec fn select_first_requests(plan: RequestPlan, requests: Seq<Request>) -> Set<Request> {
    requests.to_set().filter(|request: Request| plan.first_requests.contains(request))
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

    /// Whether the worker sends no more requests.
    pub uninterp spec fn closed(&self) -> bool;

    #[verifier::external_body]
    pub fn send(&mut self, request: ReadRequest)
        requires
            !old(self).closed(),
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
            !final(self).closed(),
            ({
                let viewed = request.view_in(old(self).plan().table);
                &&& final(self).sent() == old(self).sent().push(viewed)
                &&& final(self).requests().contains(viewed)
            }),
    {
        trusted_body!({
            let read = create_read(&self.shared.table, request);
            let WorkerRequests { requests, is_closed, .. } = self.worker_requests();
            assert!(!is_closed.load(Ordering::Relaxed), "no request is sent after closing");
            requests.push(read);
        })
    }

    /// Notes that the worker sends no more requests. It stops reading once it read those
    /// it sent and no first request is left. Without this the scan never ends.
    #[verifier::external_body]
    pub fn close(&mut self)
        ensures
            final(self).plan() == old(self).plan(),
            final(self).requests() == old(self).requests(),
            final(self).sent() == old(self).sent(),
            final(self).closed(),
    {
        trusted_body!(self.worker_requests().is_closed.store(true, Ordering::Relaxed))
    }

    #[verifier::external_body]
    pub fn is_closed(&self) -> (is_closed: bool)
        ensures
            is_closed == self.closed(),
    {
        trusted_body!(self.worker_requests().is_closed.load(Ordering::Relaxed))
    }

    /// How many of the first requests the worker takes. Until none are left to take, this
    /// is not known.
    #[verifier::external_body]
    pub fn count_first_requests(&self) -> (count: Option<usize>)
        ensures
            count matches Some(count) ==> count == select_first_requests(
                self.plan(),
                self.requests(),
            ).len(),
    {
        trusted_body!({
            let is_all_taken = self.shared.first_requests.is_empty();
            is_all_taken.then(|| self.worker_requests().taken.load(Ordering::Relaxed))
        })
    }
}

/// The request that rows came back for.
#[verifier::external_body]
pub struct AnsweredRequest {
    #[cfg(not(verus_only))]
    pub(crate) read: QueryRowGroupMetadata,
}

impl View for AnsweredRequest {
    type V = Request;

    uninterp spec fn view(&self) -> Request;
}

impl AnsweredRequest {
    #[verifier::external_body]
    pub fn row_group(&self) -> (row_group: usize)
        ensures
            row_group == self@.row_group,
    {
        trusted_body!(self.read.index())
    }

    #[verifier::external_body]
    pub fn columns(&self) -> (columns: &[usize])
        ensures
            columns@ == self@.columns,
    {
        trusted_body!(self.read.projection().indices())
    }

    /// How many rows the request asks for.
    #[verifier::external_body]
    pub fn count_rows(&self) -> (row_count: u32)
        ensures
            row_count == self@.positions.len(),
    {
        trusted_body!(count_rows(&self.read))
    }
}

impl Clone for AnsweredRequest {
    #[verifier::external_body]
    fn clone(&self) -> (cloned: Self)
        ensures
            cloned@ == self@,
    {
        trusted_body!(AnsweredRequest { read: self.read.clone() })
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
impl RequestSender {
    fn worker_requests(&self) -> &WorkerRequests {
        &self.shared.by_worker[self.worker]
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
    /// Whether the worker is done reading. Dispatch takes an empty source as one that is
    /// done.
    fn is_empty(&self) -> bool {
        let WorkerRequests {
            requests,
            is_closed,
            ..
        } = &self.shared.by_worker[self.worker];
        is_closed.load(Ordering::Relaxed)
            && requests.is_empty()
            && self.shared.first_requests.is_empty()
    }

    /// The worker's own requests come first, so that it gets done with the row groups
    /// it has begun.
    fn try_recv(&self) -> Option<QueryRowGroupMetadata> {
        let WorkerRequests {
            requests, taken, ..
        } = &self.shared.by_worker[self.worker];
        requests.pop().or_else(|| {
            let read = self.shared.first_requests.pop()?;
            taken.fetch_add(1, Ordering::Relaxed);
            Some(read)
        })
    }

    fn steal(&self) -> Option<QueryRowGroupMetadata> {
        None
    }
}
