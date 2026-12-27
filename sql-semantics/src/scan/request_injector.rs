//! The queue a scan takes its reads from. An operator that handles rows can send more
//! requests into it while the query runs.
//!
//! None of the functions here has a proof: what they `ensure` is a promise about their
//! code.

use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, worker_count};
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
#[cfg(verus_only)]
use crate::scan::scan_operators::are_pages_of;
use crate::scan::table_reads::Request;
#[cfg(verus_only)]
use crate::scan::table_reads::{ReadRequest, can_be_read, requests_of};
#[cfg(not(verus_only))]
use crossbeam_queue::SegQueue;
use dispatch::DataFlowDispatcher;
#[cfg(not(verus_only))]
use dispatch::waker::waker_set;
#[cfg(not(verus_only))]
use dispatch::{
    OperatorBuildContext, OperatorSpec, Receiver, RootChannelFactory, RootUnaryOperatorFactory,
    shared_work_queue, stealable,
};
use parquet_engine::{DecompressedPage, ParquetTable, QueryRowGroupMetadata};
#[cfg(not(verus_only))]
use parquet_engine::{
    DecompressorFactory, IndexerFactory, RowGroupFetcherFactory, RowGroupInjectorFactory,
    RowSelection,
};
use std::sync::Arc;
#[cfg(not(verus_only))]
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use vstd::prelude::*;

#[cfg(not(verus_only))]
struct SharedRequests {
    table: Arc<ParquetTable>,
    /// Those sent before the query runs that are expected to be in memory. Any worker
    /// takes them.
    first_in_memory: RowGroupInjectorFactory,
    /// The others that were sent before the query runs.
    first_to_read: RowGroupInjectorFactory,
    by_worker: Vec<WorkerRequests>,
}

#[cfg(not(verus_only))]
impl SharedRequests {
    fn are_all_initial_taken(&self) -> bool {
        self.first_in_memory.is_empty() && self.first_to_read.is_empty()
    }
}

/// What only one worker uses.
#[cfg(not(verus_only))]
#[derive(Default)]
struct WorkerRequests {
    /// Sent by the worker while the query runs.
    requests: SegQueue<QueryRowGroupMetadata>,
    /// How many of the initial requests it took.
    taken: AtomicUsize,
    /// Whether it sends no more requests.
    is_closed: AtomicBool,
}

verus! {

/// Which requests a scan can get.
pub ghost struct RequestPlan {
    /// The table to read.
    pub table: ParquetTable,
    /// Sent before the query runs.
    pub initial_requests: Seq<Request>,
    /// Whether a worker may send the request while the query runs.
    pub can_follow: spec_fn(Request) -> bool,
}

/// Whether `requests[w]` can be all that worker `w` reads until the query ends: the
/// initial requests it takes and those it sends itself.
pub open spec fn are_handed_out(plan: RequestPlan, requests: Seq<Seq<Request>>) -> bool {
    &&& forall|w: int, i: int|
        0 <= w < requests.len() && 0 <= i < requests[w].len() ==> {
            let request = #[trigger] requests[w][i];
            &&& request.table == plan.table
            &&& can_be_read(request)
            &&& plan.initial_requests.contains(request) || (plan.can_follow)(request)
        }
    &&& forall|request: Request| #[trigger]
        plan.initial_requests.contains(request) ==> {
            &&& exists|w: int| 0 <= w < requests.len() && #[trigger] requests[w].contains(request)
            &&& forall|v: int, w: int|
                0 <= v < w < requests.len() ==> !(#[trigger] requests[v].contains(request)
                    && #[trigger] requests[w].contains(request))
        }
}

/// The initial requests among `requests`, which are all that one worker reads.
pub open spec fn select_initial_requests(plan: RequestPlan, requests: Seq<Request>) -> Set<Request> {
    requests.to_set().filter(|request: Request| plan.initial_requests.contains(request))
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

    /// The injector for a scan of `table` that begins with `initial_requests`, and what each
    /// worker sends its own requests into. `can_follow` says which those can be.
    #[verifier::external_body]
    pub fn create(
        dispatcher: &DataFlowDispatcher,
        table: &Arc<ParquetTable>,
        initial_requests: Vec<QueryRowGroupMetadata>,
        can_follow: Ghost<spec_fn(Request) -> bool>,
    ) -> (created: (Self, Vec<RequestSender>))
        requires
            forall|i: int|
                0 <= i < initial_requests.len() ==> {
                    let request = #[trigger] requests_of(initial_requests@)[i];
                    &&& request.table == **table
                    &&& can_be_read(request)
                },
            requests_of(initial_requests@).no_duplicates(),
        ensures
            ({
                let (injector, senders) = created;
                let plan = RequestPlan {
                    table: **table,
                    initial_requests: requests_of(initial_requests@),
                    can_follow: can_follow@,
                };
                &&& injector.requests().len() == worker_count(*dispatcher)
                &&& are_handed_out(plan, injector.requests())
                &&& senders.len() == worker_count(*dispatcher)
                &&& forall|w: int|
                    0 <= w < senders.len() ==> {
                        let sender = #[trigger] senders[w];
                        &&& sender.plan() == plan
                        &&& sender.requests() == injector.requests()[w]
                        &&& sender.sent() == Seq::<Request>::empty()
                        &&& !sender.closed()
                    }
            }),
    {
        trusted_body!({
            initial_requests.iter().for_each(check_request);
            let node_count = dispatcher.topology().node_count;
            let (first_in_memory, first_to_read) =
                RowGroupInjectorFactory::from_reads(initial_requests, node_count);
            let worker_count = dispatcher.worker_count();
            let shared = Arc::new(SharedRequests {
                table: table.clone(),
                first_in_memory,
                first_to_read,
                by_worker: (0..worker_count).map(|_| Default::default()).collect(),
            });
            let senders = (0..worker_count).map(|worker| RequestSender {
                shared: shared.clone(),
                worker,
            });
            let senders = senders.collect();
            (Self { shared }, senders)
        })
    }

    /// Reads what the requests ask for, up to the decompressed pages.
    #[verifier::external_body]
    pub fn read_pages(self, dispatcher: &DataFlowDispatcher) -> (pages: BoxedChain<
        DecompressedPage,
    >)
        requires
            self.requests().len() == worker_count(*dispatcher),
        ensures
            pages.worker_count() == worker_count(*dispatcher),
            forall|sent: Seq<Seq<DecompressedPage>>, is_finished: bool| #[trigger]
                pages.can_send(sent, is_finished) ==> are_pages_of(
                    sent.flatten_alt(),
                    self.requests(),
                    is_finished,
                ),
    {
        trusted_body!(self.chain_page_readers(dispatcher))
    }
}

/// What the operators of one worker send requests into. Only that worker reads them.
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
    pub fn send(&mut self, read: QueryRowGroupMetadata)
        requires
            !old(self).closed(),
            ({
                let request = read.request();
                &&& request.table == old(self).plan().table
                &&& can_be_read(request)
                &&& (old(self).plan().can_follow)(request)
                &&& !old(self).plan().initial_requests.contains(request)
                &&& !old(self).sent().contains(request)
            }),
        ensures
            final(self).plan() == old(self).plan(),
            final(self).requests() == old(self).requests(),
            !final(self).closed(),
            final(self).sent() == old(self).sent().push(read.request()),
            final(self).requests().contains(read.request()),
    {
        trusted_body!({
            check_request(&read);
            let WorkerRequests { requests, is_closed, .. } = self.worker_requests();
            assert!(!is_closed.load(Ordering::Relaxed), "no request is sent after closing");
            requests.push(read);
        })
    }

    /// Notes that the worker sends no more requests. It stops reading once it read those
    /// it sent and no initial request is left. Without this the scan never ends.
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

    /// How many of the initial requests the worker takes. Until none are left to take, this
    /// is not known.
    #[verifier::external_body]
    pub fn initial_request_count(&self) -> (count: Option<usize>)
        ensures
            count matches Some(count) ==> count == select_initial_requests(
                self.plan(),
                self.requests(),
            ).len(),
    {
        trusted_body!({
            let are_all_taken = self.shared.are_all_initial_taken();
            are_all_taken.then(|| self.worker_requests().taken.load(Ordering::Relaxed))
        })
    }
}

} // verus!
/// Nothing comes back for a request without a row or a column.
#[cfg(not(verus_only))]
fn check_request(read: &QueryRowGroupMetadata) {
    let has_rows = match read.selection() {
        RowSelection::All => read.num_rows() > 0,
        RowSelection::Range(rows) => !rows.is_empty(),
        RowSelection::Indices(positions) => !positions.is_empty(),
    };
    assert!(has_rows, "a request reads a row");
    assert!(
        !read.projection().indices().is_empty(),
        "a request reads a column"
    );
}

#[cfg(not(verus_only))]
impl RequestInjector {
    /// The operators from the requests to the decompressed pages.
    fn chain_page_readers(self, dispatcher: &DataFlowDispatcher) -> BoxedChain<DecompressedPage> {
        let worker_count = dispatcher.worker_count();
        let workers_left = Arc::new(AtomicUsize::new(worker_count));
        let fetchers = (0..worker_count).map(|worker| {
            // What was expected to be in memory but is not has to stay with this worker,
            // whose operators wait for it. So no other worker shares the queue for those.
            let mut cache_misses = shared_work_queue(1).into_iter();
            RootUnaryOperatorFactory::new(
                RowGroupFetcherFactory::new(
                    self.shared.table.get_read_medium(),
                    true, // reads_ahead_of_cpu_work
                    self.create_receiver(worker),
                    cache_misses.next().unwrap(),
                ),
                self.create_in_memory_receiver(worker),
                workers_left.clone(),
                dispatcher.plan_node_id(),
            )
        });
        let decompressors = (0..worker_count).map(|_| DecompressorFactory {
            use_page_cache: true,
        });
        let pages = OperatorSpec::new(dispatcher.clone(), fetchers)
            .chain(
                stealable(dispatcher.topology()).into_iter().collect(),
                IndexerFactory::create_for_workers(worker_count),
            )
            .chain(
                stealable(dispatcher.topology()).into_iter().collect(),
                decompressors.collect(),
            );
        pages.boxed()
    }

    /// What the fetcher of `worker` takes when it has nothing else to do: requests that
    /// are expected to be in memory.
    fn create_in_memory_receiver(&self, worker: usize) -> InitialRequestsFactory {
        InitialRequestsFactory {
            injector: self.shared.first_in_memory.clone(),
            shared: self.shared.clone(),
            worker,
        }
    }

    /// What the fetcher of `worker` takes its reads from.
    fn create_receiver(&self, worker: usize) -> RequestReceiverFactory {
        RequestReceiverFactory(InitialRequestsFactory {
            injector: self.shared.first_to_read.clone(),
            shared: self.shared.clone(),
            worker,
        })
    }
}

#[cfg(not(verus_only))]
impl RequestSender {
    fn worker_requests(&self) -> &WorkerRequests {
        &self.shared.by_worker[self.worker]
    }
}

#[cfg(not(verus_only))]
struct InitialRequestsFactory {
    injector: RowGroupInjectorFactory,
    shared: Arc<SharedRequests>,
    worker: usize,
}

#[cfg(not(verus_only))]
impl RootChannelFactory<QueryRowGroupMetadata> for InitialRequestsFactory {
    type Receiver = InitialRequests;

    fn build(self, context: &OperatorBuildContext) -> InitialRequests {
        InitialRequests {
            injector: self.injector.build(context),
            shared: self.shared,
            worker: self.worker,
        }
    }
}

/// Hands one worker requests that were sent before the query runs, and counts them.
#[cfg(not(verus_only))]
struct InitialRequests {
    injector: <RowGroupInjectorFactory as RootChannelFactory<QueryRowGroupMetadata>>::Receiver,
    shared: Arc<SharedRequests>,
    worker: usize,
}

#[cfg(not(verus_only))]
impl InitialRequests {
    fn note_taken(&self) {
        let WorkerRequests { taken, .. } = &self.shared.by_worker[self.worker];
        taken.fetch_add(1, Ordering::Relaxed);
        // The operators of another worker may have seen one left and wait for more. Now they
        // can tell that none comes, but nothing else wakes a worker that sleeps.
        if self.shared.are_all_initial_taken() {
            waker_set().notify_all();
        }
    }
}

#[cfg(not(verus_only))]
impl Receiver<QueryRowGroupMetadata> for InitialRequests {
    fn is_empty(&self) -> bool {
        self.injector.is_empty()
    }

    fn try_recv(&self) -> Option<QueryRowGroupMetadata> {
        self.injector.try_recv().inspect(|_| self.note_taken())
    }

    fn steal(&self) -> Option<QueryRowGroupMetadata> {
        self.injector.steal().inspect(|_| self.note_taken())
    }
}

#[cfg(not(verus_only))]
struct RequestReceiverFactory(InitialRequestsFactory);

#[cfg(not(verus_only))]
impl RootChannelFactory<QueryRowGroupMetadata> for RequestReceiverFactory {
    type Receiver = RequestReceiver;

    fn build(self, context: &OperatorBuildContext) -> RequestReceiver {
        RequestReceiver {
            initial_requests: self.0.build(context),
        }
    }
}

/// Hands one worker the requests it sent, and those sent before the query runs.
#[cfg(not(verus_only))]
struct RequestReceiver {
    initial_requests: InitialRequests,
}

#[cfg(not(verus_only))]
impl RequestReceiver {
    fn worker_requests(&self) -> &WorkerRequests {
        &self.initial_requests.shared.by_worker[self.initial_requests.worker]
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
        } = self.worker_requests();
        is_closed.load(Ordering::Relaxed) && requests.is_empty() && self.initial_requests.is_empty()
    }

    /// The worker's own requests come first, so that it gets done with the row groups
    /// it has begun.
    fn try_recv(&self) -> Option<QueryRowGroupMetadata> {
        let own_request = self.worker_requests().requests.pop();
        own_request.or_else(|| self.initial_requests.try_recv())
    }

    fn steal(&self) -> Option<QueryRowGroupMetadata> {
        self.initial_requests.steal()
    }
}
