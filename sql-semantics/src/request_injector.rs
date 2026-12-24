//! The queue a scan takes its reads from. A step that handles rows can send more
//! requests into it while the query runs.
//!
//! Verus does not read this file. It has to do what `table_reads` says.

use crate::parquet_scan::UnsupportedScan;
use crate::table_reads::{ReadRequest, RowSelection};
use crossbeam_queue::SegQueue;
use dispatch::{OperatorBuildContext, Projection, Receiver, RootChannelFactory};
use parquet_engine::{ParquetTable, QueryRowGroupMetadata};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// The requests of a query for rows of one table.
#[derive(Clone)]
pub struct RequestInjector {
    shared: Arc<SharedRequests>,
}

struct SharedRequests {
    table: Arc<ParquetTable>,
    /// Sent before the query runs. Any worker takes them.
    first_requests: SegQueue<QueryRowGroupMetadata>,
    by_worker: Vec<WorkerRequests>,
}

/// What only one worker uses.
#[derive(Default)]
struct WorkerRequests {
    /// Sent by the worker while the query runs.
    requests: SegQueue<QueryRowGroupMetadata>,
    /// The rows of the requests it took or sent that it did not handle yet. A row two
    /// requests ask for counts twice.
    rows_left: AtomicUsize,
}

impl RequestInjector {
    pub fn new(table: Arc<ParquetTable>, worker_count: usize) -> Result<Self, UnsupportedScan> {
        let mut row_groups = table.row_groups().iter();
        if row_groups.any(|row_group| row_group.deleted_rows.is_some()) {
            return Err(UnsupportedScan::DeletedRows);
        }
        Ok(Self {
            shared: Arc::new(SharedRequests {
                table,
                first_requests: SegQueue::new(),
                by_worker: (0..worker_count).map(|_| Default::default()).collect(),
            }),
        })
    }

    pub(crate) fn table(&self) -> &ParquetTable {
        &self.shared.table
    }

    /// Sends a request any worker can read. Only for before the query runs.
    pub fn send_first(&self, request: ReadRequest) {
        self.shared.first_requests.push(self.create_read(request));
    }

    /// Sends a request `worker` reads, from a step that runs on that worker. The step
    /// has to be handling rows, or the worker may be done reading.
    pub fn send(&self, worker: usize, request: ReadRequest) {
        let read = self.create_read(request);
        let WorkerRequests {
            requests,
            rows_left,
        } = &self.shared.by_worker[worker];
        let left_before = rows_left.fetch_add(count_rows(&read), Ordering::Relaxed);
        assert!(left_before > 0, "a request is sent while handling rows");
        requests.push(read);
    }

    /// Notes that `worker` is done with `row_count` of its rows, and has sent all
    /// requests they lead to.
    pub fn mark_handled(&self, worker: usize, row_count: usize) {
        let rows_left = &self.shared.by_worker[worker].rows_left;
        let left_before = rows_left.fetch_sub(row_count, Ordering::Relaxed);
        assert!(row_count <= left_before, "a row is handled once");
    }

    fn create_read(&self, request: ReadRequest) -> QueryRowGroupMetadata {
        let ReadRequest {
            row_group,
            columns,
            selection,
        } = request;
        let selection = match selection {
            RowSelection::All => parquet_engine::RowSelection::All,
            RowSelection::Positions(positions) => {
                parquet_engine::RowSelection::Indices(positions.into())
            }
        };
        // Nothing comes back for such a request.
        assert!(!columns.is_empty(), "a request reads a column");
        let read = QueryRowGroupMetadata::new(
            self.table(),
            row_group,
            selection,
            Arc::new(Projection::columns(columns)),
        );
        assert!(count_rows(&read) > 0, "a request reads a row");
        read
    }

    /// What the fetcher of `worker` takes its reads from.
    pub(crate) fn create_receiver(&self, worker: usize) -> RequestReceiver {
        RequestReceiver {
            shared: self.shared.clone(),
            worker,
        }
    }
}

pub(crate) struct RequestReceiver {
    shared: Arc<SharedRequests>,
    worker: usize,
}

impl RootChannelFactory<QueryRowGroupMetadata> for RequestReceiver {
    type Receiver = Self;

    fn build(self, _context: &OperatorBuildContext) -> Self {
        self
    }
}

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
            rows_left.fetch_add(count_rows(&read), Ordering::Relaxed);
            Some(read)
        })
    }

    fn steal(&self) -> Option<QueryRowGroupMetadata> {
        None
    }
}

/// How many rows `read` asks for.
pub(crate) fn count_rows(read: &QueryRowGroupMetadata) -> usize {
    match read.selection() {
        parquet_engine::RowSelection::All => read.num_rows() as usize,
        parquet_engine::RowSelection::Range(rows) => rows.len(),
        parquet_engine::RowSelection::Indices(positions) => positions.len(),
    }
}
