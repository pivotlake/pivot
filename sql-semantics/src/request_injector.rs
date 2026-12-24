//! The queue a scan takes its reads from. A step that handles rows can send more
//! requests into it while the query runs.
//!
//! Verus does not read this file. It has to do what `table_reads` says.

use crate::parquet_scan::UnsupportedScan;
use crate::table_reads::{ReadRequest, RowSelection};
use crossbeam_queue::SegQueue;
use dispatch::waker::waker_set;
use dispatch::{OperatorBuildContext, Projection, Receiver, RootChannelFactory};
use parquet_engine::{ParquetTable, QueryRowGroupMetadata};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// How many rows a query asked for and did not handle yet, over the requests of all
/// its injectors. A row two requests ask for counts twice.
///
/// Handling a row can send another request into any of the injectors, so none of
/// their scans is over before this is zero.
#[derive(Clone, Default)]
pub struct RowsLeft(Arc<AtomicUsize>);

impl RowsLeft {
    /// Notes that a step is done with `row_count` of the rows, and has sent all
    /// requests they lead to.
    pub fn mark_handled(&self, row_count: usize) {
        let left_before = self.0.fetch_sub(row_count, Ordering::AcqRel);
        assert!(row_count <= left_before, "a row is handled once");
        if row_count == left_before {
            // Workers waiting for more to read have to see that nothing comes.
            waker_set().notify_all();
        }
    }
}

/// The requests of a query for rows of one table.
#[derive(Clone)]
pub struct RequestInjector {
    shared: Arc<SharedRequests>,
    rows_left: RowsLeft,
}

struct SharedRequests {
    table: Arc<ParquetTable>,
    /// Sent before the query runs. Any worker takes them.
    first_requests: SegQueue<QueryRowGroupMetadata>,
    /// Sent while the query runs, by the worker that sent them. Only that worker
    /// takes them.
    requests_of_workers: Vec<SegQueue<QueryRowGroupMetadata>>,
}

impl RequestInjector {
    pub fn new(
        table: Arc<ParquetTable>,
        worker_count: usize,
        rows_left: &RowsLeft,
    ) -> Result<Self, UnsupportedScan> {
        let mut row_groups = table.row_groups().iter();
        if row_groups.any(|row_group| row_group.deleted_rows.is_some()) {
            return Err(UnsupportedScan::DeletedRows);
        }
        Ok(Self {
            shared: Arc::new(SharedRequests {
                table,
                first_requests: SegQueue::new(),
                requests_of_workers: (0..worker_count).map(|_| SegQueue::new()).collect(),
            }),
            rows_left: rows_left.clone(),
        })
    }

    pub(crate) fn table(&self) -> &ParquetTable {
        &self.shared.table
    }

    /// Sends a request any worker can read. Only for before the query runs.
    pub fn send_first(&self, request: ReadRequest) {
        let (read, row_count) = self.create_read(request);
        self.rows_left.0.fetch_add(row_count, Ordering::AcqRel);
        self.shared.first_requests.push(read);
    }

    /// Sends a request `worker` reads, from a step that runs on that worker. The step
    /// has to be handling rows, or the scan is over and nothing would come back.
    pub fn send(&self, worker: usize, request: ReadRequest) {
        let (read, row_count) = self.create_read(request);
        let left_before = self.rows_left.0.fetch_add(row_count, Ordering::AcqRel);
        assert!(left_before > 0, "a request is sent while handling rows");
        self.shared.requests_of_workers[worker].push(read);
    }

    /// The read for `request`, and how many rows it asks for.
    fn create_read(&self, request: ReadRequest) -> (QueryRowGroupMetadata, usize) {
        let ReadRequest {
            row_group,
            columns,
            selection,
        } = request;
        let (row_count, selection) = match selection {
            RowSelection::All => {
                let row_count = self.table().row_groups()[row_group].num_rows as usize;
                (row_count, parquet_engine::RowSelection::All)
            }
            RowSelection::Positions(positions) => (
                positions.len(),
                parquet_engine::RowSelection::Indices(positions.into()),
            ),
        };
        // Nothing comes back for such a request.
        assert!(row_count > 0, "a request reads a row");
        assert!(!columns.is_empty(), "a request reads a column");
        let read = QueryRowGroupMetadata::new(
            self.table(),
            row_group,
            selection,
            Arc::new(Projection::columns(columns)),
        );
        (read, row_count)
    }

    /// What the fetcher of `worker` takes its reads from.
    pub(crate) fn create_receiver(&self, worker: usize) -> RequestReceiver {
        RequestReceiver {
            shared: self.shared.clone(),
            rows_left: self.rows_left.clone(),
            worker,
        }
    }
}

pub(crate) struct RequestReceiver {
    shared: Arc<SharedRequests>,
    rows_left: RowsLeft,
    worker: usize,
}

impl RootChannelFactory<QueryRowGroupMetadata> for RequestReceiver {
    type Receiver = Self;

    fn build(self, _context: &OperatorBuildContext) -> Self {
        self
    }
}

impl Receiver<QueryRowGroupMetadata> for RequestReceiver {
    /// Whether nothing can come any more. Dispatch takes an empty source as one that
    /// is done.
    fn is_empty(&self) -> bool {
        self.rows_left.0.load(Ordering::Acquire) == 0
    }

    /// The worker's own requests come first, so that it gets done with the row groups
    /// it has begun.
    fn try_recv(&self) -> Option<QueryRowGroupMetadata> {
        self.shared.requests_of_workers[self.worker]
            .pop()
            .or_else(|| self.shared.first_requests.pop())
    }

    fn steal(&self) -> Option<QueryRowGroupMetadata> {
        None
    }
}
