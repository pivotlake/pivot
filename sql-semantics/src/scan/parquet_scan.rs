//! Pivot's scan of a Parquet table, for proved code to chain operators to.
//!
//! Verus does not read this file. It has to do what `scan_operators` says.

use crate::pipeline::chain::{Chain, ReturnsToWorker, VerifiedOperatorFactory};
use crate::pipeline::run_on_dispatch::TrustedOperator;
use crate::pipeline::verified_operator::SendsRows;
use crate::scan::request_injector::{AnsweredRequest, RequestInjector, RequestSender};
use crate::scan::scan_condition::ScanCondition;
use crate::scan::scan_operators::{CutRequestsDefinition, DecodeRange, Page, Table};
use crate::scan::table_reads::{ReadRequest, Request, RowSelection};
use arrow_array::RecordBatch;
use dispatch::{
    DataFlowDispatcher, OperatorSpec, Projection, RECORD_BATCH_SIZE, RootUnaryOperatorFactory,
    UnaryFactory, shared_work_queue, stealable,
};
use parquet_engine::{
    DecoderFactory, DecompressedPage, DecompressorFactory, IndexerFactory, ParquetTable,
    PushedPredicate, QueryRowGroupMetadata, RangeCutterFactory, RowGroupFetcherFactory,
    WorkerAllocator, equality_predicates, table_input_with_filter_and_eq_predicates,
};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use vstd::prelude::{FnSpec, Ghost};

impl ReturnsToWorker for DecompressedPage {
    fn worker_id(&self) -> usize {
        self.worker_id
    }
}

impl Page for DecompressedPage {}

impl DecodeRange for parquet_engine::DecodeRange {
    fn read_request(&self) -> AnsweredRequest {
        AnsweredRequest {
            read: self.metadata().clone(),
        }
    }

    fn read_first_row(&self) -> u32 {
        self.rows().start
    }
}

/// How many rows `read` asks for.
pub(crate) fn count_rows(read: &QueryRowGroupMetadata) -> u32 {
    match read.selection() {
        parquet_engine::RowSelection::All => read.num_rows() as u32,
        parquet_engine::RowSelection::Range(rows) => rows.len() as u32,
        parquet_engine::RowSelection::Indices(positions) => positions.len() as u32,
    }
}

/// The read of `table` that `request` asks for.
pub(crate) fn create_read(table: &ParquetTable, request: ReadRequest) -> QueryRowGroupMetadata {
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
    let columns = Arc::new(Projection::columns(columns));
    let read = QueryRowGroupMetadata::new(table, row_group, selection, columns);
    assert!(count_rows(&read) > 0, "a request reads a row");
    read
}

/// The range cutter of pivot's scan.
pub type RangeCutter = TrustedOperator<
    <RangeCutterFactory as UnaryFactory<DecompressedPage, parquet_engine::DecodeRange>>::Unary,
    CutRequestsDefinition,
>;

/// The page decoder of pivot's scan.
pub type Decoder = TrustedOperator<
    <DecoderFactory as UnaryFactory<parquet_engine::DecodeRange, RecordBatch>>::Unary,
    SendsRows<parquet_engine::DecodeRange>,
>;

/// Why proved code cannot scan a table.
#[derive(Debug, PartialEq, thiserror::Error)]
pub enum UnsupportedScan {
    /// The decoder gathers the rows left of several ranges into one batch, which can
    /// be of different reads.
    #[error("the table has deleted rows")]
    DeletedRows,
}

/// A Parquet table, scanned by the workers of a dispatcher.
pub struct ParquetScan {
    dispatcher: DataFlowDispatcher,
    table: Arc<ParquetTable>,
}

impl ParquetScan {
    pub fn new(
        dispatcher: &DataFlowDispatcher,
        table: Arc<ParquetTable>,
    ) -> Result<Self, UnsupportedScan> {
        let mut row_groups = table.row_groups().iter();
        if row_groups.any(|row_group| row_group.deleted_rows.is_some()) {
            return Err(UnsupportedScan::DeletedRows);
        }
        Ok(Self {
            dispatcher: dispatcher.clone(),
            table,
        })
    }
}

impl Table for ParquetScan {
    type Page = DecompressedPage;
    type Range = parquet_engine::DecodeRange;
    type Batch = RecordBatch;
    type RangeCutter = RangeCutter;
    type Decoder = Decoder;

    fn count_row_groups(&self) -> usize {
        self.table.row_groups().len()
    }

    fn count_rows(&self, row_group: usize) -> u32 {
        self.table.row_groups()[row_group].num_rows as u32
    }

    fn count_workers(&self) -> usize {
        let count = self.dispatcher.worker_count();
        assert!(count > 0, "a query needs a worker to run on");
        count
    }

    fn scan(&self, columns: Vec<usize>, conditions: Vec<ScanCondition>) -> Chain<RecordBatch> {
        let schema = self.table.schema();
        let predicates: Vec<PushedPredicate> = conditions
            .into_iter()
            .filter_map(|condition| condition.into_predicate(&columns, schema))
            .collect();
        let batches = table_input_with_filter_and_eq_predicates(
            &self.dispatcher,
            &Arc::new(self.table.prune_row_groups(&predicates)),
            Projection::columns(columns),
            false, // add_row_group_metadata
            None,
            None,
            Arc::new(equality_predicates(&predicates)),
        );
        Chain::from_batches(batches)
    }

    fn create_injector(
        &self,
        initial_requests: Vec<ReadRequest>,
        _can_follow: Ghost<FnSpec<(Request,), bool>>,
    ) -> (RequestInjector, Vec<RequestSender>) {
        RequestInjector::create(
            self.table.clone(),
            initial_requests,
            self.count_workers(),
            self.dispatcher.topology().node_count,
        )
    }

    fn read_pages(&self, injector: RequestInjector) -> Chain<DecompressedPage> {
        let worker_count = self.count_workers();
        let topology = self.dispatcher.topology();
        let workers_left = Arc::new(AtomicUsize::new(worker_count));
        let fetchers = (0..worker_count).map(|worker| {
            // What was expected to be in memory but is not has to stay with this worker,
            // whose operators wait for it. So no other worker shares the queue for those.
            let mut cache_misses = shared_work_queue(1).into_iter();
            RootUnaryOperatorFactory::new(
                RowGroupFetcherFactory::new(
                    injector.table().get_read_medium(),
                    true, // reads_ahead_of_cpu_work
                    injector.create_receiver(worker),
                    cache_misses.next().unwrap(),
                ),
                injector.create_in_memory_receiver(worker),
                workers_left.clone(),
                self.dispatcher.plan_node_id(),
            )
        });
        let decompressors = (0..worker_count).map(|_| DecompressorFactory {
            use_page_cache: true,
        });
        let pages = OperatorSpec::new(self.dispatcher.clone(), fetchers)
            .chain(
                stealable(topology).into_iter().collect(),
                IndexerFactory::create_for_workers(worker_count),
            )
            .chain(
                stealable(topology).into_iter().collect(),
                decompressors.collect(),
            );
        Chain::from_spec(pages)
    }

    fn create_range_cutters(&self) -> Vec<VerifiedOperatorFactory<RangeCutter>> {
        let factories = (0..self.count_workers()).map(|_| RangeCutterFactory {
            // Predicates make it leave out row groups.
            eq_predicates: Arc::default(),
            outstanding_row_groups: None,
            allocator: Arc::new(WorkerAllocator::new()),
        });
        factories
            .map(VerifiedOperatorFactory::from_dispatch)
            .collect()
    }

    fn create_decoders(&self) -> Vec<VerifiedOperatorFactory<Decoder>> {
        let factories = (0..self.count_workers()).map(|_| DecoderFactory {
            batch_size: RECORD_BATCH_SIZE,
            add_row_group_metadata: false,
            allocator: Arc::new(WorkerAllocator::new()),
        });
        factories
            .map(VerifiedOperatorFactory::from_dispatch)
            .collect()
    }
}
