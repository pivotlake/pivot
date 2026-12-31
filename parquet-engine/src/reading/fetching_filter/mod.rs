//! A scan that applies a filter's conditions itself, while it reads.
//!
//! An ordinary scan reads every column of a row group at once, and a
//! filter above it drops the rows that fail. This scan reads a row group
//! in several reads instead, so that the columns the conditions do not
//! need are fetched only for the rows that pass:
//!
//! 1. The first read brings the columns of the cheapest conditions, for
//!    every row.
//! 2. The [`FetchingFilter`](operator::FetchingFilter) checks those
//!    conditions and keeps the rows that pass. It then sends the row group
//!    back to the fetcher.
//! 3. The next read brings more columns, for the kept rows only. If it
//!    checks further conditions, steps 2 and 3 repeat.
//! 4. The last read brings every column still missing. Its rows are joined
//!    with the columns kept from the earlier reads, and emitted.
//!
//! # Example
//!
//! `SELECT t, s, a FROM table WHERE a = 5 AND s LIKE '%x%'`, on a row group
//! of 1,000,000 rows. The plan decides to read the columns in the order
//! `a`, `s`, `t`: the cheapest condition's column first, and the column no
//! condition reads last.
//!
//! A read covers the whole row group. Its rows arrive at the
//! `FetchingFilter` as decoded batches of up to 8,192 rows.
//!
//! ```text
//! read 1: fetch column a, for every row
//!   each batch [a]:
//!     check a = 5 and keep the rows that pass
//!   after the last batch: 50,000 rows are kept, as [a]
//!
//! read 2: fetch column s, for those 50,000 rows
//!   each batch [s]:
//!     put s after the columns kept for the same rows: [a, s]
//!     check s LIKE '%x%' and keep the rows that pass
//!   after the last batch: 2,000 rows are kept, as [a, s]
//!
//! read 3, the last: fetch column t, for those 2,000 rows
//!   each batch [t]:
//!     put t after the columns kept for the same rows: [a, s, t]
//!     no condition is left, so emit the rows as [t, s, a]
//! ```
//!
//! The kept rows also have a last column with the position of each row
//! in the row group. The next read fetches the rows at those positions.
//!
//! The batches of read 2 are not the batches of read 1. Read 2 decodes
//! only the 50,000 rows that passed, so its batches start and end at
//! different rows. A batch of read 2 says which of the kept rows it holds
//! by their index among them, and the columns kept for those rows are
//! collected from the kept batches they lie in.
//!
//! # Adapting to the data
//!
//! How much a read brings adapts to what the worker has seen so far (see
//! `FetchingFilterState::plan_read`). Where most rows pass, the first read
//! of a row group is also its last: it brings every column, as an ordinary
//! scan does.
//!
//! # The stages of one worker
//!
//! The dashed box is the state the fetcher and
//! the `FetchingFilter` share:
//!
//! ```text
//!  the scan's queues: row groups nobody has read
//!        │
//!        ▼
//!  ┌────────────────────────────────┐   row groups needing more columns
//!  │ RowGroupFetcher                │◀──────────────────────────────────┐
//!  │   QueryRowGroupMetadataBuilder │                                   │
//!  └────────────────────────────────┘                                   │
//!        │         ▲                                                    │
//!        │         ┆ what to read next: columns and rows                │
//!        │   ┌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌┐                                    │
//!        │   ╎ FetchingFilterState ╎                                    │
//!        │   └╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌┘                                    │
//!        │         ▲                                                    │
//!        ▼         ┆ rows kept, fraction of rows that passed            │
//!  index, decompress, cut, decode                                       │
//!        │         ┆                                                    │
//!        ▼         ┆                                                    │
//!  ┌────────────────────────────────┐                                   │
//!  │ FetchingFilter                 │───────────────────────────────────┘
//!  └────────────────────────────────┘
//!        │
//!        ▼
//!  the rows that pass every condition, with every column
//! ```
//!
//! Three things differ from an ordinary scan:
//!
//! - **A row group stays with the worker that claimed it.** Each worker
//!   has its own [`FetchingFilterState`]. Any worker may decode a batch,
//!   but the batch returns to the `FetchingFilter` of the claiming worker,
//!   and that worker's fetcher issues the row group's later reads. A
//!   worker takes a new row group only while it has few unfinished ones,
//!   so that no worker ends up with most of the scan's work.
//! - **The fetcher asks the state what to read.** It builds the metadata
//!   of each read through its [`QueryRowGroupMetadataBuilder`], which asks
//!   the worker's state for the columns and rows of the row group's next
//!   read.
//! - **The fetchers wait for row groups that may come back.** A fetcher
//!   must not finish while a row group may still need another read, so the
//!   scan counts its unfinished row groups. The state counts a row group
//!   from its first read until its last read ends, and the fetchers'
//!   receiver is not empty while the count is above 0 (see [`receivers`]).
//!
//! The modules: [`plan`] orders the columns and the conditions before the
//! scan runs, [`state`] plans each read, [`operator`] is the
//! `FetchingFilter`, and [`receivers`] is what the fetchers take row groups
//! from.

mod operator;
mod plan;
mod receivers;
mod state;

pub use plan::FetchingFilterPlan;
pub(crate) use state::FetchingFilterState;

use crate::reading::decoding::DecodedBatch;
use crate::reading::fetching::{QueryRowGroupMetadataBuilder, ScanSource, create_scan_source};
use crate::reading::scan::decode_pages;
use crate::types::metadata::QueryRowGroupMetadata;
use crate::{
    IndexerFactory, RowGroupBuffer, RowGroupFetcherFactory, RowGroupFilter, ScanEqualityPredicate,
};
use dispatch::{
    DataFlowDispatcher, MpscReceiver, OperatorFactory, OperatorSpec, RecordBatchOperatorSpec,
    RootUnaryOperatorFactory, mpsc_channel_to, return_to_worker_mpsc, shared_work_queue, stealable,
};
use operator::FetchingFilterFactory;
use receivers::InMemoryInjectorWithUnfinishedRowGroups;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

/// Builds a scan of the table of `plan` that applies the plan's conditions
/// itself (see the module docs for how).
///
/// The scan emits the rows that pass every condition, with every column of
/// the plan's projection. `filter` and `eq_predicates` prune row groups as
/// they do in an ordinary scan.
pub fn table_input_with_fetching_filter(
    dispatcher: &DataFlowDispatcher,
    plan: FetchingFilterPlan,
    filter: Option<RowGroupFilter>,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
) -> RecordBatchOperatorSpec {
    let plan = Arc::new(plan);
    let worker_count = dispatcher.worker_count();
    let topology = dispatcher.topology();
    // Each worker's fetcher and `FetchingFilter` share two things: the
    // worker's state, and a channel that sends a row group back to the
    // fetcher for its next read.
    let unfinished_row_groups = Arc::new(AtomicUsize::new(0));
    let states: Vec<_> = (0..worker_count)
        .map(|_| {
            let state = FetchingFilterState::new(plan.clone(), unfinished_row_groups.clone());
            Arc::new(Mutex::new(state))
        })
        .collect();
    let (send_row_groups_needing_more_columns, row_groups_needing_more_columns): (Vec<_>, Vec<_>) =
        (0..worker_count).map(mpsc_channel_to::<usize>).unzip();

    let fetchers = create_fetchers(
        dispatcher,
        &plan,
        filter,
        &states,
        row_groups_needing_more_columns,
        &unfinished_row_groups,
    );
    let pages = OperatorSpec::new(dispatcher.clone(), fetchers).chain(
        stealable::<RowGroupBuffer>(topology).into_iter().collect(),
        IndexerFactory::create_for_workers(worker_count),
    );
    // The decoders append each row's position in its row group to the
    // batch. The `FetchingFilter` needs the positions of the rows that pass
    // to ask for them in the next read.
    let decoded = decode_pages::<DecodedBatch>(
        pages,
        stealable(topology).into_iter().collect(),
        true, // populate_page_cache
        true, // add_row_group_metadata
        eq_predicates,
        None,
    );
    let fetching_filters = FetchingFilterFactory::create_for_workers(
        &plan,
        states,
        send_row_groups_needing_more_columns,
    );
    RecordBatchOperatorSpec::from_spec(
        decoded.chain(
            return_to_worker_mpsc::<DecodedBatch>(worker_count)
                .into_iter()
                .collect(),
            fetching_filters,
        ),
    )
}

/// Creates the fetcher of each worker. Worker `i` gets `states[i]` and
/// `row_groups_needing_more_columns[i]`.
///
/// The fetcher differs from an ordinary scan's in two ways. It takes the
/// row groups it expects to be in memory from an
/// [`InMemoryInjectorWithUnfinishedRowGroups`]. And it builds the metadata of each
/// read from the worker's state.
fn create_fetchers(
    dispatcher: &DataFlowDispatcher,
    plan: &FetchingFilterPlan,
    filter: Option<RowGroupFilter>,
    states: &[Arc<Mutex<FetchingFilterState>>],
    row_groups_needing_more_columns: Vec<MpscReceiver<usize>>,
    unfinished_row_groups: &Arc<AtomicUsize>,
) -> Vec<impl OperatorFactory<RowGroupBuffer> + 'static> {
    let ScanSource {
        in_memory_injector,
        read_injector,
        ..
    } = create_scan_source(
        &plan.table,
        plan.columns_in_read_order.clone(),
        filter,
        None,
        dispatcher.topology().node_count,
        &[],
    );
    let siblings = Arc::new(AtomicUsize::new(states.len()));
    let mut fetchers = Vec::with_capacity(states.len());
    for (state, row_groups_needing_more_columns) in
        states.iter().zip(row_groups_needing_more_columns)
    {
        // A row group expected to be in memory may turn out to need a read
        // after all. It then waits in a queue of cache misses. An ordinary
        // scan shares one such queue between its workers. Here each worker
        // has its own queue, because only its own state knows the read. A
        // next read whose columns are not in the page cache waits there
        // too.
        let own_cache_misses = shared_work_queue::<QueryRowGroupMetadata>(1).into_iter();
        let own_cache_misses = own_cache_misses.last().expect("one endpoint was asked for");
        let row_groups_expected_in_memory = InMemoryInjectorWithUnfinishedRowGroups {
            in_memory_injector: in_memory_injector.clone(),
            row_groups_needing_more_columns,
            unfinished_row_groups: unfinished_row_groups.clone(),
            state: state.clone(),
        };
        let fetcher = RowGroupFetcherFactory::new(
            plan.table.get_read_medium(),
            true, // reads_ahead_of_cpu_work
            read_injector.clone(),
            own_cache_misses,
        )
        .build_metadata_with(QueryRowGroupMetadataBuilder::FetchingFilterReads(
            state.clone(),
        ));
        fetchers.push(RootUnaryOperatorFactory::new(
            fetcher,
            row_groups_expected_in_memory,
            siblings.clone(),
            dispatcher.plan_node_id(),
        ));
    }
    fetchers
}
