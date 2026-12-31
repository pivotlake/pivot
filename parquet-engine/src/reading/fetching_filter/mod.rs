//! A scan that applies a filter's conditions itself, while it decodes.
//!
//! An ordinary scan decompresses and decodes every column of a row group
//! at once, and a filter above it drops the rows that fail. This scan
//! fetches the row group the same way, with every column, but decodes it
//! in several reads, so that the columns the conditions do not need are
//! decompressed and decoded only for the rows that pass:
//!
//! 1. The first read decodes the columns of the cheapest conditions, for
//!    every row.
//! 2. The [`FetchingFilter`](operator::FetchingFilter) checks those
//!    conditions and keeps the rows that pass.
//! 3. The next read decodes more columns, for the kept rows only. It
//!    takes them from the row group as it was fetched, so it does not
//!    wait for storage. If it checks further conditions, steps 2 and 3
//!    repeat.
//! 4. The last read decodes every column still missing. Its rows are
//!    joined with the columns kept from the earlier reads, and emitted.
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
//! read 1: decode column a, for every row
//!   each batch [a]:
//!     check a = 5 and keep the rows that pass
//!   after the last batch: 50,000 rows are kept, as [a]
//!
//! read 2: decode column s, for those 50,000 rows
//!   each batch [s]:
//!     put s after the columns kept for the same rows: [a, s]
//!     check s LIKE '%x%' and keep the rows that pass
//!   after the last batch: 2,000 rows are kept, as [a, s]
//!
//! read 3, the last: decode column t, for those 2,000 rows
//!   each batch [t]:
//!     put t after the columns kept for the same rows: [a, s, t]
//!     no condition is left, so emit the rows as [t, s, a]
//! ```
//!
//! The kept rows also have a last column with the position of each row
//! in the row group. The next read decodes the rows at those positions,
//! and only the pages that hold one of them are decompressed.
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
//! The dashed box is the state the gate and the `FetchingFilter` share:
//!
//! ```text
//!  RowGroupFetcher: fetches a row group, with every column
//!        │
//!        ▼
//!  ┌─────────────────────┐
//!  │ FetchedRowGroupGate │ keeps the fetched row group,
//!  └─────────────────────┘ sends on the columns of its first read
//!        │         ┆
//!        │   ┌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌┐
//!        │   ╎ FetchingFilterState ╎ the fetched row groups, the rows
//!        │   └╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌┘ kept, how many rows passed
//!        ▼         ┆
//!  index, decompress, cut, decode ◀────────────────────────────┐
//!        │         ┆                                           │
//!        ▼         ┆                                           │
//!  ┌─────────────────────┐   the next read of a row group:     │
//!  │ FetchingFilter      │   more columns, for the kept rows   │
//!  └─────────────────────┘─────────────────────────────────────┘
//!        │
//!        ▼
//!  the rows that pass every condition, with every column
//! ```
//!
//! Three things differ from an ordinary scan:
//!
//! - **A gate stands after the fetchers.** The fetchers are an ordinary
//!   scan's. The [`FetchedRowGroupGate`] keeps each fetched row group in
//!   the worker's state and lets only its first read through.
//! - **A row group stays with the worker whose gate took it.** Each
//!   worker has its own [`FetchingFilterState`]. Any worker may decode a
//!   batch, but the batch returns to the `FetchingFilter` of that worker,
//!   which holds the row group's kept rows and starts its later reads.
//! - **The indexers wait for reads that may still come.** An indexer
//!   must not finish while a row group may still get another read, so
//!   the scan counts its unfinished row groups. The state counts a row
//!   group from its first read until its last read ends, and the
//!   indexers' receiver is not empty while the count is above 0 (see
//!   [`reads_to_index`]).
//!
//! The modules: [`plan`] orders the columns and the conditions before the
//! scan runs, [`gate`] is the `FetchedRowGroupGate`, [`state`] plans each
//! read, [`operator`] is the `FetchingFilter`, and [`reads_to_index`] is
//! what the indexers take reads from.

mod gate;
mod operator;
mod plan;
mod reads_to_index;
mod state;

pub use plan::FetchingFilterPlan;

use crate::reading::decoding::DecodedBatch;
use crate::reading::scan::{decode_pages, fetch_row_groups, take_row_groups};
use crate::{IndexerFactory, RowGroupBuffer, RowGroupFilter, ScanEqualityPredicate};
use dispatch::{
    DataFlowDispatcher, RecordBatchOperatorSpec, mpsc_channel_to, return_to_worker_mpsc, stealable,
};
use gate::FetchedRowGroupGate;
use operator::FetchingFilterFactory;
use reads_to_index::ReadsToIndex;
use state::FetchingFilterState;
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
    let unfinished_row_groups = Arc::new(AtomicUsize::new(0));
    let states: Vec<_> = (0..worker_count)
        .map(|_| {
            let state = FetchingFilterState::new(plan.clone(), unfinished_row_groups.clone());
            Arc::new(Mutex::new(state))
        })
        .collect();

    // The fetchers are an ordinary scan's. They fetch every column the
    // scan emits.
    let (fetched, _) = fetch_row_groups(
        dispatcher,
        &plan.table,
        plan.columns_in_read_order.clone(),
        filter,
        None,
        &[],
    );
    // Each worker's gate and `FetchingFilter` share the worker's state.
    let gates = states.iter().map(|state| FetchedRowGroupGate {
        state: state.clone(),
    });
    let first_reads = take_row_groups(dispatcher, fetched, gates.collect());
    // Each worker's `FetchingFilter` sends the later reads of its row
    // groups to the worker's indexer.
    let (send_later_reads, later_reads): (Vec<_>, Vec<_>) = (0..worker_count)
        .map(mpsc_channel_to::<RowGroupBuffer>)
        .unzip();
    let reads_to_index = stealable::<RowGroupBuffer>(topology)
        .into_iter()
        .zip(later_reads);
    let reads_to_index = reads_to_index.map(|(first_reads, later_reads)| ReadsToIndex {
        first_reads,
        later_reads,
        unfinished_row_groups: unfinished_row_groups.clone(),
    });
    let pages = first_reads.chain(
        reads_to_index.collect(),
        IndexerFactory::create_for_workers(worker_count),
    );
    // The decoders append each row's position in its row group to the
    // batch. The `FetchingFilter` needs the positions of the rows that pass
    // to select them in the next read.
    let decoded = decode_pages::<DecodedBatch>(
        pages,
        stealable(topology).into_iter().collect(),
        true, // populate_page_cache
        true, // add_row_group_metadata
        eq_predicates,
        None,
    );
    let fetching_filters =
        FetchingFilterFactory::create_for_workers(&plan, states, send_later_reads);
    RecordBatchOperatorSpec::from_spec(
        decoded.chain(
            return_to_worker_mpsc::<DecodedBatch>(worker_count)
                .into_iter()
                .collect(),
            fetching_filters,
        ),
    )
}
