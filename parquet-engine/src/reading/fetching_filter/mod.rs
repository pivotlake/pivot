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
//!    conditions on each decoded batch. The rows that pass are kept.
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
//! A read covers the whole row group. Its rows are decoded in batches of
//! up to 8,192 rows.
//!
//! ```text
//! read 1: decode column a, for every row
//!   each batch [a]:
//!     check a = 5 and keep the rows that pass
//!   after the last batch: 50,000 rows are kept, as [a]
//!
//! read 2: decode column s, for those 50,000 rows
//!   each batch [s]:
//!     check s LIKE '%x%'
//!     put s of the rows that pass after the columns kept for them: [a, s]
//!   after the last batch: 2,000 rows are kept, as [a, s]
//!
//! read 3, the last: decode column t, for those 2,000 rows
//!   each batch [t]:
//!     no condition is left
//!     put t after the columns kept for the same rows: [a, s, t]
//!     emit the rows as [t, s, a]
//! ```
//!
//! A condition is checked on the batch of the read that decodes its
//! columns, without the columns of earlier reads. The plan makes that
//! possible: conditions that have a column in common are checked in the
//! same read.
//!
//! The kept rows also have a last column with the position of each row
//! in the row group. The next read decodes the rows at those positions,
//! and only the pages that hold one of them are decompressed.
//!
//! The batches of read 2 are not the batches of read 1. Read 2 decodes
//! only the 50,000 rows that passed, so its batches start and end at
//! different rows. A batch of read 2 says which of the kept rows it holds
//! by their index among them, and that is how the columns kept for a row
//! are found.
//!
//! # Adapting to the data
//!
//! How much a read brings adapts to what the worker has seen so far (see
//! `FetchedRowGroupGate::plan_read`). Where most rows pass, the first read
//! of a row group is also its last: it brings every column, as an ordinary
//! scan does.
//!
//! # The stages
//!
//! ```text
//!  RowGroupFetcher: fetches a row group, with every column
//!        │
//!        ▼
//!  ┌─────────────────────┐  keeps the fetched row group, plans its
//!  │ FetchedRowGroupGate │  reads, and sends on one read at a time
//!  └─────────────────────┘◀╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌┐
//!        │  a read: some columns, for some rows                    ┆
//!        ▼                                                         ┆
//!  index, decompress, cut, decode                                  ┆
//!        │  decoded batches                                        ┆
//!        ▼                                                         ┆
//!  ┌─────────────────────┐  how each batch went: how many rows     ┆
//!  │ FetchingFilter      │  it had, and the rows that passed, to   ┆
//!  └─────────────────────┘  keep for the row group's next read     ┆
//!        │                ╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌┘
//!        ▼
//!  the rows that pass every condition, with every column
//! ```
//!
//! Two operators are added to an ordinary scan's stages:
//!
//! - **The [`FetchedRowGroupGate`], after the fetchers.** The fetchers
//!   are an ordinary scan's. The gate of the worker that takes a fetched
//!   row group keeps it, and plans every read of it. It sends on the next
//!   read once it has heard about every batch of the read before.
//! - **The `FetchingFilter`, after the decoders.** It runs on whichever
//!   worker decoded a batch, as the filter above an ordinary scan does,
//!   and it wraps that filter operator. It emits the rows that passed a
//!   row group's last read. It sends the rows that passed an earlier read
//!   to the gate that took the row group.
//!
//! The stages after the gate wait for it: a gate is not done while one of
//! its row groups has a read under way.
//!
//! The modules: [`plan`] orders the columns and the conditions before the
//! scan runs, [`gate`] is the `FetchedRowGroupGate`, and [`operator`] is
//! the `FetchingFilter`.

mod gate;
mod operator;
mod plan;

pub use plan::FetchingFilterPlan;

use crate::reading::decoding::DecodedBatch;
use crate::reading::scan::{decode_pages, fetch_row_groups, take_row_groups};
use crate::{IndexerFactory, RowGroupBuffer, RowGroupFilter, ScanEqualityPredicate};
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec, mpsc_channel_to, stealable};
use gate::{FetchedRowGroupGate, ReadsUnderWay};
use operator::{FetchingFilterFactory, ReadProgress};
use std::sync::Arc;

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
    let reads_under_way = ReadsUnderWay::new(plan.table.row_groups.len());
    // Each worker's gate hears from the `FetchingFilter`s of all workers.
    let (send_read_progress, read_progress): (Vec<_>, Vec<_>) = (0..worker_count)
        .map(mpsc_channel_to::<ReadProgress>)
        .unzip();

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
    let gates = read_progress.into_iter().map(|read_progress| {
        FetchedRowGroupGate::new(plan.clone(), reads_under_way.clone(), read_progress)
    });
    let reads = take_row_groups(dispatcher, fetched, gates.collect());
    let pages = reads.chain(
        stealable::<RowGroupBuffer>(topology).into_iter().collect(),
        IndexerFactory::create_for_workers(worker_count),
    );
    // The decoders append each row's position in its row group to the
    // batch. The next read selects the rows that pass by their positions.
    let decoded = decode_pages::<DecodedBatch>(
        pages,
        stealable(topology).into_iter().collect(),
        true, // populate_page_cache
        true, // add_row_group_metadata
        eq_predicates,
        None,
    );
    // A batch's conditions are checked on the worker that decoded it, or
    // on an idle worker that takes the batch over.
    let fetching_filters = (0..worker_count).map(|_| FetchingFilterFactory {
        plan: plan.clone(),
        reads_under_way: reads_under_way.clone(),
        gates: send_read_progress.clone(),
    });
    RecordBatchOperatorSpec::from_spec(decoded.chain(
        stealable::<DecodedBatch>(topology).into_iter().collect(),
        fetching_filters.collect(),
    ))
}
