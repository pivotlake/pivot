//! The first half of a chain that counts log rows: every worker counts the rows it gets.

#[cfg(verus_only)]
use super::super::log_counts::log_rows::{
    has_log_types, is_log_table, log_row_types, rows_in_range, scanned_columns,
    scanned_rows_are_log_rows,
};
#[cfg(verus_only)]
use super::super::partial_results::{all_passing_rows_are_used, received_rows_were_scanned};
use super::super::scan_table::scan_table;
#[cfg(verus_only)]
use super::super::scan_table::{rows_in, rows_with_columns};
use super::super::time_range::TimeRange;
use super::count_services::PartialCounts;
#[cfg(verus_only)]
use super::count_services::{CountServices, counts_services, rows_counted, rows_to_count};
use crate::examples::top_services::count_services::CountServicesFactory;
#[cfg(verus_only)]
use crate::examples::top_services::count_services::count_services_is_proved;
#[cfg(verus_only)]
use crate::facts::arrivals::{each_item_is_in_a_list, received_batches_have_types};
#[cfg(verus_only)]
use crate::facts::row_bags::rows_of_items;
#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{
    Chain, Channels, arrives_at_any_worker, arrives_at_its_worker, definitions_of,
    operator_can_send, operators_can_send, worker_count,
};
#[cfg(verus_only)]
use crate::pipeline::operator::{OperatorDefinition, Taken, builds};
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, stealable_fifo};
use parquet_engine::ParquetTable;
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What the counting operator of each worker does.
spec fn counting(range: TimeRange, worker_count: nat, merging_worker_count: usize) -> Seq<
    OperatorDefinition<RecordBatch, PartialCounts>,
> {
    Seq::new(
        worker_count,
        |w: int| counts_services(range, merging_worker_count as int),
    )
}

/// Whether the counts of all workers are right, and once they are finished, of all `rows`.
pub open spec fn are_partial_counts_of(
    counts: Seq<Seq<PartialCounts>>,
    rows: Rows,
    merging_worker_count: int,
    is_finished: bool,
) -> bool {
    &&& forall|w: int, i: int|
        0 <= w < counts.len() && 0 <= i < counts[w].len() ==> (#[trigger] counts[w][i]).is_right(
            merging_worker_count,
        )
    &&& is_finished ==> rows_of_items(counts.flatten_alt(), rows_counted()) == rows
}

proof fn sent_counts_are_right(
    table: Seq<Seq<Row>>,
    range: TimeRange,
    merging_worker_count: usize,
    batches: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    counts: Seq<Seq<PartialCounts>>,
    is_finished: bool,
)
    requires
        arrives_at_any_worker(batches, received, is_finished),
        is_finished ==> rows_of_items(batches.flatten_alt(), rows_in())
            == rows_with_columns(table, scanned_columns()),
        operators_can_send(
            counting(range, received.len(), merging_worker_count),
            received,
            counts,
            is_finished,
        ),
    ensures
        are_partial_counts_of(
            counts,
            rows_in_range(table, range),
            merging_worker_count as int,
            is_finished,
        ),
{
    let definitions = counting(range, received.len(), merging_worker_count);
    assert forall|w: int, i: int| 0 <= w < counts.len() && 0 <= i < counts[w].len() implies (
    #[trigger] counts[w][i]).is_right(merging_worker_count as int) by {
        assert(operator_can_send(definitions[w], received[w], counts[w], is_finished));
    }
    if is_finished {
        assert forall|w: int| 0 <= w < counts.len() implies rows_of_items(
            #[trigger] counts[w],
            rows_counted(),
        ) == rows_of_items(received[w], rows_to_count(range)) by {
            assert(operator_can_send(definitions[w], received[w], counts[w], true));
        }
        let passes = |row: Row| range.contains_row(row);
        all_passing_rows_are_used(batches, received, counts, rows_counted(), passes);
    }
}

/// Counts the log rows in `range`. The counts of a service are for the same one of the first
/// `merging_worker_count` workers.
pub fn count_on_all_workers(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    range: TimeRange,
    merging_worker_count: usize,
) -> (counts: BoxedChain<PartialCounts>)
    requires
        is_log_table(table.rows_by_row_group()),
        has_log_types(table.column_types()),
        merging_worker_count > 0,
    ensures
        counts.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<PartialCounts>>, is_finished: bool|
            sent.len() == counts.worker_count() && #[trigger] counts.can_send(sent, is_finished)
                ==> are_partial_counts_of(
                sent,
                rows_in_range(table.rows_by_row_group(), range),
                merging_worker_count as int,
                is_finished,
            ),
{
    let ghost row_groups = table.rows_by_row_group();
    let columns = vec![2, 1];
    assert(columns@ =~= scanned_columns());
    let batches = scan_table(dispatcher, table, columns);
    let worker_count = batches.dispatcher().worker_count();
    let ghost definitions = counting(range, worker_count as nat, merging_worker_count);
    let mut counters: Vec<CountServicesFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            merging_worker_count > 0,
            counters.len() == worker,
            definitions == counting(range, worker_count as nat, merging_worker_count),
            forall|w: int|
                0 <= w < counters.len() ==> builds(#[trigger] counters[w], definitions[w]),
    {
        counters.push(CountServicesFactory { range, merging_worker_count });
    }
    let channels = stealable_fifo(batches.dispatcher().topology());
    proof {
        assert forall|
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && batches.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies (definitions[w].accepts)(
                    received[w].take(i),
                    #[trigger] received[w][i],
                ) by {
            assert(arrives_at_any_worker(sent, received, false));
            let scanned = rows_with_columns(row_groups, scanned_columns());
            received_rows_were_scanned(sent, received, scanned, w, i);
            received_batches_have_types(sent, received, log_row_types());
            scanned_rows_are_log_rows(row_groups);
        }
    }
    proof {
        count_services_is_proved();
        assert(definitions_of(counters@) =~= definitions);
    }
    let counts = batches.chain(channels, counters).boxed();
    proof {
        assert forall|sent: Seq<Seq<PartialCounts>>, is_finished: bool|
            sent.len() == worker_count && #[trigger] counts.can_send(
                sent,
                is_finished,
            ) implies are_partial_counts_of(
            sent,
            rows_in_range(row_groups, range),
            merging_worker_count as int,
            is_finished,
        ) by {
            let (scanned, received) = choose|
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& scanned.len() == worker_count
                    &&& #[trigger] batches.can_send(scanned, is_finished)
                    &&& #[trigger] channels.can_deliver(scanned, received, is_finished)
                    &&& operators_can_send(definitions, received, sent, is_finished)
                };
            assert(arrives_at_any_worker(scanned, received, is_finished));
            sent_counts_are_right(
                row_groups,
                range,
                merging_worker_count,
                scanned,
                received,
                sent,
                is_finished,
            );
        }
    }
    counts
}

/// The counts that arrive are ones that were sent.
pub proof fn received_counts_are_right(
    sent: Seq<Seq<PartialCounts>>,
    received: Seq<Seq<PartialCounts>>,
    rows: Rows,
    merging_worker_count: int,
    w: int,
    i: int,
)
    requires
        are_partial_counts_of(sent, rows, merging_worker_count, false),
        arrives_at_its_worker(sent, received, false),
        0 <= w < received.len(),
        0 <= i < received[w].len(),
    ensures
        received[w][i].is_right(merging_worker_count),
{
    let partial = received[w][i];
    assert(received[w].to_multiset().contains(partial));
    let all = sent.flatten_alt();
    assert(all.to_multiset().contains(partial));
    each_item_is_in_a_list(sent, all.index_of(partial));
}

} // verus!
