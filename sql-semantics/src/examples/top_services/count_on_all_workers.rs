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
use super::count_services::{CountServices, PartialCounts};
#[cfg(verus_only)]
use super::count_services::{CountServicesDefinition, rows_counted, rows_to_count};
#[cfg(verus_only)]
use crate::facts::arrivals::{each_item_is_in_a_list, received_batches_have_types};
#[cfg(verus_only)]
use crate::facts::row_bags::rows_of_items;
#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
use crate::pipeline::chain::{Chain, VerifiedOperatorFactory};
#[cfg(verus_only)]
use crate::pipeline::chain::{
    arrives_at_any_worker, arrives_at_its_worker, operator_can_send, operators_can_send,
};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{OperatorDefinition, Taken, VerifiedOperator};
use crate::scan::scan_operators::Table;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What the counting operator of each worker does.
spec fn counting(range: TimeRange, worker_count: nat, merging_worker_count: usize) -> Seq<
    CountServicesDefinition,
> {
    Seq::new(
        worker_count,
        |w: int| CountServicesDefinition { range, worker_count: merging_worker_count as int },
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

/// Creates the operator that counts, on the worker that runs it.
fn count_on_worker(range: TimeRange, merging_worker_count: usize) -> (factory:
    VerifiedOperatorFactory<CountServices>)
    requires
        merging_worker_count > 0,
    ensures
        factory.creates(
            CountServicesDefinition { range, worker_count: merging_worker_count as int },
        ),
{
    let create = move || -> (operator: CountServices)
        requires
            merging_worker_count > 0,
        ensures
            operator.invariant(),
            operator.definition() == (CountServicesDefinition {
                range,
                worker_count: merging_worker_count as int,
            }),
            operator.history() == Seq::<Taken<RecordBatch, PartialCounts>>::empty(),
        { CountServices::create(range, merging_worker_count) };
    VerifiedOperatorFactory::create_on_worker(create)
}

/// Counts the log rows in `range`. The counts of a service are for the same one of the first
/// `merging_worker_count` workers.
pub fn count_on_all_workers<T: Table>(
    table: &T,
    range: TimeRange,
    merging_worker_count: usize,
) -> (counts: Chain<PartialCounts>)
    requires
        is_log_table(table.row_groups()),
        has_log_types(table.column_types()),
        merging_worker_count > 0,
    ensures
        counts.worker_count() == table.worker_count(),
        forall|sent: Seq<Seq<PartialCounts>>, is_finished: bool|
            sent.len() == counts.worker_count() && #[trigger] counts.can_send(sent, is_finished)
                ==> are_partial_counts_of(
                sent,
                rows_in_range(table.row_groups(), range),
                merging_worker_count as int,
                is_finished,
            ),
{
    let ghost row_groups = table.row_groups();
    let columns = vec![2, 1];
    assert(columns@ =~= scanned_columns());
    let batches = scan_table(table, columns);
    let worker_count = batches.count_workers();
    let ghost definitions = counting(range, worker_count as nat, merging_worker_count);
    let mut counters: Vec<VerifiedOperatorFactory<CountServices>> = Vec::new();
    for worker in 0..worker_count
        invariant
            merging_worker_count > 0,
            counters.len() == worker,
            definitions == counting(range, worker_count as nat, merging_worker_count),
            forall|w: int|
                0 <= w < counters.len() ==> (#[trigger] counters[w]).creates(definitions[w]),
    {
        counters.push(count_on_worker(range, merging_worker_count));
    }
    let channels = batches.stealable_fifo();
    proof {
        assert forall|
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && batches.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies OperatorDefinition::<
            RecordBatch,
            PartialCounts,
        >::accepts(&definitions[w], received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            let scanned = rows_with_columns(row_groups, scanned_columns());
            received_rows_were_scanned(sent, received, scanned, w, i);
            received_batches_have_types(sent, received, log_row_types());
            scanned_rows_are_log_rows(row_groups);
        }
    }
    let counts = batches.chain(channels, counters, Ghost(definitions));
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
