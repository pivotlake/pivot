//! The first half of a chain that counts log rows: every worker counts the rows it gets.

#[cfg(verus_only)]
use super::super::locate_rows::LocatedBatch;
#[cfg(verus_only)]
use super::super::partial_results::{all_passing_rows_are_used, received_rows_were_scanned};
use super::super::scan_table::scan_table;
#[cfg(verus_only)]
use super::super::scan_table::{
    a_scan_is_a_projection, rows_in, rows_with_columns, scanned_rows_are_from_the_table,
};
use super::super::time_range::TimeRange;
#[cfg(verus_only)]
use super::super::time_range::comparisons_select_the_range;
use super::count_services::{CountServices, PartialCounts};
#[cfg(verus_only)]
use super::count_services::{CountServicesDefinition, is_log_row, rows_counted, rows_to_count};
#[cfg(verus_only)]
use super::count_table::{by_service, count_star};
#[cfg(verus_only)]
use crate::facts::arrivals::each_item_is_in_a_list;
#[cfg(verus_only)]
use crate::facts::projected_rows::{all_columns_are_the_row, read_columns};
#[cfg(verus_only)]
use crate::facts::row_bags::rows_of_items;
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::{ColumnValue, Microseconds, is_null_or, pick_columns};
use crate::pipeline::chain::{Chain, VerifiedOperatorFactory};
#[cfg(verus_only)]
use crate::pipeline::chain::{
    arrives_at_any_worker, arrives_at_its_worker, operator_can_send, operators_can_send,
};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{OperatorDefinition, Taken, VerifiedOperator};
#[cfg(verus_only)]
use crate::query::table_rows;
use crate::scan::scan_operators::Table;
#[cfg(verus_only)]
use crate::sql::aggregate::aggregate;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, filter, passes_all, project};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether every row of the table has a service and a time in the columns that are read.
pub open spec fn is_log_table(table: Seq<Seq<Row>>) -> bool {
    forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> {
            &&& (#[trigger] table[row_group][i]).len() == 3
            &&& is_null_or::<Microseconds>(table[row_group][i], 2)
            &&& is_null_or::<&[u8]>(table[row_group][i], 1)
        }
}

/// The columns with the time and the service.
pub open spec fn scanned_columns() -> Seq<usize> {
    seq![2usize, 1]
}

proof fn scanned_rows_are_log_rows(table: Seq<Seq<Row>>)
    requires
        is_log_table(table),
    ensures
        forall|row: Row| #[trigger]
            rows_with_columns(table, scanned_columns()).count(row) > 0 ==> is_log_row(row),
{
    assert forall|row: Row| #[trigger]
        rows_with_columns(table, scanned_columns()).count(row) > 0 implies is_log_row(row) by {
        scanned_rows_are_from_the_table(table, scanned_columns(), row);
        let (row_group, i) = choose|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() && row == pick_columns(
                #[trigger] table[row_group][i],
                scanned_columns(),
            );
        let whole = table[row_group][i];
        assert(row[0] == whole[2]);
        assert(row[1] == whole[1]);
    }
}

/// The time and the service of the log rows in `range`.
pub open spec fn rows_in_range(table: Seq<Seq<Row>>, range: TimeRange) -> Rows {
    rows_with_columns(table, scanned_columns()).filter(|row: Row| range.contains_row(row))
}

/// Counting these rows is what a plan does.
pub proof fn plan_counts_the_rows_in_range(
    table: Seq<Seq<Row>>,
    range: TimeRange,
)
    requires
        is_log_table(table),
    ensures
        project(
            aggregate(
                filter(
                    project(
                        table_rows(table),
                        seq![Expression::Column(2), Expression::Column(1)],
                    ),
                    range.conditions(),
                ),
                by_service(),
                count_star(),
            ),
            seq![Expression::Column(0), Expression::Column(1)],
        ) == aggregate(rows_in_range(table, range), by_service(), count_star()),
{
    let scanned = rows_with_columns(table, scanned_columns());
    let conditions = range.conditions();
    a_scan_is_a_projection(table, scanned_columns());
    assert(read_columns(scanned_columns()) =~= seq![Expression::Column(2), Expression::Column(1)]);
    scanned_rows_are_log_rows(table);
    let counted = rows_in_range(table, range);
    assert forall|row: Row| #[trigger] scanned.count(row) > 0 implies passes_all(conditions, row)
        == range.contains_row(row) by {
        assert(is_log_row(row));
        comparisons_select_the_range(range, row);
    }
    assert(counted =~= filter(scanned, conditions));
    let groups = by_service();
    let output = aggregate(counted, groups, count_star());
    let both = seq![Expression::Column(0), Expression::Column(1)];
    assert forall|row: Row| #[trigger] output.count(row) > 0 implies evaluate_each(both, row)
        == row by {
        assert(row.len() == 2);
        assert(evaluate_each(both, row) =~= row);
    }
    all_columns_are_the_row(output, both);
}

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

proof fn sent_counts_are_right<B: Batch>(
    table: Seq<Seq<Row>>,
    range: TimeRange,
    merging_worker_count: usize,
    batches: Seq<Seq<LocatedBatch<B>>>,
    received: Seq<Seq<LocatedBatch<B>>>,
    counts: Seq<Seq<PartialCounts>>,
    is_finished: bool,
)
    requires
        arrives_at_any_worker(batches, received, is_finished),
        is_finished ==> rows_of_items(batches.flatten_alt(), rows_in::<B>())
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
        ) == rows_of_items(received[w], rows_to_count::<B>(range)) by {
            assert(operator_can_send(definitions[w], received[w], counts[w], true));
        }
        let passes = |row: Row| range.contains_row(row);
        all_passing_rows_are_used(batches, received, counts, rows_counted(), passes);
    }
}

/// Creates the operator that counts, on the worker that runs it.
fn count_on_worker<B: Batch + 'static>(range: TimeRange, merging_worker_count: usize) -> (factory:
    VerifiedOperatorFactory<CountServices<B>>)
    requires
        merging_worker_count > 0,
    ensures
        factory.creates(
            CountServicesDefinition { range, worker_count: merging_worker_count as int },
        ),
{
    let create = move |allocator: SlabAllocator| -> (operator: CountServices<B>)
        requires
            merging_worker_count > 0,
        ensures
            operator.invariant(),
            operator.definition() == (CountServicesDefinition {
                range,
                worker_count: merging_worker_count as int,
            }),
            operator.history() == Seq::<Taken<LocatedBatch<B>, PartialCounts>>::empty(),
        { CountServices::create(allocator, range, merging_worker_count) };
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
    let mut counters: Vec<VerifiedOperatorFactory<CountServices<T::Batch>>> = Vec::new();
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
            sent: Seq<Seq<LocatedBatch<T::Batch>>>,
            received: Seq<Seq<LocatedBatch<T::Batch>>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && batches.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies OperatorDefinition::<
            LocatedBatch<T::Batch>,
            PartialCounts,
        >::accepts(&definitions[w], received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            let scanned = rows_with_columns(row_groups, scanned_columns());
            received_rows_were_scanned(sent, received, scanned, w, i);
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
                scanned: Seq<Seq<LocatedBatch<T::Batch>>>,
                received: Seq<Seq<LocatedBatch<T::Batch>>>,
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
