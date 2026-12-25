//! The chain that runs in place of the plan in `pivot_plan`.

#[cfg(verus_only)]
use super::super::locate_rows::LocatedBatch;
#[cfg(verus_only)]
use super::super::partial_results::{
    all_passing_rows_are_used, is_for_its_worker, merged_results_are_the_groups,
    received_rows_were_scanned,
};
use super::super::scan_table::scan_table;
#[cfg(verus_only)]
use super::super::scan_table::{
    a_scan_is_a_projection, rows_in, rows_with_columns, scanned_rows_are_from_the_table,
};
use super::super::time_range::TimeRange;
#[cfg(verus_only)]
use super::super::time_range::comparisons_select_the_range;
use super::count_services::{CountServices, MergeCounts};
#[cfg(verus_only)]
use super::count_services::{
    CountsServices, MergesCounts, PartialCounts, by_service, count_star, is_log_row, rows_counted,
    rows_to_count, worker_of_group,
};
#[cfg(verus_only)]
use super::pivot_plan::{accepts_constants, accepts_row, plan_output, table_count};
#[cfg(verus_only)]
use crate::arrivals::each_item_is_in_a_list;
use crate::batch::{Batch, Microseconds};
#[cfg(verus_only)]
use crate::batch::{ColumnValue, pick_columns};
use crate::chain::{Chain, StepFactory};
#[cfg(verus_only)]
use crate::chain::{
    ReturnsToWorker, arrives_at_any_worker, arrives_at_its_worker, step_can_send, steps_can_send,
};
#[cfg(verus_only)]
use crate::expression::Expression;
#[cfg(verus_only)]
use crate::operator::{aggregate, evaluate_each, filter, passes_all};
#[cfg(not(verus_only))]
use crate::parquet_scan::ParquetScan;
#[cfg(verus_only)]
use crate::projected_rows::{all_columns_are_the_row, read_columns};
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{rows_of_tables, rows_of_workers, table_rows};
#[cfg(verus_only)]
use crate::row_bags::rows_of_items;
use crate::scan_steps::Table;
#[cfg(verus_only)]
use crate::step::{StepDefinition, all_rows};
#[cfg(verus_only)]
use crate::value::{Row, Rows};
use vstd::prelude::*;

#[cfg(not(verus_only))]
pub const PROVED_PLAN: ProvedPlan = ProvedPlan {
    output_definition: include_str!("pivot_plan.rs"),
    create_chain: answer_plan::<ParquetScan>,
};

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether pivot knows of every row of `table` that it has a time and a service.
spec fn accepts_all(table: Seq<Seq<Row>>) -> bool {
    forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> accepts_row(
            0,
            #[trigger] table[row_group][i],
        )
}

/// The columns with the time and the service.
spec fn scanned_columns() -> Seq<usize> {
    seq![2usize, 1]
}

proof fn scanned_rows_are_log_rows(table: Seq<Seq<Row>>)
    requires
        accepts_all(table),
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
        assert(accepts_row(0, whole));
        assert(row[0] == whole[2]);
        assert(row[1] == whole[1]);
    }
}

/// Counting the rows in `range` is what the plan does.
proof fn plan_counts_the_rows_in_range(
    table: Seq<Seq<Row>>,
    tables: Seq<Rows>,
    constants: Row,
    range: TimeRange,
)
    requires
        accepts_all(table),
        tables[0] == table_rows(table),
        constants[0] == range.start.sql_value(),
        constants[1] == range.end.sql_value(),
    ensures
        aggregate(
            rows_with_columns(table, scanned_columns()).filter(
                |row: Row| range.contains_row(row),
            ),
            by_service(),
            count_star(),
        ) == plan_output(tables, constants),
{
    let scanned = rows_with_columns(table, scanned_columns());
    let conditions = range.conditions();
    a_scan_is_a_projection(table, scanned_columns());
    assert(read_columns(scanned_columns()) =~= seq![Expression::Column(2), Expression::Column(1)]);
    scanned_rows_are_log_rows(table);
    let counted = scanned.filter(|row: Row| range.contains_row(row));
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
spec fn counting(range: TimeRange, worker_count: nat) -> Seq<CountsServices> {
    Seq::new(worker_count, |w: int| CountsServices { range, worker_count: worker_count as int })
}

/// What the merging operator of each worker does.
spec fn merging(worker_count: nat) -> Seq<MergesCounts> {
    Seq::new(worker_count, |w: int| MergesCounts { worker_count: worker_count as int })
}

/// All counts that are sent are right, and are for one of the workers.
proof fn sent_counts_are_right<B: Batch>(
    range: TimeRange,
    received: Seq<Seq<LocatedBatch<B>>>,
    sent: Seq<Seq<PartialCounts>>,
    is_finished: bool,
)
    requires
        steps_can_send(counting(range, received.len()), received, sent, is_finished),
    ensures
        forall|w: int, i: int|
            0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).is_right(
                sent.len() as int,
            ),
{
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
    #[trigger] sent[w][i]).is_right(sent.len() as int) by {
        let definition = counting(range, received.len())[w];
        assert(step_can_send(definition, received[w], sent[w], is_finished));
    }
}

/// The merged counts are those of all rows in the range.
proof fn merged_counts_are_the_answer<B: Batch>(
    range: TimeRange,
    batches: Seq<Seq<LocatedBatch<B>>>,
    received_batches: Seq<Seq<LocatedBatch<B>>>,
    counts: Seq<Seq<PartialCounts>>,
    received_counts: Seq<Seq<PartialCounts>>,
    answer: Seq<Seq<B>>,
)
    requires
        arrives_at_any_worker(batches, received_batches, true),
        steps_can_send(counting(range, received_batches.len()), received_batches, counts, true),
        arrives_at_its_worker(counts, received_counts, true),
        steps_can_send(merging(counts.len()), received_counts, answer, true),
    ensures
        rows_of_workers(answer) == aggregate(
            rows_of_items(batches.flatten_alt(), rows_in::<B>()).filter(
                |row: Row| range.contains_row(row),
            ),
            by_service(),
            count_star(),
        ),
{
    assert forall|w: int| 0 <= w < counts.len() implies rows_of_items(
        #[trigger] counts[w],
        rows_counted(),
    ) == rows_of_items(received_batches[w], rows_to_count::<B>(range)) by {
        let definition = counting(range, received_batches.len())[w];
        assert(step_can_send(definition, received_batches[w], counts[w], true));
    }
    let passes = |row: Row| range.contains_row(row);
    all_passing_rows_are_used(batches, received_batches, counts, rows_counted(), passes);
    sent_counts_are_right(range, received_batches, counts, true);
    let worker_count = counts.len() as int;
    assert forall|w: int, i: int| 0 <= w < counts.len() && 0 <= i < counts[w].len() implies {
        &&& 0 <= (#[trigger] counts[w][i]).worker() < worker_count
        &&& is_for_its_worker(
            counts[w][i],
            rows_counted(),
            worker_of_group(worker_count),
            by_service(),
        )
    } by {
        assert(counts[w][i].is_right(worker_count));
    }
    assert forall|w: int| 0 <= w < answer.len() implies all_rows(
        #[trigger] answer[w],
    ).to_multiset() == aggregate(
        rows_of_items(received_counts[w], rows_counted()),
        by_service(),
        count_star(),
    ) by {
        let definition = merging(counts.len())[w];
        assert(step_can_send(definition, received_counts[w], answer[w], true));
    }
    merged_results_are_the_groups(
        counts,
        received_counts,
        answer,
        rows_counted(),
        worker_of_group(worker_count),
        by_service(),
        count_star(),
    );
}

/// Returns the rows that the plan returns.
pub fn answer_plan<T: Table>(constants: &T::Batch, tables: &[T]) -> (answer: Chain<T::Batch>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].row_groups().len() && 0
                <= row < tables[table].row_groups()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].row_groups()[row_group][row],
            ),
    ensures
        forall|sent: Seq<Seq<T::Batch>>| #[trigger]
            answer.can_send(sent, true) ==> rows_of_workers(sent) == plan_output(
                rows_of_tables(tables@),
                constants.rows()[0],
            ),
{
    let table = &tables[0];
    let ghost row_groups = table.row_groups();
    let start = constants.read::<Microseconds>(0, 0).unwrap();
    let end = constants.read::<Microseconds>(1, 0).unwrap();
    let range = TimeRange { start, end };
    let columns = vec![2, 1];
    proof {
        assert(columns@ =~= scanned_columns());
        assert(accepts_all(row_groups));
        plan_counts_the_rows_in_range(
            row_groups,
            rows_of_tables(tables@),
            constants.rows()[0],
            range,
        );
    }
    let batches = scan_table(table, columns);
    let worker_count = batches.count_workers();
    let ghost count_definitions = counting(range, worker_count as nat);
    let ghost merge_definitions = merging(worker_count as nat);
    let mut counters: Vec<StepFactory<CountServices<T::Batch>>> = Vec::new();
    let mut mergers: Vec<StepFactory<MergeCounts<T::Batch>>> = Vec::new();
    for worker in 0..worker_count
        invariant
            counters.len() == worker,
            mergers.len() == worker,
            count_definitions == counting(range, worker_count as nat),
            merge_definitions == merging(worker_count as nat),
            forall|w: int|
                0 <= w < counters.len() ==> (#[trigger] counters[w]).creates(count_definitions[w]),
            forall|w: int|
                0 <= w < mergers.len() ==> (#[trigger] mergers[w]).creates(merge_definitions[w]),
    {
        counters.push(StepFactory::from_step(CountServices::create(range, worker_count)));
        mergers.push(StepFactory::from_step(MergeCounts::create(Ghost(worker_count as int))));
    }
    let batch_channels = batches.stealable_fifo();
    proof {
        assert forall|
            sent: Seq<Seq<LocatedBatch<T::Batch>>>,
            received: Seq<Seq<LocatedBatch<T::Batch>>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && batches.can_send(sent, false)
                && #[trigger] batch_channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies StepDefinition::<
            LocatedBatch<T::Batch>,
            PartialCounts,
        >::accepts(&count_definitions[w], received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            let scanned = rows_with_columns(row_groups, scanned_columns());
            received_rows_were_scanned(sent, received, scanned, w, i);
            scanned_rows_are_log_rows(row_groups);
        }
    }
    let counts = batches.chain(batch_channels, counters, Ghost(count_definitions));
    let count_channels = counts.return_to_worker();
    proof {
        assert forall|sent: Seq<Seq<PartialCounts>>, is_finished: bool, w: int, i: int|
            #[trigger] counts.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies (#[trigger] sent[w][i]).is_right(worker_count as int) by {
            let received = choose|received: Seq<Seq<LocatedBatch<T::Batch>>>| #[trigger]
                steps_can_send(count_definitions, received, sent, is_finished);
            sent_counts_are_right(range, received, sent, is_finished);
        }
        assert forall|
            sent: Seq<Seq<PartialCounts>>,
            received: Seq<Seq<PartialCounts>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && counts.can_send(sent, false)
                && #[trigger] count_channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies StepDefinition::<
            PartialCounts,
            T::Batch,
        >::accepts(&merge_definitions[w], received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_its_worker(sent, received, false));
            let partial = received[w][i];
            assert(received[w].to_multiset().contains(partial));
            let all = sent.flatten_alt();
            assert(all.to_multiset().contains(partial));
            each_item_is_in_a_list(sent, all.index_of(partial));
        }
    }
    let answer = counts.chain(count_channels, mergers, Ghost(merge_definitions));
    proof {
        assert forall|sent: Seq<Seq<T::Batch>>| #[trigger]
            answer.can_send(sent, true) implies rows_of_workers(sent) == plan_output(
            rows_of_tables(tables@),
            constants.rows()[0],
        ) by {
            let (counted, merged) = choose|
                counted: Seq<Seq<PartialCounts>>,
                merged: Seq<Seq<PartialCounts>>,
            |
                {
                    &&& counted.len() == worker_count
                    &&& #[trigger] counts.can_send(counted, true)
                    &&& #[trigger] count_channels.can_deliver(counted, merged, true)
                    &&& steps_can_send(merge_definitions, merged, sent, true)
                };
            let (scanned, received) = choose|
                scanned: Seq<Seq<LocatedBatch<T::Batch>>>,
                received: Seq<Seq<LocatedBatch<T::Batch>>>,
            |
                {
                    &&& scanned.len() == worker_count
                    &&& #[trigger] batches.can_send(scanned, true)
                    &&& #[trigger] batch_channels.can_deliver(scanned, received, true)
                    &&& steps_can_send(count_definitions, received, counted, true)
                };
            assert(arrives_at_its_worker(counted, merged, true));
            assert(arrives_at_any_worker(scanned, received, true));
            merged_counts_are_the_answer(range, scanned, received, counted, merged, sent);
        }
    }
    answer
}

} // verus!
