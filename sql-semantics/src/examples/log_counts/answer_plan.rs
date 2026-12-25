//! The chain that runs in place of the plan in `pivot_plan`.

#[cfg(verus_only)]
use super::super::locate_rows::LocatedBatch;
use super::super::scan_table::scan_table;
#[cfg(verus_only)]
use super::super::scan_table::{
    a_scan_is_a_projection, rows_in, rows_with_columns, scanned_rows_are_from_the_table,
};
use super::count_services::{CountServices, MergeCounts, TimeRange};
#[cfg(verus_only)]
use super::count_services::{
    CountsServices, MergesCounts, PartialCounts, are_rows_for, by_service, count_star, is_log_row,
    rows_counted, rows_to_count, worker_of_group,
};
#[cfg(verus_only)]
use super::pivot_plan::{accepts_constants, accepts_row, plan_output, table_count};
#[cfg(verus_only)]
use crate::arrivals::{
    a_list_is_part_of_all, all_items_arrive, each_item_is_in_a_list,
    received_items_are_for_the_worker, rows_of_workers_are_rows_of_items,
};
use crate::batch::{Batch, Microseconds};
#[cfg(verus_only)]
use crate::batch::{ColumnValue, has_columns, is_null_or, pick_columns};
use crate::chain::{Chain, StepFactory};
#[cfg(verus_only)]
use crate::chain::{arrives_at_any_worker, arrives_at_its_worker, step_can_send, steps_can_send};
#[cfg(verus_only)]
use crate::expression::{CompareType, Expression, evaluate};
#[cfg(verus_only)]
use crate::group_bags::groups_of_workers_add_up;
#[cfg(verus_only)]
use crate::operator::{aggregate, evaluate_each, evaluate_group_key, filter, passes_all, project};
#[cfg(not(verus_only))]
use crate::parquet_scan::ParquetScan;
#[cfg(verus_only)]
use crate::projected_rows::{all_columns_are_the_row, read_columns};
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{rows_of_tables, rows_of_workers, table_rows};
#[cfg(verus_only)]
use crate::row_bags::{
    fewer_items_have_fewer_rows, filtering_each_item_filters_all, find_item_with_row,
    rows_of_items, rows_of_lists, rows_of_one_item_are_among_all, same_rows_of_each,
};
use crate::scan_steps::Table;
#[cfg(verus_only)]
use crate::step::{Step, StepDefinition, Taken, all_rows, items_sent, items_taken};
#[cfg(verus_only)]
use crate::value::{Row, Rows, Value};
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
    let compare_time = |compare_type: CompareType, constant: Value|
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type,
            right: Box::new(Expression::Constant(constant)),
        };
    let conditions = seq![
        compare_time(CompareType::GreaterEqual, constants[0]),
        compare_time(CompareType::Less, constants[1]),
    ];
    a_scan_is_a_projection(table, scanned_columns());
    assert(read_columns(scanned_columns()) =~= seq![Expression::Column(2), Expression::Column(1)]);
    scanned_rows_are_log_rows(table);
    let counted = scanned.filter(|row: Row| range.contains_row(row));
    assert forall|row: Row| #[trigger] scanned.count(row) > 0 implies passes_all(conditions, row)
        == range.contains_row(row) by {
        assert(is_log_row(row));
        reveal_with_fuel(evaluate, 2);
        assert(row[0] == Value::Null || row[0] is Timestamp);
        let _ = evaluate(conditions[0], row);
        let _ = evaluate(conditions[1], row);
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

/// Together, the counts are of all rows in the range.
proof fn all_rows_are_counted<B: Batch>(
    range: TimeRange,
    batches: Seq<Seq<LocatedBatch<B>>>,
    received: Seq<Seq<LocatedBatch<B>>>,
    counts: Seq<Seq<PartialCounts>>,
)
    requires
        arrives_at_any_worker(batches, received, true),
        steps_can_send(counting(range, received.len()), received, counts, true),
    ensures
        rows_of_items(counts.flatten_alt(), rows_counted()) == rows_of_items(
            batches.flatten_alt(),
            rows_in::<B>(),
        ).filter(|row: Row| range.contains_row(row)),
{
    let to_count = rows_to_count::<B>(range);
    assert forall|w: int| 0 <= w < counts.len() implies rows_of_items(
        #[trigger] counts[w],
        rows_counted(),
    ) == rows_of_items(received[w], to_count) by {
        let definition = counting(range, received.len())[w];
        assert(step_can_send(definition, received[w], counts[w], true));
    }
    same_rows_of_each(
        counts,
        |items: Seq<PartialCounts>| rows_of_items(items, rows_counted()),
        received,
        |items: Seq<LocatedBatch<B>>| rows_of_items(items, to_count),
    );
    rows_of_lists(counts, rows_counted());
    rows_of_lists(received, to_count);
    let (all, all_received) = (batches.flatten_alt(), received.flatten_alt());
    fewer_items_have_fewer_rows(all, all_received, to_count);
    fewer_items_have_fewer_rows(all_received, all, to_count);
    assert(rows_of_items(all, to_count) =~= rows_of_items(all_received, to_count));
    let passes = |row: Row| range.contains_row(row);
    filtering_each_item_filters_all(all, rows_in::<B>(), passes);
    assert(to_count =~= |batch: LocatedBatch<B>| rows_in::<B>()(batch).filter(passes));
}

/// The counts of all workers, merged on the worker each is for, are the answer.
proof fn merged_counts_are_the_answer<B: Batch>(
    counts: Seq<Seq<PartialCounts>>,
    received: Seq<Seq<PartialCounts>>,
    answer: Seq<Seq<B>>,
)
    requires
        forall|w: int, i: int|
            0 <= w < counts.len() && 0 <= i < counts[w].len() ==> (
            #[trigger] counts[w][i]).is_right(counts.len() as int),
        arrives_at_its_worker(counts, received, true),
        steps_can_send(merging(counts.len()), received, answer, true),
    ensures
        rows_of_workers(answer) == aggregate(
            rows_of_items(counts.flatten_alt(), rows_counted()),
            by_service(),
            count_star(),
        ),
{
    let worker_count = counts.len() as int;
    let all = counts.flatten_alt();
    assert forall|i: int| 0 <= i < all.len() implies (#[trigger] all[i]).is_right(
        worker_count,
    ) by {
        each_item_is_in_a_list(counts, i);
    }
    all_items_arrive(counts, received);
    fewer_items_have_fewer_rows(all, received.flatten_alt(), rows_counted());
    fewer_items_have_fewer_rows(received.flatten_alt(), all, rows_counted());
    assert(rows_of_items(all, rows_counted()) =~= rows_of_items(
        received.flatten_alt(),
        rows_counted(),
    ));
    rows_of_lists(received, rows_counted());
    let rows_of_list = |items: Seq<PartialCounts>| rows_of_items(items, rows_counted());
    assert forall|w: int, row: Row|
        0 <= w < received.len() && #[trigger] rows_of_list(received[w]).count(
            row,
        ) > 0 implies worker_of_group(worker_count)(evaluate_group_key(by_service(), row)) == w by {
        let i = find_item_with_row(received[w], rows_counted(), row);
        let partial = received[w][i];
        received_items_are_for_the_worker(counts, received, w, true);
        a_list_is_part_of_all(received, w, i);
        assert(all.to_multiset().contains(partial));
        assert(all[all.index_of(partial)] == partial);
        assert(are_rows_for(partial.rows@, w, worker_count));
    }
    groups_of_workers_add_up(
        received,
        rows_of_list,
        worker_of_group(worker_count),
        by_service(),
        count_star(),
    );
    rows_of_workers_are_rows_of_items(answer);
    assert forall|w: int| 0 <= w < answer.len() implies all_rows(
        #[trigger] answer[w],
    ).to_multiset() == aggregate(rows_of_list(received[w]), by_service(), count_star()) by {
        let definition = merging(counts.len())[w];
        assert(step_can_send(definition, received[w], answer[w], true));
    }
    same_rows_of_each(
        answer,
        |batches: Seq<B>| all_rows(batches).to_multiset(),
        received,
        |items: Seq<PartialCounts>| aggregate(rows_of_list(items), by_service(), count_star()),
    );
}

/// Every batch that arrives has only log rows.
proof fn received_batches_are_accepted<B: Batch>(
    table: Seq<Seq<Row>>,
    batches: Seq<Seq<LocatedBatch<B>>>,
    received: Seq<Seq<LocatedBatch<B>>>,
    w: int,
    i: int,
)
    requires
        accepts_all(table),
        arrives_at_any_worker(batches, received, false),
        rows_of_items(batches.flatten_alt(), rows_in::<B>()).subset_of(
            rows_with_columns(table, scanned_columns()),
        ),
        0 <= w < received.len(),
        0 <= i < received[w].len(),
    ensures
        forall|j: int|
            0 <= j < received[w][i].batch.rows().len() ==> is_log_row(
                #[trigger] received[w][i].batch.rows()[j],
            ),
{
    let located = received[w][i];
    let all = batches.flatten_alt();
    a_list_is_part_of_all(received, w, i);
    assert(all.to_multiset().contains(located));
    rows_of_one_item_are_among_all(all, all.index_of(located), rows_in::<B>());
    scanned_rows_are_log_rows(table);
    let rows = located.batch.rows();
    assert forall|j: int| 0 <= j < rows.len() implies is_log_row(#[trigger] rows[j]) by {
        assert(rows.to_multiset().count(rows[j]) > 0);
        assert(rows_with_columns(table, scanned_columns()).count(rows[j]) > 0);
    }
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
            received_batches_are_accepted(row_groups, sent, received, w, i);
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
            all_rows_are_counted(range, scanned, received, counted);
            merged_counts_are_the_answer(counted, merged, sent);
        }
    }
    answer
}

} // verus!
