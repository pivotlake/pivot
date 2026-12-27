//! The chain that runs in place of the plan in `pivot_plan`.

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
use super::buckets::Panel;
#[cfg(verus_only)]
use super::pivot_plan::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_output, table_count,
};
use super::sum_durations::{MergeSummaries, SumDurations};
#[cfg(verus_only)]
use super::sum_durations::{
    MergeSummariesDefinition, PartialSummaries, SumDurationsDefinition, is_request_row,
    request_row_types, rows_summed, rows_to_sum, summary_functions,
};
#[cfg(verus_only)]
use crate::facts::arrivals::{each_item_is_in_a_list, received_batches_have_types};
#[cfg(verus_only)]
use crate::facts::projected_rows::all_columns_are_the_row;
#[cfg(verus_only)]
use crate::facts::row_bags::rows_of_items;
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::pick_columns;
use crate::pipeline::chain::{Chain, VerifiedOperatorFactory};
#[cfg(verus_only)]
use crate::pipeline::chain::{
    ReturnsToWorker, arrives_at_any_worker, arrives_at_its_worker, operator_can_send,
    operators_can_send,
};
#[cfg(verus_only)]
use crate::pipeline::column_value::ColumnValue;
use crate::pipeline::column_value::Microseconds;
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{OperatorDefinition, all_rows};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{Taken, VerifiedOperator};
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{rows_of_tables, rows_of_workers, table_rows};
#[cfg(not(verus_only))]
use crate::scan::parquet_scan::ParquetScan;
use crate::scan::scan_operators::Table;
#[cfg(verus_only)]
use crate::sql::aggregate::aggregate;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, filter, passes_all, read_columns};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
use vstd::prelude::*;

#[cfg(not(verus_only))]
pub const PROVED_PLAN: ProvedPlan = ProvedPlan {
    output_definition: include_str!("pivot_plan.rs"),
    create_chain: answer_plan::<ParquetScan>,
};

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether pivot knows of every row of `table` that it has a time and a duration.
spec fn accepts_all(table: Seq<Seq<Row>>) -> bool {
    forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> accepts_row(
            0,
            #[trigger] table[row_group][i],
        )
}

/// The columns with the time and the duration.
spec fn scanned_columns() -> Seq<usize> {
    seq![1usize, 0]
}

proof fn scanned_rows_are_request_rows(table: Seq<Seq<Row>>)
    requires
        accepts_all(table),
    ensures
        forall|row: Row| #[trigger]
            rows_with_columns(table, scanned_columns()).count(row) > 0 ==> is_request_row(row),
{
    assert forall|row: Row| #[trigger]
        rows_with_columns(table, scanned_columns()).count(row) > 0 implies is_request_row(row) by {
        scanned_rows_are_from_the_table(table, scanned_columns(), row);
        let (row_group, i) = choose|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() && row == pick_columns(
                #[trigger] table[row_group][i],
                scanned_columns(),
            );
        let whole = table[row_group][i];
        assert(accepts_row(0, whole));
        assert(row[0] == whole[1]);
        assert(row[1] == whole[0]);
    }
}

/// Summing up the rows of `panel` is what the plan does.
proof fn plan_sums_up_the_panel(
    table: Seq<Seq<Row>>,
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    panel: Panel,
)
    requires
        accepts_all(table),
        tables[0] == table_rows(table),
        constants[0] == panel.range.start.sql_value(),
        constants[1] == panel.range.end.sql_value(),
        constants[2] == panel.width.sql_value(),
        constants[3] == panel.origin.sql_value(),
    ensures
        aggregate(
            rows_with_columns(table, scanned_columns()).filter(
                |row: Row| panel.range.contains_row(row),
            ),
            panel.by_bucket(),
            summary_functions(),
        ) == plan_output(tables, constants, functions),
{
    let scanned = rows_with_columns(table, scanned_columns());
    let conditions = panel.range.conditions();
    a_scan_is_a_projection(table, scanned_columns());
    assert(read_columns(scanned_columns()) =~= seq![Expression::Column(1), Expression::Column(0)]);
    scanned_rows_are_request_rows(table);
    let summed = scanned.filter(|row: Row| panel.range.contains_row(row));
    assert forall|row: Row| #[trigger] scanned.count(row) > 0 implies passes_all(conditions, row)
        == panel.range.contains_row(row) by {
        assert(is_request_row(row));
        comparisons_select_the_range(panel.range, row);
    }
    assert(summed =~= filter(scanned, conditions));
    let groups = panel.by_bucket();
    let output = aggregate(summed, groups, summary_functions());
    let all_columns = seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
    ];
    assert forall|row: Row| #[trigger] output.count(row) > 0 implies evaluate_each(all_columns, row)
        == row by {
        assert(row.len() == 4);
        assert(evaluate_each(all_columns, row) =~= row);
    }
    all_columns_are_the_row(output, all_columns);
}

/// What the summing operator of each worker does.
spec fn summing(panel: Panel, worker_count: nat) -> Seq<SumDurationsDefinition> {
    Seq::new(worker_count, |w: int| SumDurationsDefinition { panel })
}

/// What the merging operator of each worker does.
spec fn merging(panel: Panel, worker_count: nat) -> Seq<MergeSummariesDefinition> {
    Seq::new(worker_count, |w: int| MergeSummariesDefinition { panel })
}

/// All summaries that are sent are right.
proof fn sent_summaries_are_right(
    panel: Panel,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<PartialSummaries>>,
    is_finished: bool,
)
    requires
        operators_can_send(summing(panel, received.len()), received, sent, is_finished),
    ensures
        forall|w: int, i: int|
            0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).is_right(panel),
{
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
    #[trigger] sent[w][i]).is_right(panel) by {
        let definition = summing(panel, received.len())[w];
        assert(operator_can_send(definition, received[w], sent[w], is_finished));
    }
}

/// The merged summaries are those of all rows in the range.
proof fn merged_summaries_are_the_answer(
    panel: Panel,
    batches: Seq<Seq<RecordBatch>>,
    received_batches: Seq<Seq<RecordBatch>>,
    summaries: Seq<Seq<PartialSummaries>>,
    received_summaries: Seq<Seq<PartialSummaries>>,
    answer: Seq<Seq<RecordBatch>>,
)
    requires
        arrives_at_any_worker(batches, received_batches, true),
        operators_can_send(summing(panel, received_batches.len()), received_batches, summaries, true),
        arrives_at_its_worker(summaries, received_summaries, true),
        operators_can_send(merging(panel, summaries.len()), received_summaries, answer, true),
    ensures
        rows_of_workers(answer) == aggregate(
            rows_of_items(batches.flatten_alt(), rows_in()).filter(
                |row: Row| panel.range.contains_row(row),
            ),
            panel.by_bucket(),
            summary_functions(),
        ),
{
    assert forall|w: int| 0 <= w < summaries.len() implies rows_of_items(
        #[trigger] summaries[w],
        rows_summed(),
    ) == rows_of_items(received_batches[w], rows_to_sum(panel)) by {
        let definition = summing(panel, received_batches.len())[w];
        assert(operator_can_send(definition, received_batches[w], summaries[w], true));
    }
    let passes = |row: Row| panel.range.contains_row(row);
    all_passing_rows_are_used(batches, received_batches, summaries, rows_summed(), passes);
    sent_summaries_are_right(panel, received_batches, summaries, true);
    let worker_count = summaries.len() as int;
    assert forall|w: int, i: int| 0 <= w < summaries.len() && 0 <= i < summaries[w].len() implies {
        &&& 0 <= (#[trigger] summaries[w][i]).worker() < worker_count
        &&& is_for_its_worker(
            summaries[w][i],
            rows_summed(),
            |key: Row| 0,
            panel.by_bucket(),
        )
    } by {
        assert(summaries[w][i].is_right(panel));
    }
    assert forall|w: int| 0 <= w < answer.len() implies all_rows(
        #[trigger] answer[w],
    ).to_multiset() == aggregate(
        rows_of_items(received_summaries[w], rows_summed()),
        panel.by_bucket(),
        summary_functions(),
    ) by {
        let definition = merging(panel, summaries.len())[w];
        assert(operator_can_send(definition, received_summaries[w], answer[w], true));
    }
    merged_results_are_the_groups(
        summaries,
        received_summaries,
        answer,
        rows_summed(),
        |key: Row| 0,
        panel.by_bucket(),
        summary_functions(),
    );
}

/// Creates the operator that merges summaries, on the worker that runs it.
fn merge_on_worker(panel: Panel) -> (factory: VerifiedOperatorFactory<
    MergeSummaries,
>)
    requires
        panel.width > 0,
    ensures
        factory.creates(MergeSummariesDefinition { panel }),
{
    let create = move || -> (operator: MergeSummaries)
        requires
            panel.width > 0,
        ensures
            operator.invariant(),
            operator.definition() == (MergeSummariesDefinition { panel }),
            operator.history() == Seq::<Taken<PartialSummaries, RecordBatch>>::empty(),
        { MergeSummaries::create(panel) };
    VerifiedOperatorFactory::create_on_worker(create)
}

/// Returns the rows that the plan returns.
pub fn answer_plan<T: Table>(
    constants: &RecordBatch,
    tables: &[T],
    functions: &[PivotFunction],
) -> (answer: Chain<RecordBatch>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].row_groups().len() && 0
                <= row < tables[table].row_groups()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].row_groups()[row_group][row],
            ),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> rows_of_workers(sent) == plan_output(
                rows_of_tables(tables@),
                constants.rows()[0],
                functions@,
            ),
{
    let table = &tables[0];
    let ghost row_groups = table.row_groups();
    let start = constants.read_column::<Microseconds>(0).read(0).unwrap();
    let end = constants.read_column::<Microseconds>(1).read(0).unwrap();
    let width = constants.read_column::<i64>(2).read(0).unwrap();
    let origin = constants.read_column::<i64>(3).read(0).unwrap();
    let panel = Panel { range: TimeRange { start, end }, width, origin };
    let columns = vec![1, 0];
    proof {
        assert(columns@ =~= scanned_columns());
        assert(accepts_all(row_groups));
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(pick_columns(table.column_types(), scanned_columns()) =~= request_row_types());
        plan_sums_up_the_panel(
            row_groups,
            rows_of_tables(tables@),
            constants.rows()[0],
            functions@,
            panel,
        );
    }
    let batches = scan_table(table, columns);
    let worker_count = batches.count_workers();
    let ghost sum_definitions = summing(panel, worker_count as nat);
    let ghost merge_definitions = merging(panel, worker_count as nat);
    let mut summers: Vec<VerifiedOperatorFactory<SumDurations>> = Vec::new();
    let mut mergers: Vec<VerifiedOperatorFactory<MergeSummaries>> = Vec::new();
    for worker in 0..worker_count
        invariant
            panel.width > 0,
            summers.len() == worker,
            mergers.len() == worker,
            sum_definitions == summing(panel, worker_count as nat),
            merge_definitions == merging(panel, worker_count as nat),
            forall|w: int|
                0 <= w < summers.len() ==> (#[trigger] summers[w]).creates(sum_definitions[w]),
            forall|w: int|
                0 <= w < mergers.len() ==> (#[trigger] mergers[w]).creates(merge_definitions[w]),
    {
        summers.push(VerifiedOperatorFactory::from_operator(SumDurations::create(panel)));
        mergers.push(merge_on_worker(panel));
    }
    let batch_channels = batches.stealable_fifo();
    proof {
        assert forall|
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && batches.can_send(sent, false)
                && #[trigger] batch_channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies OperatorDefinition::<
            RecordBatch,
            PartialSummaries,
        >::accepts(&sum_definitions[w], received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            let scanned = rows_with_columns(row_groups, scanned_columns());
            received_rows_were_scanned(sent, received, scanned, w, i);
            received_batches_have_types(sent, received, request_row_types());
            scanned_rows_are_request_rows(row_groups);
        }
    }
    let summaries = batches.chain(batch_channels, summers, Ghost(sum_definitions));
    let summary_channels = summaries.return_to_worker();
    proof {
        assert forall|sent: Seq<Seq<PartialSummaries>>, is_finished: bool, w: int, i: int|
            #[trigger] summaries.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies (#[trigger] sent[w][i]).is_right(panel) by {
            let received = choose|received: Seq<Seq<RecordBatch>>| #[trigger]
                operators_can_send(sum_definitions, received, sent, is_finished);
            sent_summaries_are_right(panel, received, sent, is_finished);
        }
        assert forall|
            sent: Seq<Seq<PartialSummaries>>,
            received: Seq<Seq<PartialSummaries>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && summaries.can_send(sent, false)
                && #[trigger] summary_channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies OperatorDefinition::<
            PartialSummaries,
            RecordBatch,
        >::accepts(&merge_definitions[w], received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_its_worker(sent, received, false));
            let partial = received[w][i];
            assert(received[w].to_multiset().contains(partial));
            let all = sent.flatten_alt();
            assert(all.to_multiset().contains(partial));
            each_item_is_in_a_list(sent, all.index_of(partial));
        }
    }
    let answer = summaries.chain(summary_channels, mergers, Ghost(merge_definitions));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies rows_of_workers(sent) == plan_output(
            rows_of_tables(tables@),
            constants.rows()[0],
            functions@,
        ) by {
            let (summed, merged) = choose|
                summed: Seq<Seq<PartialSummaries>>,
                merged: Seq<Seq<PartialSummaries>>,
            |
                {
                    &&& summed.len() == worker_count
                    &&& #[trigger] summaries.can_send(summed, true)
                    &&& #[trigger] summary_channels.can_deliver(summed, merged, true)
                    &&& operators_can_send(merge_definitions, merged, sent, true)
                };
            let (scanned, received) = choose|
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& scanned.len() == worker_count
                    &&& #[trigger] batches.can_send(scanned, true)
                    &&& #[trigger] batch_channels.can_deliver(scanned, received, true)
                    &&& operators_can_send(sum_definitions, received, summed, true)
                };
            assert(arrives_at_its_worker(summed, merged, true));
            assert(arrives_at_any_worker(scanned, received, true));
            merged_summaries_are_the_answer(panel, scanned, received, summed, merged, sent);
        }
    }
    answer
}

} // verus!
