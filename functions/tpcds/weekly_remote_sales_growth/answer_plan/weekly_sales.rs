//! The chain for the part of the plan that sums up the sales of each week, for the weeks that
//! the plan keeps: the dates of these weeks are read first, into a table that every worker
//! looks up the dates of sales in. Then the two tables of sales are scanned, without the row
//! groups before and after these dates, every worker sums up the prices of the sales it gets by
//! week and day, and one worker merges the sums.

use super::date_bounds::{DateBounds, is_at_least_all, is_at_most_all, is_on_one_of};
use super::date_lookup::{DayNames, are_date_batches, read_day_names};
use super::kit_lost_rows::has_all_but;
use super::kit_rows::sends_exactly;
use super::merge_sums::{
    MergeSumsFactory, are_week_sums, merge_sums_is_proved, merges_sums, week_sum_types,
};
use super::plan_parts::weekly_sums;
use super::sales_by_day::{
    by_week, date_types, fact_types, is_date_row, is_fact_row, join_sales, parts_of_facts_add_up,
    sums_of_days,
};
use super::scan_sales::scan_sales_on_dates;
use super::sum_sales::{SumSales, rows_to_sum, sum_sales_is_proved, sums_sales};
use super::wanted_dates::{
    are_week_rows, date_columns, dates_of_weeks, facts_on_other_dates_add_nothing,
    find_dates_of_weeks, is_of_no_week, sums_of_other_weeks_are_lost,
};
use super::week_sums::{PartialSums, rows_summed};
use crate::{
    accepts_constant_types, accepts_constants, accepts_row, accepts_table_types, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{
    DataFlowDispatcher, RecordBatchOperatorSpec, return_to_worker_mpsc, stealable_fifo,
};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::partial_results::{
    is_for_its_worker, merged_results_are_the_groups, received_rows_were_scanned,
};
use sql_semantics::examples::scan_table::{
    a_scan_is_a_projection, rows_with_columns, scanned_rows_are_from_the_table,
};
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, received_batches_have_types, rows_in,
    rows_of_two_chains, rows_of_workers_are_rows_of_batches,
};
use sql_semantics::facts::projected_rows::all_columns_are_the_row;
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_items, rows_of_lists, same_rows_of_each,
};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, can_send_each, chains_of, definitions_of, have_types, operator_can_send,
    operators_can_send, sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{
    Channels, WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker,
};
use sql_semantics::pipeline::operator::{OperatorDefinition, Taken, UnarySpec, all_rows, builds};
use sql_semantics::pipeline::slots::create_boundary_slot;
use sql_semantics::pipeline::sources::an_array_has_its_items;
use sql_semantics::query::{rows_of_tables, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::{evaluate_each, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    an_array_has_its_items,
};

/// Whether pivot knows of every row of a table what it knows of the rows of the table with
/// `number`.
spec fn accepts_all(number: int, table: Seq<Seq<Row>>) -> bool {
    forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> accepts_row(
            number,
            #[trigger] table[row_group][i],
        )
}

/// The columns of a table of sales with the key of the date and the price.
spec fn fact_columns() -> Seq<usize> {
    seq![0usize, 23]
}

/// The key of the date and the price of every sale of a table.
spec fn facts_of(table: Seq<Seq<Row>>) -> Rows {
    rows_with_columns(table, fact_columns())
}

/// The key, the week and the name of the day of every date.
spec fn dates_of(table: Seq<Seq<Row>>) -> Rows {
    rows_with_columns(table, date_columns())
}

proof fn scanned_facts_are_fact_rows(number: int, table: Seq<Seq<Row>>)
    requires
        number == 0 || number == 1,
        accepts_all(number, table),
    ensures
        forall|row: Row| #[trigger] facts_of(table).count(row) > 0 ==> is_fact_row(row),
{
    assert forall|row: Row| #[trigger] facts_of(table).count(row) > 0 implies is_fact_row(row) by {
        scanned_rows_are_from_the_table(table, fact_columns(), row);
        let (row_group, i) = choose|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() && row == pick_columns(
                #[trigger] table[row_group][i],
                fact_columns(),
            );
        let whole = table[row_group][i];
        assert(accepts_row(number, whole));
        assert(row[0] == whole[0]);
        assert(row[1] == whole[23]);
    }
}

proof fn scanned_dates_are_date_rows(table: Seq<Seq<Row>>)
    requires
        accepts_all(2, table),
    ensures
        forall|row: Row| #[trigger] dates_of(table).count(row) > 0 ==> is_date_row(row),
{
    assert forall|row: Row| #[trigger] dates_of(table).count(row) > 0 implies is_date_row(row) by {
        scanned_rows_are_from_the_table(table, date_columns(), row);
        let (row_group, i) = choose|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() && row == pick_columns(
                #[trigger] table[row_group][i],
                date_columns(),
            );
        let whole = table[row_group][i];
        assert(accepts_row(2, whole));
        assert(row[0] == whole[0]);
        assert(row[1] == whole[4]);
        assert(row[2] == whole[14]);
    }
}

/// Summing up the sales of both tables by week and day is what the plan does.
#[verifier::rlimit(60)]
proof fn plan_sums_up_the_sales(
    web: Seq<Seq<Row>>,
    catalog: Seq<Seq<Row>>,
    dates: Seq<Seq<Row>>,
    tables: Seq<Rows>,
    constants: Row,
)
    requires
        accepts_all(0, web),
        accepts_all(1, catalog),
        tables[0] == table_rows(web),
        tables[1] == table_rows(catalog),
        tables[2] == table_rows(dates),
        constants.len() == 11,
    ensures
        aggregate(
            join_sales(facts_of(web).add(facts_of(catalog)), dates_of(dates)),
            by_week(),
            sums_of_days(constants.subrange(1, 8)),
        ) == weekly_sums(tables, constants),
        forall|row: Row| #[trigger] weekly_sums(tables, constants).count(row) > 0 ==> row.len() == 8,
{
    let both_columns = seq![Expression::Column(0), Expression::Column(1)];
    a_scan_is_a_projection(web, fact_columns());
    a_scan_is_a_projection(catalog, fact_columns());
    a_scan_is_a_projection(dates, date_columns());
    assert(read_columns(fact_columns()) =~= seq![Expression::Column(0), Expression::Column(23)]);
    assert(read_columns(date_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(4),
        Expression::Column(14),
    ]);
    scanned_facts_are_fact_rows(0, web);
    scanned_facts_are_fact_rows(1, catalog);
    assert forall|row: Row| #[trigger] facts_of(web).count(row) > 0 implies evaluate_each(
        both_columns,
        row,
    ) == row by {
        assert(is_fact_row(row));
        assert(evaluate_each(both_columns, row) =~= row);
    }
    assert forall|row: Row| #[trigger] facts_of(catalog).count(row) > 0 implies evaluate_each(
        both_columns,
        row,
    ) == row by {
        assert(is_fact_row(row));
        assert(evaluate_each(both_columns, row) =~= row);
    }
    all_columns_are_the_row(facts_of(web), both_columns);
    all_columns_are_the_row(facts_of(catalog), both_columns);
    let sales = join_sales(facts_of(web).add(facts_of(catalog)), dates_of(dates));
    let names = constants.subrange(1, 8);
    assert(names[0] == constants[1] && names[1] == constants[2] && names[2] == constants[3]
        && names[3] == constants[4] && names[4] == constants[5] && names[5] == constants[6]
        && names[6] == constants[7]);
    let output = aggregate(sales, by_week(), sums_of_days(names));
    let all_columns = seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
    ];
    assert forall|row: Row| #[trigger] output.count(row) > 0 implies evaluate_each(all_columns, row)
        == row by {
        assert(row.len() == 8);
        assert(evaluate_each(all_columns, row) =~= row);
    }
    all_columns_are_the_row(output, all_columns);
}

/// Scans both tables of sales at once. Any worker can send a batch of either table. The scans
/// can leave out sales on none of `dates`.
fn scan_both_tables(
    dispatcher: &DataFlowDispatcher,
    web: &Arc<ParquetTable>,
    catalog: &Arc<ParquetTable>,
    bounds: &DateBounds,
    Ghost(dates): Ghost<Rows>,
) -> (facts: BoxedChain<RecordBatch>)
    requires
        accepts_table_types(0, web.column_types()),
        accepts_table_types(1, catalog.column_types()),
        bounds.are_of(dates),
    ensures
        facts.worker_count() == worker_count(*dispatcher),
        sends_types(facts, fact_types()),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            facts.can_send(sent, is_finished) ==> {
                let all = rows_of_items(sent.flatten_alt(), rows_in());
                let scanned = facts_of(web.rows_by_row_group()).add(
                    facts_of(catalog.rows_by_row_group()),
                );
                &&& sent.len() == facts.worker_count()
                &&& all.subset_of(scanned)
                &&& is_finished ==> scanned.filter(is_on_one_of(dates, 0)).subset_of(all)
            },
{
    let ghost web_facts = facts_of(web.rows_by_row_group());
    let ghost catalog_facts = facts_of(catalog.rows_by_row_group());
    let columns = vec![0, 23];
    assert(columns@ =~= fact_columns());
    assert(pick_columns(web.column_types(), fact_columns()) =~= fact_types());
    let web_chain = scan_sales_on_dates(dispatcher, web, columns, bounds, Ghost(dates));
    let columns = vec![0, 23];
    assert(columns@ =~= fact_columns());
    assert(pick_columns(catalog.column_types(), fact_columns()) =~= fact_types());
    let catalog_chain = scan_sales_on_dates(dispatcher, catalog, columns, bounds, Ghost(dates));
    let ghost chains = seq![web_chain, catalog_chain];
    let others = [catalog_chain];
    let facts = web_chain.union_all(others).boxed();
    proof {
        assert(chains_of(web_chain, others) =~= chains);
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            facts.can_send(sent, is_finished) implies {
            let all = rows_of_items(sent.flatten_alt(), rows_in());
            &&& sent.len() == facts.worker_count()
            &&& all.subset_of(web_facts.add(catalog_facts))
            &&& is_finished ==> web_facts.add(catalog_facts).filter(
                is_on_one_of(dates, 0),
            ).subset_of(all)
            &&& have_types(sent, fact_types())
        } by {
            let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<RecordBatch>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    let sent_on = sent.flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(chains, sent_by_chain, is_finished)
                    &&& sent.len() == web_chain.worker_count()
                    &&& sent_on.subset_of(from_chains)
                    &&& is_finished ==> sent_on == from_chains
                };
            let (from_web, from_catalog) = (sent_by_chain[0], sent_by_chain[1]);
            assert(chains[0].can_send(from_web, is_finished));
            assert(chains[1].can_send(from_catalog, is_finished));
            assert(sent_by_chain =~= seq![from_web, from_catalog]);
            rows_of_two_chains(from_web, from_catalog);
            let by_worker = from_web + from_catalog;
            rows_of_workers_are_rows_of_batches(from_web);
            rows_of_workers_are_rows_of_batches(from_catalog);
            rows_of_workers_are_rows_of_batches(by_worker);
            let all = rows_of_items(sent.flatten_alt(), rows_in());
            let all_scanned = rows_of_items(by_worker.flatten_alt(), rows_in());
            fewer_items_have_fewer_rows(sent.flatten_alt(), by_worker.flatten_alt(), rows_in());
            if is_finished {
                fewer_items_have_fewer_rows(by_worker.flatten_alt(), sent.flatten_alt(), rows_in());
                assert(all =~= all_scanned);
                let is_wanted = is_on_one_of(dates, 0);
                assert forall|row: Row|
                    web_facts.add(catalog_facts).filter(is_wanted).count(row) <= all.count(row) by {
                    assert(web_facts.filter(is_wanted).count(row) <= rows_of_items(
                        from_web.flatten_alt(),
                        rows_in(),
                    ).count(row));
                    assert(catalog_facts.filter(is_wanted).count(row) <= rows_of_items(
                        from_catalog.flatten_alt(),
                        rows_in(),
                    ).count(row));
                }
            }
            assert forall|w: int, i: int|
                0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
            #[trigger] sent[w][i]).column_types() == fact_types() by {
                let batch = sent[w][i];
                a_list_is_part_of_all(sent, w, i);
                assert(sent.flatten_alt().to_multiset().contains(batch));
                let scanned = by_worker.flatten_alt();
                assert(scanned.to_multiset().contains(batch));
                each_item_is_in_a_list(by_worker, scanned.index_of(batch));
                let (l, j) = choose|l: int, j: int|
                    0 <= l < by_worker.len() && 0 <= j < by_worker[l].len() && #[trigger]
                        by_worker[l][j] == batch;
                assert(have_types(from_web, fact_types()));
                assert(have_types(from_catalog, fact_types()));
                if l < from_web.len() {
                    assert(from_web[l][j] == batch);
                } else {
                    assert(from_catalog[l - from_web.len()][j] == batch);
                }
            }
        }
    }
    facts
}

/// Reads the dates of the table whose week is one of those that `weeks` sends.
fn scan_dates_of_weeks(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    weeks: RecordBatchOperatorSpec,
    Ghost(week_rows): Ghost<Rows>,
) -> (dates: BoxedChain<RecordBatch>)
    requires
        accepts_table_types(2, table.column_types()),
        accepts_all(2, table.rows_by_row_group()),
        weeks.worker_count() == worker_count(*dispatcher),
        sends_exactly(weeks, week_rows, seq![Type::Int32]),
    ensures
        dates.worker_count() == worker_count(*dispatcher),
        forall|batches: Seq<RecordBatch>| #[trigger]
            can_be_all_sent(dates, batches) ==> are_date_batches(
                batches,
                dates_of_weeks(dates_of(table.rows_by_row_group()), week_rows),
            ),
{
    let ghost all = dates_of_weeks(dates_of(table.rows_by_row_group()), week_rows);
    proof {
        assert(pick_columns(table.column_types(), date_columns()) =~= date_types());
        scanned_dates_are_date_rows(table.rows_by_row_group());
    }
    let wanted = find_dates_of_weeks(dispatcher, table, weeks, Ghost(week_rows));
    let dates = wanted.into_spec();
    proof {
        assert forall|batches: Seq<RecordBatch>| #[trigger]
            can_be_all_sent(dates, batches) implies are_date_batches(batches, all) by {
            let sent = choose|sent: Seq<Seq<RecordBatch>>|
                {
                    &&& sent.len() == dates.worker_count()
                    &&& #[trigger] dates.can_send(sent, true)
                    &&& batches.to_multiset() == sent.flatten_alt().to_multiset()
                };
            assert(wanted.can_send(sent, true));
            rows_of_workers_are_rows_of_batches(sent);
            fewer_items_have_fewer_rows(batches, sent.flatten_alt(), rows_in());
            fewer_items_have_fewer_rows(sent.flatten_alt(), batches, rows_in());
            assert(rows_of_items(batches, rows_in()) =~= all);
            assert(have_types(sent, date_types()));
            assert forall|b: int| 0 <= b < batches.len() implies (#[trigger] batches[b]).column_types()
                == date_types() by {
                let batch = batches[b];
                let all_sent = sent.flatten_alt();
                assert(batches.to_multiset().contains(batch));
                assert(all_sent.to_multiset().contains(batch));
                each_item_is_in_a_list(sent, all_sent.index_of(batch));
            }
        }
    }
    dates
}

/// What the summing operator of each worker does.
spec fn summing(dates: Rows, names: Seq<Value>, worker_count: nat) -> Seq<
    OperatorDefinition<RecordBatch, PartialSums>,
> {
    Seq::new(worker_count, |w: int| sums_sales(dates, names))
}

/// What the merging operator of each worker does.
spec fn merging(names: Seq<Value>, worker_count: nat) -> Seq<
    OperatorDefinition<PartialSums, RecordBatch>,
> {
    Seq::new(worker_count, |w: int| merges_sums(names))
}

/// Creates the operator that sums up sales, once the dates are there. It publishes the first
/// and the last of them to `bounds`.
fn sum_sales_with_dates(names: DayNames, bounds: DateBounds, dates: Ghost<Rows>) -> (create:
    impl FnOnce(AllSent<RecordBatch>) -> SumSales)
    requires
        names.is_right(),
        bounds.are_of(dates@),
    ensures
        forall|batches: AllSent<RecordBatch>|
            are_date_batches(batches@, dates@) ==> #[trigger] creates_after(
                create,
                batches,
                sums_sales(dates@, names.values()),
            ),
{
    let ghost name_values = names.values();
    move |batches: AllSent<RecordBatch>| -> (operator: SumSales)
        requires
            are_date_batches(batches@, dates@),
            names.is_right(),
            name_values == names.values(),
            bounds.are_of(dates@),
        ensures
            operator.invariant(),
            operator.definition() == sums_sales(dates@, name_values),
            operator.history() == Seq::<Taken<RecordBatch, PartialSums>>::empty(),
        { SumSales::create(batches, names, bounds, dates) }
}

/// All sums that are sent are right.
proof fn sent_sums_are_right(
    dates: Rows,
    names: Seq<Value>,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<PartialSums>>,
    is_finished: bool,
)
    requires
        operators_can_send(summing(dates, names, received.len()), received, sent, is_finished),
    ensures
        forall|w: int, i: int|
            0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).is_right(names),
{
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
    #[trigger] sent[w][i]).is_right(names) by {
        let definition = summing(dates, names, received.len())[w];
        assert(operator_can_send(definition, received[w], sent[w], is_finished));
    }
}

/// The merged sums are those of the sales that all scanned facts are.
proof fn merged_sums_are_the_answer(
    dates: Rows,
    names: Seq<Value>,
    batches: Seq<Seq<RecordBatch>>,
    received_batches: Seq<Seq<RecordBatch>>,
    sums: Seq<Seq<PartialSums>>,
    received_sums: Seq<Seq<PartialSums>>,
    answer: Seq<Seq<RecordBatch>>,
)
    requires
        arrives_at_any_worker(batches, received_batches, true),
        operators_can_send(summing(dates, names, received_batches.len()), received_batches, sums, true),
        arrives_at_its_worker(sums, received_sums, true),
        operators_can_send(merging(names, sums.len()), received_sums, answer, true),
        sums.len() > 0,
    ensures
        rows_of_workers(answer) == aggregate(
            join_sales(rows_of_items(batches.flatten_alt(), rows_in()), dates),
            by_week(),
            sums_of_days(names),
        ),
{
    let to_sum = rows_to_sum(dates);
    assert forall|w: int| 0 <= w < sums.len() implies rows_of_items(
        #[trigger] sums[w],
        rows_summed(),
    ) == rows_of_items(received_batches[w], to_sum) by {
        let definition = summing(dates, names, received_batches.len())[w];
        assert(operator_can_send(definition, received_batches[w], sums[w], true));
    }
    same_rows_of_each(
        sums,
        |items: Seq<PartialSums>| rows_of_items(items, rows_summed()),
        received_batches,
        |items: Seq<RecordBatch>| rows_of_items(items, to_sum),
    );
    rows_of_lists(sums, rows_summed());
    rows_of_lists(received_batches, to_sum);
    let (all, all_received) = (batches.flatten_alt(), received_batches.flatten_alt());
    fewer_items_have_fewer_rows(all, all_received, to_sum);
    fewer_items_have_fewer_rows(all_received, all, to_sum);
    assert(rows_of_items(all, to_sum) =~= rows_of_items(all_received, to_sum));
    parts_of_facts_add_up(all, rows_in(), dates);
    assert(to_sum =~= (|part: RecordBatch| join_sales(rows_in()(part), dates)));
    sent_sums_are_right(dates, names, received_batches, sums, true);
    let worker_count = sums.len() as int;
    assert forall|w: int, i: int| 0 <= w < sums.len() && 0 <= i < sums[w].len() implies {
        &&& 0 <= (#[trigger] sums[w][i]).worker() < worker_count
        &&& is_for_its_worker(sums[w][i], rows_summed(), |key: Row| 0, by_week())
    } by {
        assert(sums[w][i].worker() == 0);
    }
    assert forall|w: int| 0 <= w < answer.len() implies all_rows(
        #[trigger] answer[w],
    ).to_multiset() == aggregate(
        rows_of_items(received_sums[w], rows_summed()),
        by_week(),
        sums_of_days(names),
    ) by {
        let definition = merging(names, sums.len())[w];
        assert(operator_can_send(definition, received_sums[w], answer[w], true));
    }
    merged_results_are_the_groups(
        sums,
        received_sums,
        answer,
        rows_summed(),
        |key: Row| 0,
        by_week(),
        sums_of_days(names),
    );
}

/// The chain that sends the rows of `weekly_sums` for the weeks that `weeks` sends, in one
/// batch from one worker. The rows it sends are the same every time, and are returned with it:
/// they are the sums of the plan but for the sums of other weeks.
pub fn sum_weekly_sales(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    weeks: RecordBatchOperatorSpec,
    Ghost(week_rows): Ghost<Rows>,
) -> (sums: (RecordBatchOperatorSpec, Ghost<Rows>))
    requires
        weeks.worker_count() == worker_count(*dispatcher),
        sends_exactly(weeks, week_rows, seq![Type::Int32]),
        are_week_rows(week_rows),
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
    ensures
        sums.0.worker_count() == worker_count(*dispatcher),
        sends_exactly(sums.0, sums.1@, week_sum_types()),
        has_all_but(
            sums.1@,
            weekly_sums(rows_of_tables(tables@), constants.rows()[0]),
            is_of_no_week(week_rows),
        ),
        forall|row: Row| #[trigger]
            weekly_sums(rows_of_tables(tables@), constants.rows()[0]).count(row) > 0 ==> row.len()
                == 8,
{
    let ghost web = tables[0].rows_by_row_group();
    let ghost catalog = tables[1].rows_by_row_group();
    let ghost date_table = tables[2].rows_by_row_group();
    let ghost facts = facts_of(web).add(facts_of(catalog));
    let ghost all_dates = dates_of(date_table);
    let ghost dates = dates_of_weeks(all_dates, week_rows);
    let ghost names = constants.rows()[0].subrange(1, 8);
    let ghost expected = aggregate(join_sales(facts, dates), by_week(), sums_of_days(names));
    proof {
        assert(accepts_all(0, web));
        assert(accepts_all(1, catalog));
        assert(accepts_all(2, date_table));
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        plan_sums_up_the_sales(
            web,
            catalog,
            date_table,
            rows_of_tables(tables@),
            constants.rows()[0],
        );
        scanned_facts_are_fact_rows(0, web);
        scanned_facts_are_fact_rows(1, catalog);
        scanned_dates_are_date_rows(date_table);
        sums_of_other_weeks_are_lost(facts, all_dates, week_rows, names);
    }
    let date_batches = scan_dates_of_weeks(dispatcher, &tables[2], weeks, Ghost(week_rows));
    let bounds = DateBounds {
        first: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_most_all(dates))),
        last: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_least_all(dates))),
    };
    let fact_batches = scan_both_tables(
        dispatcher,
        &tables[0],
        &tables[1],
        &bounds,
        Ghost(dates),
    );
    let worker_count = dispatcher.worker_count();
    let ghost sum_definitions = summing(dates, names, worker_count as nat);
    let ghost merge_definitions = merging(names, worker_count as nat);
    let ghost definitions_after = |all: Seq<RecordBatch>| sum_definitions;
    let mut create = Vec::new();
    let mut mergers: Vec<MergeSumsFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            constants.rows().len() == 1,
            names == constants.rows()[0].subrange(1, 8),
            accepts_constants(constants.rows()[0]),
            accepts_constant_types(constants.column_types()),
            bounds.are_of(dates),
            create.len() == worker,
            mergers.len() == worker,
            merge_definitions == merging(names, worker_count as nat),
            forall|all: AllSent<RecordBatch>, w: int|
                are_date_batches(all@, dates) && 0 <= w < create.len() ==> #[trigger] creates_after(
                    create[w],
                    all,
                    sums_sales(dates, names),
                ),
            forall|w: int|
                0 <= w < mergers.len() ==> builds(#[trigger] mergers[w], merge_definitions[w]),
    {
        create.push(
            sum_sales_with_dates(read_day_names(constants), bounds.share(), Ghost(dates)),
        );
        mergers.push(MergeSumsFactory { names: read_day_names(constants) });
    }
    let batch_channels = stealable_fifo(dispatcher.topology());
    proof {
        assert forall|
            all: Seq<RecordBatch>,
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(date_batches, all) && sent.len() == worker_count
                && fact_batches.can_send(sent, false) && #[trigger] batch_channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
            definitions_after(all)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_rows_were_scanned(sent, received, facts, w, i);
            received_batches_have_types(sent, received, fact_types());
        }
        sum_sales_is_proved();
    }
    let sums = chain_after(
        fact_batches,
        date_batches,
        batch_channels,
        create,
        Ghost(definitions_after),
    );
    let sum_channels = return_to_worker_mpsc(worker_count);
    proof {
        assert forall|sent: Seq<Seq<PartialSums>>, is_finished: bool, w: int, i: int|
            #[trigger] sums.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies (#[trigger] sent[w][i]).is_right(names) by {
            if is_before_start(sent, is_finished) {
                a_list_is_part_of_all(sent, w, i);
            } else {
                let received = choose|received: Seq<Seq<RecordBatch>>| #[trigger]
                    operators_can_send(sum_definitions, received, sent, is_finished);
                sent_sums_are_right(dates, names, received, sent, is_finished);
            }
        }
        assert forall|
            sent: Seq<Seq<PartialSums>>,
            received: Seq<Seq<PartialSums>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && sums.can_send(sent, false)
                && #[trigger] sum_channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies (merge_definitions[w].accepts)(
                received[w].take(i),
                #[trigger] received[w][i],
            ) by {
            assert(arrives_at_its_worker(sent, received, false));
            let partial = received[w][i];
            assert(received[w].to_multiset().contains(partial));
            let all = sent.flatten_alt();
            assert(all.to_multiset().contains(partial));
            each_item_is_in_a_list(sent, all.index_of(partial));
        }
        merge_sums_is_proved();
        assert(definitions_of(mergers@) =~= merge_definitions);
    }
    let merged_sums = sums.chain(sum_channels, mergers);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            merged_sums.can_send(sent, is_finished) implies have_types(sent, week_sum_types()) by {
            let (summed, merged) = choose|
                summed: Seq<Seq<PartialSums>>,
                merged: Seq<Seq<PartialSums>>,
            |
                {
                    &&& summed.len() == worker_count
                    &&& #[trigger] sums.can_send(summed, is_finished)
                    &&& #[trigger] sum_channels.can_deliver(summed, merged, is_finished)
                    &&& operators_can_send(merge_definitions, merged, sent, is_finished)
                };
            assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
            #[trigger] sent[w][i]).column_types() == week_sum_types() by {
                assert(operator_can_send(merge_definitions[w], merged[w], sent[w], is_finished));
                assert(are_week_sums(sent[w]));
            }
        }
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            merged_sums.can_send(sent, true) implies rows_of_workers(sent) == expected by {
            let (summed, merged) = choose|
                summed: Seq<Seq<PartialSums>>,
                merged: Seq<Seq<PartialSums>>,
            |
                {
                    &&& summed.len() == worker_count
                    &&& #[trigger] sums.can_send(summed, true)
                    &&& #[trigger] sum_channels.can_deliver(summed, merged, true)
                    &&& operators_can_send(merge_definitions, merged, sent, true)
                };
            let (all_dates, scanned, received) = choose|
                all_dates: Seq<RecordBatch>,
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(date_batches, all_dates)
                    &&& scanned.len() == worker_count
                    &&& #[trigger] fact_batches.can_send(scanned, true)
                    &&& #[trigger] batch_channels.can_deliver(scanned, received, true)
                    &&& operators_can_send(definitions_after(all_dates), received, summed, true)
                };
            assert(arrives_at_its_worker(summed, merged, true));
            assert(arrives_at_any_worker(scanned, received, true));
            merged_sums_are_the_answer(dates, names, scanned, received, summed, merged, sent);
            facts_on_other_dates_add_nothing(
                facts,
                dates,
                rows_of_items(scanned.flatten_alt(), rows_in()),
            );
        }
    }
    (RecordBatchOperatorSpec::from_spec(merged_sums), Ghost(expected))
}

} // verus!
