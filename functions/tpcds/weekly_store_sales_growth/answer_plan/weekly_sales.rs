//! The chain that sums up the sales by week and store, for some weeks and some stores: once the
//! dates of these weeks are read, every worker sums up the sales it reads, of which the scan
//! only decodes those of the stores on these dates, and one worker merges the sums.

use crate::answer_plan::date_lookup::{DayNames, are_dates_of};
use crate::answer_plan::group_sums::PartialSums;
use crate::answer_plan::growth_of_some::{Read, sales_in_stores, sums_in_stores, sums_of_sales};
use crate::answer_plan::kit_rows::sends_exactly;
use crate::answer_plan::kit_share::run_with_source;
use crate::answer_plan::merge_sums::{
    MergeSumsFactory, are_week_sums, merge_sums_is_proved, merges_sums, week_sum_types,
};
use crate::answer_plan::plan_parts::{store_key_and_id, weekly_sums};
use crate::answer_plan::sale_rows::{
    DAY_COUNT, are_date_rows, by_week_and_store, date_columns, date_types, has_rows_of,
    has_same_date, is_date_row, is_sale_row, sale_columns, sale_on_day_columns, sale_types,
    sales_of_items_add_up, sales_on_days, scanned_rows_are_read_rows, sums_by_day,
};
use crate::answer_plan::page_select_for_plan::select_rows_with_keys;
use crate::answer_plan::share_with_two::share_with_two;
use crate::answer_plan::sum_sales::{
    SumSales, rows_summed, sales_in, sum_sales_is_proved, sums_sales,
};
use crate::answer_plan::wanted_dates::{
    are_week_rows, dates_of_weeks, find_dates_of_weeks,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_row, accepts_table_types, table_count,
};
use sql_semantics::examples::partial_results::{
    is_for_its_worker, merged_results_are_the_groups,
};
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, received_batches_have_types, rows_in,
    rows_of_workers_are_rows_of_batches,
};
use sql_semantics::facts::projected_rows::all_columns_are_the_row;
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_items, rows_of_lists, same_rows_of_each,
};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, definitions_of, have_types, operator_can_send, operators_can_send,
    sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{
    Channels, WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker,
};
use sql_semantics::pipeline::column_type::is_null_or_value;
use sql_semantics::pipeline::column_value::ColumnValue;
use sql_semantics::pipeline::operator::{OperatorDefinition, Taken, UnarySpec, all_rows, builds};
use sql_semantics::query::{rows_of_tables, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::{evaluate_each, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec, return_to_worker_mpsc, stealable_fifo};
use parquet_engine::ParquetTable;
use planner::types::Type;
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What the summing operator of each worker does.
spec fn summing(dates: Rows, days: Seq<Value>, worker_count: nat) -> Seq<
    OperatorDefinition<RecordBatch, PartialSums>,
> {
    Seq::new(worker_count, |w: int| sums_sales(dates, days))
}

/// What the merging operator of each worker does.
spec fn merging(days: Seq<Value>, worker_count: nat) -> Seq<
    OperatorDefinition<PartialSums, RecordBatch>,
> {
    Seq::new(worker_count, |w: int| merges_sums(days))
}

/// Creates the operator that sums up sales, once the dates are there.
fn sum_sales_with_dates(day_names: DayNames, dates: Ghost<Rows>) -> (create:
    impl FnOnce(AllSent<RecordBatch>) -> SumSales)
    requires
        day_names.is_right(),
    ensures
        forall|date_batches: AllSent<RecordBatch>|
            are_dates_of(date_batches@, dates@) ==> #[trigger] creates_after(
                create,
                date_batches,
                sums_sales(dates@, day_names.values()),
            ),
{
    let ghost days = day_names.values();
    move |date_batches: AllSent<RecordBatch>| -> (operator: SumSales)
        requires
            are_dates_of(date_batches@, dates@),
            day_names.is_right(),
            days == day_names.values(),
        ensures
            operator.invariant(),
            operator.definition() == sums_sales(dates@, days),
            operator.history() == Seq::<Taken<RecordBatch, PartialSums>>::empty(),
        { SumSales::create(date_batches, day_names, dates) }
}

/// Everything that the chain of the dates sent is all of these dates.
proof fn all_dates_are_sent(
    scan: BoxedChain<RecordBatch>,
    date_batches: Seq<RecordBatch>,
    dates: Rows,
)
    requires
        can_be_all_sent(scan, date_batches),
        sends_types(scan, date_types()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            scan.can_send(sent, true) ==> rows_of_items(sent.flatten_alt(), rows_in()) == dates,
        are_date_rows(dates),
    ensures
        are_dates_of(date_batches, dates),
{
    let sent = choose|sent: Seq<Seq<RecordBatch>>|
        {
            &&& sent.len() == scan.worker_count()
            &&& #[trigger] scan.can_send(sent, true)
            &&& date_batches.to_multiset() == sent.flatten_alt().to_multiset()
        };
    let all = sent.flatten_alt();
    assert(have_types(sent, date_types()));
    assert forall|b: int| 0 <= b < date_batches.len() implies (
    #[trigger] date_batches[b]).column_types() == date_types() by {
        let batch = date_batches[b];
        assert(date_batches.to_multiset().contains(batch));
        assert(all.to_multiset().contains(batch));
        each_item_is_in_a_list(sent, all.index_of(batch));
    }
    fewer_items_have_fewer_rows(date_batches, all, rows_in());
    fewer_items_have_fewer_rows(all, date_batches, rows_in());
    assert(rows_of_items(date_batches, rows_in()) =~= rows_of_items(all, rows_in()));
}

/// All sums that are sent are right.
proof fn sent_sums_are_right(
    dates: Rows,
    days: Seq<Value>,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<PartialSums>>,
    is_finished: bool,
)
    requires
        operators_can_send(summing(dates, days, received.len()), received, sent, is_finished),
    ensures
        forall|w: int, i: int|
            0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).is_right(days),
{
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
    #[trigger] sent[w][i]).is_right(days) by {
        let definition = summing(dates, days, received.len())[w];
        assert(operator_can_send(definition, received[w], sent[w], is_finished));
    }
}

/// The merged sums are those of all sales with a date.
proof fn merged_sums_are_the_answer(
    dates: Rows,
    days: Seq<Value>,
    batches: Seq<Seq<RecordBatch>>,
    received_batches: Seq<Seq<RecordBatch>>,
    partials: Seq<Seq<PartialSums>>,
    received_partials: Seq<Seq<PartialSums>>,
    answer: Seq<Seq<RecordBatch>>,
)
    requires
        arrives_at_any_worker(batches, received_batches, true),
        operators_can_send(
            summing(dates, days, received_batches.len()),
            received_batches,
            partials,
            true,
        ),
        arrives_at_its_worker(partials, received_partials, true),
        operators_can_send(merging(days, partials.len()), received_partials, answer, true),
    ensures
        rows_of_workers(answer) == aggregate(
            sales_on_days(dates, rows_of_items(batches.flatten_alt(), rows_in())),
            by_week_and_store(),
            sums_by_day(days),
        ),
{
    let sales_of = sales_in(dates);
    assert forall|w: int| 0 <= w < partials.len() implies rows_of_items(
        #[trigger] partials[w],
        rows_summed(),
    ) == rows_of_items(received_batches[w], sales_of) by {
        let definition = summing(dates, days, received_batches.len())[w];
        assert(operator_can_send(definition, received_batches[w], partials[w], true));
    }
    same_rows_of_each(
        partials,
        |items: Seq<PartialSums>| rows_of_items(items, rows_summed()),
        received_batches,
        |items: Seq<RecordBatch>| rows_of_items(items, sales_of),
    );
    rows_of_lists(partials, rows_summed());
    rows_of_lists(received_batches, sales_of);
    let (all, all_received) = (batches.flatten_alt(), received_batches.flatten_alt());
    fewer_items_have_fewer_rows(all, all_received, sales_of);
    fewer_items_have_fewer_rows(all_received, all, sales_of);
    assert(rows_of_items(all, sales_of) =~= rows_of_items(all_received, sales_of));
    sales_of_items_add_up(all, rows_in(), dates);
    assert(sales_of =~= (|batch: RecordBatch| sales_on_days(dates, rows_in()(batch))));
    assert(rows_of_items(partials.flatten_alt(), rows_summed()) == sales_on_days(
        dates,
        rows_of_items(all, rows_in()),
    ));
    sent_sums_are_right(dates, days, received_batches, partials, true);
    let worker_count = partials.len() as int;
    assert forall|w: int, i: int| 0 <= w < partials.len() && 0 <= i < partials[w].len() implies {
        &&& 0 <= (#[trigger] partials[w][i]).worker() < worker_count
        &&& is_for_its_worker(partials[w][i], rows_summed(), |key: Row| 0, by_week_and_store())
    } by {
        assert(partials[w][i].worker() == 0);
    }
    assert forall|w: int| 0 <= w < answer.len() implies all_rows(
        #[trigger] answer[w],
    ).to_multiset() == aggregate(
        rows_of_items(received_partials[w], rows_summed()),
        by_week_and_store(),
        sums_by_day(days),
    ) by {
        let definition = merging(days, partials.len())[w];
        assert(operator_can_send(definition, received_partials[w], answer[w], true));
    }
    merged_results_are_the_groups(
        partials,
        received_partials,
        answer,
        rows_summed(),
        |key: Row| 0,
        by_week_and_store(),
        sums_by_day(days),
    );
}

/// Summing up the sales with the week and the day of their dates is what the plan does.
proof fn plan_sums_up_sales_on_days(
    date_table: Seq<Seq<Row>>,
    sale_table: Seq<Seq<Row>>,
    tables: Seq<Rows>,
    constants: Row,
)
    requires
        tables[0] == table_rows(date_table),
        tables[1] == table_rows(sale_table),
        constants.len() > DAY_COUNT,
    ensures
        aggregate(
            sales_on_days(
                rows_with_columns(date_table, date_columns()),
                rows_with_columns(sale_table, sale_columns()),
            ),
            by_week_and_store(),
            sums_by_day(constants.subrange(1, 1 + DAY_COUNT as int)),
        ) == weekly_sums(tables, constants),
        forall|row: Row| #[trigger] weekly_sums(tables, constants).count(row) > 0 ==> row.len() == 9,
{
    let days = constants.subrange(1, 1 + DAY_COUNT as int);
    assert(days[0] == constants[1] && days[1] == constants[2] && days[2] == constants[3] && days[3]
        == constants[4] && days[4] == constants[5] && days[5] == constants[6] && days[6]
        == constants[7]);
    a_scan_is_a_projection(date_table, date_columns());
    a_scan_is_a_projection(sale_table, sale_columns());
    assert(read_columns(date_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(4),
        Expression::Column(14),
    ]);
    assert(read_columns(sale_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(7),
        Expression::Column(13),
    ]);
    let summed = sales_on_days(
        rows_with_columns(date_table, date_columns()),
        rows_with_columns(sale_table, sale_columns()),
    );
    let sums = sums_by_day(days);
    assert(sums =~= seq![sums[0], sums[1], sums[2], sums[3], sums[4], sums[5], sums[6]]);
    let output = aggregate(summed, by_week_and_store(), sums);
    let all_columns = seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
    ];
    assert forall|row: Row| #[trigger] output.count(row) > 0 implies evaluate_each(all_columns, row)
        == row by {
        assert(row.len() == 9);
        assert(evaluate_each(all_columns, row) =~= row);
    }
    all_columns_are_the_row(output, all_columns);
}

/// What the plan reads of the tables.
pub open spec fn read_of(tables: Seq<Rows>, constants: Row) -> Read {
    Read {
        dates: project(tables[0], read_columns(date_columns())),
        sales: project(tables[1], read_columns(sale_columns())),
        store_ids: project(tables[3], store_key_and_id()),
        days: constants.subrange(1, 1 + DAY_COUNT as int),
        constants,
    }
}

/// The sums of all sales are those of the plan, and what is read of the dates and the sales
/// are rows of the types that the plan sums up.
pub proof fn read_rows_are_summed_up(tables: &[Arc<ParquetTable>], constants: Row)
    requires
        constants.len() > DAY_COUNT,
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
    ensures
        ({
            let read = read_of(rows_of_tables(tables@), constants);
            &&& sums_of_sales(read.dates, read.sales, read.days) == weekly_sums(
                rows_of_tables(tables@),
                constants,
            )
            &&& read.dates == rows_with_columns(tables[0].rows_by_row_group(), date_columns())
            &&& are_date_rows(read.dates)
            &&& forall|sale: Row| #[trigger] read.sales.count(sale) > 0 ==> is_sale_row(sale)
        }),
{
    let date_table = tables[0].rows_by_row_group();
    let sale_table = tables[1].rows_by_row_group();
    assert(has_rows_of(date_table, date_columns(), |row: Row| is_date_row(row))) by {
        assert forall|row_group: int, i: int|
            0 <= row_group < date_table.len() && 0 <= i
                < date_table[row_group].len() implies is_date_row(
            pick_columns(#[trigger] date_table[row_group][i], date_columns()),
        ) by {
            assert(accepts_row(0, tables[0].rows_by_row_group()[row_group][i]));
        }
    }
    assert(has_rows_of(sale_table, sale_columns(), |row: Row| is_sale_row(row))) by {
        assert forall|row_group: int, i: int|
            0 <= row_group < sale_table.len() && 0 <= i
                < sale_table[row_group].len() implies is_sale_row(
            pick_columns(#[trigger] sale_table[row_group][i], sale_columns()),
        ) by {
            assert(accepts_row(1, tables[1].rows_by_row_group()[row_group][i]));
        }
    }
    scanned_rows_are_read_rows(date_table, date_columns(), |row: Row| is_date_row(row));
    scanned_rows_are_read_rows(sale_table, sale_columns(), |row: Row| is_sale_row(row));
    a_scan_is_a_projection(date_table, date_columns());
    a_scan_is_a_projection(sale_table, sale_columns());
    plan_sums_up_sales_on_days(date_table, sale_table, rows_of_tables(tables@), constants);
}

/// A batch with the types of sales has sales.
proof fn batch_has_sales(batch: RecordBatch)
    requires
        batch.column_types() == sale_types(),
    ensures
        forall|i: int| 0 <= i < batch.rows().len() ==> is_sale_row(#[trigger] batch.rows()[i]),
{
    batch.values_have_their_types();
    assert forall|i: int| 0 <= i < batch.rows().len() implies is_sale_row(
        #[trigger] batch.rows()[i],
    ) by {
        let row = batch.rows()[i];
        assert(row.len() == 3);
        assert(is_null_or_value(row, 0, batch.column_types()[0]));
        assert(is_null_or_value(row, 1, batch.column_types()[1]));
        assert(is_null_or_value(row, 2, batch.column_types()[2]));
    }
}

/// Sends the sales in the stores whose keys `keys` sends, on the dates that `dates` sends. The
/// stores come first, because few sales are in one of them.
fn find_sales(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    (keys, dates): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    Ghost(read): Ghost<Read>,
    Ghost(week_rows): Ghost<Rows>,
    Ghost(key_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        accepts_table_types(1, table.column_types()),
        read.sales == project(table_rows(table.rows_by_row_group()), read_columns(sale_columns())),
        keys.worker_count() == worker_count(*dispatcher),
        dates.worker_count() == worker_count(*dispatcher),
        sends_exactly(keys, key_rows, seq![Type::Int32]),
        sends_exactly(dates, dates_of_weeks(read.dates, week_rows), date_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(sales, sales_in_stores(read, week_rows, key_rows), sale_types()),
{
    let columns = vec![0, 7, 13];
    let types = vec![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }];
    let ghost chains = seq![keys, dates];
    let ghost rows_with_keys = seq![key_rows, dates_of_weeks(read.dates, week_rows)];
    let ghost key_types = seq![seq![Type::Int32], date_types()];
    let key_chains = vec![keys, dates];
    let (key_columns, filter_columns) = (vec![0, 0], vec![1, 0]);
    proof {
        assert(columns@ =~= sale_columns());
        assert(types@ =~= sale_types());
        assert(pick_columns(table.column_types(), columns@) =~= sale_types());
        assert(key_chains@ =~= chains);
        assert(key_columns@ =~= seq![0usize, 0usize]);
        assert(filter_columns@ =~= seq![1usize, 0usize]);
    }
    select_rows_with_keys(
        dispatcher,
        table,
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(rows_with_keys),
        Ghost(key_types),
    )
}

/// Sends the sums of the sales in the stores whose keys `keys` sends, for the weeks that `weeks`
/// sends: for each of these weeks and each of these stores with a sale in it, the sum of the
/// prices of the sales of each day of the week.
pub fn sum_sales_in_stores(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    (weeks, keys): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    Ghost(week_rows): Ghost<Rows>,
    Ghost(key_rows): Ghost<Rows>,
) -> (sums: RecordBatchOperatorSpec)
    requires
        weeks.worker_count() == worker_count(*dispatcher),
        keys.worker_count() == worker_count(*dispatcher),
        sends_exactly(weeks, week_rows, seq![Type::Int32]),
        sends_exactly(keys, key_rows, seq![Type::Int32]),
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
        sums.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sums,
            sums_in_stores(
                read_of(rows_of_tables(tables@), constants.rows()[0]),
                week_rows,
                key_rows,
            ),
            week_sum_types(),
        ),
{
    let ghost read = read_of(rows_of_tables(tables@), constants.rows()[0]);
    let ghost dates = dates_of_weeks(read.dates, week_rows);
    let ghost sales = sales_in_stores(read, week_rows, key_rows);
    let ghost days = constants.rows()[0].subrange(1, 1 + DAY_COUNT as int);
    let ghost expected = sums_in_stores(read, week_rows, key_rows);
    assert(expected == aggregate(
        sales_on_days(dates, sales),
        by_week_and_store(),
        sums_by_day(days),
    ));
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(rows_of_tables(tables@)[1] == table_rows(tables[1].rows_by_row_group()));
        assert(pick_columns(tables[0].column_types(), date_columns()) =~= date_types());
        read_rows_are_summed_up(tables, constants.rows()[0]);
        assert(are_date_rows(dates)) by {
            assert forall|row: Row| #[trigger] dates.count(row) > 0 implies is_date_row(row) by {
                assert(read.dates.count(row) > 0);
            }
        }
    }
    let found_dates = find_dates_of_weeks(dispatcher, &tables[0], weeks, Ghost(week_rows));
    let (dates_to_look_up, dates_with_keys, shared_dates) = share_with_two(found_dates);
    let found_sales = find_sales(
        dispatcher,
        &tables[1],
        (keys, dates_with_keys),
        Ghost(read),
        Ghost(week_rows),
        Ghost(key_rows),
    );
    let date_batches = dates_to_look_up.into_spec();
    let sale_batches = found_sales.into_spec();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            date_batches.can_send(sent, true) implies rows_of_items(sent.flatten_alt(), rows_in())
            == dates by {
            assert(dates_to_look_up.can_send(sent, true));
            rows_of_workers_are_rows_of_batches(sent);
        }
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            sale_batches.can_send(sent, is_finished) implies have_types(sent, sale_types()) by {
            assert(found_sales.can_send(sent, is_finished));
        }
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sale_batches.can_send(sent, true) implies rows_of_items(sent.flatten_alt(), rows_in())
            == sales by {
            assert(found_sales.can_send(sent, true));
            rows_of_workers_are_rows_of_batches(sent);
        }
    }
    let worker_count = dispatcher.worker_count();
    let ghost sum_definitions = summing(dates, days, worker_count as nat);
    let ghost merge_definitions = merging(days, worker_count as nat);
    let ghost definitions_after = |all: Seq<RecordBatch>| sum_definitions;
    let mut summers = Vec::new();
    let mut mergers: Vec<MergeSumsFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            constants.rows().len() == 1,
            accepts_constants(constants.rows()[0]),
            accepts_constant_types(constants.column_types()),
            days == constants.rows()[0].subrange(1, 1 + DAY_COUNT as int),
            summers.len() == worker,
            mergers.len() == worker,
            merge_definitions == merging(days, worker_count as nat),
            forall|all_dates: AllSent<RecordBatch>, w: int|
                are_dates_of(all_dates@, dates) && 0 <= w < summers.len()
                    ==> #[trigger] creates_after(summers[w], all_dates, sums_sales(dates, days)),
            forall|w: int|
                0 <= w < mergers.len() ==> builds(#[trigger] mergers[w], merge_definitions[w]),
    {
        let day_names = DayNames::read(constants);
        summers.push(sum_sales_with_dates(day_names, Ghost(dates)));
        mergers.push(MergeSumsFactory { days: Ghost(days) });
    }
    let sale_channels = stealable_fifo(sale_batches.dispatcher().topology());
    proof {
        assert forall|all_dates: AllSent<RecordBatch>, w: int|
            can_be_all_sent(date_batches, all_dates@) && 0 <= w
                < summers.len() implies #[trigger] creates_after(
            summers[w],
            all_dates,
            definitions_after(all_dates@)[w],
        ) by {
            all_dates_are_sent(date_batches, all_dates@, dates);
        }
        assert forall|
            all: Seq<RecordBatch>,
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(date_batches, all) && sent.len() == worker_count
                && sale_batches.can_send(sent, false) && #[trigger] sale_channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
        definitions_after(all)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_batches_have_types(sent, received, sale_types());
            batch_has_sales(received[w][i]);
        }
        sum_sales_is_proved();
    }
    let partials = chain_after(
        sale_batches,
        date_batches,
        sale_channels,
        summers,
        Ghost(definitions_after),
    );
    let partial_channels = return_to_worker_mpsc(partials.dispatcher().worker_count());
    proof {
        assert forall|sent: Seq<Seq<PartialSums>>, is_finished: bool, w: int, i: int|
            #[trigger] partials.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies (#[trigger] sent[w][i]).is_right(days) by {
            if is_before_start(sent, is_finished) {
                a_list_is_part_of_all(sent, w, i);
            } else {
                let (all, scanned, received) = choose|
                    all: Seq<RecordBatch>,
                    scanned: Seq<Seq<RecordBatch>>,
                    received: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] can_be_all_sent(date_batches, all)
                        &&& scanned.len() == worker_count
                        &&& #[trigger] sale_batches.can_send(scanned, is_finished)
                        &&& #[trigger] sale_channels.can_deliver(scanned, received, is_finished)
                        &&& operators_can_send(
                            definitions_after(all),
                            received,
                            sent,
                            is_finished,
                        )
                    };
                sent_sums_are_right(dates, days, received, sent, is_finished);
            }
        }
        assert forall|
            sent: Seq<Seq<PartialSums>>,
            received: Seq<Seq<PartialSums>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && partials.can_send(sent, false)
                && #[trigger] partial_channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies (
        merge_definitions[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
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
    let answer = partials.chain(partial_channels, mergers);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            answer.can_send(sent, is_finished) implies have_types(sent, week_sum_types()) by {
            let (summed, merged) = choose|
                summed: Seq<Seq<PartialSums>>,
                merged: Seq<Seq<PartialSums>>,
            |
                {
                    &&& summed.len() == worker_count
                    &&& #[trigger] partials.can_send(summed, is_finished)
                    &&& #[trigger] partial_channels.can_deliver(summed, merged, is_finished)
                    &&& operators_can_send(merge_definitions, merged, sent, is_finished)
                };
            assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
            #[trigger] sent[w][i]).column_types() == week_sum_types() by {
                assert(operator_can_send(merge_definitions[w], merged[w], sent[w], is_finished));
                assert(are_week_sums(sent[w]));
            }
        }
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies rows_of_workers(sent) == expected by {
            let (summed, merged) = choose|
                summed: Seq<Seq<PartialSums>>,
                merged: Seq<Seq<PartialSums>>,
            |
                {
                    &&& summed.len() == worker_count
                    &&& #[trigger] partials.can_send(summed, true)
                    &&& #[trigger] partial_channels.can_deliver(summed, merged, true)
                    &&& operators_can_send(merge_definitions, merged, sent, true)
                };
            let (all, scanned, received) = choose|
                all: Seq<RecordBatch>,
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(date_batches, all)
                    &&& scanned.len() == worker_count
                    &&& #[trigger] sale_batches.can_send(scanned, true)
                    &&& #[trigger] sale_channels.can_deliver(scanned, received, true)
                    &&& operators_can_send(definitions_after(all), received, summed, true)
                };
            assert(arrives_at_its_worker(summed, merged, true));
            assert(arrives_at_any_worker(scanned, received, true));
            merged_sums_are_the_answer(dates, days, scanned, received, summed, merged, sent);
            assert(rows_of_items(scanned.flatten_alt(), rows_in()) == sales);
        }
    }
    let sums = RecordBatchOperatorSpec::from_spec(answer);
    assert(sends_exactly(sums, expected, week_sum_types()));
    run_with_source(shared_dates, sums)
}

} // verus!
