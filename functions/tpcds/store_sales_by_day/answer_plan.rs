//! The chain that runs in place of the plan: the dates are read first, then one worker takes in
//! the stores and creates two tables, one that finds the day of a date of the year and one that
//! finds the group of a store with the offset. Then the sales are scanned, without the row
//! groups that have no sale in the year. Every worker sums up the prices of the sales it gets by
//! the group of the store and the day. One worker merges the sums, sorts the groups, and sends the
//! rows that the limit and the offset of the query leave.

mod date_lookup;
mod group_sums;
mod merge_sums;
mod prepare;
mod sales_by_day;
mod sort_groups;
mod store_lookup;
mod sum_sales;

use self::date_lookup::{
    DayNames, are_date_batches, read_argument, read_day_names, read_row_count,
};
use self::group_sums::{PartialSums, rows_summed};
use self::merge_sums::{MergeSumsFactory, merge_sums_is_proved, merges_sums, page_of_groups};
use self::prepare::{
    Dimensions, PrepareDimensions, bounds_keys, prepare_dimensions_is_proved, prepares_dimensions,
    take_bounds,
};
use self::sort_groups::by_name_and_id;
use self::sales_by_day::{
    by_store, date_types, dates_of_year, fact_types, facts_without_date_are_no_sales, has_offset,
    is_date_row, is_fact_row, is_kept_date, is_kept_store, is_store_row, join_sales,
    kept_dates_are_kept_date_rows, kept_stores_are_kept_store_rows, key_name_and_id, more_facts,
    nothing_is_kept_of_no_rows, parts_of_facts_add_up, store_types, stores_with_offset,
    sums_of_days,
};
use self::sum_sales::{SumSales, are_dimensions, rows_to_sum, sum_sales_is_proved, sums_sales};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{
    BoundarySlot, DataFlowDispatcher, Projection, stealable_fifo, to_single_worker_mpsc,
};
use parquet_engine::{ParquetTable, RowGroupFilter, table_input_with_filter_and_eq_predicates};
use planner::catalog::DynamicScanPredicate;
use planner::types::Type;
use sql_semantics::examples::partial_results::received_rows_were_scanned;
use sql_semantics::examples::scan_table::{
    a_scan_is_a_projection, rows_with_columns, scan_table, scanned_rows_are_from_the_table,
};
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, received_batches_have_types, rows_in,
    rows_of_workers_are_rows_of_batches,
};
use sql_semantics::facts::merged_lists::merged_items_are_those_of_all_lists;
use sql_semantics::facts::projected_rows::{
    all_columns_are_the_row, fewer_rows_have_fewer_projected, project_both,
    projected_row_has_a_source,
};
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, item_is_only_in_its_list, rows_of_items, rows_of_lists,
    rows_of_one_item_are_among_all, same_rows_of_each,
};
use sql_semantics::facts::table_rows::passing_rows_are_read;
use sql_semantics::facts::whole_columns::{
    projection_reads_whole_columns, whole_columns_have_their_types,
};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, have_types, one_worker_can_send, operator_can_send, operators_can_send,
    sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{
    Channels, arrives_at_any_worker, arrives_at_one_worker, is_merged_from,
};
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator::{
    OperatorDefinition, Taken, UnaryFactorySpec, UnarySpec, all_rows, items_sent, items_taken,
};
use sql_semantics::pipeline::slots::{ValueSlot, create_boundary_slot};
use sql_semantics::pipeline::sources::an_array_has_its_items;
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::scan::predicate::conditions_of;
use sql_semantics::scan::row_group_filter::{
    LeavesOutRowGroups, can_rule_out, condition_with, name_comparison, rows_to_read,
};
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::{evaluate_each, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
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

/// The columns of the table of stores with the key, the time zone offset, the name and the id.
spec fn store_columns() -> Seq<usize> {
    seq![0usize, 27, 5, 1]
}

/// The columns of the table of sales with the key of the date, the key of the store and the
/// price.
spec fn fact_columns() -> Seq<usize> {
    seq![0usize, 7, 13]
}

/// The columns of the table of dates with the key, the year and the name of the day.
spec fn date_columns() -> Seq<usize> {
    seq![0usize, 6, 14]
}

/// The key, the offset, the name and the id of every store.
spec fn stores_of(table: Seq<Seq<Row>>) -> Rows {
    rows_with_columns(table, store_columns())
}

/// The key of the date, the key of the store and the price of every sale.
spec fn facts_of(table: Seq<Seq<Row>>) -> Rows {
    rows_with_columns(table, fact_columns())
}

/// The key, the year and the name of the day of every date.
spec fn dates_of(table: Seq<Seq<Row>>) -> Rows {
    rows_with_columns(table, date_columns())
}

proof fn scanned_stores_are_store_rows(table: Seq<Seq<Row>>)
    requires
        accepts_all(0, table),
    ensures
        forall|row: Row| #[trigger] stores_of(table).count(row) > 0 ==> is_store_row(row),
{
    assert forall|row: Row| #[trigger] stores_of(table).count(row) > 0 implies is_store_row(row) by {
        scanned_rows_are_from_the_table(table, store_columns(), row);
        let (row_group, i) = choose|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() && row == pick_columns(
                #[trigger] table[row_group][i],
                store_columns(),
            );
        let whole = table[row_group][i];
        assert(accepts_row(0, whole));
        assert(row[0] == whole[0]);
        assert(row[1] == whole[27]);
        assert(row[2] == whole[5]);
        assert(row[3] == whole[1]);
    }
}

proof fn scanned_facts_are_fact_rows(table: Seq<Seq<Row>>)
    requires
        accepts_all(1, table),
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
        assert(accepts_row(1, whole));
        assert(row[0] == whole[0]);
        assert(row[1] == whole[7]);
        assert(row[2] == whole[13]);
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
        assert(row[1] == whole[6]);
        assert(row[2] == whole[14]);
    }
}

/// Summing up the sales in the kept stores on the kept dates by store, and returning the rows
/// that the limit and the offset leave of the sorted sums, is what the plan does.
proof fn plan_sums_up_the_sales(
    stores: Seq<Seq<Row>>,
    facts: Seq<Seq<Row>>,
    dates: Seq<Seq<Row>>,
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
)
    requires
        tables[0] == table_rows(stores),
        tables[1] == table_rows(facts),
        tables[2] == table_rows(dates),
        constants.len() == 11,
        constants[9] matches Value::Integer(row_count) && constants[10] matches Value::Integer(
            skipped,
        ),
    ensures
        page_of_groups(
            join_sales(
                stores_with_offset(stores_of(stores), constants[0]),
                facts_of(facts),
                dates_of_year(dates_of(dates), constants[1]),
            ),
            constants.subrange(2, 9),
            constants[9]->Integer_0,
            constants[10]->Integer_0,
        ) == plan_answers(tables, constants, functions),
{
    a_scan_is_a_projection(stores, store_columns());
    a_scan_is_a_projection(facts, fact_columns());
    a_scan_is_a_projection(dates, date_columns());
    assert(read_columns(store_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(27),
        Expression::Column(5),
        Expression::Column(1),
    ]);
    assert(read_columns(fact_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(7),
        Expression::Column(13),
    ]);
    assert(read_columns(date_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(6),
        Expression::Column(14),
    ]);
    let names = constants.subrange(2, 9);
    let sales = join_sales(
        stores_with_offset(stores_of(stores), constants[0]),
        facts_of(facts),
        dates_of_year(dates_of(dates), constants[1]),
    );
    let output = aggregate(sales, by_store(), sums_of_days(names));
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
    assert(by_name_and_id() =~= seq![
        sql_semantics::sql::order::SortKey {
            expression: Expression::Column(0),
            is_descending: false,
            has_nulls_first: false,
        },
        sql_semantics::sql::order::SortKey {
            expression: Expression::Column(1),
            is_descending: false,
            has_nulls_first: false,
        },
    ]);
}

/// Scans the table of dates.
fn scan_dates(dispatcher: &DataFlowDispatcher, table: &Arc<ParquetTable>) -> (dates: BoxedChain<
    RecordBatch,
>)
    requires
        accepts_table_types(2, table.column_types()),
        accepts_all(2, table.rows_by_row_group()),
    ensures
        dates.worker_count() == worker_count(*dispatcher),
        forall|batches: Seq<RecordBatch>| #[trigger]
            can_be_all_sent(dates, batches) ==> are_date_batches(
                batches,
                dates_of(table.rows_by_row_group()),
            ),
{
    let ghost all = dates_of(table.rows_by_row_group());
    let columns = vec![0, 6, 14];
    assert(columns@ =~= date_columns());
    assert(pick_columns(table.column_types(), date_columns()) =~= date_types());
    let dates = scan_table(dispatcher, table, columns);
    proof {
        scanned_dates_are_date_rows(table.rows_by_row_group());
        assert forall|batches: Seq<RecordBatch>| #[trigger]
            can_be_all_sent(dates, batches) implies are_date_batches(batches, all) by {
            let sent = choose|sent: Seq<Seq<RecordBatch>>|
                {
                    &&& sent.len() == dates.worker_count()
                    &&& #[trigger] dates.can_send(sent, true)
                    &&& batches.to_multiset() == sent.flatten_alt().to_multiset()
                };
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

/// Scans the table of stores.
fn scan_stores(dispatcher: &DataFlowDispatcher, table: &Arc<ParquetTable>) -> (stores: BoxedChain<
    RecordBatch,
>)
    requires
        accepts_table_types(0, table.column_types()),
    ensures
        stores.worker_count() == worker_count(*dispatcher),
        sends_types(stores, store_types()),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            stores.can_send(sent, is_finished) ==> {
                let all = rows_of_items(sent.flatten_alt(), rows_in());
                &&& sent.len() == stores.worker_count()
                &&& all.subset_of(stores_of(table.rows_by_row_group()))
                &&& is_finished ==> all == stores_of(table.rows_by_row_group())
            },
{
    let columns = vec![0, 27, 5, 1];
    assert(columns@ =~= store_columns());
    assert(pick_columns(table.column_types(), store_columns()) =~= store_types());
    scan_table(dispatcher, table, columns)
}

/// Whether the sale has the key of one of the dates.
spec fn is_sold_on_one_of(dates: Rows) -> spec_fn(Row) -> bool {
    |fact: Row|
        fact[0] != Value::Null && exists|date: Row| #[trigger]
            dates.count(date) > 0 && date[0] == fact[0]
}

/// A scan that leaves out row groups by two bounds of the keys of `dates` reads every sale on
/// one of them.
proof fn sales_on_the_dates_are_read(
    table: &ParquetTable,
    row_group_filter: Option<RowGroupFilter>,
    predicates: Seq<DynamicScanPredicate>,
    dates: Rows,
)
    requires
        predicates.len() == 2,
        predicates[0].column_idx == 0,
        name_comparison(predicates[0].compare_type) is GreaterEqual,
        forall|value: Value| #[trigger]
            predicates[0].slot.allows(value) ==> bounds_keys(dates, CompareType::LessEqual)(value),
        predicates[1].column_idx == 0,
        name_comparison(predicates[1].compare_type) is LessEqual,
        forall|value: Value| #[trigger]
            predicates[1].slot.allows(value) ==> bounds_keys(dates, CompareType::GreaterEqual)(
                value,
            ),
        row_group_filter matches Some(row_group_filter) ==> forall|row_group: int|
            0 <= row_group < table.rows_by_row_group().len()
                && #[trigger] row_group_filter.can_leave_out(table.row_group(row_group))
                ==> exists|i: int|
                0 <= i < predicates.len() && can_rule_out(
                    #[trigger] predicates[i],
                    table.rows_by_row_group()[row_group],
                ),
        accepts_all(1, table.rows_by_row_group()),
    ensures
        rows_to_read(table, row_group_filter).subset_of(table_rows(table.rows_by_row_group())),
        table_rows(table.rows_by_row_group()).filter(is_sold_on_one_of(dates)).subset_of(
            rows_to_read(table, row_group_filter),
        ),
{
    let table_rows = table.rows_by_row_group();
    let passes = is_sold_on_one_of(dates);
    if let Some(row_group_filter) = row_group_filter {
        assert forall|row_group: int, i: int|
            0 <= row_group < table_rows.len() && 0 <= i < table_rows[row_group].len()
                && row_group_filter.can_leave_out(table.row_group(row_group)) implies !passes(
            #[trigger] table_rows[row_group][i],
        ) by {
            let row = table_rows[row_group][i];
            let p = choose|p: int|
                0 <= p < predicates.len() && can_rule_out(
                    #[trigger] predicates[p],
                    table_rows[row_group],
                );
            let predicate = predicates[p];
            let value = choose|value: Value|
                {
                    &&& value != Value::Null
                    &&& #[trigger] predicate.slot.allows(value)
                    &&& forall|i: int|
                        0 <= i < table_rows[row_group].len() ==> evaluate(
                            condition_with(predicate, value),
                            #[trigger] table_rows[row_group][i],
                        ) != Value::Boolean(true)
                };
            assert(accepts_row(1, row));
            reveal_with_fuel(evaluate, 2);
            assert(evaluate(condition_with(predicate, value), row) == compare(
                row[0],
                name_comparison(predicate.compare_type),
                value,
            ));
            if passes(row) {
                let date = choose|date: Row| #[trigger] dates.count(date) > 0 && date[0] == row[0];
                assert(row[0] is Integer);
                if p == 0 {
                    assert(bounds_keys(dates, CompareType::LessEqual)(value));
                    assert(compare(value, CompareType::LessEqual, date[0]) == Value::Boolean(true));
                } else {
                    assert(bounds_keys(dates, CompareType::GreaterEqual)(value));
                    assert(compare(value, CompareType::GreaterEqual, date[0]) == Value::Boolean(
                        true,
                    ));
                }
            }
        }
    }
    passing_rows_are_read(table, row_group_filter, passes);
}

/// The columns that the scan sends of the sales on one of the dates are those of all such sales.
proof fn needed_facts_arrive(all: Rows, read: Rows, dates: Rows)
    requires
        read.subset_of(all),
        all.filter(is_sold_on_one_of(dates)).subset_of(read),
    ensures
        ({
            let columns = read_columns(fact_columns());
            &&& project(read, columns).subset_of(project(all, columns))
            &&& project(all, columns).filter(is_sold_on_one_of(dates)).subset_of(
                project(read, columns),
            )
        }),
{
    let columns = read_columns(fact_columns());
    let others = all.sub(read);
    fewer_rows_have_fewer_projected(read, all, columns);
    assert(all =~= read.add(others));
    project_both(read, others, columns);
    let needed = project(all, columns).filter(is_sold_on_one_of(dates));
    assert forall|fact: Row| #[trigger] needed.count(fact) <= project(read, columns).count(fact) by {
        if needed.count(fact) > 0 && project(others, columns).count(fact) > 0 {
            projected_row_has_a_source(others, columns, fact);
            let source = choose|source: Row| #[trigger]
                others.count(source) > 0 && evaluate_each(columns, source) == fact;
            assert(fact[0] == source[0]);
            assert(is_sold_on_one_of(dates)(source));
            let passing = all.filter(is_sold_on_one_of(dates));
            assert(passing.count(source) <= read.count(source));
        }
    }
}

/// Scans the table of sales, without the row groups in which the key of every date is smaller
/// than the value of `lower_slot` or larger than the one of `upper_slot`. A value comes into
/// these slots while the query runs.
fn scan_facts(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    lower_slot: Arc<BoundarySlot>,
    upper_slot: Arc<BoundarySlot>,
    dates: Ghost<Rows>,
) -> (facts: BoxedChain<RecordBatch>)
    requires
        accepts_table_types(1, table.column_types()),
        accepts_all(1, table.rows_by_row_group()),
        lower_slot.value_type() == Type::Int32,
        upper_slot.value_type() == Type::Int32,
        forall|value: Value| #[trigger]
            lower_slot.allows(value) ==> bounds_keys(dates@, CompareType::LessEqual)(value),
        forall|value: Value| #[trigger]
            upper_slot.allows(value) ==> bounds_keys(dates@, CompareType::GreaterEqual)(value),
    ensures
        facts.worker_count() == worker_count(*dispatcher),
        sends_types(facts, fact_types()),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            facts.can_send(sent, is_finished) ==> {
                let read = rows_of_items(sent.flatten_alt(), rows_in());
                let all = facts_of(table.rows_by_row_group());
                &&& sent.len() == facts.worker_count()
                &&& read.subset_of(all)
                &&& is_finished ==> all.filter(is_sold_on_one_of(dates@)).subset_of(read)
            },
{
    let ghost all_rows = table_rows(table.rows_by_row_group());
    let predicates = vec![
        DynamicScanPredicate {
            column_idx: 0,
            compare_type: planner::expression::CompareType::GreaterEqual,
            slot: lower_slot,
        },
        DynamicScanPredicate {
            column_idx: 0,
            compare_type: planner::expression::CompareType::LessEqual,
            slot: upper_slot,
        },
    ];
    let ghost given = predicates@;
    let row_group_filter = table.build_row_group_filter(predicates);
    let columns = vec![0, 7, 13];
    assert(columns@ =~= fact_columns());
    let projection = Projection { column_indices: columns, extracts: Vec::new() };
    let no_conditions = Arc::new(Vec::new());
    let ghost to_read = rows_to_read(&**table, row_group_filter);
    proof {
        sales_on_the_dates_are_read(&**table, row_group_filter, given, dates@);
        needed_facts_arrive(all_rows, to_read, dates@);
        assert(sql_semantics::sql::operator::filter(to_read, conditions_of(no_conditions@))
            =~= to_read);
        projection_reads_whole_columns(&projection);
        whole_columns_have_their_types(fact_columns(), table.column_types());
        a_scan_is_a_projection(table.rows_by_row_group(), fact_columns());
        assert(pick_columns(table.column_types(), fact_columns()) =~= fact_types());
    }
    let batches = table_input_with_filter_and_eq_predicates(
        dispatcher,
        table,
        projection,
        false,  // add_row_group_metadata
        row_group_filter,
        None,
        no_conditions,
    );
    let facts = batches.into_spec();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            facts.can_send(sent, is_finished) implies {
            let read = rows_of_items(sent.flatten_alt(), rows_in());
            let all = facts_of(table.rows_by_row_group());
            &&& sent.len() == facts.worker_count()
            &&& read.subset_of(all)
            &&& is_finished ==> all.filter(is_sold_on_one_of(dates@)).subset_of(read)
            &&& have_types(sent, fact_types())
        } by {
            assert(batches.can_send(sent, is_finished));
            rows_of_workers_are_rows_of_batches(sent);
        }
    }
    facts
}

/// The sales that a scan left out are on none of the dates, so they are not summed up.
proof fn read_facts_have_all_sales(stores: Rows, all: Rows, read: Rows, dates: Rows)
    requires
        read.subset_of(all),
        all.filter(is_sold_on_one_of(dates)).subset_of(read),
        forall|store: Row| #[trigger] stores.count(store) > 0 ==> is_kept_store(store),
        forall|date: Row| #[trigger] dates.count(date) > 0 ==> is_kept_date(date),
        forall|fact: Row| #[trigger] all.count(fact) > 0 ==> is_fact_row(fact),
    ensures
        join_sales(stores, read, dates) == join_sales(stores, all, dates),
{
    let others = all.sub(read);
    assert(all =~= read.add(others));
    more_facts(stores, read, others, dates);
    assert forall|fact: Row, date: Row|
        #![trigger others.count(fact), dates.count(date)]
        others.count(fact) > 0 && dates.count(date) > 0 implies fact[0] == Value::Null || date[0]
        != fact[0] by {
        if fact[0] != Value::Null && date[0] == fact[0] {
            assert(is_sold_on_one_of(dates)(fact));
            assert(all.filter(is_sold_on_one_of(dates)).count(fact) <= read.count(fact));
        }
    }
    assert forall|fact: Row| #[trigger] others.count(fact) > 0 implies is_fact_row(fact) by {
        assert(all.count(fact) > 0);
    }
    facts_without_date_are_no_sales(others, stores, dates);
    assert(join_sales(stores, read, dates).add(Multiset::empty()) =~= join_sales(
        stores,
        read,
        dates,
    ));
}

/// What the operator of each worker does that prepares the tables.
spec fn preparing(offset: Value, dates: Rows, names: Seq<Value>, worker_count: nat) -> Seq<
    OperatorDefinition<RecordBatch, Dimensions>,
> {
    Seq::new(worker_count, |w: int| prepares_dimensions(offset, dates, names))
}

/// What the summing operator of each worker does.
spec fn summing(stores: Rows, dates: Rows, names: Seq<Value>, worker_count: nat) -> Seq<
    OperatorDefinition<RecordBatch, PartialSums>,
> {
    Seq::new(worker_count, |w: int| sums_sales(stores, dates, names))
}

/// Creates the operator that prepares the tables, once the dates are there.
fn prepare_with_dates(
    names: DayNames,
    offset: Option<i32>,
    year: Option<i32>,
    lower_slot: Arc<BoundarySlot>,
    upper_slot: Arc<BoundarySlot>,
    all_dates: Ghost<Rows>,
) -> (create: impl FnOnce(AllSent<RecordBatch>) -> PrepareDimensions)
    requires
        names.is_right(),
        take_bounds(*lower_slot, *upper_slot, dates_of_year(all_dates@, value_or_null(year))),
    ensures
        forall|batches: AllSent<RecordBatch>|
            are_date_batches(batches@, all_dates@) ==> #[trigger] creates_after(
                create,
                batches,
                prepares_dimensions(
                    value_or_null(offset),
                    dates_of_year(all_dates@, value_or_null(year)),
                    names.values(),
                ),
            ),
{
    let ghost name_values = names.values();
    move |batches: AllSent<RecordBatch>| -> (operator: PrepareDimensions)
        requires
            are_date_batches(batches@, all_dates@),
            names.is_right(),
            name_values == names.values(),
            take_bounds(*lower_slot, *upper_slot, dates_of_year(all_dates@, value_or_null(year))),
        ensures
            operator.invariant(),
            operator.definition() == prepares_dimensions(
                value_or_null(offset),
                dates_of_year(all_dates@, value_or_null(year)),
                name_values,
            ),
            operator.history() == Seq::<Taken<RecordBatch, Dimensions>>::empty(),
        {
            PrepareDimensions::create(
                batches,
                names,
                offset,
                year,
                lower_slot,
                upper_slot,
                all_dates,
            )
        }
}

/// Creates the operator that sums up sales, once the tables are there.
fn sum_sales_with_dimensions(names: DayNames, stores: Ghost<Rows>, dates: Ghost<Rows>) -> (create:
    impl FnOnce(AllSent<Dimensions>) -> SumSales)
    requires
        names.is_right(),
    ensures
        forall|dimensions: AllSent<Dimensions>|
            are_dimensions(dimensions@, stores@, dates@, names.values()) ==> #[trigger] creates_after(
                create,
                dimensions,
                sums_sales(stores@, dates@, names.values()),
            ),
{
    let ghost name_values = names.values();
    move |dimensions: AllSent<Dimensions>| -> (operator: SumSales)
        requires
            are_dimensions(dimensions@, stores@, dates@, name_values),
            names.is_right(),
            name_values == names.values(),
        ensures
            operator.invariant(),
            operator.definition() == sums_sales(stores@, dates@, name_values),
            operator.history() == Seq::<Taken<RecordBatch, PartialSums>>::empty(),
        { SumSales::create(dimensions, names, stores, dates) }
}

/// What the worker that prepares the tables receives are batches of stores.
proof fn received_stores_are_store_rows(
    sent: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    target: int,
    stores: Rows,
    w: int,
    i: int,
)
    requires
        arrives_at_one_worker(sent, received, target, false),
        have_types(sent, store_types()),
        rows_of_items(sent.flatten_alt(), rows_in()).subset_of(stores),
        forall|row: Row| #[trigger] stores.count(row) > 0 ==> is_store_row(row),
        0 <= w < received.len(),
        0 <= i < received[w].len(),
    ensures
        received[w][i].column_types() == store_types(),
        forall|j: int|
            0 <= j < received[w][i].rows().len() ==> is_store_row(#[trigger] received[w][i].rows()[j]),
{
    let batch = received[w][i];
    assert(w == target);
    let senders = choose|senders: Seq<int>| #[trigger]
        is_merged_from(received[target], sent, senders, false);
    merged_items_are_those_of_all_lists(received[target], sent, senders, false);
    let all = sent.flatten_alt();
    assert(received[target].to_multiset().count(batch) > 0);
    assert(all.to_multiset().contains(batch));
    let index = all.index_of(batch);
    each_item_is_in_a_list(sent, index);
    rows_of_one_item_are_among_all(all, index, rows_in());
    assert forall|j: int| 0 <= j < batch.rows().len() implies is_store_row(
        #[trigger] batch.rows()[j],
    ) by {
        assert(batch.rows().to_multiset().count(batch.rows()[j]) > 0);
        assert(stores.count(batch.rows()[j]) > 0);
    }
}

/// Everything that the operators that prepare the tables sent is the tables of the kept stores
/// and dates, or nothing if no batch of stores came.
proof fn prepared_dimensions_are_right(
    offset: Value,
    all_stores: Rows,
    dates: Rows,
    names: Seq<Value>,
    target: int,
    store_batches: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<Dimensions>>,
    items: Seq<Dimensions>,
)
    requires
        rows_of_items(store_batches.flatten_alt(), rows_in()) == all_stores,
        arrives_at_one_worker(store_batches, received, target, true),
        operators_can_send(preparing(offset, dates, names, received.len()), received, sent, true),
        items.to_multiset() == sent.flatten_alt().to_multiset(),
    ensures
        are_dimensions(items, stores_with_offset(all_stores, offset), dates, names),
{
    let definitions = preparing(offset, dates, names, received.len());
    let senders = choose|senders: Seq<int>| #[trigger]
        is_merged_from(received[target], store_batches, senders, true);
    merged_items_are_those_of_all_lists(received[target], store_batches, senders, true);
    fewer_items_have_fewer_rows(received[target], store_batches.flatten_alt(), rows_in());
    fewer_items_have_fewer_rows(store_batches.flatten_alt(), received[target], rows_in());
    assert(rows_of_items(received[target], rows_in()) =~= all_stores);
    assert forall|w: int| 0 <= w < sent.len() && w != target implies (#[trigger] sent[w]).len()
        == 0 by {
        assert(operator_can_send(definitions[w], received[w], sent[w], true));
        let history = choose|history: Seq<Taken<RecordBatch, Dimensions>>|
            {
                &&& #[trigger] (definitions[w].allows)(history, true)
                &&& items_taken(history) == received[w]
                &&& items_sent(history) == sent[w]
            };
        assert(items_taken(history).len() == history.len());
        assert(items_sent(history) =~= Seq::empty());
    }
    let from_target = sent[target];
    assert forall|item: Dimensions| #[trigger]
        sent.flatten_alt().to_multiset().count(item) == from_target.to_multiset().count(item) by {
        item_is_only_in_its_list(sent, target, item);
    }
    assert(items.to_multiset() =~= from_target.to_multiset());
    assert(items.len() == from_target.len()) by {
        assert(items.to_multiset().len() == items.len());
        assert(from_target.to_multiset().len() == from_target.len());
    }
    assert(operator_can_send(definitions[target], received[target], from_target, true));
    let history = choose|history: Seq<Taken<RecordBatch, Dimensions>>|
        {
            &&& #[trigger] (definitions[target].allows)(history, true)
            &&& items_taken(history) == received[target]
            &&& items_sent(history) == from_target
        };
    assert(items_taken(history).len() == history.len());
    if history.len() == 0 {
        assert(items_sent(history) =~= Seq::empty());
        assert(received[target] =~= Seq::empty());
        assert(all_stores =~= Multiset::<Row>::empty());
        nothing_is_kept_of_no_rows(has_offset(offset), key_name_and_id());
    } else {
        assert(from_target.len() == 1);
        assert(items.to_multiset().count(items[0]) > 0);
        assert(from_target.contains(items[0]));
    }
}

/// All sums that are sent are right.
proof fn sent_sums_are_right(
    stores: Rows,
    dates: Rows,
    names: Seq<Value>,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<PartialSums>>,
    is_finished: bool,
)
    requires
        operators_can_send(
            summing(stores, dates, names, received.len()),
            received,
            sent,
            is_finished,
        ),
    ensures
        forall|w: int, i: int|
            0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).is_right(names),
{
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
    #[trigger] sent[w][i]).is_right(names) by {
        let definition = summing(stores, dates, names, received.len())[w];
        assert(operator_can_send(definition, received[w], sent[w], is_finished));
    }
}

/// The sums of all workers are those of the sales that all scanned facts are.
proof fn summed_rows_are_the_sales(
    stores: Rows,
    dates: Rows,
    names: Seq<Value>,
    batches: Seq<Seq<RecordBatch>>,
    received_batches: Seq<Seq<RecordBatch>>,
    sums: Seq<Seq<PartialSums>>,
)
    requires
        arrives_at_any_worker(batches, received_batches, true),
        operators_can_send(
            summing(stores, dates, names, received_batches.len()),
            received_batches,
            sums,
            true,
        ),
    ensures
        rows_of_items(sums.flatten_alt(), rows_summed()) == join_sales(
            stores,
            rows_of_items(batches.flatten_alt(), rows_in()),
            dates,
        ),
{
    let to_sum = rows_to_sum(stores, dates);
    assert forall|w: int| 0 <= w < sums.len() implies rows_of_items(
        #[trigger] sums[w],
        rows_summed(),
    ) == rows_of_items(received_batches[w], to_sum) by {
        let definition = summing(stores, dates, names, received_batches.len())[w];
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
    parts_of_facts_add_up(all, rows_in(), stores, dates);
    assert(to_sum =~= (|part: RecordBatch| join_sales(stores, rows_in()(part), dates)));
}

/// What the one worker that merges sends, in its order, is an answer for the sales that the
/// sums of all workers are of.
proof fn merged_sums_arrive_in_order(
    names: Seq<Value>,
    row_count: int,
    skipped: int,
    target: int,
    sums: Seq<Seq<PartialSums>>,
    answer: Seq<Seq<RecordBatch>>,
)
    requires
        one_worker_can_send(merges_sums(names, row_count, skipped), target, sums, answer, true),
    ensures
        is_an_answer(
            answer,
            page_of_groups(
                rows_of_items(sums.flatten_alt(), rows_summed()),
                names,
                row_count,
                skipped,
            ),
        ),
{
    let definition = merges_sums(names, row_count, skipped);
    let (received, sources) = choose|received: Seq<PartialSums>, sources: Seq<int>|
        {
            &&& #[trigger] is_merged_from(received, sums, sources, true)
            &&& operator_can_send(definition, received, answer[target], true)
        };
    merged_items_are_those_of_all_lists(received, sums, sources, true);
    fewer_items_have_fewer_rows(received, sums.flatten_alt(), rows_summed());
    fewer_items_have_fewer_rows(sums.flatten_alt(), received, rows_summed());
    assert(rows_of_items(received, rows_summed()) =~= rows_of_items(
        sums.flatten_alt(),
        rows_summed(),
    ));
    let output = all_rows(answer[target]);
    assert forall|other: int| 0 <= other < answer.len() && other != target implies all_rows(
        #[trigger] answer[other],
    ).len() == 0 by {
        assert(answer[other] =~= Seq::empty());
        assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::<Row>::empty());
    }
    assert(arrive_in_order(answer, output));
}

/// Returns the rows that the plan returns.
pub fn answer_plan(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
) -> (answer: BoxedChain<RecordBatch>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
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
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost store_table = tables[0].rows_by_row_group();
    let ghost fact_table = tables[1].rows_by_row_group();
    let ghost date_table = tables[2].rows_by_row_group();
    let ghost all_stores = stores_of(store_table);
    let ghost all_facts = facts_of(fact_table);
    let ghost all_dates = dates_of(date_table);
    let ghost arguments = constants.rows()[0];
    let ghost names = arguments.subrange(2, 9);
    let ghost stores = stores_with_offset(all_stores, arguments[0]);
    let ghost dates = dates_of_year(all_dates, arguments[1]);
    proof {
        assert(accepts_all(0, store_table));
        assert(accepts_all(1, fact_table));
        assert(accepts_all(2, date_table));
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        plan_sums_up_the_sales(
            store_table,
            fact_table,
            date_table,
            rows_of_tables(tables@),
            arguments,
            functions@,
        );
        scanned_stores_are_store_rows(store_table);
        scanned_facts_are_fact_rows(fact_table);
        scanned_dates_are_date_rows(date_table);
        kept_stores_are_kept_store_rows(all_stores, arguments[0]);
        kept_dates_are_kept_date_rows(all_dates, arguments[1]);
    }
    let offset = read_argument(constants, 0);
    let year = read_argument(constants, 1);
    let row_count = read_row_count(constants, 9);
    let skipped = read_row_count(constants, 10);
    let lower_slot = create_boundary_slot(
        Ghost(Type::Int32),
        Ghost(bounds_keys(dates, CompareType::LessEqual)),
    );
    let upper_slot = create_boundary_slot(
        Ghost(Type::Int32),
        Ghost(bounds_keys(dates, CompareType::GreaterEqual)),
    );
    let date_batches = scan_dates(dispatcher, &tables[2]);
    let store_batches = scan_stores(dispatcher, &tables[0]);
    let fact_batches = scan_facts(
        dispatcher,
        &tables[1],
        lower_slot.clone(),
        upper_slot.clone(),
        Ghost(dates),
    );
    let worker_count = dispatcher.worker_count();
    let target = dispatcher.next_worker();
    let ghost prepare_definitions = preparing(arguments[0], dates, names, worker_count as nat);
    let ghost sum_definitions = summing(stores, dates, names, worker_count as nat);
    let ghost definitions_after_dates = |all: Seq<RecordBatch>| prepare_definitions;
    let ghost definitions_after_dimensions = |all: Seq<Dimensions>| sum_definitions;
    let mut prepare = Vec::new();
    let mut create = Vec::new();
    for worker in 0..worker_count
        invariant
            constants.rows().len() == 1,
            arguments == constants.rows()[0],
            names == arguments.subrange(2, 9),
            accepts_constants(arguments),
            accepts_constant_types(constants.column_types()),
            value_or_null(offset) == arguments[0],
            value_or_null(year) == arguments[1],
            dates == dates_of_year(all_dates, arguments[1]),
            take_bounds(*lower_slot, *upper_slot, dates),
            prepare.len() == worker,
            create.len() == worker,
            forall|all: AllSent<RecordBatch>, w: int|
                are_date_batches(all@, all_dates) && 0 <= w < prepare.len()
                    ==> #[trigger] creates_after(
                    prepare[w],
                    all,
                    prepares_dimensions(arguments[0], dates, names),
                ),
            forall|all: AllSent<Dimensions>, w: int|
                are_dimensions(all@, stores, dates, names) && 0 <= w < create.len()
                    ==> #[trigger] creates_after(create[w], all, sums_sales(stores, dates, names)),
    {
        prepare.push(
            prepare_with_dates(
                read_day_names(constants),
                offset,
                year,
                lower_slot.clone(),
                upper_slot.clone(),
                Ghost(all_dates),
            ),
        );
        create.push(
            sum_sales_with_dimensions(read_day_names(constants), Ghost(stores), Ghost(dates)),
        );
    }
    let store_channels = to_single_worker_mpsc::<RecordBatch>(worker_count, target);
    proof {
        prepare_dimensions_is_proved();
        assert forall|
            all: Seq<RecordBatch>,
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(date_batches, all) && sent.len() == worker_count
                && store_batches.can_send(sent, false) && #[trigger] store_channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
        definitions_after_dates(all)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_one_worker(sent, received, target as int, false));
            received_stores_are_store_rows(sent, received, target as int, all_stores, w, i);
        }
    }
    let dimensions = chain_after(
        store_batches,
        date_batches,
        store_channels,
        prepare,
        Ghost(definitions_after_dates),
    );
    let fact_channels = stealable_fifo(dispatcher.topology());
    proof {
        assert forall|all: Seq<Dimensions>| #[trigger]
            can_be_all_sent(dimensions, all) implies are_dimensions(all, stores, dates, names) by {
            let sent = choose|sent: Seq<Seq<Dimensions>>|
                {
                    &&& sent.len() == dimensions.worker_count()
                    &&& #[trigger] dimensions.can_send(sent, true)
                    &&& all.to_multiset() == sent.flatten_alt().to_multiset()
                };
            assert(!is_before_start(sent, true));
            let (items, scanned, received) = choose|
                items: Seq<RecordBatch>,
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(date_batches, items)
                    &&& scanned.len() == worker_count
                    &&& #[trigger] store_batches.can_send(scanned, true)
                    &&& #[trigger] store_channels.can_deliver(scanned, received, true)
                    &&& operators_can_send(definitions_after_dates(items), received, sent, true)
                };
            assert(arrives_at_one_worker(scanned, received, target as int, true));
            prepared_dimensions_are_right(
                arguments[0],
                all_stores,
                dates,
                names,
                target as int,
                scanned,
                received,
                sent,
                all,
            );
        }
        sum_sales_is_proved();
        assert forall|
            all: Seq<Dimensions>,
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(dimensions, all) && sent.len() == worker_count
                && fact_batches.can_send(sent, false) && #[trigger] fact_channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
        definitions_after_dimensions(all)[w].accepts)(
            received[w].take(i),
            #[trigger] received[w][i],
        ) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_rows_were_scanned(sent, received, all_facts, w, i);
            received_batches_have_types(sent, received, fact_types());
        }
    }
    let sums = chain_after(
        fact_batches,
        dimensions,
        fact_channels,
        create,
        Ghost(definitions_after_dimensions),
    );
    let merger = MergeSumsFactory { names: read_day_names(constants), row_count, skipped };
    let ghost merge_definition = merges_sums(names, row_count as int, skipped as int);
    proof {
        merge_sums_is_proved();
        assert(merger.definition() == merge_definition);
        assert forall|
            sent: Seq<Seq<PartialSums>>,
            received: Seq<PartialSums>,
            sources: Seq<int>,
            i: int,
        |
            {
                &&& sent.len() == worker_count
                &&& sums.can_send(sent, false)
                &&& #[trigger] is_merged_from(received, sent, sources, false)
                &&& 0 <= i < received.len()
            } implies (merge_definition.accepts)(received.take(i), #[trigger] received[i]) by {
            merged_items_are_those_of_all_lists(received, sent, sources, false);
            let all = sent.flatten_alt();
            assert(received.to_multiset().count(received[i]) > 0);
            assert(all.to_multiset().contains(received[i]));
            each_item_is_in_a_list(sent, all.index_of(received[i]));
            let (w, j) = choose|w: int, j: int|
                0 <= w < sent.len() && 0 <= j < sent[w].len() && #[trigger] sent[w][j] == received[i];
            if is_before_start(sent, false) {
                a_list_is_part_of_all(sent, w, j);
            } else {
                let received_batches = choose|received_batches: Seq<Seq<RecordBatch>>| #[trigger]
                    operators_can_send(sum_definitions, received_batches, sent, false);
                sent_sums_are_right(stores, dates, names, received_batches, sent, false);
            }
        }
    }
    let answer = sums.chain_on_single_worker(target, merger).boxed();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(
            sent,
            plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
        ) by {
            let summed = choose|summed: Seq<Seq<PartialSums>>|
                {
                    &&& summed.len() == sent.len() == worker_count
                    &&& #[trigger] sums.can_send(summed, true)
                    &&& one_worker_can_send(merge_definition, target as int, summed, sent, true)
                };
            assert(!is_before_start(summed, true));
            let (all_dimensions, scanned, received) = choose|
                all_dimensions: Seq<Dimensions>,
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(dimensions, all_dimensions)
                    &&& scanned.len() == worker_count
                    &&& #[trigger] fact_batches.can_send(scanned, true)
                    &&& #[trigger] fact_channels.can_deliver(scanned, received, true)
                    &&& operators_can_send(
                        definitions_after_dimensions(all_dimensions),
                        received,
                        summed,
                        true,
                    )
                };
            assert(arrives_at_any_worker(scanned, received, true));
            summed_rows_are_the_sales(stores, dates, names, scanned, received, summed);
            let read = rows_of_items(scanned.flatten_alt(), rows_in());
            read_facts_have_all_sales(stores, all_facts, read, dates);
            merged_sums_arrive_in_order(
                names,
                row_count as int,
                skipped as int,
                target as int,
                summed,
                sent,
            );
        }
    }
    answer
}

} // verus!
