//! The chain that runs in place of the plan: every step of the plan, one after the other. In
//! place of the plan's scans of all sales of the month there are scans that only send the sales
//! of an item of the manager, which is all that the later join with the items keeps.

mod kit_bound;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_expression;
mod kit_fail;
mod kit_filter;
mod kit_group;
mod kit_group_keys;
mod kit_join;
mod kit_join_order;
mod kit_join_sides;
mod kit_joined_keys;
mod kit_lost_rows;
mod kit_order;
mod kit_pick;
mod kit_rows;
mod kit_scalar;
mod kit_scan;
mod kit_share;
mod kit_value;
mod page_column_rows;
mod page_differences;
mod page_key_chains;
mod page_key_rows;
mod page_key_tables;
mod page_level_counts;
mod page_levels;
mod page_prune_row_groups;
mod page_ranges;
mod page_requested_ranges;
mod page_runs;
mod page_select_for_plan;
mod page_select_requested;
mod page_select_rows;
mod page_sparse_keys;
mod plan_parts;
mod share_with_two;
mod unite_with_lost;

use self::kit_expression::{
    ExecExpression, column, compare, constant, expression_views, or, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_sides::join_keeping_first;
use self::kit_lost_rows::{
    join_loses_no_other_rows, join_with_lost_misses_no_row, projection_loses_no_other_rows,
    sends_all_but,
};
use self::kit_order::{sort_keys, sort_rows};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_value::read_int32_constant;
use self::page_key_chains::{are_equal, is_equal_to_a_key};
use self::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, select_rows_with_keys,
};
use self::plan_parts::*;
use self::share_with_two::share_with_two;
use self::unite_with_lost::unite_rows_with_lost;
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::shared_batches::SharedBatches;
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::{
    evaluate_each, filter, passes_all, project, read_columns, union_all,
};
use sql_semantics::sql::order::sort;
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is the sums of the brands, in the order of the query.
proof fn plan_is_sorted_sums(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == sort(
            sums_of_brands(tables, constants),
            by_sum_brand_and_minute(),
        ),
{
}

/// The types of the key, the brand and the number of the brand of an item.
pub open spec fn types_of_items() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Int32]
}

/// The types of the key, the hour and the minute of a time.
pub open spec fn types_of_times() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32]
}

/// The types of the day, the price, the item and the time of a sale.
pub open spec fn types_of_sales() -> Seq<Type> {
    seq![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32, Type::Int32]
}

/// The types of the price, the item and the time of a sale.
pub open spec fn types_in_month() -> Seq<Type> {
    seq![Type::Decimal { precision: 7, scale: 2 }, Type::Int32, Type::Int32]
}

/// Whether column 1 of a sale is the key of none of the items.
pub open spec fn is_of_no_item(items: Rows) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[1], items, 0)
}

/// The items of the manager, with their brand.
fn read_items_of_manager(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (kept: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        accepts_table_types(0, tables[0].column_types()),
    ensures
        kept.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            kept,
            items_of_manager(rows_of_tables(tables@), constants.rows()[0]),
            types_of_items(),
        ),
{
    let ghost given = constants.rows()[0];
    assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
    let columns = vec![0, 20, 8, 7];
    let types = vec![Type::Int32, Type::Int32, Type::Utf8, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_manager_and_brand());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types@);
    }
    let all_rows = scan_rows(dispatcher, &tables[0], columns);
    let manager = read_int32_constant(constants, 0);
    let conditions = vec![compare(column(1), CompareType::Equal, constant(manager))];
    assert(expression_views(conditions@) =~= has_manager(given));
    let kept_rows = keep_rows(all_rows, conditions, &types);
    let columns = vec![0, 2, 3];
    proof {
        assert(read_columns(columns@) =~= key_and_brand());
        assert(pick_columns(types@, columns@) =~= types_of_items());
    }
    pick_columns_of(kept_rows, columns, Ghost(types@))
}

/// The times of the two meals, with their hour and minute.
fn read_times_of_meals(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    (first_meal, second_meal): (ExecExpression, ExecExpression),
) -> (kept: RecordBatchOperatorSpec)
    requires
        first_meal@ == Expression::Constant(constants.rows()[0][3]),
        second_meal@ == Expression::Constant(constants.rows()[0][4]),
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        accepts_table_types(7, tables[7].column_types()),
    ensures
        kept.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            kept,
            times_of_meals(rows_of_tables(tables@), constants.rows()[0]),
            types_of_times(),
        ),
{
    let ghost given = constants.rows()[0];
    assert(rows_of_tables(tables@)[7] == table_rows(tables[7].rows_by_row_group()));
    let columns = vec![0, 9, 3, 4];
    let types = vec![Type::Int32, Type::Utf8, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_meal_hour_and_minute());
        assert(pick_columns(tables[7].column_types(), columns@) =~= types@);
    }
    let all_rows = scan_rows(dispatcher, &tables[7], columns);
    let meals = vec![
        compare(column(1), CompareType::Equal, first_meal),
        compare(column(1), CompareType::Equal, second_meal),
    ];
    assert(expression_views(meals@) =~= is_at_a_meal(given)[0]->Or_0);
    let conditions = vec![or(meals)];
    assert(expression_views(conditions@) =~= is_at_a_meal(given));
    let kept_rows = keep_rows(all_rows, conditions, &types);
    let columns = vec![0, 2, 3];
    proof {
        assert(read_columns(columns@) =~= key_hour_and_minute());
        assert(pick_columns(types@, columns@) =~= types_of_times());
    }
    pick_columns_of(kept_rows, columns, Ghost(types@))
}

/// The days of the month in table `table`.
fn read_days_of_month(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    table: &Arc<ParquetTable>,
) -> (days: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        accepts_table_types(2, table.column_types()),
    ensures
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            days,
            days_of_month(table_rows(table.rows_by_row_group()), constants.rows()[0]),
            seq![Type::Int32],
        ),
{
    let ghost given = constants.rows()[0];
    let month = read_int32_constant(constants, 1);
    let year = read_int32_constant(constants, 2);
    let columns = vec![0, 8, 6];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_month_and_year());
        assert(pick_columns(table.column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, table, columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, constant(month)),
        compare(column(2), CompareType::Equal, constant(year)),
    ];
    assert(expression_views(conditions@) =~= is_in_month(given));
    let kept_days = keep_rows(all_days, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= seq![c(0)]);
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    pick_columns_of(kept_days, columns, Ghost(types@))
}

/// A sale that the scan leaves out, and that is on one of the days, is of none of the items.
proof fn a_sale_left_out_is_of_no_item(items: Rows, days: Rows, sale: Row, day: Row)
    requires
        sale.len() == 4,
        day.len() == 1,
        days.count(day) > 0,
        has_key_of_no_row(seq![items, days], seq![0usize, 0usize], seq![2usize, 0usize])(sale),
        passes_all(is_day_of_sale(), sale + day),
    ensures
        is_of_no_item(items)(evaluate_each(price_item_time_and_day(), sale + day)),
{
    let key_rows = seq![items, days];
    let pair = sale + day;
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(is_day_of_sale()[0], pair) == Value::Boolean(true));
    assert(are_equal(day[0], sale[0]));
    equal_values_have_a_key(days, 0, day, sale[0]);
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            sale[seq![2usize, 0usize][f] as int],
            #[trigger] key_rows[f],
            seq![0usize, 0usize][f] as int,
        );
    assert(f == 0);
    assert(evaluate_each(price_item_time_and_day(), pair)[1] == sale[2]);
}

/// A sale of none of the items is not joined with an item.
proof fn a_sale_of_no_item_is_not_joined(items: Rows, item: Row, sale: Row)
    requires
        item.len() == 3,
        sale.len() == 3,
        items.count(item) > 0,
        is_of_no_item(items)(sale),
    ensures
        !passes_all(is_item_of_sale(), item + sale),
{
    if passes_all(is_item_of_sale(), item + sale) {
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(is_item_of_sale()[0], item + sale) == Value::Boolean(true));
        assert(are_equal(item[0], sale[1]));
        equal_values_have_a_key(items, 0, item, sale[1]);
    }
}

/// The price, the item and the time of the sales of the month in one table, without some sales
/// that are of none of the items. `item_keys` sends the items. The plan that the sales become a
/// part of has to be run with the returned source.
fn read_sales_in_month(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    (table, columns): (&Arc<ParquetTable>, Vec<usize>),
    day_table: &Arc<ParquetTable>,
    item_keys: RecordBatchOperatorSpec,
    Ghost(items): Ghost<Rows>,
) -> (result: (RecordBatchOperatorSpec, SharedBatches))
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        accepts_table_types(2, day_table.column_types()),
        columns.len() == 4,
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == types_of_sales(),
        item_keys.worker_count() == worker_count(*dispatcher),
        sends_exactly(item_keys, items, types_of_items()),
    ensures
        result.0.worker_count() == worker_count(*dispatcher),
        result.1.source().worker_count() == worker_count(*dispatcher),
        sends_all_but(
            result.0,
            sales_in_month(
                project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
                table_rows(day_table.rows_by_row_group()),
                constants.rows()[0],
            ),
            is_of_no_item(items),
            types_in_month(),
        ),
{
    let ghost given = constants.rows()[0];
    let ghost sale_rows = project(
        table_rows(table.rows_by_row_group()),
        read_columns(columns@),
    );
    let ghost all_days = table_rows(day_table.rows_by_row_group());
    let ghost day_rows = days_of_month(all_days, given);
    let sale_types = vec![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32, Type::Int32];
    let day_types = vec![Type::Int32];
    assert(sale_types@ =~= types_of_sales());
    assert(day_types@ =~= seq![Type::Int32]);
    let (day_keys, days, shared_days) = share_with_two(
        read_days_of_month(dispatcher, constants, day_table),
    );
    assert(sends_exactly(days, day_rows, day_types@));
    assert(sends_exactly(day_keys, day_rows, day_types@));

    // The items come first of the two filters: few sales are of one of them.
    let ghost key_rows = seq![items, day_rows];
    let ghost key_types = seq![types_of_items(), day_types@];
    let ghost key_chains = seq![item_keys, day_keys];
    let chains_with_keys = vec![item_keys, day_keys];
    let (key_columns, filter_columns) = (vec![0, 0], vec![2, 0]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize]);
        assert(filter_columns@ =~= seq![2usize, 0usize]);
    }
    let sales = select_rows_with_keys(
        dispatcher,
        table,
        columns,
        &sale_types,
        chains_with_keys,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let ghost is_left_out = has_key_of_no_row(key_rows, seq![0usize, 0usize], seq![2usize, 0usize]);
    assert(sends_all_but(sales, sale_rows, is_left_out, sale_types@));

    let (keys, keys_of_days) = (vec![0], vec![0]);
    let (kept, kept_of_days) = (vec![1, 2, 3], vec![0]);
    let with_day_types = vec![Type::Decimal { precision: 7, scale: 2 }, Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(equal_columns(keys@, 4, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 4, kept_of_days@) =~= price_item_time_and_day());
        assert(pick_columns(sale_types@, kept@) + pick_columns(day_types@, kept_of_days@)
            =~= with_day_types@);
    }
    let with_day = join_on_equal_columns(
        sales,
        days,
        (&sale_types, &day_types),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    let ghost with_day_rows = sales_with_day(sale_rows, all_days, given);
    let ghost is_lost = is_of_no_item(items);
    proof {
        assert forall|sale: Row, day: Row|
            #![trigger sale_rows.count(sale), day_rows.count(day)]
            sale_rows.count(sale) > 0 && is_left_out(sale) && day_rows.count(day) > 0
                && passes_all(is_day_of_sale(), sale + day) implies is_lost(
            evaluate_each(price_item_time_and_day(), sale + day),
        ) by {
            projected_row_has_a_source(
                table_rows(table.rows_by_row_group()),
                read_columns(columns@),
                sale,
            );
            projected_row_has_a_source(
                filter(project(all_days, key_month_and_year()), is_in_month(given)),
                seq![c(0)],
                day,
            );
            a_sale_left_out_is_of_no_item(items, day_rows, sale, day);
        }
        join_loses_no_other_rows(
            with_day,
            (sales, sale_rows, is_left_out, sale_types@),
            (days, day_rows, day_types@),
            is_day_of_sale(),
            price_item_time_and_day(),
            is_lost,
            with_day_types@,
        );
    }
    proof {
        assert(with_day_types@.take(3) =~= types_in_month());
        assert(types_in_month().take(3) =~= types_in_month());
    }
    let without_day = pick_first_three(
        with_day,
        Ghost(with_day_rows),
        Ghost(items),
        Ghost(with_day_types@),
    );
    let in_month = pick_first_three(
        without_day,
        Ghost(project(with_day_rows, first_three())),
        Ghost(items),
        Ghost(types_in_month()),
    );
    (in_month, shared_days)
}

/// The price, the item and the time, which are the first three columns of `sales`.
fn pick_first_three(
    sales: RecordBatchOperatorSpec,
    Ghost(rows): Ghost<Rows>,
    Ghost(items): Ghost<Rows>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (picked: RecordBatchOperatorSpec)
    requires
        types.len() >= 3,
        types.take(3) == types_in_month(),
        sends_all_but(sales, rows, is_of_no_item(items), types),
    ensures
        picked.worker_count() == sales.worker_count(),
        sends_all_but(
            picked,
            project(rows, first_three()),
            is_of_no_item(items),
            types_in_month(),
        ),
{
    let columns = vec![0, 1, 2];
    proof {
        assert(read_columns(columns@) =~= first_three());
        assert(types.take(3)[0] == types[0] && types.take(3)[1] == types[1] && types.take(3)[2]
            == types[2]);
        assert(pick_columns(types, columns@) =~= types_in_month());
    }
    let picked = pick_columns_of(sales, columns, Ghost(types));
    proof {
        let is_lost = is_of_no_item(items);
        assert forall|row: Row| #![trigger rows.count(row)]
            rows.count(row) > 0 && is_lost(row) implies is_lost(
            evaluate_each(first_three(), row),
        ) by {
            reveal_with_fuel(evaluate, 2);
            assert(evaluate_each(first_three(), row)[1] == row[1]);
        }
        projection_loses_no_other_rows(
            picked,
            sales,
            rows,
            first_three(),
            is_lost,
            is_lost,
            types,
            types_in_month(),
        );
    }
    picked
}

/// Every sale of the month has three columns.
proof fn sales_in_month_have_three_columns(sales: Rows, days: Rows, constants: Row, sale: Row)
    requires
        sales_in_month(sales, days, constants).count(sale) > 0,
    ensures
        sale.len() == 3,
{
    projected_row_has_a_source(
        project(sales_with_day(sales, days, constants), first_three()),
        first_three(),
        sale,
    );
}

/// Returns the rows that the plan returns.
#[verifier::rlimit(40)]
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
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    proof {
        plan_is_sorted_sums(all_tables, given, functions@);
        assert forall|table: int| 0 <= table < tables.len() implies accepts_table_types(
            table,
            (#[trigger] tables[table]).column_types(),
        ) && all_tables[table] == table_rows(tables[table].rows_by_row_group()) by {}
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(accepts_table_types(6, tables[6].column_types()));
    }
    let meals = match (
        read_constant(constants, 3, &Type::Utf8),
        read_constant(constants, 4, &Type::Utf8),
    ) {
        (Ok(first_meal), Ok(second_meal)) => (first_meal, second_meal),
        _ => {
            return fail_plan(dispatcher, "a meal could not be read");
        },
    };
    let ghost item_rows = items_of_manager(all_tables, given);
    let item_types = vec![Type::Int32, Type::Utf8, Type::Int32];
    assert(item_types@ =~= types_of_items());
    let (mut item_readers, shared_items) = share_rows(
        read_items_of_manager(dispatcher, constants, tables),
        4,
    );
    let ghost all_readers = item_readers@;
    let keys_on_web = item_readers.pop().unwrap();
    let keys_by_catalog = item_readers.pop().unwrap();
    let keys_in_store = item_readers.pop().unwrap();
    let items = item_readers.pop().unwrap();
    assert(keys_on_web == all_readers[3] && keys_by_catalog == all_readers[2] && keys_in_store
        == all_readers[1] && items == all_readers[0]);
    assert(sends_exactly(items, item_rows, types_of_items()));

    // The sales of the month in the three tables.
    let (web_columns, catalog_columns, store_columns) = (
        vec![0, 23, 3, 1],
        vec![0, 23, 15, 1],
        vec![0, 15, 2, 1],
    );
    proof {
        assert(read_columns(web_columns@) =~= columns_on_web());
        assert(read_columns(catalog_columns@) =~= columns_by_catalog());
        assert(read_columns(store_columns@) =~= columns_in_store());
        assert(pick_columns(tables[1].column_types(), web_columns@) =~= types_of_sales());
        assert(pick_columns(tables[3].column_types(), catalog_columns@) =~= types_of_sales());
        assert(pick_columns(tables[5].column_types(), store_columns@) =~= types_of_sales());
    }
    let (on_web, days_of_web) = read_sales_in_month(
        dispatcher,
        constants,
        (&tables[1], web_columns),
        &tables[2],
        keys_on_web,
        Ghost(item_rows),
    );
    let (by_catalog, days_of_catalog) = read_sales_in_month(
        dispatcher,
        constants,
        (&tables[3], catalog_columns),
        &tables[4],
        keys_by_catalog,
        Ghost(item_rows),
    );
    let (in_store, days_of_store) = read_sales_in_month(
        dispatcher,
        constants,
        (&tables[5], store_columns),
        &tables[6],
        keys_in_store,
        Ghost(item_rows),
    );
    let ghost web_rows = sales_in_month(
        project(all_tables[1], columns_on_web()),
        all_tables[2],
        given,
    );
    let ghost catalog_rows = sales_in_month(
        project(all_tables[3], columns_by_catalog()),
        all_tables[4],
        given,
    );
    let ghost store_rows = sales_in_month(
        project(all_tables[5], columns_in_store()),
        all_tables[6],
        given,
    );
    let month_types = vec![Type::Decimal { precision: 7, scale: 2 }, Type::Int32, Type::Int32];
    assert(month_types@ =~= types_in_month());
    let remote = unite_rows_with_lost(
        on_web,
        by_catalog,
        &month_types,
        Ghost(web_rows),
        Ghost(catalog_rows),
        Ghost(is_of_no_item(item_rows)),
    );
    let sales = unite_rows_with_lost(
        remote,
        in_store,
        &month_types,
        Ghost(union_all(web_rows, catalog_rows)),
        Ghost(store_rows),
        Ghost(is_of_no_item(item_rows)),
    );
    let ghost sale_rows = all_sales_in_month(all_tables, given);
    assert(sends_all_but(sales, sale_rows, is_of_no_item(item_rows), month_types@));

    // The sales of the items. The items are the side that is kept in memory.
    let (keys, keys_of_sales) = (vec![0], vec![1]);
    let (kept, kept_of_sales) = (vec![1, 2], vec![0, 2]);
    let sold_types = vec![Type::Utf8, Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32];
    proof {
        assert(equal_columns(keys@, 3, keys_of_sales@) =~= is_item_of_sale());
        assert(joined_columns(kept@, 3, kept_of_sales@) =~= brand_price_and_time());
        assert(pick_columns(item_types@, kept@) + pick_columns(month_types@, kept_of_sales@)
            =~= sold_types@);
    }
    let sold = join_keeping_first(
        items,
        sales,
        (&item_types, &month_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    let ghost sold_rows = sales_of_items(all_tables, given);
    proof {
        let is_lost = is_of_no_item(item_rows);
        assert forall|item: Row, sale: Row|
            #![trigger item_rows.count(item), sale_rows.count(sale)]
            sale_rows.count(sale) > 0 && is_lost(sale) && item_rows.count(item)
                > 0 implies !passes_all(is_item_of_sale(), item + sale) by {
            projected_row_has_a_source(
                filter(project(all_tables[0], key_manager_and_brand()), has_manager(given)),
                key_and_brand(),
                item,
            );
            if web_rows.count(sale) > 0 {
                sales_in_month_have_three_columns(
                    project(all_tables[1], columns_on_web()),
                    all_tables[2],
                    given,
                    sale,
                );
            } else if catalog_rows.count(sale) > 0 {
                sales_in_month_have_three_columns(
                    project(all_tables[3], columns_by_catalog()),
                    all_tables[4],
                    given,
                    sale,
                );
            } else {
                sales_in_month_have_three_columns(
                    project(all_tables[5], columns_in_store()),
                    all_tables[6],
                    given,
                    sale,
                );
            }
            a_sale_of_no_item_is_not_joined(item_rows, item, sale);
        }
        join_with_lost_misses_no_row(
            sold,
            (items, item_rows, item_types@),
            (sales, sale_rows, is_lost, month_types@),
            is_item_of_sale(),
            brand_price_and_time(),
            sold_types@,
        );
    }
    assert(sends_exactly(sold, sold_rows, sold_types@));

    // The sales at the time of a meal.
    let times = read_times_of_meals(dispatcher, constants, tables, meals);
    let time_types = vec![Type::Int32, Type::Int32, Type::Int32];
    assert(time_types@ =~= types_of_times());
    let (keys, keys_of_times) = (vec![3], vec![0]);
    let (kept, kept_of_times) = (vec![0, 1, 2], vec![1, 2]);
    let meal_types = vec![Type::Utf8, Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32, Type::Int32];
    proof {
        assert(equal_columns(keys@, 4, keys_of_times@) =~= is_time_of_sale());
        assert(joined_columns(kept@, 4, kept_of_times@) =~= brand_price_hour_and_minute());
        assert(pick_columns(sold_types@, kept@) + pick_columns(time_types@, kept_of_times@)
            =~= meal_types@);
    }
    let at_meals = join_on_equal_columns(
        sold,
        times,
        (&sold_types, &time_types),
        (keys, keys_of_times),
        (kept, kept_of_times),
    );
    let ghost meal_rows = sales_at_meals(all_tables, given);
    assert(sends_exactly(at_meals, meal_rows, meal_types@));

    // The sum of the prices of each brand and minute.
    let keys = vec![0, 1, 3, 4];
    let sums = vec![GroupFunction::Sum(2)];
    let ghost sum_type = Type::Decimal { precision: 38, scale: 2 };
    let ghost group_columns = seq![Type::Utf8, Type::Int32, Type::Int32, Type::Int32, sum_type];
    proof {
        assert(read_columns(keys@) =~= brand_and_minute());
        assert(group_functions(sums@, meal_types@) =~= sum_of_prices());
        assert(group_types(meal_types@, keys@, sums@) =~= group_columns);
    }
    let groups = group_rows(at_meals, keys, sums, &meal_types);
    assert(sends_exactly(
        groups,
        aggregate(meal_rows, brand_and_minute(), sum_of_prices()),
        group_columns,
    ));
    let columns = vec![1, 0, 2, 3, 4];
    let ghost brand_types = seq![Type::Int32, Type::Utf8, Type::Int32, Type::Int32, sum_type];
    proof {
        assert(read_columns(columns@) =~= number_name_minute_and_sum());
        assert(pick_columns(group_columns, columns@) =~= brand_types);
    }
    let brands = pick_columns_of(groups, columns, Ghost(group_columns));
    let ghost brand_rows = sums_of_brands(all_tables, given);
    assert(sends_exactly(brands, brand_rows, brand_types));

    let order = vec![
        OrderBy::new(4, true, true),
        OrderBy::new(0, false, true),
        OrderBy::new(2, false, true),
        OrderBy::new(3, false, true),
    ];
    assert(sort_keys(order@) =~= by_sum_brand_and_minute());
    let sorted = sort_rows(brands, order, Ghost(brand_types));
    let ghost answers = sort(brand_rows, by_sum_brand_and_minute());
    assert(sends_in_order(sorted, answers, brand_types));
    // The whole plan runs with the days and the items that its readers take their rows from.
    let whole = run_with_source(
        shared_items,
        run_with_source(
            days_of_web,
            run_with_source(days_of_catalog, run_with_source(days_of_store, sorted)),
        ),
    );
    return_in_order(whole, Ghost(answers), Ghost(brand_types))
}

} // verus!
