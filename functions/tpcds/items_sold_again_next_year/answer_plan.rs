//! The chain that runs in place of the plan: every step of the plan, one after the other, with
//! scans of the four large tables that decode only the rows the plan can use.
//!
//! The wanted items are found first: there are few of them, and the plan joins everything with
//! them in the end. The scans of the catalog and of the store returns only decode the rows of
//! these items, and the scan of the store sales only those of these items on the days of the
//! two years, so that a row group of another year is not read at all. `wanted_rows` and
//! `sales_of_two_years` show that the plan returns the same rows from what is left.

mod column_numbers;
mod column_types;
mod group_lost_rows;
mod join_then_filter;
mod join_with_other_conditions;
mod kit_bound;
mod kit_call;
mod kit_compute;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_expression;
mod kit_fail;
mod kit_filter;
mod kit_group;
mod kit_group_columns;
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
mod lost_by_value;
mod lost_rows_of_both;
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
mod sales_of_two_years;
mod select_projected;
mod wanted_rows;
mod written_steps;

use self::column_numbers::{
    has_values_of_keys, scanned_column_has_numbers, selected_rows_have_numbers,
};
use self::column_types::{
    answer_types, customer_sale_types, detailed_sale_types, followed_types, income_sale_types,
    item_types, key_types, line_types, list_answer_types, list_catalog_return_types,
    list_catalog_sale_types, list_customer_sale_types, list_detailed_sale_types,
    list_followed_types, list_income_sale_types, list_item_types, list_key_types, list_line_types,
    list_next_year_types, list_returned_item_types, list_returned_sale_types,
    list_status_sale_types, list_store_return_types, list_store_sale_types, list_yearly_types,
    returned_item_types, returned_sale_types, status_sale_types, yearly_types,
};
use self::join_with_other_conditions::{all_columns, other_conditions_can_be_checked_later};
use self::kit_call::{call_function, columns_and_call};
use self::kit_compute::compute_rows;
use self::kit_expression::{
    ExecExpression, and, arithmetic, cast, column, compare, constant, expression_views, or,
    read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_group_columns::{
    aggregate_reads_computed_columns, functions_of_expressions, keys_of_expressions,
};
use self::kit_join::{
    equal_columns, join_on_equal_columns, joined_columns, keys_are_compared, two_keys_match,
    values_match,
};
use self::kit_join_order::{projected_rows_have_all_columns, select_row};
use self::kit_join_sides::join_keeping_first;
use self::kit_lost_rows::{has_all_but, join_misses_no_row, sends_all_but};
use self::kit_order::{sort_keys, sort_rows};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, int32_numbers};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_value::read_int32_constant;
use self::page_key_chains::is_equal_to_a_key;
use self::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, rows_with_keys, select_rows_with_keys,
};
use self::plan_parts::{
    add_constants, all_answer_columns, all_group_columns, amounts_and_sale, answer_columns,
    answer_order, answers_in_order, both_years, catalog_items, catalog_return_columns,
    catalog_sale_columns, compare_columns, compare_price, count_and_sums, detailed_sales,
    detailed_sales_of_tables, followed_items, group_and_sums, groups_of_sales, groups_sold_again,
    has_color, has_other_status, is_catalog_item, is_either_year_in, is_of_either_year,
    is_of_first_year, is_of_next_year, is_of_same_order, is_return_of_item, is_returned_sale,
    is_sold_again, is_sold_for_more, is_wanted_item, item_and_ticket, item_columns, item_of_line,
    items_sold_for_more, joined_with_table, key_and_name, key_only, list_year_tests, name_and_key,
    refund_of_line, returned_items, returned_items_of_tables, returned_lines, returned_sales,
    sale_and_item, sale_and_other_status, sale_group, sales_with_customers, sales_with_incomes,
    sales_with_other_status, sales_with_status, status_columns, store_item_and_sums,
    store_return_columns, store_sale_columns, sums_of_items, sums_of_lines, wanted_items,
    yearly_sales, yearly_sales_of_tables,
};
use self::sales_of_two_years::{
    days_of_either_year, detailed_sales_of_two_years, sales_of_days, sales_of_two_years_are_enough,
};
use self::select_projected::selection_reads_projection;
use self::wanted_rows::{
    catalog_of_wanted_items_is_enough, items_of_plan_have_wanted_keys, rows_of_wanted_items,
    store_returns_of_wanted_items_are_enough,
};
use self::written_steps::{
    first_joins_are_written_out, fourth_joins_are_written_out, second_joins_are_written_out,
    table_columns_are_written_out, third_joins_are_written_out,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, has_columns, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::join::can_be_looked_up;
use sql_semantics::pipeline::shared_batches::SharedBatches;
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is its steps, as `plan_parts` names them.
proof fn plan_is_its_parts(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == answers_in_order(
            yearly_sales_of_tables(tables, constants, functions[0]),
            constants,
        ),
{
    // The lists of the plan are compared as they are written, and not by what is in them.
    hide(read_columns);
    hide(equal_columns);
    hide(joined_columns);
    hide(project);
    hide(filter);
    hide(product);
    hide(aggregate);
    hide(sort);
    hide(project_in_order);
    reveal(detailed_sales_of_tables);
    table_columns_are_written_out();
    first_joins_are_written_out();
    second_joins_are_written_out();
    third_joins_are_written_out();
    fourth_joins_are_written_out();
}

/// The constant of the query at `index`, which is a whole number of 32 bits.
fn read_number(constants: &RecordBatch, index: usize) -> (number: ExecExpression)
    requires
        constants.rows().len() == 1,
        index < constants.column_types().len(),
        constants.column_types()[index as int] == Type::Int32,
    ensures
        number@ == Expression::Constant(constants.rows()[0][index as int]),
{
    constant(read_int32_constant(constants, index))
}

/// The sum of the constants of the query at `first` and at `second`.
fn add_numbers(constants: &RecordBatch, first: usize, second: usize) -> (sum: ExecExpression)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        6 <= first < 13,
        6 <= second < 13,
    ensures
        sum@ == add_constants(constants.rows()[0], first as int, second as int),
{
    arithmetic(
        read_number(constants, first),
        ArithmeticOperator::Add,
        read_number(constants, second),
        int32_numbers(),
    )
}

/// Whether the column at `place` holds the first year or the year after it.
fn list_year_conditions(constants: &RecordBatch, place: usize) -> (conditions: Vec<ExecExpression>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        expression_views(conditions@) == is_either_year_in(constants.rows()[0], place as int),
{
    let ghost given = constants.rows()[0];
    let years = vec![
        compare(column(place), CompareType::Equal, read_number(constants, 7)),
        compare(column(place), CompareType::Equal, add_numbers(constants, 7, 11)),
    ];
    assert(expression_views(years@) =~= list_year_tests(given, place as int));
    let conditions = vec![or(years)];
    assert(expression_views(conditions@) =~= is_either_year_in(given, place as int));
    conditions
}

/// Whether the color of an item is the argument at `index`.
fn compare_color(
    constants: &RecordBatch,
    index: usize,
) -> (result: Result<ExecExpression, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        index < 6,
    ensures
        result matches Ok(condition) ==> condition@ == has_color(
            constants.rows()[0],
            index as int,
        ),
{
    let color = read_constant(constants, index, &Type::Utf8)?;
    Ok(compare(column(1), CompareType::Equal, color))
}

/// The price of an item compared with a bound.
fn compare_price_with(compare_type: CompareType, bound: ExecExpression) -> (condition:
    ExecExpression)
    ensures
        condition@ == compare_price(compare_type, bound@),
{
    let prices = ExecNumberType::Decimal { precision: 12, scale: 2 };
    compare(cast(column(2), prices), compare_type, cast(bound, prices))
}

/// The conditions that a wanted item passes.
fn list_item_conditions(
    constants: &RecordBatch,
) -> (result: Result<Vec<ExecExpression>, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(conditions) ==> expression_views(conditions@) == is_wanted_item(
            constants.rows()[0],
        ),
{
    let ghost given = constants.rows()[0];
    let colors = vec![
        compare_color(constants, 0)?,
        compare_color(constants, 1)?,
        compare_color(constants, 2)?,
        compare_color(constants, 3)?,
        compare_color(constants, 4)?,
        compare_color(constants, 5)?,
    ];
    let ghost color_views = expression_views(colors@);
    assert(color_views =~= seq![
        has_color(given, 0),
        has_color(given, 1),
        has_color(given, 2),
        has_color(given, 3),
        has_color(given, 4),
        has_color(given, 5),
    ]);
    let first_range = vec![
        compare_price_with(CompareType::GreaterEqual, read_number(constants, 6)),
        compare_price_with(CompareType::LessEqual, add_numbers(constants, 6, 8)),
    ];
    let ghost first_views = expression_views(first_range@);
    assert(first_views =~= seq![
        compare_price(CompareType::GreaterEqual, Expression::Constant(given[6])),
        compare_price(CompareType::LessEqual, add_constants(given, 6, 8)),
    ]);
    let second_range = vec![
        compare_price_with(CompareType::GreaterEqual, add_numbers(constants, 6, 9)),
        compare_price_with(CompareType::LessEqual, add_numbers(constants, 6, 10)),
    ];
    let ghost second_views = expression_views(second_range@);
    assert(second_views =~= seq![
        compare_price(CompareType::GreaterEqual, add_constants(given, 6, 9)),
        compare_price(CompareType::LessEqual, add_constants(given, 6, 10)),
    ]);
    let conditions = vec![or(colors), and(first_range), and(second_range)];
    assert(expression_views(conditions@) =~= is_wanted_item(given));
    Ok(conditions)
}

/// The wanted items: the key and the name of the product of each. The table is small, so the
/// plan reads it once for every step that has to know them.
fn find_wanted_items(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 19,
        accepts_table_types(1, tables[1].column_types()),
    ensures
        result matches Ok(items) ==> {
            &&& items.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                items,
                wanted_items(rows_of_tables(tables@)[1], constants.rows()[0]),
                item_types(),
            )
        },
{
    let ghost all_tables = rows_of_tables(tables@);
    assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    let columns = vec![0, 17, 5, 21];
    let types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
    ];
    proof {
        assert(read_columns(columns@) =~= item_columns());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
    }
    let all_items = scan_rows(dispatcher, &tables[1], columns);
    let conditions = list_item_conditions(constants)?;
    let wanted = keep_rows(all_items, conditions, &types);
    let columns = vec![0, 3];
    proof {
        assert(read_columns(columns@) =~= key_and_name());
        assert(pick_columns(types@, columns@) =~= item_types());
    }
    Ok(pick_columns_of(wanted, columns, Ghost(types@)))
}

/// The rows of a table that are of a wanted item: the scan decodes no other row. The item is in
/// column `item_column` of the `columns` that are read.
fn scan_rows_of_wanted_items(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    table: usize,
    (columns, types): (Vec<usize>, &Vec<Type>),
    item_column: usize,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 19,
        accepts_table_types(1, tables[1].column_types()),
        table < 19,
        has_readable_columns(tables[table as int].column_types(), columns@),
        types@ == pick_columns(tables[table as int].column_types(), columns@),
        item_column < columns.len(),
        types[item_column as int] == Type::Int32,
    ensures
        result matches Ok(rows) ==> {
            &&& rows.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                rows,
                rows_of_wanted_items(
                    project(rows_of_tables(tables@)[table as int], read_columns(columns@)),
                    wanted_items(rows_of_tables(tables@)[1], constants.rows()[0]),
                    item_column,
                ),
                types@,
            )
        },
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost wanted = wanted_items(all_tables[1], constants.rows()[0]);
    assert(all_tables[table as int] == table_rows(tables[table as int].rows_by_row_group()));
    let items = find_wanted_items(dispatcher, constants, tables)?;
    let key_chains = vec![items];
    let key_columns = vec![0];
    let filter_columns = vec![item_column];
    let ghost key_rows = seq![wanted];
    let ghost key_types = seq![item_types()];
    proof {
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![item_column]);
    }
    Ok(
        select_rows_with_keys(
            dispatcher,
            &tables[table],
            columns,
            types,
            key_chains,
            key_columns,
            filter_columns,
            Ghost(key_rows),
            Ghost(key_types),
        ),
    )
}

/// The catalog sales of the wanted items that were returned, once for each return, with the
/// amounts of the return.
fn find_returned_lines(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 19,
        accepts_table_types(1, tables[1].column_types()),
        accepts_table_types(2, tables[2].column_types()),
        accepts_table_types(3, tables[3].column_types()),
    ensures
        result matches Ok(lines) ==> {
            let all_tables = rows_of_tables(tables@);
            let wanted = wanted_items(all_tables[1], constants.rows()[0]);
            &&& lines.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                lines,
                returned_lines(
                    rows_of_wanted_items(
                        project(all_tables[2], catalog_return_columns()),
                        wanted,
                        0,
                    ),
                    rows_of_wanted_items(project(all_tables[3], catalog_sale_columns()), wanted, 0),
                ),
                line_types(),
            )
        },
{
    let columns = vec![2, 16, 23, 24, 25];
    let return_types = list_catalog_return_types();
    proof {
        assert(read_columns(columns@) =~= catalog_return_columns());
        assert(pick_columns(tables[2].column_types(), columns@) =~= return_types@);
    }
    let all_returns = scan_rows_of_wanted_items(
        dispatcher,
        constants,
        tables,
        2,
        (columns, &return_types),
        0,
    )?;
    let columns = vec![15, 17, 25];
    let sale_types = list_catalog_sale_types();
    proof {
        assert(read_columns(columns@) =~= catalog_sale_columns());
        assert(pick_columns(tables[3].column_types(), columns@) =~= sale_types@);
    }
    let sales = scan_rows_of_wanted_items(
        dispatcher,
        constants,
        tables,
        3,
        (columns, &sale_types),
        0,
    )?;

    // The returns are the fewer rows, so the join keeps them in memory.
    let (keys, keys_of_sales) = (vec![0, 1], vec![0, 1]);
    let (kept, kept_of_sales) = (vec![2, 3, 4], vec![0, 2]);
    proof {
        assert(equal_columns(keys@, 5, keys_of_sales@) =~= is_of_same_order());
        assert(joined_columns(kept@, 5, kept_of_sales@) =~= amounts_and_sale());
        assert(pick_columns(return_types@, kept@) + pick_columns(sale_types@, kept_of_sales@)
            =~= line_types());
        assert(!pick_columns(return_types@, kept@).contains(Type::Variant));
    }
    Ok(
        join_keeping_first(
            all_returns,
            sales,
            (&return_types, &sale_types),
            (keys, keys_of_sales),
            (kept, kept_of_sales),
        ),
    )
}

/// A filter that compares the second column with the result of the call, which a step before
/// it has put into a column after the three of the sums, is the filter of the plan.
proof fn sum_is_compared_with_call(sums: Rows, function: PivotFunction)
    ensures
        project(
            filter(
                project(sums, columns_and_call(3, function, seq![2usize])),
                seq![compare_columns(1, CompareType::Greater, 3)],
            ),
            read_columns(seq![0usize]),
        ) == items_sold_for_more(sums, function),
{
    let expressions = columns_and_call(3, function, seq![2usize]);
    let compared = seq![compare_columns(1, CompareType::Greater, 3)];
    let picked = read_columns(seq![0usize]);
    let call = Expression::Call { function, arguments: seq![Expression::Column(2)] };
    assert(read_columns(seq![2usize]) =~= seq![Expression::Column(2)]);
    assert(expressions[3] == call);
    assert forall|row: Row|
        #![trigger sums.count(row)]
        sums.count(row) > 0 implies select_row(compared, picked, evaluate_each(expressions, row))
        == select_row(is_sold_for_more(function), key_only(), row) by {
        reveal_with_fuel(evaluate, 2);
        let with_call = evaluate_each(expressions, row);
        assert(with_call[0] == row[0] && with_call[1] == row[1]);
        assert(with_call[3] == evaluate(call, row));
        assert(evaluate(compared[0], with_call) == evaluate(is_sold_for_more(function)[0], row));
        assert(evaluate_each(picked, with_call) =~= evaluate_each(key_only(), row));
    }
    selection_reads_projection(
        sums,
        expressions,
        (compared, picked),
        (is_sold_for_more(function), key_only()),
    );
}

/// The items whose returned catalog sales come to more than what the function makes of the
/// sum that their returns gave back.
fn find_catalog_items(
    lines: RecordBatchOperatorSpec,
    function: &PivotFunction,
    Ghost(line_rows): Ghost<Rows>,
) -> (items: RecordBatchOperatorSpec)
    requires
        sends_exactly(lines, line_rows, line_types()),
        function.argument_types() == seq![Type::Decimal { precision: 38, scale: 2 }],
        function.result_type() == (Type::Decimal { precision: 38, scale: 2 }),
    ensures
        items.worker_count() == lines.worker_count(),
        sends_exactly(
            items,
            items_sold_for_more(sums_of_items(line_rows), *function),
            key_types(),
        ),
{
    let line_types = list_line_types();
    // The item and the list price of each line, and what its return gave back.
    let amounts = ExecNumberType::Decimal { precision: 8, scale: 2 };
    let refunds = ExecNumberType::Decimal { precision: 9, scale: 2 };
    let refund = arithmetic(
        arithmetic(column(0), ArithmeticOperator::Add, column(1), amounts),
        ArithmeticOperator::Add,
        column(2),
        refunds,
    );
    assert(refund@ == refund_of_line());
    let outputs = vec![column(3), column(4), refund];
    let ghost expressions = expression_views(outputs@);
    assert(expressions =~= seq![Expression::Column(3), Expression::Column(4), refund_of_line()]);
    // The kit writes every decimal that it calculates with room for 38 digits.
    let computed_types = vec![
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let computed = compute_rows(lines, outputs, &line_types, &computed_types);
    assert(sends_exactly(computed, project(line_rows, expressions), computed_types@));

    // The two sums of each item.
    let keys = vec![0];
    let sums = vec![GroupFunction::Sum(1), GroupFunction::Sum(2)];
    let sum_types = vec![
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(keys@ =~= seq![0usize]);
        assert(sums@ =~= seq![GroupFunction::Sum(1), GroupFunction::Sum(2)]);
        assert(keys_of_expressions(keys@, expressions) =~= item_of_line());
        assert(functions_of_expressions(sums@, expressions, computed_types@) =~= sums_of_lines());
        assert(group_types(computed_types@, keys@, sums@) =~= sum_types@);
        aggregate_reads_computed_columns(line_rows, expressions, keys@, sums@, computed_types@);
    }
    let groups = group_rows(computed, keys, sums, &computed_types);
    let ghost sum_rows = sums_of_items(line_rows);
    assert(sends_exactly(groups, sum_rows, sum_types@));

    // The call of the function on the second sum, as one more column, and the comparison of
    // the first sum with it.
    let arguments = vec![2];
    proof {
        assert(arguments@ =~= seq![2usize]);
        assert(function.argument_types() =~= pick_columns(sum_types@, arguments@));
    }
    let called = call_function(groups, function, arguments, Ghost(sum_types@));
    let called_types = vec![
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(called_types@ =~= sum_types@.push(function.result_type()));
    let conditions = vec![compare(column(1), CompareType::Greater, column(3))];
    assert(expression_views(conditions@) =~= seq![compare_columns(1, CompareType::Greater, 3)]);
    let sold_for_more = keep_rows(called, conditions, &called_types);
    let columns = vec![0];
    proof {
        assert(columns@ =~= seq![0usize]);
        assert(pick_columns(called_types@, columns@) =~= key_types());
        sum_is_compared_with_call(sum_rows, *function);
    }
    pick_columns_of(sold_for_more, columns, Ghost(called_types@))
}

/// The wanted items that the catalog sold for more than it gave back: the name of the product
/// and the key of each.
fn find_followed_items(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    function: &PivotFunction,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 19,
        accepts_table_types(1, tables[1].column_types()),
        accepts_table_types(2, tables[2].column_types()),
        accepts_table_types(3, tables[3].column_types()),
        function.argument_types() == seq![Type::Decimal { precision: 38, scale: 2 }],
        function.result_type() == (Type::Decimal { precision: 38, scale: 2 }),
    ensures
        result matches Ok(followed) ==> {
            let all_tables = rows_of_tables(tables@);
            &&& followed.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                followed,
                followed_items(
                    wanted_items(all_tables[1], constants.rows()[0]),
                    catalog_items(
                        project(all_tables[2], catalog_return_columns()),
                        project(all_tables[3], catalog_sale_columns()),
                        *function,
                    ),
                ),
                followed_types(),
            )
        },
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost wanted = wanted_items(all_tables[1], constants.rows()[0]);
    let ghost all_returns = project(all_tables[2], catalog_return_columns());
    let ghost sales = project(all_tables[3], catalog_sale_columns());
    let ghost line_rows = returned_lines(
        rows_of_wanted_items(all_returns, wanted, 0),
        rows_of_wanted_items(sales, wanted, 0),
    );
    let lines = find_returned_lines(dispatcher, constants, tables)?;
    let of_catalog = find_catalog_items(lines, function, Ghost(line_rows));
    let items = find_wanted_items(dispatcher, constants, tables)?;

    let item_types = list_item_types();
    let key_types = list_key_types();
    let (keys, keys_of_catalog) = (vec![0], vec![0]);
    let (kept, kept_of_catalog) = (vec![1], vec![0]);
    proof {
        assert(equal_columns(keys@, 2, keys_of_catalog@) =~= is_catalog_item());
        assert(joined_columns(kept@, 2, kept_of_catalog@) =~= name_and_key());
        assert(pick_columns(item_types@, kept@) + pick_columns(key_types@, kept_of_catalog@)
            =~= followed_types());
        assert(!pick_columns(key_types@, kept_of_catalog@).contains(Type::Variant));
        // The sums of the items that are not wanted are of no use to this join.
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
        assert(all_tables[3] == table_rows(tables[3].rows_by_row_group()));
        let return_columns = seq![2usize, 16, 23, 24, 25];
        let sale_columns = seq![15usize, 17, 25];
        assert(read_columns(return_columns) =~= catalog_return_columns());
        assert(read_columns(sale_columns) =~= catalog_sale_columns());
        scanned_column_has_numbers(&tables[2], return_columns, 0);
        scanned_column_has_numbers(&tables[3], sale_columns, 0);
        projected_rows_have_all_columns(all_tables[2], catalog_return_columns());
        projected_rows_have_all_columns(all_tables[3], catalog_sale_columns());
        projected_rows_have_all_columns(
            filter(project(all_tables[1], item_columns()), is_wanted_item(constants.rows()[0])),
            key_and_name(),
        );
        catalog_of_wanted_items_is_enough(wanted, all_returns, sales, *function);
    }
    Ok(
        join_on_equal_columns(
            items,
            of_catalog,
            (&item_types, &key_types),
            (keys, keys_of_catalog),
            (kept, kept_of_catalog),
        ),
    )
}

/// Each followed item with the ticket of every store return of it. Only the store returns of
/// the wanted items are decoded.
fn find_returned_items(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    followed: RecordBatchOperatorSpec,
    Ghost(followed_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 19,
        accepts_table_types(1, tables[1].column_types()),
        accepts_table_types(4, tables[4].column_types()),
        followed.worker_count() == worker_count(*dispatcher),
        sends_exactly(followed, followed_rows, followed_types()),
        has_values_of_keys(
            followed_rows,
            1,
            wanted_items(rows_of_tables(tables@)[1], constants.rows()[0]),
            0,
        ),
        forall|row: Row| #[trigger] followed_rows.count(row) > 0 ==> row.len() == 2,
    ensures
        result matches Ok(returned) ==> {
            &&& returned.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                returned,
                returned_items(
                    followed_rows,
                    project(rows_of_tables(tables@)[4], store_return_columns()),
                ),
                returned_item_types(),
            )
        },
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost wanted = wanted_items(all_tables[1], constants.rows()[0]);
    let columns = vec![2, 9];
    let return_types = list_store_return_types();
    proof {
        assert(read_columns(columns@) =~= store_return_columns());
        assert(pick_columns(tables[4].column_types(), columns@) =~= return_types@);
    }
    let store_returns = scan_rows_of_wanted_items(
        dispatcher,
        constants,
        tables,
        4,
        (columns, &return_types),
        0,
    )?;
    // The items are few, so the join keeps them in memory.
    let followed_types = list_followed_types();
    let (keys, keys_of_returns) = (vec![1], vec![0]);
    let (kept, kept_of_returns) = (vec![0, 1], vec![1]);
    proof {
        assert(equal_columns(keys@, 2, keys_of_returns@) =~= is_return_of_item());
        assert(joined_columns(kept@, 2, kept_of_returns@) =~= item_and_ticket());
        assert(pick_columns(followed_types@, kept@) + pick_columns(return_types@, kept_of_returns@)
            =~= returned_item_types());
        assert(!pick_columns(followed_types@, kept@).contains(Type::Variant));
        // A return of an item that is not wanted is the return of no followed item.
        projected_rows_have_all_columns(all_tables[4], store_return_columns());
        store_returns_of_wanted_items_are_enough(
            wanted,
            followed_rows,
            project(all_tables[4], store_return_columns()),
        );
    }
    Ok(
        join_keeping_first(
            followed,
            store_returns,
            (&followed_types, &return_types),
            (keys, keys_of_returns),
            (kept, kept_of_returns),
        ),
    )
}

/// The days of the first year and of the year after it: the key and the year of each.
fn find_days_of_either_year(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (days: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 19,
        accepts_table_types(5, tables[5].column_types()),
    ensures
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            days,
            days_of_either_year(rows_of_tables(tables@)[5], constants.rows()[0]),
            seq![Type::Int32, Type::Int32],
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    assert(all_tables[5] == table_rows(tables[5].rows_by_row_group()));
    let columns = vec![0, 6];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(columns@ =~= seq![0usize, 6]);
        assert(pick_columns(tables[5].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[5], columns);
    let conditions = list_year_conditions(constants, 1);
    keep_rows(all_days, conditions, &types)
}

/// Whether a store sale has the ticket of none of the `returned` items.
spec fn has_other_ticket(returned: Rows) -> spec_fn(Row) -> bool {
    |sale: Row| !is_equal_to_a_key(sale[7], returned, 2)
}

/// The store sales of wanted items on the days that also have the ticket of a returned item
/// are all store sales of wanted items on the days, but for those with another ticket.
proof fn sales_with_returned_tickets_are_enough(
    store_sales: Rows,
    wanted: Rows,
    days: Rows,
    returned: Rows,
)
    ensures
        has_all_but(
            rows_with_keys(
                store_sales,
                seq![wanted, days, returned],
                seq![0usize, 0, 2],
                seq![6usize, 1, 7],
            ),
            sales_of_days(store_sales, wanted, days),
            has_other_ticket(returned),
        ),
{
    let key_rows = seq![wanted, days, returned];
    let key_columns = seq![0usize, 0, 2];
    let filter_columns = seq![6usize, 1, 7];
    let fewer_rows = seq![wanted, days];
    let fewer_columns = seq![0usize, 0];
    let fewer_filters = seq![6usize, 1];
    let kept = rows_with_keys(store_sales, key_rows, key_columns, filter_columns);
    let all = sales_of_days(store_sales, wanted, days);
    assert forall|row: Row| kept.count(row) <= all.count(row) by {
        if !has_key_of_no_row(key_rows, key_columns, filter_columns)(row) && has_key_of_no_row(
            fewer_rows,
            fewer_columns,
            fewer_filters,
        )(row) {
            let f = choose|f: int|
                0 <= f < fewer_rows.len() && !is_equal_to_a_key(
                    row[fewer_filters[f] as int],
                    #[trigger] fewer_rows[f],
                    fewer_columns[f] as int,
                );
            assert(!is_equal_to_a_key(
                row[filter_columns[f] as int],
                key_rows[f],
                key_columns[f] as int,
            ));
            assert(false);
        }
    }
    assert(kept.subset_of(all));
    assert forall|row: Row|
        #![trigger all.count(row)]
        #![trigger has_other_ticket(returned)(row)]
        all.count(row) > kept.count(row) implies has_other_ticket(returned)(row) by {
        let f = choose|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                row[filter_columns[f] as int],
                #[trigger] key_rows[f],
                key_columns[f] as int,
            );
        if f < 2 {
            assert(!is_equal_to_a_key(
                row[fewer_filters[f] as int],
                fewer_rows[f],
                fewer_columns[f] as int,
            ));
            assert(false);
        }
    }
}

/// The store sales of the followed items that were returned, once for each return. Only the
/// store sales of the wanted items on the days of the two years with the ticket of a returned
/// item are decoded, and a row group of other days is not read at all.
fn find_returned_sales(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    returned: RecordBatchOperatorSpec,
    Ghost(returned_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 19,
        accepts_table_types(0, tables[0].column_types()),
        accepts_table_types(1, tables[1].column_types()),
        accepts_table_types(5, tables[5].column_types()),
        returned.worker_count() == worker_count(*dispatcher),
        sends_exactly(returned, returned_rows, returned_item_types()),
        forall|row: Row| #[trigger] returned_rows.count(row) > 0 ==> row.len() == 3,
    ensures
        result matches Ok(sales) ==> {
            &&& sales.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                sales,
                returned_sales(
                    sales_of_days(
                        project(rows_of_tables(tables@)[0], store_sale_columns()),
                        wanted_items(rows_of_tables(tables@)[1], constants.rows()[0]),
                        days_of_either_year(rows_of_tables(tables@)[5], constants.rows()[0]),
                    ),
                    returned_rows,
                ),
                returned_sale_types(),
            )
        },
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost wanted = wanted_items(all_tables[1], given);
    let ghost days_rows = days_of_either_year(all_tables[5], given);
    assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
    let columns = vec![7, 0, 3, 4, 5, 6, 2, 9, 8, 11, 12, 19];
    let sale_types = list_store_sale_types();
    proof {
        assert(read_columns(columns@) =~= store_sale_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= sale_types@);
    }
    // The returned items have two readers: the scan of the sales, which has to know their
    // tickets, and the join of the sales with them.
    let (mut readers, shared_returned) = share_rows(returned, 2);
    let ghost both_readers = readers@;
    let returned_with_tickets = readers.pop().unwrap();
    let returned = readers.pop().unwrap();
    assert(returned_with_tickets == both_readers[1] && returned == both_readers[0]);
    assert(sends_exactly(returned, returned_rows, returned_item_types()));
    assert(sends_exactly(returned_with_tickets, returned_rows, returned_item_types()));
    // The items first: few sales are of a wanted item. The table is stored by the day, so the
    // days leave out the row groups of the other years. One sale in ten was returned, so the
    // ticket is looked at before the other columns are read.
    let items = find_wanted_items(dispatcher, constants, tables)?;
    let days = find_days_of_either_year(dispatcher, constants, tables);
    let key_chains = vec![items, days, returned_with_tickets];
    let key_columns = vec![0, 0, 2];
    let filter_columns = vec![6, 1, 7];
    let ghost key_rows = seq![wanted, days_rows, returned_rows];
    let ghost key_types = seq![
        item_types(),
        seq![Type::Int32, Type::Int32],
        returned_item_types(),
    ];
    proof {
        assert(key_columns@ =~= seq![0usize, 0, 2]);
        assert(filter_columns@ =~= seq![6usize, 1, 7]);
        assert(key_chains@[0] == items && key_chains@[1] == days && key_chains@[2]
            == returned_with_tickets);
    }
    let sales = select_rows_with_keys(
        dispatcher,
        &tables[0],
        columns,
        &sale_types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let returned_types = list_returned_item_types();
    let (keys, keys_of_returned) = (vec![6, 7], vec![1, 2]);
    let (kept, kept_of_returned) = (vec![0, 1, 2, 3, 4, 5, 8, 9, 10, 11], vec![0, 1]);
    proof {
        assert(equal_columns(keys@, 12, keys_of_returned@) =~= is_returned_sale());
        assert(joined_columns(kept@, 12, kept_of_returned@) =~= sale_and_item());
        assert(pick_columns(sale_types@, kept@) + pick_columns(returned_types@, kept_of_returned@)
            =~= returned_sale_types());
        assert(!pick_columns(returned_types@, kept_of_returned@).contains(Type::Variant));
    }
    let ghost all_sales = project(all_tables[0], store_sale_columns());
    let ghost sales_on_days = sales_of_days(all_sales, wanted, days_rows);
    let ghost is_lost = has_other_ticket(returned_rows);
    proof {
        sales_with_returned_tickets_are_enough(all_sales, wanted, days_rows, returned_rows);
        assert(sends_all_but(sales, sales_on_days, is_lost, sale_types@));
    }
    let joined = join_on_equal_columns(
        sales,
        returned,
        (&sale_types, &returned_types),
        (keys, keys_of_returned),
        (kept, kept_of_returned),
    );
    proof {
        projected_rows_have_all_columns(all_tables[0], store_sale_columns());
        // A sale with the ticket of no returned item is the sale of none of them.
        assert forall|row: Row, other: Row|
            #![trigger sales_on_days.count(row), returned_rows.count(other)]
            sales_on_days.count(row) > 0 && is_lost(row) && returned_rows.count(other)
                > 0 implies !passes_all(is_returned_sale(), row + other) by {
            assert(all_sales.count(row) > 0);
            keys_are_compared(row, other, seq![6usize, 7], seq![1usize, 2]);
            two_keys_match(row, (6, 7), other, (1, 2));
            assert(equal_columns(seq![6usize, 7], 12, seq![1usize, 2]) =~= is_returned_sale());
            if values_match(row[7], other[2]) {
                equal_values_have_a_key(returned_rows, 2, other, row[7]);
            }
        }
        join_misses_no_row(
            joined,
            (sales, sales_on_days, is_lost, sale_types@),
            (returned, returned_rows, returned_types@),
            is_returned_sale(),
            sale_and_item(),
            returned_sale_types(),
        );
    }
    Ok(run_with_source(shared_returned, joined))
}

/// Columns that are picked of types without a `Variant` have none.
proof fn picked_types_have_no_variant(types: Seq<Type>, columns: Seq<usize>)
    requires
        has_columns(types, columns),
        !types.contains(Type::Variant),
    ensures
        !pick_columns(types, columns).contains(Type::Variant),
{
    assert forall|i: int| 0 <= i < columns.len() implies pick_columns(types, columns)[i]
        != Type::Variant by {
        assert(pick_columns(types, columns)[i] == types[columns[i] as int]);
    }
}

/// Every row of a join with a table has the columns that the join keeps.
proof fn joined_rows_have_kept_columns(
    rows: Rows,
    table: Rows,
    columns: Seq<usize>,
    keys: (usize, usize),
    width: int,
    kept: (Seq<usize>, Seq<usize>),
)
    ensures
        forall|row: Row| #[trigger]
            joined_with_table(rows, table, columns, keys, width, kept).count(row) > 0 ==> row.len()
                == kept.0.len() + kept.1.len(),
{
    projected_rows_have_all_columns(
        filter(
            product(rows, project(table, read_columns(columns))),
            equal_columns(seq![keys.0], width, seq![keys.1]),
        ),
        joined_columns(kept.0, width, kept.1),
    );
}

/// The types of the columns that a join keeps of a row of each input.
fn list_joined_types(
    types: &Vec<Type>,
    kept: &Vec<usize>,
    other_types: &Vec<Type>,
    kept_of_other: &Vec<usize>,
) -> (joined: Vec<Type>)
    requires
        has_columns(types@, kept@),
        has_columns(other_types@, kept_of_other@),
    ensures
        joined@ == pick_columns(types@, kept@) + pick_columns(other_types@, kept_of_other@),
{
    let mut joined: Vec<Type> = Vec::new();
    for i in 0..kept.len()
        invariant
            joined.len() == i,
            has_columns(types@, kept@),
            forall|j: int| 0 <= j < i ==> #[trigger] joined[j] == types[kept[j] as int],
    {
        joined.push(types[kept[i]].clone());
    }
    for i in 0..kept_of_other.len()
        invariant
            joined.len() == kept.len() + i,
            has_columns(other_types@, kept_of_other@),
            forall|j: int| 0 <= j < kept.len() ==> #[trigger] joined[j] == types[kept[j] as int],
            forall|j: int|
                kept.len() <= j < kept.len() + i ==> #[trigger] joined[j]
                    == other_types[kept_of_other[j - kept.len()] as int],
    {
        joined.push(other_types[kept_of_other[i]].clone());
    }
    assert(joined@ =~= pick_columns(types@, kept@) + pick_columns(other_types@, kept_of_other@));
    joined
}

/// Each of `rows` with every row of `table` that has in column `keys.1`, of its `columns`,
/// what the row has in column `keys.0`. Both keys are whole numbers of 32 bits. The join keeps
/// `rows` in memory if it is told so, which is for a table with more rows than they are, and
/// the rows of the table if not. It returns the types of the columns that it sends as well.
fn join_with_table(
    dispatcher: &DataFlowDispatcher,
    (rows, types): (RecordBatchOperatorSpec, &Vec<Type>),
    (table, columns, table_types): (&Arc<ParquetTable>, Vec<usize>, &Vec<Type>),
    keys: (usize, usize),
    (kept, kept_of_table): (Vec<usize>, Vec<usize>),
    keeps_rows_in_memory: bool,
    Ghost(input): Ghost<Rows>,
) -> (result: (RecordBatchOperatorSpec, Vec<Type>))
    requires
        rows.worker_count() == worker_count(*dispatcher),
        sends_exactly(rows, input, types@),
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == table_types@,
        keys.0 < types.len(),
        keys.1 < table_types.len(),
        types[keys.0 as int] == Type::Int32,
        table_types[keys.1 as int] == Type::Int32,
        has_columns(types@, kept@),
        has_columns(table_types@, kept_of_table@),
        0 < kept.len() + kept_of_table.len() <= usize::MAX,
        !types@.contains(Type::Variant),
        !table_types@.contains(Type::Variant),
    ensures
        result.0.worker_count() == worker_count(*dispatcher),
        result.1@ == pick_columns(types@, kept@) + pick_columns(table_types@, kept_of_table@),
        !result.1@.contains(Type::Variant),
        sends_exactly(
            result.0,
            joined_with_table(
                input,
                table_rows(table.rows_by_row_group()),
                columns@,
                keys,
                types.len() as int,
                (kept@, kept_of_table@),
            ),
            result.1@,
        ),
{
    let scanned = scan_rows(dispatcher, table, columns);
    let joined_types = list_joined_types(types, &kept, table_types, &kept_of_table);
    let (keys_of_rows, keys_of_table) = (vec![keys.0], vec![keys.1]);
    proof {
        assert(keys_of_rows@ =~= seq![keys.0]);
        assert(keys_of_table@ =~= seq![keys.1]);
        assert(can_be_looked_up(Type::Int32));
        assert forall|i: int| 0 <= i < joined_types.len() implies joined_types[i]
            != Type::Variant by {
            if i < kept.len() {
                assert(joined_types[i] == types[kept[i] as int]);
            } else {
                assert(joined_types[i] == table_types[kept_of_table[i - kept.len()] as int]);
            }
        }
        picked_types_have_no_variant(types@, kept@);
        picked_types_have_no_variant(table_types@, kept_of_table@);
    }
    let joined = if keeps_rows_in_memory {
        join_keeping_first(
            rows,
            scanned,
            (types, table_types),
            (keys_of_rows, keys_of_table),
            (kept, kept_of_table),
        )
    } else {
        join_on_equal_columns(
            rows,
            scanned,
            (types, table_types),
            (keys_of_rows, keys_of_table),
            (kept, kept_of_table),
        )
    };
    (joined, joined_types)
}

/// Each returned sale with the year it was sold in, the name and the zip code of its store, and
/// what its customer has.
fn join_stores_and_customers(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    returned: RecordBatchOperatorSpec,
    Ghost(returned_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        tables.len() == 19,
        accepts_table_types(5, tables[5].column_types()),
        accepts_table_types(6, tables[6].column_types()),
        accepts_table_types(7, tables[7].column_types()),
        returned.worker_count() == worker_count(*dispatcher),
        sends_exactly(returned, returned_rows, returned_sale_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            sales_with_customers(returned_rows, rows_of_tables(tables@)),
            customer_sale_types(),
        ),
        forall|row: Row| #[trigger]
            sales_with_customers(returned_rows, rows_of_tables(tables@)).count(row) > 0
                ==> row.len() == 17,
{
    let ghost all_tables = rows_of_tables(tables@);
    let types = list_returned_sale_types();

    // Each sale with the year of the day it was sold on.
    // The table is small, so the join keeps it in memory.
    let columns = vec![0, 6];
    let table_types = vec![Type::Int32, Type::Int32];
    let (kept, kept_of_table) = (vec![0, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], vec![1]);
    proof {
        assert(all_tables[5] == table_rows(tables[5].rows_by_row_group()));
        assert(columns@ =~= seq![0usize, 6]);
        assert(kept@ =~= seq![0usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
        assert(kept_of_table@ =~= seq![1usize]);
        assert(pick_columns(tables[5].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_year, types) = join_with_table(
        dispatcher,
        (returned, &types),
        (&tables[5], columns, &table_types),
        (1, 0),
        (kept, kept_of_table),
        false,
        Ghost(returned_rows),
    );
    let ghost with_year_rows = joined_with_table(
        returned_rows,
        all_tables[5],
        seq![0usize, 6],
        (1, 0),
        12,
        (seq![0usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], seq![1usize]),
    );
    assert(types@ =~= seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
    ]);

    // Each sale with the name and the zip code of its store.
    // The table is small, so the join keeps it in memory.
    let columns = vec![0, 5, 25];
    let table_types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    let (kept, kept_of_table) = (vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], vec![1, 2]);
    proof {
        assert(all_tables[6] == table_rows(tables[6].rows_by_row_group()));
        assert(columns@ =~= seq![0usize, 5, 25]);
        assert(kept@ =~= seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
        assert(kept_of_table@ =~= seq![1usize, 2]);
        assert(pick_columns(tables[6].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_store, types) = join_with_table(
        dispatcher,
        (with_year, &types),
        (&tables[6], columns, &table_types),
        (0, 0),
        (kept, kept_of_table),
        false,
        Ghost(with_year_rows),
    );
    let ghost with_store_rows = joined_with_table(
        with_year_rows,
        all_tables[6],
        seq![0usize, 5, 25],
        (0, 0),
        12,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], seq![1usize, 2]),
    );
    assert(types@ =~= seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
    ]);

    // Each sale with what its customer has: the two kinds of demographics, the address, and the
    // days of the first sale and the first shipment.
    // The table is large, so the join keeps the sales in memory.
    let columns = vec![0, 2, 3, 4, 6, 5];
    let table_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ];
    let (kept, kept_of_table) = (vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12], vec![1, 2, 3, 4, 5]);
    proof {
        assert(all_tables[7] == table_rows(tables[7].rows_by_row_group()));
        assert(columns@ =~= seq![0usize, 2, 3, 4, 6, 5]);
        assert(kept@ =~= seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);
        assert(kept_of_table@ =~= seq![1usize, 2, 3, 4, 5]);
        assert(pick_columns(tables[7].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_customer, types) = join_with_table(
        dispatcher,
        (with_store, &types),
        (&tables[7], columns, &table_types),
        (0, 0),
        (kept, kept_of_table),
        true,
        Ghost(with_store_rows),
    );
    let ghost with_customer_rows = joined_with_table(
        with_store_rows,
        all_tables[7],
        seq![0usize, 2, 3, 4, 6, 5],
        (0, 0),
        13,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12], seq![1usize, 2, 3, 4, 5]),
    );
    assert(types@ =~= seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]);
    proof {
        joined_rows_have_kept_columns(
            with_store_rows,
            all_tables[7],
            seq![0usize, 2, 3, 4, 6, 5],
            (0, 0),
            13,
            (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12], seq![1usize, 2, 3, 4, 5]),
        );
        assert(types@ =~= customer_sale_types());
    }
    with_customer
}

/// Each of these sales with the years of the first sale and the first shipment to its customer,
/// and the marital status of the sale.
fn join_first_years_and_status(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    with_customers: RecordBatchOperatorSpec,
    Ghost(with_customers_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        tables.len() == 19,
        accepts_table_types(8, tables[8].column_types()),
        accepts_table_types(9, tables[9].column_types()),
        accepts_table_types(10, tables[10].column_types()),
        with_customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(with_customers, with_customers_rows, customer_sale_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            sales_with_status(with_customers_rows, rows_of_tables(tables@)),
            status_sale_types(),
        ),
        forall|row: Row| #[trigger]
            sales_with_status(with_customers_rows, rows_of_tables(tables@)).count(row) > 0
                ==> row.len() == 17,
{
    let ghost all_tables = rows_of_tables(tables@);
    let types = list_customer_sale_types();

    // Each sale with the year of the first sale to its customer.
    // The table is small, so the join keeps it in memory.
    let columns = vec![0, 6];
    let table_types = vec![Type::Int32, Type::Int32];
    let (kept, kept_of_table) = (
        vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16],
        vec![1],
    );
    proof {
        assert(all_tables[8] == table_rows(tables[8].rows_by_row_group()));
        assert(columns@ =~= seq![0usize, 6]);
        assert(kept@ =~= seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16]);
        assert(kept_of_table@ =~= seq![1usize]);
        assert(pick_columns(tables[8].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_first_sale, types) = join_with_table(
        dispatcher,
        (with_customers, &types),
        (&tables[8], columns, &table_types),
        (15, 0),
        (kept, kept_of_table),
        false,
        Ghost(with_customers_rows),
    );
    let ghost with_first_sale_rows = joined_with_table(
        with_customers_rows,
        all_tables[8],
        seq![0usize, 6],
        (15, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16], seq![1usize]),
    );
    assert(types@ =~= seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]);

    // Each sale with the year of the first shipment to its customer.
    // The table is small, so the join keeps it in memory.
    let columns = vec![0, 6];
    let table_types = vec![Type::Int32, Type::Int32];
    let (kept, kept_of_table) = (
        vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16],
        vec![1],
    );
    proof {
        assert(all_tables[9] == table_rows(tables[9].rows_by_row_group()));
        assert(columns@ =~= seq![0usize, 6]);
        assert(kept@ =~= seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16]);
        assert(kept_of_table@ =~= seq![1usize]);
        assert(pick_columns(tables[9].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_first_shipment, types) = join_with_table(
        dispatcher,
        (with_first_sale, &types),
        (&tables[9], columns, &table_types),
        (15, 0),
        (kept, kept_of_table),
        false,
        Ghost(with_first_sale_rows),
    );
    let ghost with_first_shipment_rows = joined_with_table(
        with_first_sale_rows,
        all_tables[9],
        seq![0usize, 6],
        (15, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16], seq![1usize]),
    );
    assert(types@ =~= seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]);

    // Each sale with the marital status in the demographics of the sale.
    // The table is large, so the join keeps the sales in memory.
    let columns = vec![0, 2];
    let table_types = vec![Type::Int32, Type::Utf8];
    let (kept, kept_of_table) = (
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
        vec![1],
    );
    proof {
        assert(all_tables[10] == table_rows(tables[10].rows_by_row_group()));
        assert(columns@ =~= seq![0usize, 2]);
        assert(kept@ =~= seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]);
        assert(kept_of_table@ =~= seq![1usize]);
        assert(pick_columns(tables[10].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_status, types) = join_with_table(
        dispatcher,
        (with_first_shipment, &types),
        (&tables[10], columns, &table_types),
        (0, 0),
        (kept, kept_of_table),
        true,
        Ghost(with_first_shipment_rows),
    );
    let ghost with_status_rows = joined_with_table(
        with_first_shipment_rows,
        all_tables[10],
        seq![0usize, 2],
        (0, 0),
        17,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16], seq![1usize]),
    );
    assert(types@ =~= seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
    ]);
    proof {
        joined_rows_have_kept_columns(
            with_first_shipment_rows,
            all_tables[10],
            seq![0usize, 2],
            (0, 0),
            17,
            (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16], seq![1usize]),
        );
        assert(types@ =~= status_sale_types());
    }
    with_status
}

/// Each sale whose customer has another marital status, if it has a promotion, with the income
/// bands of the sale and of its customer.
fn join_other_status_and_incomes(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    with_status: RecordBatchOperatorSpec,
    Ghost(with_status_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        tables.len() == 19,
        accepts_table_types(11, tables[11].column_types()),
        accepts_table_types(12, tables[12].column_types()),
        accepts_table_types(13, tables[13].column_types()),
        accepts_table_types(14, tables[14].column_types()),
        with_status.worker_count() == worker_count(*dispatcher),
        sends_exactly(with_status, with_status_rows, status_sale_types()),
        forall|row: Row| #[trigger] with_status_rows.count(row) > 0 ==> row.len() == 17,
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            sales_with_incomes(with_status_rows, rows_of_tables(tables@)),
            income_sale_types(),
        ),
        forall|row: Row| #[trigger]
            sales_with_incomes(with_status_rows, rows_of_tables(tables@)).count(row) > 0
                ==> row.len() == 14,
{
    let ghost all_tables = rows_of_tables(tables@);
    let types = list_status_sale_types();

    // The demographics of the customer of each sale, if they have another marital status than
    // those of the sale: the join compares the keys, and the filter after it the two statuses.
    let columns = vec![0, 2];
    let table_types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(all_tables[11] == table_rows(tables[11].rows_by_row_group()));
        assert(read_columns(columns@) =~= status_columns());
        assert(pick_columns(tables[11].column_types(), columns@) =~= table_types@);
    }
    let demographics = scan_rows(dispatcher, &tables[11], columns);
    let ghost demographic_rows = project(all_tables[11], status_columns());
    let (keys, keys_of_table) = (vec![11], vec![0]);
    let (kept, kept_of_table) = (
        vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
        vec![0, 1],
    );
    let pair_types = list_joined_types(&types, &kept, &table_types, &kept_of_table);
    let ghost is_of_customer = equal_columns(seq![11usize], 17, seq![0usize]);
    let ghost has_other = seq![compare_columns(16, CompareType::NotEqual, 18)];
    proof {
        assert(keys@ =~= seq![11usize] && keys_of_table@ =~= seq![0usize]);
        assert(joined_columns(kept@, 17, kept_of_table@) =~= all_columns(19));
        picked_types_have_no_variant(types@, kept@);
    }
    let pairs = join_keeping_first(
        with_status,
        demographics,
        (&types, &table_types),
        (keys, keys_of_table),
        (kept, kept_of_table),
    );
    let conditions = vec![compare(column(16), CompareType::NotEqual, column(18))];
    assert(expression_views(conditions@) =~= has_other);
    let others = keep_rows(pairs, conditions, &pair_types);
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 13, 14, 15, 17, 18];
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
    ];
    proof {
        assert(read_columns(columns@) =~= sale_and_other_status());
        assert(pick_columns(pair_types@, columns@) =~= types@);
        assert(is_of_customer + has_other =~= has_other_status());
        projected_rows_have_all_columns(all_tables[11], status_columns());
        other_conditions_can_be_checked_later(
            with_status_rows,
            demographic_rows,
            19,
            is_of_customer,
            has_other,
            sale_and_other_status(),
        );
    }
    let with_statuses = pick_columns_of(others, columns, Ghost(pair_types@));
    let ghost with_statuses_rows = sales_with_other_status(with_status_rows, all_tables[11]);
    assert(sends_exactly(with_statuses, with_statuses_rows, types@));
    assert(!types@.contains(Type::Variant));

    // Each sale with the key of its promotion.
    // The table is small, so the join keeps it in memory.
    let columns = vec![0];
    let table_types = vec![Type::Int32];
    let (kept, kept_of_table) = (vec![0, 1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14], vec![0]);
    proof {
        assert(all_tables[12] == table_rows(tables[12].rows_by_row_group()));
        assert(columns@ =~= seq![0usize]);
        assert(kept@ =~= seq![0usize, 1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14]);
        assert(kept_of_table@ =~= seq![0usize]);
        assert(pick_columns(tables[12].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_promotion, types) = join_with_table(
        dispatcher,
        (with_statuses, &types),
        (&tables[12], columns, &table_types),
        (2, 0),
        (kept, kept_of_table),
        false,
        Ghost(with_statuses_rows),
    );
    let ghost with_promotion_rows = joined_with_table(
        with_statuses_rows,
        all_tables[12],
        seq![0usize],
        (2, 0),
        17,
        (seq![0usize, 1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14], seq![0usize]),
    );
    assert(types@ =~= seq![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]);

    // Each sale with the income band in the household demographics of the sale.
    // The table is small, so the join keeps it in memory.
    let columns = vec![0, 1];
    let table_types = vec![Type::Int32, Type::Int32];
    let (kept, kept_of_table) = (vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], vec![1]);
    proof {
        assert(all_tables[13] == table_rows(tables[13].rows_by_row_group()));
        assert(columns@ =~= seq![0usize, 1]);
        assert(kept@ =~= seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]);
        assert(kept_of_table@ =~= seq![1usize]);
        assert(pick_columns(tables[13].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_income, types) = join_with_table(
        dispatcher,
        (with_promotion, &types),
        (&tables[13], columns, &table_types),
        (0, 0),
        (kept, kept_of_table),
        false,
        Ghost(with_promotion_rows),
    );
    let ghost with_income_rows = joined_with_table(
        with_promotion_rows,
        all_tables[13],
        seq![0usize, 1],
        (0, 0),
        15,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], seq![1usize]),
    );
    assert(types@ =~= seq![
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]);

    // Each sale with the income band in the household demographics of its customer.
    // The table is small, so the join keeps it in memory.
    let columns = vec![0, 1];
    let table_types = vec![Type::Int32, Type::Int32];
    let (kept, kept_of_table) = (vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13], vec![1]);
    proof {
        assert(all_tables[14] == table_rows(tables[14].rows_by_row_group()));
        assert(columns@ =~= seq![0usize, 1]);
        assert(kept@ =~= seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13]);
        assert(kept_of_table@ =~= seq![1usize]);
        assert(pick_columns(tables[14].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_incomes, types) = join_with_table(
        dispatcher,
        (with_income, &types),
        (&tables[14], columns, &table_types),
        (9, 0),
        (kept, kept_of_table),
        false,
        Ghost(with_income_rows),
    );
    let ghost with_incomes_rows = joined_with_table(
        with_income_rows,
        all_tables[14],
        seq![0usize, 1],
        (9, 0),
        14,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13], seq![1usize]),
    );
    assert(types@ =~= seq![
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]);
    proof {
        joined_rows_have_kept_columns(
            with_income_rows,
            all_tables[14],
            seq![0usize, 1],
            (9, 0),
            14,
            (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13], seq![1usize]),
        );
        assert(types@ =~= income_sale_types());
    }
    with_incomes
}

/// Each of these sales with the address of the sale and the address of its customer, if both
/// have an income band.
fn join_addresses_and_bands(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    with_incomes: RecordBatchOperatorSpec,
    Ghost(with_incomes_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        tables.len() == 19,
        accepts_table_types(15, tables[15].column_types()),
        accepts_table_types(16, tables[16].column_types()),
        accepts_table_types(17, tables[17].column_types()),
        accepts_table_types(18, tables[18].column_types()),
        with_incomes.worker_count() == worker_count(*dispatcher),
        sends_exactly(with_incomes, with_incomes_rows, income_sale_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            detailed_sales(with_incomes_rows, rows_of_tables(tables@)),
            detailed_sale_types(),
        ),
        forall|row: Row| #[trigger]
            detailed_sales(with_incomes_rows, rows_of_tables(tables@)).count(row) > 0
                ==> row.len() == 19,
{
    let ghost all_tables = rows_of_tables(tables@);
    let types = list_income_sale_types();

    // Each sale with the address of the sale.
    // The table is large, so the join keeps the sales in memory.
    let columns = vec![0, 2, 3, 6, 9];
    let table_types = vec![Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8];
    let (kept, kept_of_table) = (vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], vec![1, 2, 3, 4]);
    proof {
        assert(all_tables[15] == table_rows(tables[15].rows_by_row_group()));
        assert(columns@ =~= seq![0usize, 2, 3, 6, 9]);
        assert(kept@ =~= seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]);
        assert(kept_of_table@ =~= seq![1usize, 2, 3, 4]);
        assert(pick_columns(tables[15].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_address, types) = join_with_table(
        dispatcher,
        (with_incomes, &types),
        (&tables[15], columns, &table_types),
        (0, 0),
        (kept, kept_of_table),
        true,
        Ghost(with_incomes_rows),
    );
    let ghost with_address_rows = joined_with_table(
        with_incomes_rows,
        all_tables[15],
        seq![0usize, 2, 3, 6, 9],
        (0, 0),
        14,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], seq![1usize, 2, 3, 4]),
    );
    assert(types@ =~= seq![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ]);

    // Each sale with the address of its customer.
    // The table is large, so the join keeps the sales in memory.
    let columns = vec![0, 2, 3, 6, 9];
    let table_types = vec![Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8];
    let (kept, kept_of_table) = (
        vec![0, 1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16],
        vec![1, 2, 3, 4],
    );
    proof {
        assert(all_tables[16] == table_rows(tables[16].rows_by_row_group()));
        assert(columns@ =~= seq![0usize, 2, 3, 6, 9]);
        assert(kept@ =~= seq![0usize, 1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16]);
        assert(kept_of_table@ =~= seq![1usize, 2, 3, 4]);
        assert(pick_columns(tables[16].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_addresses, types) = join_with_table(
        dispatcher,
        (with_address, &types),
        (&tables[16], columns, &table_types),
        (8, 0),
        (kept, kept_of_table),
        true,
        Ghost(with_address_rows),
    );
    let ghost with_addresses_rows = joined_with_table(
        with_address_rows,
        all_tables[16],
        seq![0usize, 2, 3, 6, 9],
        (8, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16], seq![1usize, 2, 3, 4]),
    );
    assert(types@ =~= seq![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ]);

    // Each sale with the income band of the sale.
    // The table is small, so the join keeps it in memory.
    let columns = vec![0];
    let table_types = vec![Type::Int32];
    let (kept, kept_of_table) = (
        vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18, 19],
        vec![0],
    );
    proof {
        assert(all_tables[17] == table_rows(tables[17].rows_by_row_group()));
        assert(columns@ =~= seq![0usize]);
        assert(kept@ =~= seq![
            0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18, 19,
        ]);
        assert(kept_of_table@ =~= seq![0usize]);
        assert(pick_columns(tables[17].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_band, types) = join_with_table(
        dispatcher,
        (with_addresses, &types),
        (&tables[17], columns, &table_types),
        (10, 0),
        (kept, kept_of_table),
        false,
        Ghost(with_addresses_rows),
    );
    let ghost with_band_rows = joined_with_table(
        with_addresses_rows,
        all_tables[17],
        seq![0usize],
        (10, 0),
        20,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18, 19], seq![0usize]),
    );
    assert(types@ =~= seq![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
    ]);

    // Each sale with the income band of its customer.
    // The table is small, so the join keeps it in memory.
    let columns = vec![0];
    let table_types = vec![Type::Int32];
    let (kept, kept_of_table) = (
        vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18],
        vec![0],
    );
    proof {
        assert(all_tables[18] == table_rows(tables[18].rows_by_row_group()));
        assert(columns@ =~= seq![0usize]);
        assert(kept@ =~= seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18]);
        assert(kept_of_table@ =~= seq![0usize]);
        assert(pick_columns(tables[18].column_types(), columns@) =~= table_types@);
        assert(!table_types@.contains(Type::Variant));
    }
    let (with_bands, types) = join_with_table(
        dispatcher,
        (with_band, &types),
        (&tables[18], columns, &table_types),
        (10, 0),
        (kept, kept_of_table),
        false,
        Ghost(with_band_rows),
    );
    let ghost with_bands_rows = joined_with_table(
        with_band_rows,
        all_tables[18],
        seq![0usize],
        (10, 0),
        20,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18], seq![0usize]),
    );
    assert(types@ =~= seq![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
    ]);
    proof {
        joined_rows_have_kept_columns(
            with_band_rows,
            all_tables[18],
            seq![0usize],
            (10, 0),
            20,
            (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18], seq![0usize]),
        );
        assert(types@ =~= detailed_sale_types());
    }
    with_bands
}

/// The groups of the sales of the two years, with the count and the sums of each.
fn group_sales(
    detailed: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(detailed_rows): Ghost<Rows>,
) -> (yearly: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(detailed, detailed_rows, detailed_sale_types()),
    ensures
        yearly.worker_count() == detailed.worker_count(),
        sends_exactly(yearly, yearly_sales(detailed_rows, constants.rows()[0]), yearly_types()),
{
    let ghost given = constants.rows()[0];
    let types = list_detailed_sale_types();
    let keys = vec![3, 4, 6, 7, 10, 11, 12, 13, 14, 15, 16, 17, 5, 8, 9];
    let functions = vec![
        GroupFunction::CountStar,
        GroupFunction::Sum(0),
        GroupFunction::Sum(1),
        GroupFunction::Sum(2),
    ];
    let grouped_types = vec![
        Type::Utf8,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int64,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(read_columns(keys@) =~= sale_group());
        assert(group_functions(functions@, types@) =~= count_and_sums());
        assert(group_types(types@, keys@, functions@) =~= grouped_types@);
    }
    let groups = group_rows(detailed, keys, functions, &types);
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 15, 16, 17, 18];
    let yearly_types = list_yearly_types();
    proof {
        assert(read_columns(columns@) =~= group_and_sums());
        assert(pick_columns(grouped_types@, columns@) =~= yearly_types@);
    }
    let all_groups = pick_columns_of(groups, columns, Ghost(grouped_types@));
    assert(sends_exactly(all_groups, groups_of_sales(detailed_rows), yearly_types@));

    let conditions = list_year_conditions(constants, 12);
    let of_years = keep_rows(all_groups, conditions, &yearly_types);
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
    let ghost every_column = columns@;
    proof {
        assert(read_columns(every_column) =~= all_group_columns());
        assert(pick_columns(yearly_types@, every_column) =~= yearly_types@);
    }
    let once = pick_columns_of(of_years, columns, Ghost(yearly_types@));
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
    assert(columns@ =~= every_column);
    pick_columns_of(once, columns, Ghost(yearly_types@))
}

/// The groups of the first year, each with the groups of the next year of the same item and
/// the same store that have at most as many sales. `first` and `next` both send the groups of
/// the two years.
fn join_both_years(
    first: RecordBatchOperatorSpec,
    next: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(yearly_rows): Ghost<Rows>,
) -> (sold_again: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        first.worker_count() == next.worker_count(),
        sends_exactly(first, yearly_rows, yearly_types()),
        sends_exactly(next, yearly_rows, yearly_types()),
        forall|row: Row| #[trigger] yearly_rows.count(row) > 0 ==> row.len() == 17,
    ensures
        sold_again.worker_count() == first.worker_count(),
        sends_exactly(
            sold_again,
            groups_sold_again(yearly_rows, constants.rows()[0]),
            answer_types(),
        ),
{
    let ghost given = constants.rows()[0];
    let yearly_types = list_yearly_types();
    let conditions = vec![compare(column(12), CompareType::Equal, read_number(constants, 7))];
    assert(expression_views(conditions@) =~= is_of_first_year(given));
    let of_first_year = keep_rows(first, conditions, &yearly_types);
    let ghost first_rows = filter(yearly_rows, is_of_first_year(given));

    let conditions = vec![compare(column(12), CompareType::Equal, add_numbers(constants, 7, 12))];
    assert(expression_views(conditions@) =~= is_of_next_year(given));
    let all_of_next_year = keep_rows(next, conditions, &yearly_types);
    let columns = vec![1, 2, 3, 12, 13, 14, 15, 16];
    let next_types = list_next_year_types();
    proof {
        assert(read_columns(columns@) =~= store_item_and_sums());
        assert(pick_columns(yearly_types@, columns@) =~= next_types@);
    }
    let of_next_year = pick_columns_of(all_of_next_year, columns, Ghost(yearly_types@));
    let ghost next_rows = project(
        filter(yearly_rows, is_of_next_year(given)),
        store_item_and_sums(),
    );

    // The join compares the item and the store, and the filter after it the two counts.
    let (keys, keys_of_next) = (vec![1, 2, 3], vec![0, 1, 2]);
    let (kept, kept_of_next) = (
        vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
        vec![0, 1, 2, 3, 4, 5, 6, 7],
    );
    let pair_types = list_joined_types(&yearly_types, &kept, &next_types, &kept_of_next);
    let ghost is_same = equal_columns(seq![1usize, 2, 3], 17, seq![0usize, 1, 2]);
    let ghost has_fewer = seq![compare_columns(13, CompareType::GreaterEqual, 21)];
    proof {
        assert(keys@ =~= seq![1usize, 2, 3] && keys_of_next@ =~= seq![0usize, 1, 2]);
        assert(joined_columns(kept@, 17, kept_of_next@) =~= all_columns(25));
        picked_types_have_no_variant(next_types@, kept_of_next@);
    }
    let pairs = join_on_equal_columns(
        of_first_year,
        of_next_year,
        (&yearly_types, &next_types),
        (keys, keys_of_next),
        (kept, kept_of_next),
    );
    let conditions = vec![compare(column(13), CompareType::GreaterEqual, column(21))];
    assert(expression_views(conditions@) =~= has_fewer);
    let with_fewer = keep_rows(pairs, conditions, &pair_types);
    let columns = vec![0, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 20, 21, 22, 23, 24];
    let both_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int64,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int32,
        Type::Int64,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(read_columns(columns@) =~= both_years());
        assert(pick_columns(pair_types@, columns@) =~= both_types@);
        assert(is_same + has_fewer =~= is_sold_again());
        projected_rows_have_all_columns(
            filter(yearly_rows, is_of_next_year(given)),
            store_item_and_sums(),
        );
        other_conditions_can_be_checked_later(
            first_rows,
            next_rows,
            25,
            is_same,
            has_fewer,
            both_years(),
        );
    }
    let of_both_years = pick_columns_of(with_fewer, columns, Ghost(pair_types@));
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 18, 19, 20, 16, 17];
    proof {
        assert(read_columns(columns@) =~= answer_columns());
        assert(pick_columns(both_types@, columns@) =~= answer_types());
    }
    pick_columns_of(of_both_years, columns, Ghost(both_types@))
}

/// The followed items, and each of them with the tickets of its returns, have the keys of
/// wanted items, as the types of the tables say.
proof fn items_of_tables_have_wanted_keys(
    tables: Seq<Arc<ParquetTable>>,
    given: Row,
    function: PivotFunction,
)
    requires
        tables.len() == 19,
        accepts_table_types(1, tables[1].column_types()),
        accepts_table_types(2, tables[2].column_types()),
        accepts_table_types(3, tables[3].column_types()),
    ensures
        ({
            let all_tables = rows_of_tables(tables);
            let wanted = wanted_items(all_tables[1], given);
            let followed = followed_items(
                wanted,
                catalog_items(
                    project(all_tables[2], catalog_return_columns()),
                    project(all_tables[3], catalog_sale_columns()),
                    function,
                ),
            );
            let returned = returned_items(followed, project(all_tables[4], store_return_columns()));
            &&& has_values_of_keys(followed, 1, wanted, 0)
            &&& has_values_of_keys(returned, 1, wanted, 0)
            &&& forall|row: Row| #[trigger] followed.count(row) > 0 ==> row.len() == 2
            &&& forall|row: Row| #[trigger] returned.count(row) > 0 ==> row.len() == 3
        }),
{
    let all_tables = rows_of_tables(tables);
    assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    assert(all_tables[3] == table_rows(tables[3].rows_by_row_group()));
    let read_of_items = seq![0usize, 17, 5, 21];
    let read_of_sales = seq![15usize, 17, 25];
    assert(read_columns(read_of_items) =~= item_columns());
    assert(read_columns(read_of_sales) =~= catalog_sale_columns());
    scanned_column_has_numbers(&tables[1], read_of_items, 0);
    scanned_column_has_numbers(&tables[3], read_of_sales, 0);
    selected_rows_have_numbers(
        project(all_tables[1], item_columns()),
        is_wanted_item(given),
        key_and_name(),
        0,
        0,
    );
    projected_rows_have_all_columns(
        filter(project(all_tables[1], item_columns()), is_wanted_item(given)),
        key_and_name(),
    );
    projected_rows_have_all_columns(all_tables[2], catalog_return_columns());
    projected_rows_have_all_columns(all_tables[3], catalog_sale_columns());
    items_of_plan_have_wanted_keys(
        wanted_items(all_tables[1], given),
        project(all_tables[2], catalog_return_columns()),
        project(all_tables[3], catalog_sale_columns()),
        project(all_tables[4], store_return_columns()),
        function,
    );
}

/// The sales of the followed items that were returned, with all that they are grouped by, from
/// the store sales of the two years.
fn find_detailed_sales(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    function: &PivotFunction,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 19,
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
        function.argument_types() == seq![Type::Decimal { precision: 38, scale: 2 }],
        function.result_type() == (Type::Decimal { precision: 38, scale: 2 }),
    ensures
        result matches Ok(detailed) ==> {
            &&& detailed.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                detailed,
                detailed_sales_of_two_years(
                    rows_of_tables(tables@),
                    constants.rows()[0],
                    *function,
                ),
                detailed_sale_types(),
            )
        },
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let followed = find_followed_items(dispatcher, constants, tables, function)?;
    let ghost followed_rows = followed_items(
        wanted_items(all_tables[1], given),
        catalog_items(
            project(all_tables[2], catalog_return_columns()),
            project(all_tables[3], catalog_sale_columns()),
            *function,
        ),
    );
    proof {
        items_of_tables_have_wanted_keys(tables@, given, *function);
    }
    let returned = find_returned_items(
        dispatcher,
        constants,
        tables,
        followed,
        Ghost(followed_rows),
    )?;
    let ghost returned_rows = returned_items_of_tables(all_tables, given, *function);
    proof {
        projected_rows_have_all_columns(
            filter(
                product(followed_rows, project(all_tables[4], store_return_columns())),
                is_return_of_item(),
            ),
            item_and_ticket(),
        );
    }
    let sales = find_returned_sales(dispatcher, constants, tables, returned, Ghost(returned_rows))?;
    let ghost sale_rows = returned_sales(
        sales_of_days(
            project(all_tables[0], store_sale_columns()),
            wanted_items(all_tables[1], given),
            days_of_either_year(all_tables[5], given),
        ),
        returned_rows,
    );
    let with_customers = join_stores_and_customers(dispatcher, tables, sales, Ghost(sale_rows));
    let ghost with_customers_rows = sales_with_customers(sale_rows, all_tables);
    let with_status = join_first_years_and_status(
        dispatcher,
        tables,
        with_customers,
        Ghost(with_customers_rows),
    );
    let ghost with_status_rows = sales_with_status(with_customers_rows, all_tables);
    let with_incomes = join_other_status_and_incomes(
        dispatcher,
        tables,
        with_status,
        Ghost(with_status_rows),
    );
    let ghost with_incomes_rows = sales_with_incomes(with_status_rows, all_tables);
    Ok(join_addresses_and_bands(dispatcher, tables, with_incomes, Ghost(with_incomes_rows)))
}

/// The chain that returns the answers of the plan, from the groups of the two years.
fn return_groups_sold_again(
    yearly: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(yearly_rows): Ghost<Rows>,
) -> (answer: BoxedChain<RecordBatch>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(yearly, yearly_rows, yearly_types()),
        forall|row: Row| #[trigger] yearly_rows.count(row) > 0 ==> row.len() == 17,
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                answers_in_order(yearly_rows, constants.rows()[0]),
            ),
{
    let ghost given = constants.rows()[0];
    // The groups have two readers: the first year, and the year after it.
    let (mut readers, shared_groups) = share_rows(yearly, 2);
    let ghost both_readers = readers@;
    let next = readers.pop().unwrap();
    let first = readers.pop().unwrap();
    assert(next == both_readers[1] && first == both_readers[0]);
    assert(sends_exactly(first, yearly_rows, yearly_types()));
    assert(sends_exactly(next, yearly_rows, yearly_types()));
    let sold_again = join_both_years(first, next, constants, Ghost(yearly_rows));
    let ghost answer_rows = groups_sold_again(yearly_rows, given);

    let order = vec![
        OrderBy::new(0, false, false),
        OrderBy::new(1, false, false),
        OrderBy::new(20, false, false),
        OrderBy::new(13, false, false),
        OrderBy::new(16, false, false),
    ];
    let answer_types = list_answer_types();
    assert(sort_keys(order@) =~= answer_order());
    let sorted = sort_rows(sold_again, order, Ghost(answer_types@));
    assert(sends_in_order(sorted, sort(answer_rows, answer_order()), answer_types@));
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20];
    proof {
        assert(read_columns(columns@) =~= all_answer_columns());
        assert(pick_columns(answer_types@, columns@) =~= answer_types@);
    }
    let in_order = pick_columns_of(sorted, columns, Ghost(answer_types@));
    let ghost answers = answers_in_order(yearly_rows, given);
    assert(sends_in_order(in_order, answers, answer_types@));
    // The whole plan runs with the groups that its two readers take their rows from.
    let whole = run_with_source(shared_groups, in_order);
    return_in_order(whole, Ghost(answers), Ghost(answer_types@))
}


/// The chain of the plan, or an error if a constant of the query cannot be read.
fn create_plan(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
) -> (result: Result<BoxedChain<RecordBatch>, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        tables.len() == 19,
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
    ensures
        result matches Ok(answer) ==> forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                answers_in_order(
                    yearly_sales_of_tables(
                        rows_of_tables(tables@),
                        constants.rows()[0],
                        functions[0],
                    ),
                    constants.rows()[0],
                ),
            ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    assert(functions[0].argument_types() =~= seq![Type::Decimal { precision: 38, scale: 2 }]);
    let detailed = find_detailed_sales(dispatcher, constants, tables, &functions[0])?;
    let ghost detailed_rows = detailed_sales_of_two_years(all_tables, given, functions[0]);
    let yearly = group_sales(detailed, constants, Ghost(detailed_rows));
    let ghost yearly_rows = yearly_sales(detailed_rows, given);
    proof {
        // The groups of the two years are those of the plan, which reads the sales of all years.
        items_of_tables_have_wanted_keys(tables@, given, functions[0]);
        sales_of_two_years_are_enough(all_tables, given, functions[0]);
        projected_rows_have_all_columns(
            project(
                filter(groups_of_sales(detailed_rows), is_of_either_year(given)),
                all_group_columns(),
            ),
            all_group_columns(),
        );
    }

    Ok(return_groups_sold_again(yearly, constants, Ghost(yearly_rows)))
}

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
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len()
                && 0 <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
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
    proof {
        plan_is_its_parts(rows_of_tables(tables@), constants.rows()[0], functions@);
    }
    match create_plan(dispatcher, constants, tables, functions) {
        Ok(answer) => answer,
        Err(_) => fail_plan(dispatcher, "a constant of the query cannot be read"),
    }
}

} // verus!
