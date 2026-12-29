//! The chain that runs in place of the plan.
//!
//! The plan joins the wanted items that are in stock with every sale, and then groups by columns
//! of the item alone, without a function. So the sales only say which of the items were sold
//! (`repeated_rows.rs`), and the chain does not read them all: it reads the item of the sales,
//! row group by row group, until it has seen every item in stock (`see_wanted_keys.rs`), and
//! keeps the items that it saw.
//!
//! In place of the plan's scan of the stock there is a scan that only sends the rows on a day
//! that is asked for and of a wanted item, which is all that the two joins keep.

mod kit_bound;
mod kit_call;
mod kit_compute;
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
mod repeated_rows;
mod see_wanted_keys;
mod seen_keys_chain;
mod semi_join_of_run;

use self::kit_call::{call_function, columns_and_call};
use self::kit_compute::compute_rows;
use self::kit_expression::{
    ExecExpression, and, arithmetic, cast, column, compare, constant, expression_views, or,
    read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::distinct_rows;
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_sides::join_keeping_first;
use self::kit_lost_rows::{
    filter_loses_no_other_rows, join_misses_no_row, join_with_lost_loses_no_other_rows,
    projection_loses_no_other_rows, sends_all_but,
};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{projection_of_projection, return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, int32_numbers};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_value::{read_count_constant, read_int32_constant};
use self::page_key_chains::{are_equal, is_equal_to_a_key, keys_in_column};
use self::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, select_rows_with_keys,
};
use self::plan_parts::{
    by_first_column, columns_and_first_of_other, columns_and_second_of_other, compares,
    day_of_text, days_between, first_column, first_sold_items, first_three_columns,
    first_two_columns, has_maker, has_price, has_quantity, highest_price, is_between_days,
    is_day_of_stock, is_item_in_stock, is_item_of_sale, is_wanted_item, item_day_and_quantity,
    item_of_sale, items_in_stock, items_in_stock_on_days, key_and_date, price_and_texts,
    price_key_and_texts, price_key_maker_and_texts, price_texts_and_sold_item,
    sold_items_in_stock, stock_with_quantity, texts_and_price, wanted_items,
};
use self::repeated_rows::{
    a_row_is_projected, grouped_join_is_grouped_semi_join, semi_join_reads_which_rows_match,
};
use self::see_wanted_keys::is_wanted_row;
use self::seen_keys_chain::{are_seen_keys, see_keys_in_column};
use self::semi_join_of_run::keep_rows_with_match_of_run;
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::facts::projected_rows::{
    all_columns_are_the_row, filters_after_other_calculations_agree, projected_row_has_a_source,
};
use sql_semantics::facts::table_rows::each_row_is_in_a_row_group;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or};
use sql_semantics::query::{is_an_answer, rows_of_tables, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, evaluate_group_key};
use sql_semantics::sql::expression::{
    CompareType, Expression, compare as compare_values, evaluate, evaluate_operands,
};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{product, semi_join};
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The column of a sale that has its item.
pub const ITEM_COLUMN_OF_SALES: usize = 15;

/// The plan is the first of the sold items in stock.
proof fn plan_is_first_sold_items(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == first_sold_items(tables, constants, functions),
{
}

/// The types of the price, key, name and description of an item.
pub open spec fn types_of_items() -> Seq<Type> {
    seq![Type::Decimal { precision: 7, scale: 2 }, Type::Int32, Type::Utf8, Type::Utf8]
}

/// The type of the key of a day.
pub open spec fn types_of_days() -> Seq<Type> {
    seq![Type::Int32]
}

/// The types of an item and the key of a day on which it is in stock.
pub open spec fn types_in_stock() -> Seq<Type> {
    seq![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
    ]
}

/// The types of the price, name and description of an item.
pub open spec fn types_of_sold() -> Seq<Type> {
    seq![Type::Decimal { precision: 7, scale: 2 }, Type::Utf8, Type::Utf8]
}

/// The items that are asked for: those of the four makers with a price that is asked for.
fn read_wanted_items(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (items: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        accepts_table_types(0, tables[0].column_types()),
    ensures
        items.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            items,
            wanted_items(rows_of_tables(tables@), constants.rows()[0]),
            types_of_items(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
    let lowest = read_int32_constant(constants, 0);
    let added = read_int32_constant(constants, 7);
    let first_maker = read_int32_constant(constants, 3);
    let second_maker = read_int32_constant(constants, 4);
    let third_maker = read_int32_constant(constants, 5);
    let fourth_maker = read_int32_constant(constants, 6);
    let columns = vec![5, 0, 13, 1, 4];
    let types = vec![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
    ];
    proof {
        assert(read_columns(columns@) =~= price_key_maker_and_texts());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types@);
    }
    let all_items = scan_rows(dispatcher, &tables[0], columns);

    let highest = arithmetic(
        constant(lowest),
        ArithmeticOperator::Add,
        constant(added),
        int32_numbers(),
    );
    assert(highest@ == highest_price(given));
    let prices = vec![
        compare(
            cast(column(0), ExecNumberType::Decimal { precision: 12, scale: 2 }),
            CompareType::GreaterEqual,
            cast(constant(lowest), ExecNumberType::Decimal { precision: 12, scale: 2 }),
        ),
        compare(
            cast(column(0), ExecNumberType::Decimal { precision: 12, scale: 2 }),
            CompareType::LessEqual,
            cast(highest, ExecNumberType::Decimal { precision: 12, scale: 2 }),
        ),
    ];
    assert(expression_views(prices@) =~= has_price(given));
    let makers = vec![
        compare(column(2), CompareType::Equal, constant(first_maker)),
        compare(column(2), CompareType::Equal, constant(second_maker)),
        compare(column(2), CompareType::Equal, constant(third_maker)),
        compare(column(2), CompareType::Equal, constant(fourth_maker)),
    ];
    assert(expression_views(makers@) =~= has_maker(given));
    let conditions = vec![and(prices), or(makers)];
    assert(expression_views(conditions@) =~= is_wanted_item(given));
    let kept_items = keep_rows(all_items, conditions, &types);
    let columns = vec![0, 1, 3, 4];
    proof {
        assert(read_columns(columns@) =~= price_key_and_texts());
        assert(pick_columns(types@, columns@) =~= types_of_items());
    }
    pick_columns_of(kept_items, columns, Ghost(types@))
}

/// The key and the date of a day, and the two texts that the query makes its first and its
/// last day of.
spec fn day_with_texts(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Constant(constants[1]),
        Expression::Constant(constants[2]),
    ]
}

/// The same, and the first day that is asked for.
spec fn day_with_first_day(constants: Row, functions: Seq<PivotFunction>) -> Seq<Expression> {
    day_with_texts(constants).push(day_of_text(functions[0], constants, 1))
}

/// The same, and the last day that is asked for.
spec fn day_with_both_days(constants: Row, functions: Seq<PivotFunction>) -> Seq<Expression> {
    day_with_first_day(constants, functions).push(day_of_text(functions[1], constants, 2))
}

/// Whether the date of a day is between the first and the last day in the columns after it.
spec fn is_between_columns() -> Seq<Expression> {
    seq![
        compares(1, CompareType::GreaterEqual, Expression::Column(4)),
        compares(1, CompareType::LessEqual, Expression::Column(5)),
    ]
}

/// The days that the chain keeps are those of the plan. The chain writes the two texts into
/// columns, calls the two functions on them, and compares the date with the two results. The
/// plan compares the date with the two calls.
proof fn kept_days_are_between(days: Rows, constants: Row, functions: Seq<PivotFunction>)
    requires
        forall|row: Row| #[trigger] days.count(row) > 0 ==> row.len() == 2,
    ensures
        project(
            project(
                filter(
                    project(
                        project(
                            project(days, day_with_texts(constants)),
                            columns_and_call(4, functions[0], seq![2usize]),
                        ),
                        columns_and_call(5, functions[1], seq![3usize]),
                    ),
                    is_between_columns(),
                ),
                first_two_columns(),
            ),
            first_column(),
        ) == project(filter(days, is_between_days(constants, functions)), first_column()),
{
    let with_texts = day_with_texts(constants);
    let first_call = columns_and_call(4, functions[0], seq![2usize]);
    let second_call = columns_and_call(5, functions[1], seq![3usize]);
    let with_first = day_with_first_day(constants, functions);
    let with_both = day_with_both_days(constants, functions);
    let between = is_between_days(constants, functions);
    reveal_with_fuel(evaluate, 3);
    assert forall|row: Row| #[trigger]
        evaluate_each(first_call, evaluate_each(with_texts, row)) == evaluate_each(
            with_first,
            row,
        ) by {
        let texts = evaluate_each(with_texts, row);
        assert(evaluate_operands(read_columns(seq![2usize]), texts) =~= seq![constants[1]]);
        assert(evaluate_operands(seq![Expression::Constant(constants[1])], row)
            =~= seq![constants[1]]);
        assert(evaluate_each(first_call, texts) =~= evaluate_each(with_first, row));
    }
    projection_of_projection(days, with_texts, first_call, with_first);
    assert forall|row: Row| #[trigger]
        evaluate_each(second_call, evaluate_each(with_first, row)) == evaluate_each(
            with_both,
            row,
        ) by {
        let first = evaluate_each(with_first, row);
        assert(evaluate_operands(read_columns(seq![3usize]), first) =~= seq![constants[2]]);
        assert(evaluate_operands(seq![Expression::Constant(constants[2])], row)
            =~= seq![constants[2]]);
        assert(evaluate_each(second_call, first) =~= evaluate_each(with_both, row));
    }
    projection_of_projection(days, with_first, second_call, with_both);
    assert forall|row: Row| #[trigger] days.count(row) > 0 implies {
        let both = evaluate_each(with_both, row);
        let read = evaluate_each(first_two_columns(), row);
        &&& passes_all(is_between_columns(), both) == passes_all(between, read)
        &&& evaluate_each(first_two_columns(), both) == read
    } by {
        let both = evaluate_each(with_both, row);
        let read = evaluate_each(first_two_columns(), row);
        assert(read =~= row);
        assert(evaluate_operands(seq![Expression::Constant(constants[1])], row)
            =~= seq![constants[1]]);
        assert(evaluate_operands(seq![Expression::Constant(constants[2])], row)
            =~= seq![constants[2]]);
        assert(evaluate(is_between_columns()[0], both) == evaluate(between[0], read));
        assert(evaluate(is_between_columns()[1], both) == evaluate(between[1], read));
        assert(evaluate_each(first_two_columns(), both) =~= read);
    }
    filters_after_other_calculations_agree(
        days,
        (with_both, is_between_columns(), first_two_columns()),
        (first_two_columns(), between),
    );
    assert forall|row: Row| #[trigger] days.count(row) > 0 implies evaluate_each(
        first_two_columns(),
        row,
    ) == row by {
        assert(evaluate_each(first_two_columns(), row) =~= row);
    }
    all_columns_are_the_row(days, first_two_columns());
}

/// The keys of the days between the two that are asked for. `first_text` and `last_text` are
/// the two texts of the query, which the functions make days of.
fn read_days_between(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
    first_text: ExecExpression,
    last_text: ExecExpression,
) -> (days: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_functions(functions@),
        tables.len() == table_count(),
        accepts_table_types(2, tables[2].column_types()),
        first_text@ == Expression::Constant(constants.rows()[0][1]),
        last_text@ == Expression::Constant(constants.rows()[0][2]),
    ensures
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            days,
            days_between(rows_of_tables(tables@), constants.rows()[0], functions@),
            types_of_days(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
    let columns = vec![0, 2];
    let types = vec![Type::Int32, Type::Date];
    proof {
        assert(read_columns(columns@) =~= key_and_date());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[2], columns);
    let ghost day_rows = project(all_tables[2], key_and_date());
    assert(sends_exactly(all_days, day_rows, types@));

    // The two texts as columns, and what the functions make of them as two more.
    let outputs = vec![column(0), column(1), first_text, last_text];
    assert(expression_views(outputs@) =~= day_with_texts(given));
    let text_types = vec![Type::Int32, Type::Date, Type::Utf8, Type::Utf8];
    let with_texts = compute_rows(all_days, outputs, &types, &text_types);
    let ghost text_rows = project(day_rows, day_with_texts(given));
    assert(sends_exactly(with_texts, text_rows, text_types@));
    let arguments = vec![2];
    proof {
        assert(arguments@ =~= seq![2usize]);
        assert(functions[0].argument_types() =~= pick_columns(text_types@, arguments@));
    }
    let with_first = call_function(with_texts, &functions[0], arguments, Ghost(text_types@));
    let first_types = vec![Type::Int32, Type::Date, Type::Utf8, Type::Utf8, Type::Date];
    assert(text_types@.push(functions[0].result_type()) =~= first_types@);
    let ghost first_rows = project(text_rows, columns_and_call(4, functions[0], seq![2usize]));
    assert(sends_exactly(with_first, first_rows, first_types@));
    let arguments = vec![3];
    proof {
        assert(arguments@ =~= seq![3usize]);
        assert(functions[1].argument_types() =~= pick_columns(first_types@, arguments@));
    }
    let with_both = call_function(with_first, &functions[1], arguments, Ghost(first_types@));
    let both_types = vec![
        Type::Int32,
        Type::Date,
        Type::Utf8,
        Type::Utf8,
        Type::Date,
        Type::Date,
    ];
    assert(first_types@.push(functions[1].result_type()) =~= both_types@);
    let ghost both_rows = project(first_rows, columns_and_call(5, functions[1], seq![3usize]));
    assert(sends_exactly(with_both, both_rows, both_types@));

    let conditions = vec![
        compare(column(1), CompareType::GreaterEqual, column(4)),
        compare(column(1), CompareType::LessEqual, column(5)),
    ];
    assert(expression_views(conditions@) =~= is_between_columns());
    let kept_days = keep_rows(with_both, conditions, &both_types);
    let ghost kept_rows = filter(both_rows, is_between_columns());
    assert(sends_exactly(kept_days, kept_rows, both_types@));
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= first_two_columns());
        assert(pick_columns(both_types@, columns@) =~= types@);
    }
    let dated = pick_columns_of(kept_days, columns, Ghost(both_types@));
    assert(sends_exactly(dated, project(kept_rows, first_two_columns()), types@));
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= first_column());
        assert(pick_columns(types@, columns@) =~= types_of_days());
    }
    let days = pick_columns_of(dated, columns, Ghost(types@));
    proof {
        assert forall|row: Row| #[trigger] day_rows.count(row) > 0 implies row.len() == 2 by {
            projected_row_has_a_source(all_tables[2], key_and_date(), row);
        }
        kept_days_are_between(day_rows, given, functions@);
    }
    days
}

/// The two chains whose keys the scan of the stock asks for: the days, and the wanted items.
spec fn key_rows_of_stock(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>) -> Seq<
    Rows,
> {
    seq![days_between(tables, constants, functions), wanted_items(tables, constants)]
}

/// Whether the scan of the stock can leave a row out: it is on none of the days, or of none
/// of the wanted items. The item is the first column of the row and the day the second.
spec fn is_left_out_of_stock(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>) -> spec_fn(
    Row,
) -> bool {
    has_key_of_no_row(
        key_rows_of_stock(tables, constants, functions),
        seq![0usize, 1usize],
        seq![1usize, 0usize],
    )
}

/// A row of the stock that the scan leaves out is still one that it leaves out when only its
/// first two columns are read.
proof fn two_columns_are_still_left_out(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    row: Row,
)
    requires
        is_left_out_of_stock(tables, constants, functions)(row),
    ensures
        is_left_out_of_stock(tables, constants, functions)(
            evaluate_each(first_two_columns(), row),
        ),
{
    let key_rows = key_rows_of_stock(tables, constants, functions);
    let read = evaluate_each(first_two_columns(), row);
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            row[seq![1usize, 0usize][f] as int],
            #[trigger] key_rows[f],
            seq![0usize, 1usize][f] as int,
        );
    assert(read[0] == row[0] && read[1] == row[1]);
    assert(0 <= f < key_rows.len() && !is_equal_to_a_key(
        read[seq![1usize, 0usize][f] as int],
        key_rows[f],
        seq![0usize, 1usize][f] as int,
    ));
}

/// A row of the stock that the scan leaves out, and that is of one of the wanted items, is on
/// none of the days: the row that the first join makes of it has a day that is equal to the key
/// of no day.
proof fn stock_left_out_is_on_no_day(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    item: Row,
    stock: Row,
)
    requires
        wanted_items(tables, constants).count(item) > 0,
        stock_with_quantity(tables, constants).count(stock) > 0,
        is_left_out_of_stock(tables, constants, functions)(stock),
        passes_all(is_item_in_stock(), item + stock),
    ensures
        !is_equal_to_a_key(
            evaluate_each(columns_and_second_of_other(), item + stock)[4],
            days_between(tables, constants, functions),
            0,
        ),
{
    let item_rows = wanted_items(tables, constants);
    let key_rows = key_rows_of_stock(tables, constants, functions);
    projected_row_has_a_source(
        filter(project(tables[0], price_key_maker_and_texts()), is_wanted_item(constants)),
        price_key_and_texts(),
        item,
    );
    projected_row_has_a_source(
        filter(project(tables[1], item_day_and_quantity()), has_quantity(constants)),
        first_two_columns(),
        stock,
    );
    assert(item.len() == 4 && stock.len() == 2);
    let pair = item + stock;
    reveal_with_fuel(evaluate, 2);
    assert(pair[1] == item[1] && pair[4] == stock[0] && pair[5] == stock[1]);
    assert(evaluate(is_item_in_stock()[0], pair) == Value::Boolean(true));
    assert(are_equal(item[1], stock[0]));
    equal_values_have_a_key(item_rows, 1, item, stock[0]);
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            stock[seq![1usize, 0usize][f] as int],
            #[trigger] key_rows[f],
            seq![0usize, 1usize][f] as int,
        );
    assert(f == 0);
    assert(evaluate_each(columns_and_second_of_other(), pair)[4] == stock[1]);
}

/// An item in stock whose day is equal to the key of no day is not joined with any day.
proof fn stock_on_no_day_is_not_joined(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    stocked: Row,
    day: Row,
)
    requires
        items_in_stock(tables, constants).count(stocked) > 0,
        days_between(tables, constants, functions).count(day) > 0,
        !is_equal_to_a_key(stocked[4], days_between(tables, constants, functions), 0),
    ensures
        !passes_all(is_day_of_stock(), stocked + day),
{
    let day_rows = days_between(tables, constants, functions);
    if passes_all(is_day_of_stock(), stocked + day) {
        projected_row_has_a_source(
            filter(
                product(wanted_items(tables, constants), stock_with_quantity(tables, constants)),
                is_item_in_stock(),
            ),
            columns_and_second_of_other(),
            stocked,
        );
        projected_row_has_a_source(
            filter(project(tables[2], key_and_date()), is_between_days(constants, functions)),
            first_column(),
            day,
        );
        assert(stocked.len() == 5 && day.len() == 1);
        let pair = stocked + day;
        reveal_with_fuel(evaluate, 2);
        assert(pair[4] == stocked[4] && pair[5] == day[0]);
        assert(evaluate(is_day_of_stock()[0], pair) == Value::Boolean(true));
        assert(are_equal(day[0], stocked[4]));
        equal_values_have_a_key(day_rows, 0, day, stocked[4]);
    }
}

/// The wanted items with each of the days on which they are in stock with the quantity that
/// the query asks for. `items` and `item_keys` both send the wanted items, and `days` and
/// `day_keys` the days: the scan of the stock takes its keys from one of each, and the joins
/// their rows from the other.
fn join_items_with_stock(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    Ghost(functions): Ghost<Seq<PivotFunction>>,
    (items, item_keys): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    (days, day_keys): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
) -> (on_days: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        accepts_table_types(1, tables[1].column_types()),
        items.worker_count() == worker_count(*dispatcher),
        item_keys.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        day_keys.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            items,
            wanted_items(rows_of_tables(tables@), constants.rows()[0]),
            types_of_items(),
        ),
        sends_exactly(
            item_keys,
            wanted_items(rows_of_tables(tables@), constants.rows()[0]),
            types_of_items(),
        ),
        sends_exactly(
            days,
            days_between(rows_of_tables(tables@), constants.rows()[0], functions),
            types_of_days(),
        ),
        sends_exactly(
            day_keys,
            days_between(rows_of_tables(tables@), constants.rows()[0], functions),
            types_of_days(),
        ),
    ensures
        on_days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            on_days,
            items_in_stock_on_days(rows_of_tables(tables@), constants.rows()[0], functions),
            types_in_stock(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    let ghost item_rows = wanted_items(all_tables, given);
    let ghost day_rows = days_between(all_tables, given, functions);
    let item_types = vec![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
    ];
    let day_types = vec![Type::Int32];
    assert(item_types@ =~= types_of_items());
    assert(day_types@ =~= types_of_days());

    // The stock. The days come first of the two filters: the stock is stored by its day, so in
    // most row groups no row is on one of the days, and there the items are not read at all.
    let columns = vec![1, 0, 3];
    let stock_types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= item_day_and_quantity());
        assert(pick_columns(tables[1].column_types(), columns@) =~= stock_types@);
    }
    let ghost key_rows = key_rows_of_stock(all_tables, given, functions);
    let ghost key_types = seq![day_types@, item_types@];
    let ghost key_chains = seq![day_keys, item_keys];
    let chains_with_keys = vec![day_keys, item_keys];
    let (key_columns, filter_columns) = (vec![0, 1], vec![1, 0]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 1usize]);
        assert(filter_columns@ =~= seq![1usize, 0usize]);
    }
    let stock = select_rows_with_keys(
        dispatcher,
        &tables[1],
        columns,
        &stock_types,
        chains_with_keys,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let ghost stock_rows = project(all_tables[1], item_day_and_quantity());
    let ghost is_left_out = is_left_out_of_stock(all_tables, given, functions);
    assert(sends_all_but(stock, stock_rows, is_left_out, stock_types@));

    // The rows with the quantity that the query asks for.
    let least = read_int32_constant(constants, 8);
    let most = read_int32_constant(constants, 9);
    let bounds = vec![
        compare(column(2), CompareType::GreaterEqual, constant(least)),
        compare(column(2), CompareType::LessEqual, constant(most)),
    ];
    assert(expression_views(bounds@) =~= seq![
        compares(2, CompareType::GreaterEqual, Expression::Constant(given[8])),
        compares(2, CompareType::LessEqual, Expression::Constant(given[9])),
    ]);
    let conditions = vec![and(bounds)];
    assert(expression_views(conditions@) =~= has_quantity(given));
    let with_quantity = keep_rows(stock, conditions, &stock_types);
    let ghost quantity_rows = filter(stock_rows, has_quantity(given));
    proof {
        filter_loses_no_other_rows(
            with_quantity,
            stock,
            stock_rows,
            has_quantity(given),
            is_left_out,
            stock_types@,
        );
    }
    let columns = vec![0, 1];
    let pair_types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= first_two_columns());
        assert(pick_columns(stock_types@, columns@) =~= pair_types@);
    }
    let item_days = pick_columns_of(with_quantity, columns, Ghost(stock_types@));
    let ghost pair_rows = stock_with_quantity(all_tables, given);
    proof {
        assert forall|row: Row|
            #![trigger quantity_rows.count(row)]
            quantity_rows.count(row) > 0 && is_left_out(row) implies is_left_out(
            evaluate_each(first_two_columns(), row),
        ) by {
            two_columns_are_still_left_out(all_tables, given, functions, row);
        }
        projection_loses_no_other_rows(
            item_days,
            with_quantity,
            quantity_rows,
            first_two_columns(),
            is_left_out,
            is_left_out,
            stock_types@,
            pair_types@,
        );
    }
    assert(sends_all_but(item_days, pair_rows, is_left_out, pair_types@));

    // The stock of the wanted items. The plan has the items first: they are the side that is
    // kept in memory.
    let (keys, keys_of_stock) = (vec![1], vec![0]);
    let (kept, kept_of_stock) = (vec![0, 1, 2, 3], vec![1]);
    let in_stock_types = vec![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 4, keys_of_stock@) =~= is_item_in_stock());
        assert(joined_columns(kept@, 4, kept_of_stock@) =~= columns_and_second_of_other());
        assert(pick_columns(item_types@, kept@) =~= item_types@);
        assert(pick_columns(item_types@, kept@) + pick_columns(pair_types@, kept_of_stock@)
            =~= in_stock_types@);
    }
    let in_stock = join_keeping_first(
        items,
        item_days,
        (&item_types, &pair_types),
        (keys, keys_of_stock),
        (kept, kept_of_stock),
    );
    let ghost in_stock_rows = items_in_stock(all_tables, given);
    let ghost is_on_no_day = |row: Row| !is_equal_to_a_key(row[4], day_rows, 0);
    proof {
        assert forall|item: Row, row: Row|
            #![trigger item_rows.count(item), pair_rows.count(row)]
            pair_rows.count(row) > 0 && is_left_out(row) && item_rows.count(item) > 0
                && passes_all(is_item_in_stock(), item + row) implies is_on_no_day(
            evaluate_each(columns_and_second_of_other(), item + row),
        ) by {
            stock_left_out_is_on_no_day(all_tables, given, functions, item, row);
        }
        join_with_lost_loses_no_other_rows(
            in_stock,
            (items, item_rows, item_types@),
            (item_days, pair_rows, is_left_out, pair_types@),
            is_item_in_stock(),
            columns_and_second_of_other(),
            is_on_no_day,
            in_stock_types@,
        );
    }
    assert(sends_all_but(in_stock, in_stock_rows, is_on_no_day, in_stock_types@));

    // The stock on the days that are asked for.
    let (keys, keys_of_days) = (vec![4], vec![0]);
    let (kept, kept_of_days) = (vec![0, 1, 2, 3], vec![0]);
    proof {
        assert(equal_columns(keys@, 5, keys_of_days@) =~= is_day_of_stock());
        assert(joined_columns(kept@, 5, kept_of_days@) =~= columns_and_first_of_other());
        assert(pick_columns(day_types@, kept_of_days@) =~= day_types@);
        assert(pick_columns(in_stock_types@, kept@) + pick_columns(day_types@, kept_of_days@)
            =~= types_in_stock());
    }
    let on_days = join_on_equal_columns(
        in_stock,
        days,
        (&in_stock_types, &day_types),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    proof {
        assert forall|stocked: Row, day: Row|
            #![trigger in_stock_rows.count(stocked), day_rows.count(day)]
            in_stock_rows.count(stocked) > 0 && is_on_no_day(stocked) && day_rows.count(day)
                > 0 implies !passes_all(is_day_of_stock(), stocked + day) by {
            stock_on_no_day_is_not_joined(all_tables, given, functions, stocked, day);
        }
        join_misses_no_row(
            on_days,
            (in_stock, in_stock_rows, is_on_no_day, in_stock_types@),
            (days, day_rows, day_types@),
            is_day_of_stock(),
            columns_and_first_of_other(),
            types_in_stock(),
        );
    }
    on_days
}

/// The keys of the items in stock: the second column of each row.
spec fn keys_of_items_in_stock(in_stock: Rows) -> Rows {
    project(in_stock, read_columns(seq![1usize]))
}

/// The items that were seen among the sales say which items in stock have a sale: a sale that
/// has the item of a row in stock has a wanted key, and the seen items are all the sales with a
/// wanted key.
proof fn seen_items_say_which_are_sold(in_stock: Rows, sales: Rows, seen: Rows)
    requires
        forall|row: Row| #[trigger] in_stock.count(row) > 0 ==> row.len() == 5,
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> accepts_row(3, sale),
        are_seen_keys(
            seen,
            keys_in_column(keys_of_items_in_stock(in_stock), 0),
            project(sales, item_of_sale()),
        ),
    ensures
        semi_join(in_stock, project(sales, item_of_sale()), is_item_of_sale()) == semi_join(
            in_stock,
            seen,
            is_item_of_sale(),
        ),
{
    let sold = project(sales, item_of_sale());
    let wanted = keys_of_items_in_stock(in_stock);
    let keys = keys_in_column(wanted, 0);
    assert forall|row: Row, other: Row|
        #![trigger in_stock.count(row), sold.count(other)]
        #![trigger in_stock.count(row), seen.count(other)]
        in_stock.count(row) > 0 && passes_all(is_item_of_sale(), row + other) implies (sold.count(
        other,
    ) > 0 <==> seen.count(other) > 0) by {
        if sold.count(other) > 0 {
            projected_row_has_a_source(sales, item_of_sale(), other);
            let sale = choose|sale: Row| #[trigger]
                sales.count(sale) > 0 && evaluate_each(item_of_sale(), sale) == other;
            assert(accepts_row(3, sale));
            assert(is_null_or::<i32>(sale, ITEM_COLUMN_OF_SALES as int));
            assert(other.len() == 1);
            assert(other[0] == sale[ITEM_COLUMN_OF_SALES as int]);
            let pair = row + other;
            reveal_with_fuel(evaluate, 2);
            assert(pair[1] == row[1] && pair[5] == other[0]);
            assert(evaluate(is_item_of_sale()[0], pair) == Value::Boolean(true));
            assert(compare_values(row[1], CompareType::Equal, other[0]) == Value::Boolean(true));
            assert(other[0] != Value::Null);
            let item = choose|item: i32| #[trigger] item.sql_value() == other[0];
            assert(other[0] == Value::Integer(item as int));
            let key_row = evaluate_each(read_columns(seq![1usize]), row);
            a_row_is_projected(in_stock, read_columns(seq![1usize]), row);
            assert(key_row[0] == row[1]);
            assert(wanted.count(key_row) > 0 && are_equal(key_row[0], other[0]));
            assert(is_equal_to_a_key(Value::Integer(item as int), wanted, 0));
            assert(keys(item as int));
            assert(is_wanted_row(keys, other));
        }
    }
    semi_join_reads_which_rows_match(in_stock, sold, seen, is_item_of_sale());
}

/// The price, name and description of the items in stock that have a sale, each as often as it
/// is in stock. `in_stock` and `in_stock_keys` both send the items in stock: the keys that are
/// looked for among the sales are those of one, and the rows that are kept those of the other.
fn keep_sold_items(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    in_stock: RecordBatchOperatorSpec,
    in_stock_keys: RecordBatchOperatorSpec,
    Ghost(in_stock_rows): Ghost<Rows>,
) -> (sold: RecordBatchOperatorSpec)
    requires
        tables.len() == table_count(),
        accepts_table_types(3, tables[3].column_types()),
        forall|row_group: int, row: int|
            0 <= row_group < tables[3].rows_by_row_group().len() && 0 <= row
                < tables[3].rows_by_row_group()[row_group].len() ==> accepts_row(
                3,
                #[trigger] tables[3].rows_by_row_group()[row_group][row],
            ),
        in_stock.worker_count() == worker_count(*dispatcher),
        in_stock_keys.worker_count() == worker_count(*dispatcher),
        sends_exactly(in_stock, in_stock_rows, types_in_stock()),
        sends_exactly(in_stock_keys, in_stock_rows, types_in_stock()),
        forall|row: Row| #[trigger] in_stock_rows.count(row) > 0 ==> row.len() == 5,
    ensures
        sold.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sold,
            project(
                semi_join(
                    in_stock_rows,
                    project(rows_of_tables(tables@)[3], item_of_sale()),
                    is_item_of_sale(),
                ),
                price_and_texts(),
            ),
            types_of_sold(),
        ),
{
    let ghost sales = table_rows(tables[3].rows_by_row_group());
    assert(rows_of_tables(tables@)[3] == sales);
    let ghost sold_items = project(sales, item_of_sale());
    let in_stock_types = vec![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
    ];
    assert(in_stock_types@ =~= types_in_stock());

    // The keys of the items in stock, and those of them that a sale has.
    let columns = vec![1];
    let key_types = vec![Type::Int32];
    proof {
        assert(columns@ =~= seq![1usize]);
        assert(pick_columns(in_stock_types@, columns@) =~= key_types@);
    }
    let wanted = pick_columns_of(in_stock_keys, columns, Ghost(in_stock_types@));
    let ghost wanted_rows = keys_of_items_in_stock(in_stock_rows);
    assert(key_types@ =~= seq![Type::Int32]);
    assert(sends_exactly(wanted, wanted_rows, seq![Type::Int32]));
    let ghost read = seq![ITEM_COLUMN_OF_SALES];
    let seen = see_keys_in_column(
        dispatcher,
        &tables[3],
        ITEM_COLUMN_OF_SALES,
        wanted,
        Ghost(wanted_rows),
    );

    // The items in stock whose key was seen.
    let ghost in_stock_chain = in_stock;
    let ghost seen_chain = seen;
    let (keys, keys_of_seen) = (vec![1], vec![0]);
    let output = vec![0, 2, 3];
    proof {
        assert(equal_columns(keys@, 5, keys_of_seen@) =~= is_item_of_sale());
        assert(read_columns(output@) =~= price_and_texts());
        assert(pick_columns(in_stock_types@, output@) =~= types_of_sold());
    }
    let sold = keep_rows_with_match_of_run(
        in_stock,
        seen,
        (&in_stock_types, &key_types),
        (keys, keys_of_seen),
        output,
    );
    proof {
        a_scan_is_a_projection(tables[3].rows_by_row_group(), read);
        assert(read_columns(read) =~= item_of_sale());
        each_row_is_in_a_row_group(
            tables[3].rows_by_row_group(),
            |row: Row| accepts_row(3, row),
        );
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sold.can_send(sent, true) implies rows_of_workers(sent) == project(
            semi_join(in_stock_rows, sold_items, is_item_of_sale()),
            price_and_texts(),
        ) by {
            let (in_stock_sent, seen_sent) = choose|
                in_stock_sent: Seq<Seq<RecordBatch>>,
                seen_sent: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] in_stock_chain.can_send(in_stock_sent, true)
                    &&& #[trigger] seen_chain.can_send(seen_sent, true)
                    &&& rows_of_workers(sent) == project(
                        semi_join(
                            rows_of_workers(in_stock_sent),
                            rows_of_workers(seen_sent),
                            is_item_of_sale(),
                        ),
                        price_and_texts(),
                    )
                };
            assert(rows_of_workers(in_stock_sent) == in_stock_rows);
            assert(rows_with_columns(tables[3].rows_by_row_group(), read) == sold_items);
            seen_items_say_which_are_sold(in_stock_rows, sales, rows_of_workers(seen_sent));
        }
    }
    sold
}

/// The name, description and price of a row that joins an item in stock with a sale are those
/// of the item, whichever sale it is.
proof fn group_keys_are_of_the_item(row: Row, other: Row)
    requires
        row.len() == 5,
    ensures
        evaluate_group_key(
            texts_and_price(),
            evaluate_each(price_texts_and_sold_item(), row + other),
        ) == evaluate_group_key(texts_and_price(), evaluate_each(price_and_texts(), row)),
{
    let pair = row + other;
    assert(pair[0] == row[0] && pair[2] == row[2] && pair[3] == row[3]);
    assert(evaluate_group_key(
        texts_and_price(),
        evaluate_each(price_texts_and_sold_item(), pair),
    ) =~= evaluate_group_key(texts_and_price(), evaluate_each(price_and_texts(), row)));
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
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    proof {
        plan_is_first_sold_items(all_tables, given, functions@);
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(3, tables[3].column_types()));
    }
    let row_count = read_count_constant(constants, 10);
    let offset = read_count_constant(constants, 11);
    let first_text = match read_constant(constants, 1, &Type::Utf8) {
        Ok(text) => text,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let last_text = match read_constant(constants, 2, &Type::Utf8) {
        Ok(text) => text,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };

    // The wanted items and the days that are asked for. Each is read once and has two readers:
    // one for its join, and one for the scan of the stock, which only sends the rows that have
    // a key of both.
    let ghost item_rows = wanted_items(all_tables, given);
    let ghost day_rows = days_between(all_tables, given, functions@);
    let all_items = read_wanted_items(dispatcher, constants, tables);
    let (mut item_readers, shared_items) = share_rows(all_items, 2);
    let ghost both_item_readers = item_readers@;
    let item_keys = item_readers.pop().unwrap();
    let items = item_readers.pop().unwrap();
    assert(item_keys == both_item_readers[1] && items == both_item_readers[0]);
    assert(sends_exactly(items, item_rows, types_of_items()));
    assert(sends_exactly(item_keys, item_rows, types_of_items()));
    let all_days = read_days_between(dispatcher, constants, tables, functions, first_text, last_text);
    let (mut day_readers, shared_days) = share_rows(all_days, 2);
    let ghost both_day_readers = day_readers@;
    let day_keys = day_readers.pop().unwrap();
    let days = day_readers.pop().unwrap();
    assert(day_keys == both_day_readers[1] && days == both_day_readers[0]);
    assert(sends_exactly(days, day_rows, types_of_days()));
    assert(sends_exactly(day_keys, day_rows, types_of_days()));

    // The items in stock on the days. They have two readers as well: the keys that are looked
    // for among the sales are those of one, and the rows that are kept those of the other.
    let all_in_stock = join_items_with_stock(
        dispatcher,
        constants,
        tables,
        Ghost(functions@),
        (items, item_keys),
        (days, day_keys),
    );
    let ghost in_stock_rows = items_in_stock_on_days(all_tables, given, functions@);
    let (mut stock_readers, shared_stock) = share_rows(all_in_stock, 2);
    let ghost both_stock_readers = stock_readers@;
    let in_stock_keys = stock_readers.pop().unwrap();
    let in_stock = stock_readers.pop().unwrap();
    assert(in_stock_keys == both_stock_readers[1] && in_stock == both_stock_readers[0]);
    assert(sends_exactly(in_stock, in_stock_rows, types_in_stock()));
    assert(sends_exactly(in_stock_keys, in_stock_rows, types_in_stock()));
    proof {
        assert forall|row: Row| #[trigger] in_stock_rows.count(row) > 0 implies row.len() == 5 by {
            projected_row_has_a_source(
                filter(
                    product(items_in_stock(all_tables, given), day_rows),
                    is_day_of_stock(),
                ),
                columns_and_first_of_other(),
                row,
            );
        }
    }

    // Those that have a sale, and each of them once.
    let sold = keep_sold_items(dispatcher, tables, in_stock, in_stock_keys, Ghost(in_stock_rows));
    let ghost sold_items = project(all_tables[3], item_of_sale());
    let ghost sold_rows = project(
        semi_join(in_stock_rows, sold_items, is_item_of_sale()),
        price_and_texts(),
    );
    assert(sends_exactly(sold, sold_rows, types_of_sold()));
    let keys = vec![1, 2, 0];
    let sold_types = vec![Type::Decimal { precision: 7, scale: 2 }, Type::Utf8, Type::Utf8];
    let ghost group_types = seq![Type::Utf8, Type::Utf8, Type::Decimal { precision: 7, scale: 2 }];
    proof {
        assert(sold_types@ =~= types_of_sold());
        assert(read_columns(keys@) =~= texts_and_price());
        assert(pick_columns(sold_types@, keys@) =~= group_types);
    }
    let groups = distinct_rows(sold, keys, &sold_types);
    let ghost no_functions = Seq::<AggregateFunction>::empty();
    let ghost joined_rows = project(
        filter(product(in_stock_rows, sold_items), is_item_of_sale()),
        price_texts_and_sold_item(),
    );
    proof {
        assert forall|row: Row, other: Row|
            #![trigger in_stock_rows.count(row), sold_items.count(other)]
            in_stock_rows.count(row) > 0 && sold_items.count(other) > 0 && passes_all(
                is_item_of_sale(),
                row + other,
            ) implies evaluate_group_key(
            texts_and_price(),
            evaluate_each(price_texts_and_sold_item(), row + other),
        ) == evaluate_group_key(texts_and_price(), evaluate_each(price_and_texts(), row)) by {
            group_keys_are_of_the_item(row, other);
        }
        grouped_join_is_grouped_semi_join(
            in_stock_rows,
            sold_items,
            is_item_of_sale(),
            price_texts_and_sold_item(),
            price_and_texts(),
            texts_and_price(),
        );
    }
    let ghost group_rows = aggregate(joined_rows, texts_and_price(), no_functions);
    assert(sends_exactly(groups, group_rows, group_types));
    let columns = vec![0, 1, 2];
    proof {
        assert(read_columns(columns@) =~= first_three_columns());
        assert(pick_columns(group_types, columns@) =~= group_types);
    }
    let named = pick_columns_of(groups, columns, Ghost(group_types));
    let ghost named_rows = sold_items_in_stock(all_tables, given, functions@);
    assert(sends_exactly(named, named_rows, group_types));

    // The first of them by their name.
    let order = vec![OrderBy::new(0, false, false)];
    assert(sort_keys(order@) =~= by_first_column());
    let sorted = sort_and_limit_rows(named, order, row_count, offset, Ghost(group_types));
    let ghost answers = limit(sort(named_rows, by_first_column()), given[10], given[11]);
    assert(sends_in_order(sorted, answers, group_types));
    // The whole plan runs with the items in stock, the days and the items that its readers
    // take their rows from.
    let with_stock = run_with_source(shared_stock, sorted);
    let with_days = run_with_source(shared_days, with_stock);
    let whole = run_with_source(shared_items, with_days);
    return_in_order(whole, Ghost(answers), Ghost(group_types))
}

} // verus!
