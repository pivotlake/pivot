//! The chain that runs in place of the plan. The answer is in the order of the names of the
//! stores, where a store without a name comes first. So the plan is first run for the stores
//! without a name alone, and the scan of the sales only decodes the sales of these stores. If
//! they have as many rows as the query returns, no other store is in the answer
//! (`first_stores.rs`). If they have fewer, the plan is run for all stores.
//!
//! `revenues_of_stores.rs` says what the plan returns for some of the stores. The plan reads
//! the sales and the dates twice, for the revenues and for their averages, but the months are
//! the same both times, so the chain reads them once.

mod column_values;
mod fallback_gate;
mod first_stores;
mod group_lost_rows;
mod kit_bound;
mod kit_compute;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_expression;
mod kit_fail;
mod kit_filter;
mod kit_group;
mod kit_group_keys;
mod kit_join;
mod kit_join_conditions;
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
mod kit_union;
mod kit_value;
mod lost_by_column;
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
mod revenues_of_stores;

use self::column_values::{all_are_wide, all_have, projected_are_wide, projected_have};
use self::fallback_gate::{
    count_of, count_rows, create_gate, gate_for, let_through_gate, rows_through_gate, with_mark,
};
use self::first_stores::{
    eight_columns, first_shown, has_no_name, rows_to_sort, sorted_rows_give_the_answer,
    stores_to_run_again, two_columns,
};
use self::kit_compute::compute_rows;
use self::kit_distinct_keys::scanned_numbers_are_numbers;
use self::kit_expression::{
    arithmetic, cast, column, compare, constant, expression_views, is_null, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_conditions::other_conditions_can_come_after;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{projection_of_projection, return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, int32_numbers};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::{ExecValue, read_count_constant};
use self::page_select_for_plan::select_rows_with_keys;
use self::plan_parts::{
    answer_columns, answers_of, are_equal, averages, by_store, by_store_and_item, date_columns,
    dates_in_months, first_column, in_months, is_item_of_revenue, is_low, is_sold_on_date,
    is_store_of_revenue, item_columns, item_revenue_and_store, item_with_revenue,
    low_revenues_of, low_revenues_of_plan, order_of_answer, revenue_sums, revenues,
    revenues_of_items, sale_columns, shown_columns, sold_columns, store_and_average,
    store_and_revenue, store_columns, store_with_revenue, sum_and_count, sum_of_prices,
};
use self::revenues_of_stores::{
    Read, has_values_of_tables, is_number_or_null, is_text_or_null, low_with_store,
    sales_of_stores, shown_of_low, shown_of_plan, shown_of_stores, sold_in_stores,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::facts::table_rows::each_row_is_in_a_row_group;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is what it makes of the low revenues.
proof fn plan_shows_the_low_revenues(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == answers_of(
            low_revenues_of_plan(tables, constants),
            tables,
            constants,
        ),
{
}

/// What the plan reads of the tables.
spec fn read_of(tables: Seq<Rows>, constants: Row) -> Read {
    Read {
        items: tables[0],
        sales: project(tables[2], sale_columns()),
        dates: dates_in_months(project(tables[3], date_columns()), constants[0], constants[1]),
        factor: constants[3],
    }
}

/// The key and the name of every store.
spec fn stores_of(tables: Seq<Rows>) -> Rows {
    project(tables[1], store_columns())
}

/// The types of a key and a name of a store.
spec fn store_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8]
}

/// The types of the columns that are read of an item.
spec fn item_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
    ]
}

/// The types of a sale with the key of its date: the store, the item, the price and the key.
spec fn sold_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32]
}

/// The types of a low revenue: its item, the revenue and its store.
spec fn low_types() -> Seq<Type> {
    seq![Type::Int32, Type::Decimal { precision: 38, scale: 2 }, Type::Int32]
}

/// The types of the rows to sort.
spec fn shown_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
    ]
}

/// What pivot knows about the rows of the tables is true for what is read of them.
proof fn tables_have_their_values(tables: &[Arc<ParquetTable>], constants: Row)
    requires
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
        has_values_of_tables(
            read_of(rows_of_tables(tables@), constants),
            stores_of(rows_of_tables(tables@)),
        ),
{
    let all_tables = rows_of_tables(tables@);
    assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
    assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
    assert(accepts_table_types(1, tables[1].column_types()));
    assert(accepts_table_types(2, tables[2].column_types()));

    // The names of the stores and the descriptions of the items.
    let item_groups = tables[0].rows_by_row_group();
    let has_description = |row: Row| 4 < row.len() && is_text_or_null()(row[4]);
    assert forall|row_group: int, i: int|
        0 <= row_group < item_groups.len() && 0 <= i
            < item_groups[row_group].len() implies has_description(
        #[trigger] item_groups[row_group][i],
    ) by {
        assert(accepts_row(0, tables[0].rows_by_row_group()[row_group][i]));
    }
    each_row_is_in_a_row_group(item_groups, has_description);
    assert(all_have(all_tables[0], 4, is_text_or_null()));
    projected_have(all_tables[0], item_columns(), 4, 1, is_text_or_null());
    let store_groups = tables[1].rows_by_row_group();
    let has_name = |row: Row| 5 < row.len() && is_text_or_null()(row[5]);
    assert forall|row_group: int, i: int|
        0 <= row_group < store_groups.len() && 0 <= i < store_groups[row_group].len() implies has_name(
        #[trigger] store_groups[row_group][i],
    ) by {
        assert(accepts_row(1, tables[1].rows_by_row_group()[row_group][i]));
    }
    each_row_is_in_a_row_group(store_groups, has_name);
    assert(all_have(all_tables[1], 5, is_text_or_null()));
    projected_have(all_tables[1], store_columns(), 5, 1, is_text_or_null());

    // The keys of the stores, and those in the sales.
    let store_positions = seq![0usize, 5usize];
    assert(read_columns(store_positions) =~= store_columns());
    let stores = stores_of(all_tables);
    assert forall|row: Row| #[trigger] stores.count(row) > 0 implies 0 <= 0 < row.len()
        && is_number_or_null()(row[0]) by {
        scanned_numbers_are_numbers(&*tables[1], store_positions, row);
        assert(tables[1].column_types()[store_positions[0] as int] == Type::Int32);
        assert(is_null_or::<i32>(row, 0));
    }
    let sale_positions = seq![0usize, 7usize, 2usize, 13usize];
    assert(read_columns(sale_positions) =~= sale_columns());
    let sales = project(all_tables[2], sale_columns());
    assert forall|row: Row| #[trigger] sales.count(row) > 0 implies row.len() == 4
        && is_number_or_null()(row[1]) && is_number_or_null()(row[2]) by {
        scanned_numbers_are_numbers(&*tables[2], sale_positions, row);
        assert(tables[2].column_types()[sale_positions[1] as int] == Type::Int32);
        assert(tables[2].column_types()[sale_positions[2] as int] == Type::Int32);
        assert(is_null_or::<i32>(row, 1));
        assert(is_null_or::<i32>(row, 2));
    }
    projected_are_wide(all_tables[1], store_columns());
    projected_are_wide(all_tables[2], sale_columns());
    projected_are_wide(
        filter(
            project(all_tables[3], date_columns()),
            in_months(constants[0], constants[1]),
        ),
        first_column(),
    );
}

/// The keys of the dates in the months.
fn find_dates(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    table: &Arc<ParquetTable>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        accepts_table_types(3, table.column_types()),
    ensures
        result matches Ok(dates) ==> {
            &&& dates.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                dates,
                dates_in_months(
                    project(table_rows(table.rows_by_row_group()), date_columns()),
                    constants.rows()[0][0],
                    constants.rows()[0][1],
                ),
                seq![Type::Int32],
            )
        },
{
    let columns = vec![0, 3];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= date_columns());
        assert(pick_columns(table.column_types(), columns@) =~= types@);
    }
    let all_dates = scan_rows(dispatcher, table, columns);
    let first_month = read_constant(constants, 0, &Type::Int32)?;
    let same_month = read_constant(constants, 0, &Type::Int32)?;
    let months_after = read_constant(constants, 1, &Type::Int32)?;
    let last_month = arithmetic(
        same_month,
        ArithmeticOperator::Add,
        months_after,
        int32_numbers(),
    );
    let conditions = vec![
        compare(column(1), CompareType::GreaterEqual, first_month),
        compare(column(1), CompareType::LessEqual, last_month),
    ];
    assert(expression_views(conditions@) =~= in_months(
        constants.rows()[0][0],
        constants.rows()[0][1],
    ));
    let kept = keep_rows(all_dates, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= first_column());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    Ok(pick_columns_of(kept, columns, Ghost(types@)))
}

/// The sales in one of the stores on one of the dates. The sales are stored by their date, so
/// the row groups of other dates are left out as a whole. The stores come first, because few
/// sales are in one of them.
fn find_sold(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    (stores, dates): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    Ghost(read): Ghost<Read>,
    Ghost(store_rows): Ghost<Rows>,
) -> (sold: RecordBatchOperatorSpec)
    requires
        accepts_table_types(2, table.column_types()),
        read.sales == project(table_rows(table.rows_by_row_group()), sale_columns()),
        stores.worker_count() == worker_count(*dispatcher),
        dates.worker_count() == worker_count(*dispatcher),
        sends_exactly(stores, store_rows, store_types()),
        sends_exactly(dates, read.dates, seq![Type::Int32]),
    ensures
        sold.worker_count() == worker_count(*dispatcher),
        sends_exactly(sold, sold_in_stores(read, store_rows), sold_types()),
{
    let (mut readers, shared_dates) = share_rows(dates, 2);
    let ghost both_readers = readers@;
    let dates_with_keys = readers.pop().unwrap();
    let dates_to_join = readers.pop().unwrap();
    assert(dates_with_keys == both_readers[1] && dates_to_join == both_readers[0]);
    let columns = vec![0, 7, 2, 13];
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    let date_types = vec![Type::Int32];
    let ghost key_rows = seq![store_rows, read.dates];
    let ghost key_types = seq![store_types(), seq![Type::Int32]];
    let ghost key_chains = seq![stores, dates_with_keys];
    let chains_with_keys = vec![stores, dates_with_keys];
    let (key_columns, filter_columns) = (vec![0, 0], vec![1, 0]);
    proof {
        assert(read_columns(columns@) =~= sale_columns());
        assert(pick_columns(table.column_types(), columns@) =~= types@);
        assert(date_types@ =~= seq![Type::Int32]);
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize]);
        assert(filter_columns@ =~= seq![1usize, 0usize]);
    }
    let sales = select_rows_with_keys(
        dispatcher,
        table,
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let ghost sale_rows = sales_of_stores(read, store_rows);
    assert(sends_exactly(sales, sale_rows, types@));
    let (keys, keys_of_dates) = (vec![0], vec![0]);
    let (kept, kept_of_dates) = (vec![1, 2, 3], vec![0]);
    proof {
        assert(equal_columns(keys@, 4, keys_of_dates@) =~= is_sold_on_date());
        assert(joined_columns(kept@, 4, kept_of_dates@) =~= sold_columns());
        assert(pick_columns(types@, kept@) + pick_columns(date_types@, kept_of_dates@)
            =~= sold_types());
    }
    let sold = join_on_equal_columns(
        sales,
        dates_to_join,
        (&types, &date_types),
        (keys, keys_of_dates),
        (kept, kept_of_dates),
    );
    run_with_source(shared_dates, sold)
}

/// The average of the revenues of each store.
fn compute_averages(
    revenue_chain: RecordBatchOperatorSpec,
    Ghost(sold_rows): Ghost<Rows>,
) -> (average_chain: RecordBatchOperatorSpec)
    requires
        sends_exactly(
            revenue_chain,
            revenues(sold_rows),
            seq![Type::Int32, Type::Int32, Type::Decimal { precision: 38, scale: 2 }],
        ),
    ensures
        average_chain.worker_count() == revenue_chain.worker_count(),
        sends_exactly(average_chain, averages(sold_rows), seq![Type::Int32, Type::Float64]),
{
    let types = vec![Type::Int32, Type::Int32, Type::Decimal { precision: 38, scale: 2 }];
    let columns = vec![0, 2];
    let of_store_types = vec![Type::Int32, Type::Decimal { precision: 38, scale: 2 }];
    proof {
        assert(types@ =~= seq![
            Type::Int32,
            Type::Int32,
            Type::Decimal { precision: 38, scale: 2 },
        ]);
        assert(read_columns(columns@) =~= store_and_revenue());
        assert(pick_columns(types@, columns@) =~= of_store_types@);
    }
    let of_stores = pick_columns_of(revenue_chain, columns, Ghost(types@));
    let keys = vec![0];
    let functions = vec![GroupFunction::Sum(1), GroupFunction::Count(1)];
    let sum_types = vec![
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int64,
    ];
    proof {
        assert(read_columns(keys@) =~= by_store());
        assert(group_functions(functions@, of_store_types@) =~= sum_and_count());
        assert(group_types(of_store_types@, keys@, functions@) =~= sum_types@);
    }
    let sums = group_rows(of_stores, keys, functions, &of_store_types);
    assert(sends_exactly(sums, revenue_sums(sold_rows), sum_types@));
    let outputs = vec![
        column(0),
        arithmetic(
            cast(column(1), ExecNumberType::Double),
            ArithmeticOperator::Divide,
            cast(column(2), ExecNumberType::Double),
            ExecNumberType::Double,
        ),
    ];
    let average_types = vec![Type::Int32, Type::Float64];
    proof {
        assert(expression_views(outputs@) =~= store_and_average());
        assert(average_types@ =~= seq![Type::Int32, Type::Float64]);
    }
    compute_rows(sums, outputs, &sum_types, &average_types)
}

/// What the join of the revenues with the averages keeps: the item, the revenue, the store of
/// the average and the average.
spec fn revenue_and_average() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// Whether the revenue is low, on the columns that the join keeps.
spec fn is_kept_revenue_low(factor: Value) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(1)),
                    target: sql_semantics::sql::number::NumberType::Double,
                },
            ),
            compare_type: CompareType::LessEqual,
            right: Box::new(
                Expression::Arithmetic {
                    left: Box::new(Expression::Constant(factor)),
                    operator: ArithmeticOperator::Multiply,
                    right: Box::new(Expression::Column(3)),
                    result: sql_semantics::sql::number::NumberType::Double,
                },
            ),
        },
    ]
}

spec fn first_three() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(2)]
}

/// The low revenues can be found in steps: the join, the comparison, and then the columns.
proof fn low_revenues_are_found_in_steps(revenue_rows: Rows, average_rows: Rows, factor: Value)
    ensures
        project(
            filter(
                project(
                    filter(product(revenue_rows, average_rows), seq![are_equal(0, 3)]),
                    revenue_and_average(),
                ),
                is_kept_revenue_low(factor),
            ),
            first_three(),
        ) == plan_parts::low_revenues(revenue_rows, average_rows, factor),
{
    let pairs = product(revenue_rows, average_rows);
    let equal = seq![are_equal(0, 3)];
    let others = is_kept_revenue_low(factor);
    let conditions = is_low(factor);
    assert forall|pair: Row| #[trigger]
        passes_all(conditions, pair) == (passes_all(equal, pair) && passes_all(
            others,
            evaluate_each(revenue_and_average(), pair),
        )) by {
        let kept = evaluate_each(revenue_and_average(), pair);
        assert(kept[1] == evaluate(revenue_and_average()[1], pair));
        assert(kept[3] == evaluate(revenue_and_average()[3], pair));
        assert(kept[1] == pair[2] && kept[3] == pair[4]);
        assert(conditions[0] == equal[0]);
        assert(evaluate(others[0], kept) == evaluate(conditions[1], pair)) by {
            reveal_with_fuel(evaluate, 4);
        }
        if passes_all(conditions, pair) {
            assert(evaluate(conditions[0], pair) == Value::Boolean(true));
            assert(evaluate(conditions[1], pair) == Value::Boolean(true));
        }
        if passes_all(equal, pair) && passes_all(others, kept) {
            assert(evaluate(equal[0], pair) == Value::Boolean(true));
            assert(evaluate(others[0], kept) == Value::Boolean(true));
        }
    }
    other_conditions_can_come_after(pairs, equal, revenue_and_average(), others, conditions);
    assert forall|row: Row| #[trigger]
        evaluate_each(first_three(), evaluate_each(revenue_and_average(), row))
            == evaluate_each(item_revenue_and_store(), row) by {
        let kept = evaluate_each(revenue_and_average(), row);
        assert forall|i: int| 0 <= i < 3 implies evaluate_each(first_three(), kept)[i]
            == evaluate_each(item_revenue_and_store(), row)[i] by {
            assert(evaluate(first_three()[i], kept) == kept[i]);
            assert(kept[i] == evaluate(revenue_and_average()[i], row));
            assert(revenue_and_average()[i] == item_revenue_and_store()[i]);
        }
        assert(evaluate_each(first_three(), kept) =~= evaluate_each(
            item_revenue_and_store(),
            row,
        ));
    }
    projection_of_projection(
        filter(pairs, conditions),
        revenue_and_average(),
        first_three(),
        item_revenue_and_store(),
    );
}

/// The low revenues of the sales that `sold` sends.
fn find_low_revenues(
    constants: &RecordBatch,
    sold: RecordBatchOperatorSpec,
    Ghost(sold_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(sold, sold_rows, sold_types()),
    ensures
        result matches Ok(low) ==> {
            &&& low.worker_count() == sold.worker_count()
            &&& sends_exactly(
                low,
                low_revenues_of(sold_rows, sold_rows, constants.rows()[0][3]),
                low_types(),
            )
        },
{
    let ghost factor_value = constants.rows()[0][3];
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    let keys = vec![0, 1];
    let functions = vec![GroupFunction::Sum(2)];
    let revenue_types = vec![Type::Int32, Type::Int32, Type::Decimal { precision: 38, scale: 2 }];
    proof {
        assert(types@ =~= sold_types());
        assert(read_columns(keys@) =~= by_store_and_item());
        assert(group_functions(functions@, types@) =~= sum_of_prices());
        assert(group_types(types@, keys@, functions@) =~= revenue_types@);
        assert(revenue_types@ =~= seq![
            Type::Int32,
            Type::Int32,
            Type::Decimal { precision: 38, scale: 2 },
        ]);
    }
    let all_revenues = group_rows(sold, keys, functions, &types);
    let ghost revenue_rows = revenues(sold_rows);
    assert(sends_exactly(all_revenues, revenue_rows, revenue_types@));
    let (mut readers, shared_revenues) = share_rows(all_revenues, 2);
    let ghost both_readers = readers@;
    let revenues_to_join = readers.pop().unwrap();
    let revenues_to_average = readers.pop().unwrap();
    assert(revenues_to_join == both_readers[1] && revenues_to_average == both_readers[0]);
    let average_chain = compute_averages(revenues_to_average, Ghost(sold_rows));
    let ghost average_rows = averages(sold_rows);

    let average_types = vec![Type::Int32, Type::Float64];
    let (keys, keys_of_averages) = (vec![0], vec![0]);
    let (kept, kept_of_averages) = (vec![1, 2], vec![0, 1]);
    let joined_types = vec![
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int32,
        Type::Float64,
    ];
    proof {
        assert(average_types@ =~= seq![Type::Int32, Type::Float64]);
        assert(equal_columns(keys@, 3, keys_of_averages@) =~= seq![are_equal(0, 3)]);
        assert(joined_columns(kept@, 3, kept_of_averages@) =~= revenue_and_average());
        assert(pick_columns(revenue_types@, kept@) + pick_columns(
            average_types@,
            kept_of_averages@,
        ) =~= joined_types@);
    }
    let joined = join_on_equal_columns(
        revenues_to_join,
        average_chain,
        (&revenue_types, &average_types),
        (keys, keys_of_averages),
        (kept, kept_of_averages),
    );
    let factor = read_constant(constants, 3, &Type::Float64)?;
    let conditions = vec![
        compare(
            cast(column(1), ExecNumberType::Double),
            CompareType::LessEqual,
            arithmetic(factor, ArithmeticOperator::Multiply, column(3), ExecNumberType::Double),
        ),
    ];
    assert(expression_views(conditions@) =~= is_kept_revenue_low(factor_value));
    let low = keep_rows(joined, conditions, &joined_types);
    let columns = vec![0, 1, 2];
    proof {
        assert(read_columns(columns@) =~= first_three());
        assert(pick_columns(joined_types@, columns@) =~= low_types());
        low_revenues_are_found_in_steps(revenue_rows, average_rows, factor_value);
    }
    let picked = pick_columns_of(low, columns, Ghost(joined_types@));
    Ok(run_with_source(shared_revenues, picked))
}

/// The rows to sort of the low revenues: each with what is shown of its store and its item.
fn show_low_revenues(
    (items, stores, low): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(all_items): Ghost<Rows>,
    Ghost(store_rows): Ghost<Rows>,
    Ghost(low_rows): Ghost<Rows>,
) -> (shown: RecordBatchOperatorSpec)
    requires
        stores.worker_count() == items.worker_count(),
        low.worker_count() == items.worker_count(),
        sends_exactly(items, project(all_items, item_columns()), item_types()),
        sends_exactly(stores, store_rows, store_types()),
        sends_exactly(low, low_rows, low_types()),
    ensures
        shown.worker_count() == items.worker_count(),
        sends_exactly(shown, shown_of_low(all_items, store_rows, low_rows), shown_types()),
{
    let types_of_low = vec![Type::Int32, Type::Decimal { precision: 38, scale: 2 }, Type::Int32];
    let types_of_stores = vec![Type::Int32, Type::Utf8];
    let types_of_items = vec![
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
    ];
    let of_store_types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let ghost of_item_types = seq![
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let (keys, keys_of_low) = (vec![0], vec![2]);
    let (kept, kept_of_low) = (vec![0, 1], vec![0, 1]);
    proof {
        assert(types_of_low@ =~= low_types());
        assert(types_of_stores@ =~= store_types());
        assert(types_of_items@ =~= item_types());
        assert(equal_columns(keys@, 2, keys_of_low@) =~= is_store_of_revenue());
        assert(joined_columns(kept@, 2, kept_of_low@) =~= store_with_revenue());
        assert(pick_columns(types_of_stores@, kept@) + pick_columns(types_of_low@, kept_of_low@)
            =~= of_store_types@);
    }
    let of_stores = join_on_equal_columns(
        stores,
        low,
        (&types_of_stores, &types_of_low),
        (keys, keys_of_low),
        (kept, kept_of_low),
    );
    let ghost of_store_rows = low_with_store(store_rows, low_rows);
    assert(sends_exactly(of_stores, of_store_rows, of_store_types@));
    let (keys, keys_of_revenue) = (vec![0], vec![2]);
    let (kept, kept_of_revenue) = (vec![1, 2, 3, 4], vec![0, 1, 2, 3]);
    proof {
        assert(equal_columns(keys@, 5, keys_of_revenue@) =~= is_item_of_revenue());
        assert(joined_columns(kept@, 5, kept_of_revenue@) =~= item_with_revenue());
        assert(pick_columns(types_of_items@, kept@) + pick_columns(
            of_store_types@,
            kept_of_revenue@,
        ) =~= of_item_types);
    }
    let of_items = join_on_equal_columns(
        items,
        of_stores,
        (&types_of_items, &of_store_types),
        (keys, keys_of_revenue),
        (kept, kept_of_revenue),
    );
    assert(sends_exactly(of_items, revenues_of_items(all_items, of_store_rows), of_item_types));
    let picked = vec![5, 0, 7, 1, 2, 3, 4, 6];
    proof {
        assert(read_columns(picked@) =~= shown_columns());
        assert(pick_columns(of_item_types, picked@) =~= shown_types());
    }
    pick_columns_of(of_items, picked, Ghost(of_item_types))
}

/// The rows to sort of the stores that `stores` sends: the plan for these stores.
fn find_shown_of_stores(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    sales_table: &Arc<ParquetTable>,
    (stores, dates, items): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(read): Ghost<Read>,
    Ghost(store_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        accepts_table_types(2, sales_table.column_types()),
        read.sales == project(table_rows(sales_table.rows_by_row_group()), sale_columns()),
        read.factor == constants.rows()[0][3],
        stores.worker_count() == worker_count(*dispatcher),
        dates.worker_count() == worker_count(*dispatcher),
        items.worker_count() == worker_count(*dispatcher),
        sends_exactly(stores, store_rows, store_types()),
        sends_exactly(dates, read.dates, seq![Type::Int32]),
        sends_exactly(items, project(read.items, item_columns()), item_types()),
    ensures
        result matches Ok(shown) ==> {
            &&& shown.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(shown, shown_of_stores(read, store_rows), shown_types())
        },
{
    let (mut readers, shared_stores) = share_rows(stores, 2);
    let ghost both_readers = readers@;
    let stores_with_keys = readers.pop().unwrap();
    let stores_to_join = readers.pop().unwrap();
    assert(stores_with_keys == both_readers[1] && stores_to_join == both_readers[0]);
    let sold = find_sold(
        dispatcher,
        sales_table,
        (stores_with_keys, dates),
        Ghost(read),
        Ghost(store_rows),
    );
    let ghost sold_rows = sold_in_stores(read, store_rows);
    let low = find_low_revenues(constants, sold, Ghost(sold_rows))?;
    let shown = show_low_revenues(
        (items, stores_to_join, low),
        Ghost(read.items),
        Ghost(store_rows),
        Ghost(low_revenues_of(sold_rows, sold_rows, read.factor)),
    );
    Ok(run_with_source(shared_stores, shown))
}

/// The rows of the first run if there are enough, from the reader `counted` of how many they
/// are.
fn let_first_through(
    found: RecordBatchOperatorSpec,
    counted: RecordBatchOperatorSpec,
    least: usize,
    Ghost(found_rows): Ghost<Rows>,
) -> (passed: RecordBatchOperatorSpec)
    requires
        counted.worker_count() == found.worker_count(),
        sends_exactly(found, found_rows, shown_types()),
        sends_exactly(counted, count_of(found_rows), seq![Type::Int64]),
        least <= i64::MAX,
    ensures
        passed.worker_count() == found.worker_count(),
        sends_exactly(
            passed,
            rows_through_gate(
                found_rows,
                eight_columns(),
                gate_for(found_rows, least as int, true),
            ),
            shown_types(),
        ),
{
    let gate = create_gate(counted, least, true, Ghost(count_of(found_rows)));
    let types = create_shown_types();
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        column(5),
        column(6),
        column(7),
        constant(ExecValue::Integer(0)),
    ];
    let kept = vec![0, 1, 2, 3, 4, 5, 6, 7];
    proof {
        assert(!types@.contains(Type::Variant));
        assert(read_columns(kept@) =~= eight_columns());
        assert(expression_views(outputs@) =~= with_mark(eight_columns()));
    }
    let_through_gate(
        found,
        gate,
        &types,
        outputs,
        kept,
        Ghost(found_rows),
        Ghost(gate_for(found_rows, least as int, true)),
    )
}

/// All stores if the first run has too few rows, and else none.
fn let_stores_through(
    stores: RecordBatchOperatorSpec,
    counted: RecordBatchOperatorSpec,
    least: usize,
    Ghost(store_rows): Ghost<Rows>,
    Ghost(found_rows): Ghost<Rows>,
) -> (passed: RecordBatchOperatorSpec)
    requires
        counted.worker_count() == stores.worker_count(),
        sends_exactly(stores, store_rows, store_types()),
        sends_exactly(counted, count_of(found_rows), seq![Type::Int64]),
        least <= i64::MAX,
    ensures
        passed.worker_count() == stores.worker_count(),
        sends_exactly(
            passed,
            rows_through_gate(
                store_rows,
                two_columns(),
                gate_for(found_rows, least as int, false),
            ),
            store_types(),
        ),
{
    let gate = create_gate(counted, least, false, Ghost(count_of(found_rows)));
    let types = vec![Type::Int32, Type::Utf8];
    let outputs = vec![column(0), column(1), constant(ExecValue::Integer(0))];
    let kept = vec![0, 1];
    proof {
        assert(types@ =~= store_types());
        assert(!types@.contains(Type::Variant));
        assert(read_columns(kept@) =~= two_columns());
        assert(expression_views(outputs@) =~= with_mark(two_columns()));
    }
    let_through_gate(
        stores,
        gate,
        &types,
        outputs,
        kept,
        Ghost(store_rows),
        Ghost(gate_for(found_rows, least as int, false)),
    )
}

fn create_shown_types() -> (types: Vec<Type>)
    ensures
        types@ == shown_types(),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
    ];
    assert(types@ =~= shown_types());
    types
}

/// The rows to sort: those of the stores without a name if they are enough, and else those of
/// all stores.
fn find_rows_to_sort(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    least: usize,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
        least <= i64::MAX,
    ensures
        result matches Ok(sorted) ==> {
            &&& sorted.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                sorted,
                rows_to_sort(
                    read_of(rows_of_tables(tables@), constants.rows()[0]),
                    stores_of(rows_of_tables(tables@)),
                    least as int,
                ),
                shown_types(),
            )
        },
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost read = read_of(all_tables, constants.rows()[0]);
    let ghost store_rows = stores_of(all_tables);
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
        assert(all_tables[3] == table_rows(tables[3].rows_by_row_group()));
    }

    // The small tables, which both runs read.
    let columns = vec![0, 5];
    proof {
        assert(read_columns(columns@) =~= store_columns());
        assert(pick_columns(tables[1].column_types(), columns@) =~= store_types());
    }
    let stores = scan_rows(dispatcher, &tables[1], columns);
    assert(sends_exactly(stores, store_rows, store_types()));
    let (mut readers, shared_stores) = share_rows(stores, 2);
    let ghost both_readers = readers@;
    let all_stores = readers.pop().unwrap();
    let stores_to_filter = readers.pop().unwrap();
    assert(all_stores == both_readers[1] && stores_to_filter == both_readers[0]);
    let columns = vec![0, 4, 5, 6, 8];
    proof {
        assert(read_columns(columns@) =~= item_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= item_types());
    }
    let items = scan_rows(dispatcher, &tables[0], columns);
    let ghost item_rows = project(read.items, item_columns());
    assert(sends_exactly(items, item_rows, item_types()));
    let (mut readers, shared_items) = share_rows(items, 2);
    let ghost both_readers = readers@;
    let items_again = readers.pop().unwrap();
    let items_of_first = readers.pop().unwrap();
    assert(items_again == both_readers[1] && items_of_first == both_readers[0]);
    let dates = find_dates(dispatcher, constants, &tables[3])?;
    assert(sends_exactly(dates, read.dates, seq![Type::Int32]));
    let (mut readers, shared_dates) = share_rows(dates, 2);
    let ghost both_readers = readers@;
    let dates_again = readers.pop().unwrap();
    let dates_of_first = readers.pop().unwrap();
    assert(dates_again == both_readers[1] && dates_of_first == both_readers[0]);

    // The first run, for the stores without a name.
    let types_of_stores = vec![Type::Int32, Type::Utf8];
    let conditions = vec![is_null(column(1))];
    proof {
        assert(types_of_stores@ =~= store_types());
        assert(expression_views(conditions@) =~= has_no_name());
    }
    let first_stores = keep_rows(stores_to_filter, conditions, &types_of_stores);
    let found = find_shown_of_stores(
        dispatcher,
        constants,
        &tables[2],
        (first_stores, dates_of_first, items_of_first),
        Ghost(read),
        Ghost(filter(store_rows, has_no_name())),
    )?;
    let ghost found_rows = first_shown(read, store_rows);
    assert(sends_exactly(found, found_rows, shown_types()));
    let (mut readers, shared_found) = share_rows(found, 2);
    let ghost both_readers = readers@;
    let found_to_pass = readers.pop().unwrap();
    let found_to_count = readers.pop().unwrap();
    assert(found_to_pass == both_readers[1] && found_to_count == both_readers[0]);
    let types = create_shown_types();
    let counted = count_rows(found_to_count, &types, Ghost(found_rows));
    let (mut readers, shared_count) = share_rows(counted, 2);
    let ghost both_readers = readers@;
    let count_for_again = readers.pop().unwrap();
    let count_for_first = readers.pop().unwrap();
    assert(count_for_again == both_readers[1] && count_for_first == both_readers[0]);
    let passed = let_first_through(found_to_pass, count_for_first, least, Ghost(found_rows));

    // The second run, which has no store and so reads no sale if the first one is enough.
    let stores_again = let_stores_through(
        all_stores,
        count_for_again,
        least,
        Ghost(store_rows),
        Ghost(found_rows),
    );
    let shown_again = find_shown_of_stores(
        dispatcher,
        constants,
        &tables[2],
        (stores_again, dates_again, items_again),
        Ghost(read),
        Ghost(stores_to_run_again(read, store_rows, least as int)),
    )?;

    // Both together: one of the two has no rows.
    let both = unite_rows(passed, shown_again, &types);
    let with_count = run_with_source(shared_count, both);
    let with_found = run_with_source(shared_found, with_count);
    let with_dates = run_with_source(shared_dates, with_found);
    let with_items = run_with_source(shared_items, with_dates);
    Ok(run_with_source(shared_stores, with_items))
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
        tables[4] == tables[2],
        tables[5] == tables[3],
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost given = constants.rows()[0];
    let ghost all_tables = rows_of_tables(tables@);
    let ghost read = read_of(all_tables, given);
    let ghost store_rows = stores_of(all_tables);
    let months_compared = constants.read_column::<i32>(1).read(0);
    let months_averaged = constants.read_column::<i32>(2).read(0);
    if months_compared.is_none() || months_averaged.is_none() || months_compared.unwrap()
        != months_averaged.unwrap() {
        return fail_plan(
            dispatcher,
            "the revenues and their averages have to be of the same months",
        );
    }
    assert(given[1] == given[2]);
    let row_count = read_count_constant(constants, 4);
    let offset = read_count_constant(constants, 5);
    if offset > i64::MAX as usize - row_count {
        return fail_plan(dispatcher, "the limit and the offset are too large together");
    }
    proof {
        plan_shows_the_low_revenues(all_tables, given, functions@);
        tables_have_their_values(tables, given);
        assert(all_tables[4] == all_tables[2]);
        assert(all_tables[5] == all_tables[3]);
    }
    let rows = match find_rows_to_sort(dispatcher, constants, tables, row_count + offset) {
        Ok(rows) => rows,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let order = vec![
        OrderBy::new(0, false, true),
        OrderBy::new(1, false, true),
        OrderBy::new(6, false, true),
        OrderBy::new(7, false, true),
    ];
    assert(sort_keys(order@) =~= order_of_answer());
    let sorted = sort_and_limit_rows(rows, order, row_count, offset, Ghost(shown_types()));
    let ghost found_answers = limit(
        sort(rows_to_sort(read, store_rows, row_count + offset), order_of_answer()),
        given[4],
        given[5],
    );
    assert(sends_in_order(sorted, found_answers, shown_types()));
    let picked = vec![0, 1, 2, 3, 4, 5];
    assert(read_columns(picked@) =~= answer_columns());
    let ghost answer_types = pick_columns(shown_types(), picked@);
    let ordered = pick_columns_of(sorted, picked, Ghost(shown_types()));
    let ghost answers = project_in_order(found_answers, answer_columns());
    assert(sends_in_order(ordered, answers, answer_types));
    let answer = return_in_order(ordered, Ghost(answers), Ghost(answer_types));
    proof {
        let sorted_plan = limit(
            sort(shown_of_plan(read, store_rows), order_of_answer()),
            given[4],
            given[5],
        );
        let plan = plan_answers(all_tables, given, functions@);
        assert(plan == project_in_order(sorted_plan, answer_columns()));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(sent, plan) by {
            let output = choose|output: Seq<Row>| #[trigger]
                arrive_in_order(sent, output) && answers(output);
            let sorted_rows = choose|sorted_rows: Seq<Row>| #[trigger]
                found_answers(sorted_rows) && output == sorted_rows.map_values(
                    |row: Row| evaluate_each(answer_columns(), row),
                );
            sorted_rows_give_the_answer(
                read,
                store_rows,
                (row_count as int, offset as int),
                sorted_rows,
            );
            assert(sorted_plan(sorted_rows));
            assert(plan(output));
        }
    }
    answer
}

} // verus!
