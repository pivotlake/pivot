//! The chain that runs in place of the plan. The plan joins every sale of the week, in each of
//! the three channels, with its item and adds up by the id of the item, a text. Here the sales
//! are added up by the key of the item, a number, while they are read, and only one row for each
//! item is joined and grouped by the id (`early_sums.rs` has the proof). The three channels use
//! one list of the days of the week and one of the items.

mod early_sums;
mod first_value_of_rows;
mod group_lost_rows;
mod joined_sources;
mod kit_bound;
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
mod kit_join_conditions;
mod kit_join_kinds;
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
mod sums_of_pairs;
mod sums_of_sales;
mod week_of_day;

use self::early_sums::{amount, first_column, have_keys, is_key_after, sum_of, totals_by_key};
use self::kit_compute::compute_rows;
use self::kit_distinct_keys::{has_each_key_once, rows_with_a_key, scanned_numbers_are_numbers};
use self::kit_expression::{
    ExecExpression, and, arithmetic, cast, column, compare, constant, expression_views, fail_if,
    read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{
    GroupFunction, aggregate_all_rows, group_functions, group_rows, group_types,
};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_kinds::keep_rows_with_match;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::ExecNumberType;
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_value::{ExecValue, read_count_constant, read_int64_constant};
use self::page_key_chains::is_equal_to_a_key;
use self::page_select_for_plan::{
    has_key_of_no_row, rows_with_keys, select_rows_with_distinct_keys,
};
use self::plan_parts::*;
use self::sums_of_pairs::{
    all_columns, have_width, ids_can_be_joined_first, sums_have_two_columns, two_have_three_columns,
};
use self::sums_of_sales::{
    are_items, are_sales, sale_and_its_day, sales_of_days_have_keys, sales_with_a_day_are_joined,
    sums_of_ids_need_the_totals_of_keys,
};
use self::week_of_day::{smallest_value_and_count, week_and_count, week_and_count_are_right};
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
use sql_semantics::pipeline::shared_batches::SharedBatches;
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

spec fn sum_type() -> Type {
    Type::Decimal { precision: 38, scale: 2 }
}

/// The types of the sum of an id in one channel, in two, and in all three.
spec fn types_of_sums() -> Seq<Type> {
    seq![Type::Utf8, sum_type()]
}

spec fn types_of_two() -> Seq<Type> {
    seq![Type::Utf8, sum_type(), sum_type()]
}

spec fn types_of_three() -> Seq<Type> {
    seq![Type::Utf8, sum_type(), sum_type(), sum_type()]
}

spec fn types_of_answer() -> Seq<Type> {
    seq![
        Type::Utf8,
        sum_type(),
        Type::Float64,
        sum_type(),
        Type::Float64,
        sum_type(),
        Type::Float64,
        Type::Float64,
    ]
}

spec fn types_of_items() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8]
}

/// The types of a sale of the week: the item, the price and the day.
spec fn types_of_priced_sales() -> Seq<Type> {
    seq![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32]
}

/// The item, the day and the price of every sale of a table.
spec fn all_sales(table: &ParquetTable, item: int, price: int) -> Rows {
    project(table_rows(table.rows_by_row_group()), sale_columns(item, price))
}

/// Whether the table has the days: the key, the date and the week.
spec fn is_table_of_days(table: &ParquetTable) -> bool {
    &&& table.column_types().len() > 4
    &&& table.column_types()[0] == Type::Int32
    &&& table.column_types()[2] == Type::Date
    &&& table.column_types()[4] == Type::Int32
}

/// Whether the table has sales with these columns for the item and the price.
spec fn is_table_of_sales(table: &ParquetTable, item: int, price: int) -> bool {
    &&& 0 <= item < table.column_types().len()
    &&& 0 <= price < table.column_types().len()
    &&& table.column_types()[0] == Type::Int32
    &&& table.column_types()[item] == Type::Int32
    &&& table.column_types()[price] == (Type::Decimal { precision: 7, scale: 2 })
}

spec fn is_table_of_items(table: &ParquetTable) -> bool {
    &&& table.column_types().len() > 1
    &&& table.column_types()[0] == Type::Int32
    &&& table.column_types()[1] == Type::Utf8
}

/// The rows of tables that are the same table.
proof fn tables_are_the_same(tables: Seq<Arc<ParquetTable>>)
    requires
        tables.len() == table_count(),
        tables[3] == tables[2],
        tables[4] == tables[2],
        tables[5] == tables[0],
        tables[7] == tables[2],
        tables[8] == tables[2],
        tables[9] == tables[2],
        tables[10] == tables[0],
        tables[12] == tables[2],
        tables[13] == tables[2],
        tables[14] == tables[2],
    ensures
        ({
            let rows = rows_of_tables(tables);
            &&& forall|table: int|
                0 <= table < tables.len() ==> #[trigger] rows[table] == table_rows(
                    tables[table].rows_by_row_group(),
                )
            &&& rows[3] == rows[2] && rows[4] == rows[2] && rows[7] == rows[2] && rows[8] == rows[2]
            &&& rows[9] == rows[2] && rows[12] == rows[2] && rows[13] == rows[2]
            &&& rows[14] == rows[2]
            &&& rows[5] == rows[0] && rows[10] == rows[0]
        }),
{
}

/// The week of the date that is asked for. It has no value that can be known if more than one
/// day has this date.
fn find_week(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    table: &Arc<ParquetTable>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        is_table_of_days(&**table),
    ensures
        result matches Ok(week) ==> {
            &&& week.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                week,
                project(
                    week_and_count(table_rows(table.rows_by_row_group()), constants.rows()[0]),
                    only_value(constants.rows()[0][1]),
                ),
                seq![Type::Int32],
            )
        },
{
    let ghost given = constants.rows()[0];
    let columns = vec![2, 4];
    let types = vec![Type::Date, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= date_and_week());
        assert(pick_columns(table.column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, table, columns);
    let conditions = vec![
        compare(column(0), CompareType::Equal, read_constant(constants, 0, &Type::Date)?),
    ];
    assert(expression_views(conditions@) =~= is_asked_date(given));
    let of_date = keep_rows(all_days, conditions, &types);
    let columns = vec![1];
    let one_number = vec![Type::Int32];
    proof {
        assert(one_number@ =~= seq![Type::Int32]);
        assert(read_columns(columns@) =~= only_second());
        assert(pick_columns(types@, columns@) =~= one_number@);
    }
    let second = pick_columns_of(of_date, columns, Ghost(types@));
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= first_column());
        assert(pick_columns(one_number@, columns@) =~= one_number@);
    }
    let weeks = pick_columns_of(second, columns, Ghost(one_number@));
    let functions = vec![GroupFunction::Min(0), GroupFunction::CountStar];
    let value_and_count = vec![Type::Int32, Type::Int64];
    proof {
        assert(group_functions(functions@, one_number@) =~= smallest_value_and_count());
        assert(functions@.map_values(|function: GroupFunction| function.result_type(one_number@))
            =~= value_and_count@);
    }
    let smallest = aggregate_all_rows(weeks, functions, &one_number);
    let value = vec![
        fail_if(
            compare(
                column(1),
                CompareType::Greater,
                constant(read_int64_constant(constants, 1)),
            ),
            column(0),
        ),
    ];
    assert(expression_views(value@) =~= only_value(given[1]));
    Ok(compute_rows(smallest, value, &value_and_count, &one_number))
}

/// The keys of the days of the week.
fn find_days(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    week: RecordBatchOperatorSpec,
    Ghost(week_rows): Ghost<Rows>,
    Ghost(most): Ghost<Value>,
) -> (days: RecordBatchOperatorSpec)
    requires
        is_table_of_days(&**table),
        week.worker_count() == worker_count(*dispatcher),
        sends_exactly(week, project(week_rows, only_value(most)), seq![Type::Int32]),
    ensures
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            days,
            days_of_week(table_rows(table.rows_by_row_group()), week_rows, most),
            seq![Type::Int32],
        ),
{
    let ghost day_rows = table_rows(table.rows_by_row_group());
    let columns = vec![4, 2];
    let types = vec![Type::Int32, Type::Date];
    let one_number = vec![Type::Int32];
    proof {
        assert(one_number@ =~= seq![Type::Int32]);
        assert(read_columns(columns@) =~= week_and_date());
        assert(pick_columns(table.column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, table, columns);
    let (keys, keys_of_week) = (vec![0], vec![0]);
    let (kept, kept_of_week) = (vec![1], vec![0]);
    let dated_types = vec![Type::Date, Type::Int32];
    proof {
        assert(equal_columns(keys@, 2, keys_of_week@) =~= are_equal(0, 2));
        assert(joined_columns(kept@, 2, kept_of_week@) =~= seq![read(1), read(2)]);
        assert(pick_columns(types@, kept@) + pick_columns(one_number@, kept_of_week@)
            =~= dated_types@);
        assert(pick_columns(one_number@, kept_of_week@) =~= seq![Type::Int32]);
    }
    let dated = join_on_equal_columns(
        all_days,
        week,
        (&types, &one_number),
        (keys, keys_of_week),
        (kept, kept_of_week),
    );
    let columns = vec![0];
    let one_date = vec![Type::Date];
    proof {
        assert(read_columns(columns@) =~= first_column());
        assert(pick_columns(dated_types@, columns@) =~= one_date@);
    }
    let dates = pick_columns_of(dated, columns, Ghost(dated_types@));
    assert(sends_exactly(dates, dates_of_week(day_rows, week_rows, most), one_date@));
    let columns = vec![2, 0];
    let types = vec![Type::Date, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= date_and_key());
        assert(pick_columns(table.column_types(), columns@) =~= types@);
    }
    let all_keys = scan_rows(dispatcher, table, columns);
    let (keys, keys_of_dates) = (vec![0], vec![0]);
    let kept = vec![1];
    proof {
        assert(equal_columns(keys@, 2, keys_of_dates@) =~= are_equal(0, 2));
        assert(read_columns(kept@) =~= only_second());
        assert(pick_columns(types@, kept@) =~= one_number@);
    }
    keep_rows_with_match(all_keys, dates, (&types, &one_date), (keys, keys_of_dates), kept)
}

/// The sales of the days: the item, the price and the day. The scan also checks that each day is
/// there once, so the plan's join with the days would change nothing.
fn find_sales_of_days(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    (item, price): (usize, usize),
    days: RecordBatchOperatorSpec,
    Ghost(day_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        is_table_of_sales(&**table, item as int, price as int),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, day_rows, seq![Type::Int32]),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        are_sales(all_sales(&**table, item as int, price as int)),
        sends_exactly(
            sales,
            sales_of_days(all_sales(&**table, item as int, price as int), day_rows),
            types_of_priced_sales(),
        ),
{
    let ghost all = all_sales(&**table, item as int, price as int);
    let columns = vec![item, 0, price];
    let types = vec![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }];
    let ghost table_types = table.column_types();
    let ghost read_from = columns@;
    proof {
        assert(read_columns(columns@) =~= sale_columns(item as int, price as int));
        assert(pick_columns(table.column_types(), columns@) =~= types@);
        assert forall|sale: Row| #[trigger] all.count(sale) > 0 implies sale.len() == 3
            && is_null_or::<i32>(sale, 0) && is_null_or::<i32>(sale, 1) by {
            scanned_numbers_are_numbers(&**table, read_from, sale);
            assert(table_types[read_from[0] as int] == Type::Int32);
            assert(table_types[read_from[1] as int] == Type::Int32);
        }
    }
    let ghost key_rows = seq![day_rows];
    let ghost key_types = seq![seq![Type::Int32]];
    let ghost key_chains = seq![days];
    let chains_with_keys = vec![days];
    let (key_columns, filter_columns) = (vec![0], vec![1]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![1usize]);
    }
    let distinct_keys = vec![true];
    let on_days = select_rows_with_distinct_keys(
        dispatcher,
        table,
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        distinct_keys,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let columns = vec![0, 2, 1];
    proof {
        assert(read_columns(columns@) =~= sale_and_its_day());
        assert(pick_columns(types@, columns@) =~= types_of_priced_sales());
    }
    let sales = pick_columns_of(on_days, columns, Ghost(types@));
    proof {
        let kept = rows_with_keys(all, key_rows, seq![0usize], seq![1usize]);
        assert(sends_exactly(sales, project(kept, sale_and_its_day()), types_of_priced_sales()));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sales.can_send(sent, true) implies rows_of_workers(sent) == sales_of_days(
            all,
            day_rows,
        ) by {
            let scanned = choose|scanned: Seq<Seq<RecordBatch>>| #[trigger]
                on_days.can_send(scanned, true);
            assert(on_days.can_send(scanned, true));
            assert(has_each_key_once(key_rows[0], 0));
            sales_with_a_day_are_joined(all, day_rows);
            assert(kept =~= rows_with_a_key(all, 1, day_rows, 0)) by {
                assert forall|row: Row| kept.count(row) == rows_with_a_key(
                    all,
                    1,
                    day_rows,
                    0,
                ).count(row) by {
                    let is_left_out = has_key_of_no_row(key_rows, seq![0usize], seq![1usize]);
                    if !is_equal_to_a_key(row[1], day_rows, 0) {
                        assert(!is_equal_to_a_key(row[1], key_rows[0], 0));
                        assert(is_left_out(row));
                    }
                }
            }
        }
    }
    sales
}

/// The sum of the sales of each id in one channel. The sales are added up by the key of the
/// item first, so that only one row for each item is joined and grouped by its id.
fn find_sums_of_channel(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    (item, price): (usize, usize),
    items: RecordBatchOperatorSpec,
    days: RecordBatchOperatorSpec,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(day_rows): Ghost<Rows>,
) -> (sums: RecordBatchOperatorSpec)
    requires
        is_table_of_sales(&**table, item as int, price as int),
        items.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(items, item_rows, types_of_items()),
        sends_exactly(days, day_rows, seq![Type::Int32]),
        are_items(item_rows),
    ensures
        sums.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sums,
            sums_of_ids(
                item_rows,
                sales_of_days(all_sales(&**table, item as int, price as int), day_rows),
            ),
            types_of_sums(),
        ),
{
    let ghost all = all_sales(&**table, item as int, price as int);
    let ghost sale_rows = sales_of_days(all, day_rows);
    let sales = find_sales_of_days(dispatcher, table, (item, price), days, Ghost(day_rows));
    let sale_types = vec![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32];
    assert(sale_types@ =~= types_of_priced_sales());
    let keys = vec![0];
    let functions = vec![GroupFunction::Sum(1)];
    let total_types = vec![Type::Int32, Type::Decimal { precision: 38, scale: 2 }];
    proof {
        assert(read_columns(keys@) =~= first_column());
        assert(group_functions(functions@, sale_types@) =~= sum_of(amount()));
        assert(group_types(sale_types@, keys@, functions@) =~= total_types@);
    }
    let totals = group_rows(sales, keys, functions, &sale_types);
    assert(sends_exactly(totals, totals_by_key(sale_rows), total_types@));

    let item_types = vec![Type::Int32, Type::Utf8];
    assert(item_types@ =~= types_of_items());
    let (keys, keys_of_totals) = (vec![0], vec![0]);
    let (kept, kept_of_totals) = (vec![1], vec![1]);
    let priced_types = vec![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }];
    proof {
        assert(equal_columns(keys@, 2, keys_of_totals@) =~= is_key_after(0, 2));
        assert(joined_columns(kept@, 2, kept_of_totals@) =~= id_and_price());
        assert(pick_columns(total_types@, kept_of_totals@) =~= seq![sum_type()]);
        assert(pick_columns(item_types@, kept@) + pick_columns(total_types@, kept_of_totals@)
            =~= priced_types@);
        assert(priced_types@ =~= types_of_sums());
    }
    let priced = join_on_equal_columns(
        items,
        totals,
        (&item_types, &total_types),
        (keys, keys_of_totals),
        (kept, kept_of_totals),
    );
    let keys = vec![0];
    let functions = vec![GroupFunction::Sum(1)];
    proof {
        assert(read_columns(keys@) =~= first_column());
        assert(group_functions(functions@, priced_types@) =~= sum_of(amount()));
        assert(group_types(priced_types@, keys@, functions@) =~= priced_types@);
    }
    let summed = group_rows(priced, keys, functions, &priced_types);
    let (columns, same_columns) = (vec![0, 1], vec![0, 1]);
    proof {
        assert(read_columns(columns@) =~= first_two());
        assert(read_columns(same_columns@) =~= first_two());
        assert(pick_columns(priced_types@, columns@) =~= priced_types@);
        assert(pick_columns(priced_types@, same_columns@) =~= priced_types@);
        sales_of_days_have_keys(all, day_rows);
        sums_of_ids_need_the_totals_of_keys(item_rows, sale_rows);
    }
    let picked = pick_columns_of(summed, columns, Ghost(priced_types@));
    pick_columns_of(picked, same_columns, Ghost(priced_types@))
}

/// Whether a sum compares with a constant of the query times another one.
fn check_multiple(
    constants: &RecordBatch,
    left: usize,
    compare_type: CompareType,
    factor: usize,
    other: usize,
) -> (result: Result<ExecExpression, UnaryError>)
    requires
        constants.rows().len() == 1,
        factor < constants.column_types().len(),
        constants.column_types()[factor as int] == (Type::Decimal { precision: 38, scale: 1 }),
    ensures
        result matches Ok(condition) ==> condition@ == is_multiple(
            left as int,
            compare_type,
            constants.rows()[0][factor as int],
            other as int,
        ),
{
    let decimals = ExecNumberType::Decimal { precision: 38, scale: 3 };
    let factor = read_constant(constants, factor, &Type::Decimal { precision: 38, scale: 1 })?;
    Ok(
        compare(
            cast(column(left), decimals),
            compare_type,
            arithmetic(factor, ArithmeticOperator::Multiply, column(other), decimals),
        ),
    )
}

/// Whether a sum is between two multiples of another one.
fn check_near(
    constants: &RecordBatch,
    left: usize,
    (least, most): (usize, usize),
    other: usize,
) -> (result: Result<ExecExpression, UnaryError>)
    requires
        constants.rows().len() == 1,
        least < constants.column_types().len(),
        most < constants.column_types().len(),
        constants.column_types()[least as int] == (Type::Decimal { precision: 38, scale: 1 }),
        constants.column_types()[most as int] == (Type::Decimal { precision: 38, scale: 1 }),
    ensures
        result matches Ok(condition) ==> condition@ == is_near(
            left as int,
            constants.rows()[0][least as int],
            constants.rows()[0][most as int],
            other as int,
        ),
{
    let from_least = check_multiple(constants, left, CompareType::GreaterEqual, least, other)?;
    let to_most = check_multiple(constants, left, CompareType::LessEqual, most, other)?;
    both(from_least, to_most)
}

/// Whether both conditions hold.
fn both(first: ExecExpression, second: ExecExpression) -> (result: Result<ExecExpression, UnaryError>)
    ensures
        result matches Ok(condition) && condition@ == Expression::And(seq![first@, second@]),
{
    let conditions = vec![first, second];
    assert(expression_views(conditions@) =~= seq![first@, second@]);
    Ok(and(conditions))
}

/// The ids whose sums in two channels are near each other.
fn join_two(
    first: RecordBatchOperatorSpec,
    second: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(first_rows): Ghost<Rows>,
    Ghost(second_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        second.worker_count() == first.worker_count(),
        sends_exactly(first, first_rows, types_of_sums()),
        sends_exactly(second, second_rows, types_of_sums()),
        have_width(first_rows, 2),
        have_width(second_rows, 2),
    ensures
        result matches Ok(two) ==> {
            &&& two.worker_count() == first.worker_count()
            &&& sends_exactly(
                two,
                sums_of_two(first_rows, second_rows, constants.rows()[0]),
                types_of_two(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let sum_types = vec![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }];
    assert(sum_types@ =~= types_of_sums());
    let pair_types = vec![
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let (keys, other_keys) = (vec![0], vec![0]);
    let (kept, other_kept) = (vec![0, 1], vec![0, 1]);
    proof {
        assert(equal_columns(keys@, 2, other_keys@) =~= are_equal(0, 2));
        assert(joined_columns(kept@, 2, other_kept@) =~= all_columns(4));
        assert(pick_columns(sum_types@, other_kept@) =~= sum_types@);
        assert(pick_columns(sum_types@, kept@) + pick_columns(sum_types@, other_kept@)
            =~= pair_types@);
    }
    let pairs = join_on_equal_columns(
        first,
        second,
        (&sum_types, &sum_types),
        (keys, other_keys),
        (kept, other_kept),
    );
    let condition = both(
        check_near(constants, 1, (3, 4), 3)?,
        check_near(constants, 3, (5, 6), 1)?,
    )?;
    let conditions = vec![condition];
    assert(expression_views(conditions@) =~= seq![two_are_alike(given)]);
    let near = keep_rows(pairs, conditions, &pair_types);
    let columns = vec![0, 1, 3];
    proof {
        ids_can_be_joined_first(
            first_rows,
            second_rows,
            (2, 2),
            are_equal(0, 2),
            two_are_alike(given),
        );
        assert(read_columns(columns@) =~= seq![read(0), read(1), read(3)]);
        assert(pick_columns(pair_types@, columns@) =~= types_of_two());
    }
    Ok(pick_columns_of(near, columns, Ghost(pair_types@)))
}

/// The ids whose sum in the third channel is near both others.
fn join_third(
    two: RecordBatchOperatorSpec,
    third: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(two_rows): Ghost<Rows>,
    Ghost(third_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        third.worker_count() == two.worker_count(),
        sends_exactly(two, two_rows, types_of_two()),
        sends_exactly(third, third_rows, types_of_sums()),
        have_width(two_rows, 3),
        have_width(third_rows, 2),
    ensures
        result matches Ok(three) ==> {
            &&& three.worker_count() == two.worker_count()
            &&& sends_exactly(
                three,
                sums_of_three(two_rows, third_rows, constants.rows()[0]),
                types_of_three(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let two_types = vec![
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let sum_types = vec![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }];
    let pair_types = vec![
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let (keys, other_keys) = (vec![0], vec![0]);
    let (kept, other_kept) = (vec![0, 1, 2], vec![0, 1]);
    proof {
        assert(two_types@ =~= types_of_two());
        assert(sum_types@ =~= types_of_sums());
        assert(equal_columns(keys@, 3, other_keys@) =~= are_equal(0, 3));
        assert(joined_columns(kept@, 3, other_kept@) =~= all_columns(5));
        assert(pick_columns(sum_types@, other_kept@) =~= sum_types@);
        assert(pick_columns(two_types@, kept@) + pick_columns(sum_types@, other_kept@)
            =~= pair_types@);
    }
    let pairs = join_on_equal_columns(
        two,
        third,
        (&two_types, &sum_types),
        (keys, other_keys),
        (kept, other_kept),
    );
    let near_third = both(
        check_near(constants, 1, (8, 9), 4)?,
        check_near(constants, 2, (10, 11), 4)?,
    )?;
    let near_first = both(near_third, check_near(constants, 4, (12, 13), 1)?)?;
    let condition = both(near_first, check_near(constants, 4, (14, 15), 2)?)?;
    let conditions = vec![condition];
    assert(expression_views(conditions@) =~= seq![third_is_alike(given)]);
    let near = keep_rows(pairs, conditions, &pair_types);
    let columns = vec![0, 1, 2, 4];
    proof {
        ids_can_be_joined_first(
            two_rows,
            third_rows,
            (3, 2),
            are_equal(0, 3),
            third_is_alike(given),
        );
        assert(read_columns(columns@) =~= seq![read(0), read(1), read(2), read(4)]);
        assert(pick_columns(pair_types@, columns@) =~= types_of_three());
    }
    Ok(pick_columns_of(near, columns, Ghost(pair_types@)))
}

/// A sum as a share of the average.
fn divide_by_average(constants: &RecordBatch, sum: usize, factor: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        factor < constants.column_types().len(),
        constants.column_types()[factor as int] == Type::Float64,
    ensures
        result matches Ok(share) ==> share@ == share_of_average(
            sum as int,
            constants.rows()[0][factor as int],
        ),
{
    let double = ExecNumberType::Double;
    let share = arithmetic(
        cast(column(sum), double),
        ArithmeticOperator::Divide,
        column(2),
        double,
    );
    let factor = read_constant(constants, factor, &Type::Float64)?;
    Ok(arithmetic(share, ArithmeticOperator::Multiply, factor, double))
}

/// The shares of the three sums, in the order of the answer.
fn sort_shares(
    three: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    (row_count, offset): (usize, usize),
    Ghost(rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(three, rows, types_of_three()),
        row_count + offset <= usize::MAX,
    ensures
        result matches Ok(sorted) ==> {
            &&& sorted.worker_count() == three.worker_count()
            &&& sends_in_order(
                sorted,
                limit(
                    sort(
                        project(
                            project(rows, with_average(constants.rows()[0])),
                            columns_of_answer(constants.rows()[0]),
                        ),
                        by_id_and_sum(),
                    ),
                    Value::Integer(row_count as int),
                    Value::Integer(offset as int),
                ),
                types_of_answer(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let three_types = vec![
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(three_types@ =~= types_of_three());
    let exact = ExecNumberType::Decimal { precision: 38, scale: 2 };
    let total = arithmetic(
        arithmetic(column(1), ArithmeticOperator::Add, column(2), exact),
        ArithmeticOperator::Add,
        column(3),
        exact,
    );
    let average = arithmetic(
        cast(total, ExecNumberType::Double),
        ArithmeticOperator::Divide,
        read_constant(constants, 16, &Type::Float64)?,
        ExecNumberType::Double,
    );
    let outputs = vec![column(0), column(1), average, column(2), column(3)];
    assert(expression_views(outputs@) =~= with_average(given));
    let averaged_types = vec![
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Float64,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let averaged = compute_rows(three, outputs, &three_types, &averaged_types);
    let outputs = vec![
        column(0),
        column(1),
        divide_by_average(constants, 1, 17)?,
        column(3),
        divide_by_average(constants, 3, 18)?,
        column(4),
        divide_by_average(constants, 4, 19)?,
        column(2),
    ];
    assert(expression_views(outputs@) =~= columns_of_answer(given));
    let answer_types = vec![
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Float64,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Float64,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Float64,
        Type::Float64,
    ];
    assert(answer_types@ =~= types_of_answer());
    let shares = compute_rows(averaged, outputs, &averaged_types, &answer_types);
    let order = vec![OrderBy::new(0, false, true), OrderBy::new(1, false, true)];
    assert(sort_keys(order@) =~= by_id_and_sum());
    Ok(sort_and_limit_rows(shares, order, row_count, offset, Ghost(answer_types@)))
}

/// Shares the rows of a chain between the three channels.
fn share_with_channels(
    chain: RecordBatchOperatorSpec,
    Ghost(rows): Ghost<Rows>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (result: (
    (RecordBatchOperatorSpec, RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    SharedBatches,
))
    requires
        sends_exactly(chain, rows, types),
    ensures
        result.0.0.worker_count() == chain.worker_count(),
        result.0.1.worker_count() == chain.worker_count(),
        result.0.2.worker_count() == chain.worker_count(),
        sends_exactly(result.0.0, rows, types),
        sends_exactly(result.0.1, rows, types),
        sends_exactly(result.0.2, rows, types),
        result.1.source() == chain,
{
    let (mut readers, shared) = share_rows(chain, 3);
    let ghost all = readers@;
    let third = readers.pop().unwrap();
    let second = readers.pop().unwrap();
    let first = readers.pop().unwrap();
    assert(first == all[0] && second == all[1] && third == all[2]);
    assert(sends_exactly(chain, rows, types));
    ((first, second, third), shared)
}

/// The answer of the plan for the smallest week, with one list of the days and one of the items
/// for the three channels.
fn answer_for_smallest_week(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    (row_count, offset): (usize, usize),
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        row_count + offset <= usize::MAX,
        constants.rows()[0][20] == Value::Integer(row_count as int),
        constants.rows()[0][21] == Value::Integer(offset as int),
        is_table_of_items(&*tables[0]),
        is_table_of_sales(&*tables[1], 2, 15),
        is_table_of_sales(&*tables[6], 15, 23),
        is_table_of_sales(&*tables[11], 3, 23),
        is_table_of_days(&*tables[2]),
    ensures
        result matches Ok(answer) ==> {
            let given = constants.rows()[0];
            let all_tables = rows_of_tables(tables@);
            let days = days_of_week(all_tables[2], week_and_count(all_tables[2], given), given[1]);
            let items = project(all_tables[0], item_columns());
            sends_in_order(
                answer,
                answers_from_sums(
                    sums_of_ids(
                        items,
                        sales_of_days(project(all_tables[1], sale_columns(2, 15)), days),
                    ),
                    sums_of_ids(
                        items,
                        sales_of_days(project(all_tables[6], sale_columns(15, 23)), days),
                    ),
                    sums_of_ids(
                        items,
                        sales_of_days(project(all_tables[11], sale_columns(3, 23)), days),
                    ),
                    given,
                ),
                types_of_answer(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let ghost all_tables = rows_of_tables(tables@);
    let ghost week_rows = week_and_count(all_tables[2], given);
    let ghost day_rows = days_of_week(all_tables[2], week_rows, given[1]);
    let ghost item_rows = project(all_tables[0], item_columns());
    let week = find_week(dispatcher, constants, &tables[2])?;
    let all_days = find_days(dispatcher, &tables[2], week, Ghost(week_rows), Ghost(given[1]));
    let ghost day_types = seq![Type::Int32];
    let ((store_days, catalog_days, web_days), shared_days) = share_with_channels(
        all_days,
        Ghost(day_rows),
        Ghost(day_types),
    );
    let columns = vec![0, 1];
    let ghost read_from = columns@;
    let ghost table_types = tables[0].column_types();
    proof {
        assert(read_columns(columns@) =~= item_columns());
        assert(pick_columns(table_types, columns@) =~= types_of_items());
        assert forall|item: Row| #[trigger] item_rows.count(item) > 0 implies item.len() == 2
            && is_null_or::<i32>(item, 0) by {
            scanned_numbers_are_numbers(&*tables[0], read_from, item);
            assert(table_types[read_from[0] as int] == Type::Int32);
        }
    }
    let all_items = scan_rows(dispatcher, &tables[0], columns);
    let ((store_items, catalog_items, web_items), shared_items) = share_with_channels(
        all_items,
        Ghost(item_rows),
        Ghost(types_of_items()),
    );
    let store = find_sums_of_channel(
        dispatcher,
        &tables[1],
        (2, 15),
        store_items,
        store_days,
        Ghost(item_rows),
        Ghost(day_rows),
    );
    let catalog = find_sums_of_channel(
        dispatcher,
        &tables[6],
        (15, 23),
        catalog_items,
        catalog_days,
        Ghost(item_rows),
        Ghost(day_rows),
    );
    let web = find_sums_of_channel(
        dispatcher,
        &tables[11],
        (3, 23),
        web_items,
        web_days,
        Ghost(item_rows),
        Ghost(day_rows),
    );
    let ghost store_rows = sums_of_ids(
        item_rows,
        sales_of_days(all_sales(&*tables[1], 2, 15), day_rows),
    );
    let ghost catalog_rows = sums_of_ids(
        item_rows,
        sales_of_days(all_sales(&*tables[6], 15, 23), day_rows),
    );
    let ghost web_rows = sums_of_ids(
        item_rows,
        sales_of_days(all_sales(&*tables[11], 3, 23), day_rows),
    );
    let ghost two_rows = sums_of_two(store_rows, catalog_rows, given);
    proof {
        sums_have_two_columns(item_rows, sales_of_days(all_sales(&*tables[1], 2, 15), day_rows));
        sums_have_two_columns(item_rows, sales_of_days(all_sales(&*tables[6], 15, 23), day_rows));
        sums_have_two_columns(item_rows, sales_of_days(all_sales(&*tables[11], 3, 23), day_rows));
        two_have_three_columns(store_rows, catalog_rows, given);
    }
    let two = join_two(store, catalog, constants, Ghost(store_rows), Ghost(catalog_rows))?;
    let three = join_third(two, web, constants, Ghost(two_rows), Ghost(web_rows))?;
    let sorted = sort_shares(
        three,
        constants,
        (row_count, offset),
        Ghost(sums_of_three(two_rows, web_rows, given)),
    )?;
    let with_items = run_with_source(shared_items, sorted);
    Ok(run_with_source(shared_days, with_items))
}

/// Whether two constants are the same number.
fn are_same_number(constants: &RecordBatch, first: usize, second: usize) -> (are_same: bool)
    requires
        constants.rows().len() == 1,
        first < constants.column_types().len(),
        second < constants.column_types().len(),
        constants.column_types()[first as int] == Type::Int64,
        constants.column_types()[second as int] == Type::Int64,
    ensures
        are_same ==> constants.rows()[0][first as int] == constants.rows()[0][second as int],
{
    match (read_int64_constant(constants, first), read_int64_constant(constants, second)) {
        (ExecValue::Integer(number), ExecValue::Integer(other)) => number == other,
        _ => false,
    }
}

/// Creates the chain that runs when the function is called.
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
        tables[3] == tables[2],
        tables[4] == tables[2],
        tables[5] == tables[0],
        tables[7] == tables[2],
        tables[8] == tables[2],
        tables[9] == tables[2],
        tables[10] == tables[0],
        tables[12] == tables[2],
        tables[13] == tables[2],
        tables[14] == tables[2],
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost week_rows = week_and_count(all_tables[2], given);
    let ghost answers = answers_for_weeks(all_tables, given, (week_rows, week_rows, week_rows));
    if !are_same_number(constants, 1, 2) || !are_same_number(constants, 1, 7) {
        return fail_plan(dispatcher, "the sub-queries for the week differ");
    }
    proof {
        tables_are_the_same(tables@);
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(6, tables[6].column_types()));
        assert(accepts_table_types(11, tables[11].column_types()));
        each_row_is_in_a_row_group(tables[4].rows_by_row_group(), |row: Row| accepts_row(4, row));
        assert forall|row: Row| #[trigger] all_tables[2].count(row) > 0 implies is_null_or::<i32>(
            row,
            4,
        ) by {
            assert(all_tables[4].count(row) > 0);
            assert(accepts_row(4, row));
        }
        week_and_count_are_right(all_tables[2], given);
    }
    let row_count = read_count_constant(constants, 20);
    let offset = read_count_constant(constants, 21);
    if offset > usize::MAX - row_count {
        return fail_plan(dispatcher, "the limit and the offset are too large together");
    }
    match answer_for_smallest_week(dispatcher, constants, tables, (row_count, offset)) {
        Ok(found) => {
            let answer = return_in_order(found, Ghost(answers), Ghost(types_of_answer()));
            proof {
                assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                    answer.can_send(sent, true) implies is_an_answer(
                    sent,
                    plan_answers(all_tables, given, functions@),
                ) by {
                    assert(is_an_answer(sent, answers));
                    let output = choose|output: Seq<Row>| #[trigger]
                        arrive_in_order(sent, output) && answers(output);
                    plan_is_its_parts(all_tables, given, functions@, week_rows, output);
                }
            }
            answer
        },
        Err(_) => fail_plan(dispatcher, "a constant of the query cannot be read"),
    }
}

} // verus!
