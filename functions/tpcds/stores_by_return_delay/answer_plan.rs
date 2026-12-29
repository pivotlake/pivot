//! The chain that runs in place of the plan: every step of the plan, one after the other. The
//! returns of the month are found first: the scan of the returns only reads the row groups
//! that can have a day of the month, and the scan of the sales only decodes the sales of the
//! tickets of these returns.

mod join_then_filter;
mod kit_bound;
mod kit_compute;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_expression;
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

use self::kit_compute::compute_rows;
use self::kit_expression::{
    ExecExpression, and, arithmetic, case, column, compare, constant, expression_views,
};
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_group_columns::{
    aggregate_reads_computed_columns, functions_of_expressions, keys_of_expressions,
};
use self::kit_group_keys::can_be_group_keys;
use self::join_then_filter::{join_then_filter_is_one_join, rows_of_two_steps};
use self::kit_join::{
    columns_are_kept, equal_columns, join_on_equal_columns, joined_columns, keys_are_compared,
    keys_match, one_key_matches, two_keys_match, values_match,
};
use self::kit_join_order::{projected_rows_have_all_columns, select_row};
use self::kit_join_sides::join_keeping_first;
use self::kit_lost_rows::{join_misses_no_row, sends_all_but};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::int32_numbers;
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_value::{read_count_constant, read_int32_constant};
use self::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, select_rows_with_keys,
};
use self::plan_parts::{
    by_store, choose_number, compare_delay, count_late_returned, count_returned_between,
    count_soon_returned, counts_by_delay, counts_of_stores, dates_and_store, day_columns,
    days_of_month, delays_of_stores, first_stores, is_in_month, is_returned_on_day,
    is_returned_sale, is_sold_in_store, is_sold_on_day, key_of_day, key_only, return_and_day,
    return_columns, returned_sales, returns_of_month, sale_and_day, sale_columns, sales_on_days,
    store_and_classes, store_and_counts, store_and_dates, store_and_delay, store_columns,
    store_only,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::shared_batches::SharedBatches;
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is the first stores with their counts.
proof fn plan_is_first_stores(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == first_stores(tables, constants),
{
}

/// The type of the key of a day.
pub open spec fn day_types() -> Seq<Type> {
    seq![Type::Int32]
}

/// The types of the ticket, the item, the date and the customer of a return, and of the key of
/// its day.
pub open spec fn return_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32]
}

/// The types of the date and the store of a sale, and of the date of its return.
pub open spec fn returned_sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32]
}

/// The types of the ten columns that describe a store.
pub open spec fn description_types() -> Seq<Type> {
    seq![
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
    ]
}

/// The types of a store, the dates of a sale and its return, and the key of a day.
pub open spec fn sale_and_day_types() -> Seq<Type> {
    description_types() + seq![Type::Int32, Type::Int32, Type::Int32]
}

/// The types of a store, and of the days from a sale to its return.
pub open spec fn delay_types() -> Seq<Type> {
    description_types() + seq![Type::Int32]
}

/// The types of a store and its five counts.
pub open spec fn count_types() -> Seq<Type> {
    description_types() + seq![Type::Int128, Type::Int128, Type::Int128, Type::Int128, Type::Int128]
}

fn list_description_types() -> (types: Vec<Type>)
    ensures
        types@ == description_types(),
{
    let types = vec![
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
    ];
    assert(types@ =~= description_types());
    types
}

/// The types of a store, and after them `count` whole numbers of 32 bits.
fn list_types_with_numbers(count: usize) -> (types: Vec<Type>)
    ensures
        types@ == description_types() + Seq::new(count as nat, |i: int| Type::Int32),
        types.len() == 10 + count,
        forall|i: int| 0 <= i < 10 ==> #[trigger] types[i] == description_types()[i],
        forall|i: int| 10 <= i < 10 + count ==> #[trigger] types[i] == Type::Int32,
{
    let mut types = list_description_types();
    for added in 0..count
        invariant
            types@ == description_types() + Seq::new(added as nat, |i: int| Type::Int32),
    {
        types.push(Type::Int32);
        assert(types@ =~= description_types() + Seq::new((added + 1) as nat, |i: int| Type::Int32));
    }
    types
}

/// The keys of the days of the year and the month that are asked for.
fn find_days_of_month(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (days: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 5,
        accepts_table_types(3, tables[3].column_types()),
    ensures
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            days,
            days_of_month(rows_of_tables(tables@), constants.rows()[0]),
            day_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    assert(all_tables[3] == table_rows(tables[3].rows_by_row_group()));
    let columns = vec![6, 8, 0];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= day_columns());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[3], columns);
    let conditions = vec![
        compare(column(0), CompareType::Equal, constant(read_int32_constant(constants, 0))),
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 1))),
    ];
    assert(expression_views(conditions@) =~= is_in_month(given));
    let kept_days = keep_rows(all_days, conditions, &types);
    let columns = vec![2];
    proof {
        assert(read_columns(columns@) =~= key_of_day());
        assert(pick_columns(types@, columns@) =~= day_types());
    }
    pick_columns_of(kept_days, columns, Ghost(types@))
}

/// The returns of the month. Only the row groups that can have a day of the month are read.
fn find_returns_of_month(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (in_month: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 5,
        accepts_table_types(2, tables[2].column_types()),
        accepts_table_types(3, tables[3].column_types()),
    ensures
        in_month.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            in_month,
            returns_of_month(rows_of_tables(tables@), constants.rows()[0]),
            return_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));

    // The days of the month, once for the scan of the returns to know them, and once to join
    // the returns with.
    let day_types = vec![Type::Int32];
    assert(day_types@ =~= self::day_types());
    let days_with_keys = find_days_of_month(dispatcher, constants, tables);
    let days = find_days_of_month(dispatcher, constants, tables);
    let ghost day_rows = days_of_month(all_tables, given);

    let columns = vec![9, 2, 0, 3];
    let types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= return_columns());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
    }
    let key_chains = vec![days_with_keys];
    let key_columns = vec![0];
    let filter_columns = vec![2];
    let ghost key_rows = seq![day_rows];
    let ghost key_types = seq![day_types@];
    let all_returns = select_rows_with_keys(
        dispatcher,
        &tables[2],
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let ghost return_rows = project(all_tables[2], return_columns());
    let ghost is_lost = has_key_of_no_row(key_rows, seq![0usize], seq![2usize]);
    assert(sends_all_but(all_returns, return_rows, is_lost, types@));

    let (keys, keys_of_days) = (vec![2], vec![0]);
    let (kept, kept_of_days) = (vec![0, 1, 2, 3], vec![0]);
    proof {
        assert(equal_columns(keys@, 4, keys_of_days@) =~= is_returned_on_day());
        assert(joined_columns(kept@, 4, kept_of_days@) =~= return_and_day());
        assert(pick_columns(types@, kept@) + pick_columns(day_types@, kept_of_days@)
            =~= return_types());
    }
    let in_month = join_on_equal_columns(
        all_returns,
        days,
        (&types, &day_types),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    proof {
        projected_rows_have_all_columns(all_tables[2], return_columns());
        projected_rows_have_all_columns(
            filter(project(all_tables[3], day_columns()), is_in_month(given)),
            key_of_day(),
        );
        assert forall|row: Row, other: Row|
            #![trigger return_rows.count(row), day_rows.count(other)]
            return_rows.count(row) > 0 && is_lost(row) && day_rows.count(other)
                > 0 implies !passes_all(is_returned_on_day(), row + other) by {
            keys_are_compared(row, other, seq![2usize], seq![0usize]);
            one_key_matches(row, 2, other, 0);
            assert(equal_columns(seq![2usize], 4, seq![0usize]) =~= is_returned_on_day());
            if values_match(row[2], other[0]) {
                equal_values_have_a_key(day_rows, 0, other, row[2]);
                assert(key_rows[0] == day_rows);
            }
        }
        join_misses_no_row(
            in_month,
            (all_returns, return_rows, is_lost, types@),
            (days, day_rows, day_types@),
            is_returned_on_day(),
            return_and_day(),
            return_types(),
        );
    }
    in_month
}

/// The sales with a return in the month, once for each such return. Only the sales of the
/// tickets of these returns are decoded. The returns of the month are read once, by a chain
/// that the plan has to be run with.
fn find_returned_sales(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: (RecordBatchOperatorSpec, SharedBatches))
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 5,
        accepts_table_types(1, tables[1].column_types()),
        accepts_table_types(2, tables[2].column_types()),
        accepts_table_types(3, tables[3].column_types()),
    ensures
        result.0.worker_count() == worker_count(*dispatcher),
        result.1.source().worker_count() == worker_count(*dispatcher),
        sends_exactly(
            result.0,
            returned_sales(rows_of_tables(tables@), constants.rows()[0]),
            returned_sale_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));

    // The returns of the month have two readers: the scan of the sales, which has to know
    // their tickets, and the join of the sales with them.
    let return_types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    assert(return_types@ =~= self::return_types());
    let ghost return_rows = returns_of_month(all_tables, given);
    let all_returns = find_returns_of_month(dispatcher, constants, tables);
    let (mut readers, shared_returns) = share_rows(all_returns, 2);
    let ghost both_readers = readers@;
    let returns_with_keys = readers.pop().unwrap();
    let returns = readers.pop().unwrap();
    assert(returns_with_keys == both_readers[1] && returns == both_readers[0]);
    assert(sends_exactly(returns, return_rows, self::return_types()));
    assert(sends_exactly(returns_with_keys, return_rows, self::return_types()));

    let columns = vec![9, 2, 0, 3, 7];
    let sale_types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= sale_columns());
        assert(pick_columns(tables[1].column_types(), columns@) =~= sale_types@);
    }
    let key_chains = vec![returns_with_keys];
    let key_columns = vec![0];
    let filter_columns = vec![0];
    let ghost key_rows = seq![return_rows];
    let ghost key_types = seq![return_types@];
    let sales = select_rows_with_keys(
        dispatcher,
        &tables[1],
        columns,
        &sale_types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let ghost sale_rows = project(all_tables[1], sale_columns());
    let ghost is_lost = has_key_of_no_row(key_rows, seq![0usize], seq![0usize]);
    assert(sends_all_but(sales, sale_rows, is_lost, sale_types@));

    // Each of them with the returns of its ticket and its item, and then those of its customer:
    // pivot joins on two whole numbers much faster than on three columns.
    let (keys, keys_of_returns) = (vec![0, 1], vec![0, 1]);
    let (kept, kept_of_returns) = (vec![2, 4, 3], vec![2, 3]);
    let pair_types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    let ghost has_ticket_and_item = equal_columns(seq![0usize, 1], 5, seq![0usize, 1]);
    let ghost sale_and_return = joined_columns(seq![2usize, 4, 3], 5, seq![2usize, 3]);
    proof {
        assert(keys@ =~= seq![0usize, 1] && keys_of_returns@ =~= seq![0usize, 1]);
        assert(kept@ =~= seq![2usize, 4, 3] && kept_of_returns@ =~= seq![2usize, 3]);
        assert(pick_columns(sale_types@, kept@) + pick_columns(return_types@, kept_of_returns@)
            =~= pair_types@);
    }
    let pairs = join_on_equal_columns(
        sales,
        returns,
        (&sale_types, &return_types),
        (keys, keys_of_returns),
        (kept, kept_of_returns),
    );
    proof {
        projected_rows_have_all_columns(all_tables[1], sale_columns());
        projected_rows_have_all_columns(
            filter(
                product(project(all_tables[2], return_columns()), days_of_month(all_tables, given)),
                is_returned_on_day(),
            ),
            return_and_day(),
        );
        assert forall|row: Row, other: Row|
            #![trigger sale_rows.count(row), return_rows.count(other)]
            sale_rows.count(row) > 0 && is_lost(row) && return_rows.count(other)
                > 0 implies !passes_all(has_ticket_and_item, row + other) by {
            keys_are_compared(row, other, seq![0usize, 1], seq![0usize, 1]);
            two_keys_match(row, (0, 1), other, (0, 1));
            if values_match(row[0], other[0]) {
                equal_values_have_a_key(return_rows, 0, other, row[0]);
                assert(key_rows[0] == return_rows);
            }
        }
        join_misses_no_row(
            pairs,
            (sales, sale_rows, is_lost, sale_types@),
            (returns, return_rows, return_types@),
            has_ticket_and_item,
            sale_and_return,
            pair_types@,
        );
    }
    let conditions = vec![compare(column(2), CompareType::Equal, column(4))];
    assert(expression_views(conditions@) =~= equal_columns(seq![2usize], 3, seq![1usize]));
    let with_customer = keep_rows(pairs, conditions, &pair_types);
    let columns = vec![0, 1, 3];
    proof {
        assert(columns@ =~= seq![0usize, 1, 3]);
        assert(pick_columns(pair_types@, columns@) =~= returned_sale_types());
        sales_are_joined_in_two_steps(sale_rows, return_rows);
    }
    (pick_columns_of(with_customer, columns, Ghost(pair_types@)), shared_returns)
}

/// The join of the sales with the returns on the ticket and the item, and then the filter on
/// the customer, return the rows of the plan's join on all three.
proof fn sales_are_joined_in_two_steps(sales: Rows, returned: Rows)
    requires
        forall|row: Row| #[trigger] sales.count(row) > 0 ==> row.len() == 5,
        forall|row: Row| #[trigger] returned.count(row) > 0 ==> row.len() == 5,
    ensures
        project(
            filter(
                project(
                    filter(
                        product(sales, returned),
                        equal_columns(seq![0usize, 1], 5, seq![0usize, 1]),
                    ),
                    joined_columns(seq![2usize, 4, 3], 5, seq![2usize, 3]),
                ),
                equal_columns(seq![2usize], 3, seq![1usize]),
            ),
            read_columns(seq![0usize, 1, 3]),
        ) == project(filter(product(sales, returned), is_returned_sale()), dates_and_store()),
{
    let join_conditions = equal_columns(seq![0usize, 1], 5, seq![0usize, 1]);
    let join_outputs = joined_columns(seq![2usize, 4, 3], 5, seq![2usize, 3]);
    let filter_conditions = equal_columns(seq![2usize], 3, seq![1usize]);
    let filter_outputs = read_columns(seq![0usize, 1, 3]);
    assert forall|row: Row, other: Row|
        #![trigger sales.count(row), returned.count(other)]
        sales.count(row) > 0 && returned.count(other) > 0 implies rows_of_two_steps(
        join_conditions,
        join_outputs,
        filter_conditions,
        filter_outputs,
        row + other,
    ) == select_row(is_returned_sale(), dates_and_store(), row + other) by {
        let all_keys = seq![0usize, 1, 3];
        keys_are_compared(row, other, all_keys, all_keys);
        assert(equal_columns(all_keys, 5, all_keys) =~= is_returned_sale());
        assert(all_keys[0] == 0 && all_keys[1] == 1 && all_keys[2] == 3);
        assert(keys_match(row, all_keys, other, all_keys) == {
            &&& values_match(row[0], other[0])
            &&& values_match(row[1], other[1])
            &&& values_match(row[3], other[3])
        });
        keys_are_compared(row, other, seq![0usize, 1], seq![0usize, 1]);
        two_keys_match(row, (0, 1), other, (0, 1));
        columns_are_kept(row, other, seq![2usize, 4, 3], seq![2usize, 3]);
        let of_sale = pick_columns(row, seq![2usize, 4, 3]);
        let of_return = pick_columns(other, seq![2usize, 3]);
        keys_are_compared(of_sale, of_return, seq![2usize], seq![1usize]);
        one_key_matches(of_sale, 2, of_return, 1);
        columns_are_kept(of_sale, of_return, seq![0usize, 1], seq![0usize]);
        assert(joined_columns(seq![0usize, 1], 3, seq![0usize]) =~= filter_outputs);
        columns_are_kept(row, other, seq![2usize, 4], seq![2usize]);
        assert(joined_columns(seq![2usize, 4], 5, seq![2usize]) =~= dates_and_store());
        assert(pick_columns(of_sale, seq![0usize, 1]) + pick_columns(of_return, seq![0usize])
            =~= pick_columns(row, seq![2usize, 4]) + pick_columns(other, seq![2usize]));
    }
    join_then_filter_is_one_join(
        sales,
        returned,
        (join_conditions, join_outputs),
        (filter_conditions, filter_outputs),
        (is_returned_sale(), dates_and_store()),
    );
}

/// Each returned sale with the ten columns of its store, once for each day with the date of
/// the sale.
fn join_stores_and_days(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    returned: RecordBatchOperatorSpec,
    Ghost(given): Ghost<Row>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        tables.len() == 5,
        accepts_table_types(0, tables[0].column_types()),
        accepts_table_types(4, tables[4].column_types()),
        returned.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            returned,
            returned_sales(rows_of_tables(tables@), given),
            returned_sale_types(),
        ),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(sales, sales_on_days(rows_of_tables(tables@), given), sale_and_day_types()),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
        assert(all_tables[4] == table_rows(tables[4].rows_by_row_group()));
    }
    // The stores are few, so the join keeps them in memory.
    let columns = vec![0, 5, 16, 18, 19, 20, 21, 22, 23, 24, 25];
    let store_types = vec![
        Type::Int32,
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
    ];
    proof {
        assert(read_columns(columns@) =~= store_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= store_types@);
    }
    let stores = scan_rows(dispatcher, &tables[0], columns);
    let returned_types = vec![Type::Int32, Type::Int32, Type::Int32];
    assert(returned_types@ =~= returned_sale_types());
    let (keys, keys_of_sales) = (vec![0], vec![1]);
    let (kept, kept_of_sales) = (vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10], vec![0, 2]);
    let with_store_types = list_types_with_numbers(2);
    proof {
        assert(equal_columns(keys@, 11, keys_of_sales@) =~= is_sold_in_store());
        assert(joined_columns(kept@, 11, kept_of_sales@) =~= store_and_dates());
        assert(pick_columns(store_types@, kept@) =~= description_types());
        assert(pick_columns(returned_types@, kept_of_sales@) =~= Seq::new(2, |i: int| Type::Int32));
        assert(!description_types().contains(Type::Variant));
    }
    let with_stores = join_keeping_first(
        stores,
        returned,
        (&store_types, &returned_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    let ghost with_store_rows = project(
        filter(
            product(project(all_tables[0], store_columns()), returned_sales(all_tables, given)),
            is_sold_in_store(),
        ),
        store_and_dates(),
    );
    assert(sends_exactly(with_stores, with_store_rows, with_store_types@));

    let columns = vec![0];
    let day_types = vec![Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_only());
        assert(pick_columns(tables[4].column_types(), columns@) =~= day_types@);
    }
    let all_days = scan_rows(dispatcher, &tables[4], columns);
    let (keys, keys_of_days) = (vec![10], vec![0]);
    let (kept, kept_of_days) = (vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], vec![0]);
    proof {
        assert(equal_columns(keys@, 12, keys_of_days@) =~= is_sold_on_day());
        assert(joined_columns(kept@, 12, kept_of_days@) =~= sale_and_day());
        assert(pick_columns(with_store_types@, kept@) + pick_columns(day_types@, kept_of_days@)
            =~= sale_and_day_types());
    }
    join_on_equal_columns(
        with_stores,
        all_days,
        (&with_store_types, &day_types),
        (keys, keys_of_days),
        (kept, kept_of_days),
    )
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

/// The delay, which is in column 10, compared with the constant at `index`.
fn compare_delay_with(compare_type: CompareType, constants: &RecordBatch, index: usize) -> (condition:
    ExecExpression)
    requires
        constants.rows().len() == 1,
        index < constants.column_types().len(),
        constants.column_types()[index as int] == Type::Int32,
    ensures
        condition@ == compare_delay(compare_type, constants.rows()[0][index as int]),
{
    compare(column(10), compare_type, read_number(constants, index))
}

/// The constant at `first` for a row that the condition is true for, and the constant after it
/// for the others.
fn choose_constant(condition: ExecExpression, constants: &RecordBatch, first: usize) -> (chosen:
    ExecExpression)
    requires
        constants.rows().len() == 1,
        first < 20,
        first + 1 < constants.column_types().len(),
        constants.column_types()[first as int] == Type::Int32,
        constants.column_types()[first + 1] == Type::Int32,
    ensures
        chosen@ == choose_number(
            condition@,
            constants.rows()[0][first as int],
            constants.rows()[0][first + 1],
        ),
{
    let ghost given = constants.rows()[0];
    let ghost condition_view = condition@;
    let conditions = vec![condition];
    let results = vec![read_number(constants, first)];
    proof {
        assert(expression_views(conditions@) =~= seq![condition_view]);
        assert(expression_views(results@) =~= seq![Expression::Constant(given[first as int])]);
    }
    case(conditions, results, read_number(constants, first + 1))
}

/// What a return counts as for the class of delays whose four constants begin at `first`.
fn count_between(constants: &RecordBatch, first: usize) -> (count: ExecExpression)
    requires
        constants.rows().len() == 1,
        first < 18,
        first + 3 < constants.column_types().len(),
        constants.column_types()[first as int] == Type::Int32,
        constants.column_types()[first + 1] == Type::Int32,
        constants.column_types()[first + 2] == Type::Int32,
        constants.column_types()[first + 3] == Type::Int32,
    ensures
        count@ == count_returned_between(constants.rows()[0], first as int),
{
    let ghost given = constants.rows()[0];
    let both = vec![
        compare_delay_with(CompareType::Greater, constants, first),
        compare_delay_with(CompareType::LessEqual, constants, first + 1),
    ];
    assert(expression_views(both@) =~= seq![
        compare_delay(CompareType::Greater, given[first as int]),
        compare_delay(CompareType::LessEqual, given[first + 1]),
    ]);
    choose_constant(and(both), constants, first + 2)
}

/// The ten columns of a store, and what a row counts as in each of the five classes of delays.
fn list_store_and_classes(constants: &RecordBatch) -> (classes: Vec<ExecExpression>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        classes.len() == 15,
        expression_views(classes@) == store_and_classes(constants.rows()[0]),
{
    let soon = choose_constant(compare_delay_with(CompareType::LessEqual, constants, 2), constants, 3);
    let late = choose_constant(compare_delay_with(CompareType::Greater, constants, 17), constants, 18);
    let classes = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        column(5),
        column(6),
        column(7),
        column(8),
        column(9),
        soon,
        count_between(constants, 5),
        count_between(constants, 9),
        count_between(constants, 13),
        late,
    ];
    assert(expression_views(classes@) =~= store_and_classes(constants.rows()[0]));
    classes
}

/// The delay of each returned sale, with its store.
fn compute_delays_of_stores(
    sales: RecordBatchOperatorSpec,
    Ghost(all_tables): Ghost<Seq<Rows>>,
    Ghost(given): Ghost<Row>,
) -> (delays: RecordBatchOperatorSpec)
    requires
        sends_exactly(sales, sales_on_days(all_tables, given), sale_and_day_types()),
    ensures
        delays.worker_count() == sales.worker_count(),
        sends_exactly(delays, delays_of_stores(all_tables, given), delay_types()),
{
    let types = list_types_with_numbers(3);
    assert(types@ =~= sale_and_day_types());
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        column(5),
        column(6),
        column(7),
        column(8),
        column(9),
        arithmetic(column(11), ArithmeticOperator::Subtract, column(10), int32_numbers()),
    ];
    assert(expression_views(outputs@) =~= store_and_delay());
    let delay_types = list_types_with_numbers(1);
    assert(delay_types@ =~= self::delay_types());
    compute_rows(sales, outputs, &types, &delay_types)
}

/// The returns of each store, counted by their delay: what each row counts as in every class,
/// and then the sums of each store.
fn count_returns_of_stores(
    delays: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(all_tables): Ghost<Seq<Rows>>,
) -> (stores: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(delays, delays_of_stores(all_tables, constants.rows()[0]), delay_types()),
    ensures
        stores.worker_count() == delays.worker_count(),
        sends_exactly(stores, counts_of_stores(all_tables, constants.rows()[0]), count_types()),
{
    let ghost given = constants.rows()[0];
    let ghost delay_rows = delays_of_stores(all_tables, given);
    let delay_types = list_types_with_numbers(1);
    assert(delay_types@ =~= self::delay_types());
    let classes = list_store_and_classes(constants);
    let ghost expressions = store_and_classes(given);
    let class_types = list_types_with_numbers(5);
    let classified = compute_rows(delays, classes, &delay_types, &class_types);
    assert(sends_exactly(classified, project(delay_rows, expressions), class_types@));
    let keys = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    let sums = vec![
        GroupFunction::Sum(10),
        GroupFunction::Sum(11),
        GroupFunction::Sum(12),
        GroupFunction::Sum(13),
        GroupFunction::Sum(14),
    ];
    proof {
        sums_of_classes_are_counts(given, class_types@, keys@, sums@);
        aggregate_reads_computed_columns(delay_rows, expressions, keys@, sums@, class_types@);
    }
    let groups = group_rows(classified, keys, sums, &class_types);
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14];
    proof {
        assert(read_columns(columns@) =~= store_and_counts());
        assert(pick_columns(count_types(), columns@) =~= count_types());
    }
    pick_columns_of(groups, columns, Ghost(count_types()))
}

/// The sums of the five columns after the store are the counts of the plan, over the columns
/// that the store and the classes were calculated into.
proof fn sums_of_classes_are_counts(
    given: Row,
    types: Seq<Type>,
    keys: Seq<usize>,
    sums: Seq<GroupFunction>,
)
    requires
        types.len() == 15,
        forall|i: int| 0 <= i < 10 ==> #[trigger] types[i] == description_types()[i],
        forall|i: int| 10 <= i < 15 ==> #[trigger] types[i] == Type::Int32,
        keys == seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9],
        sums == seq![
            GroupFunction::Sum(10),
            GroupFunction::Sum(11),
            GroupFunction::Sum(12),
            GroupFunction::Sum(13),
            GroupFunction::Sum(14),
        ],
    ensures
        can_be_group_keys(types, keys),
        forall|i: int|
            0 <= i < sums.len() ==> {
                &&& (#[trigger] sums[i]).can_be_computed(types)
                &&& !(sums[i] is Min || sums[i] is Max)
            },
        keys_of_expressions(keys, store_and_classes(given)) == store_only(),
        functions_of_expressions(sums, store_and_classes(given), types) == counts_by_delay(given),
        group_types(types, keys, sums) == count_types(),
{
    let expressions = store_and_classes(given);
    assert(types[10] == Type::Int32 && types[11] == Type::Int32 && types[12] == Type::Int32
        && types[13] == Type::Int32 && types[14] == Type::Int32);
    assert(keys_of_expressions(keys, expressions) =~= store_only());
    assert(functions_of_expressions(sums, expressions, types) =~= counts_by_delay(given));
    assert(pick_columns(types, keys) =~= description_types());
    assert(group_types(types, keys, sums) =~= count_types());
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
        plan_is_first_stores(all_tables, given, functions@);
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
    }
    let row_count = read_count_constant(constants, 20);
    let offset = read_count_constant(constants, 21);

    let (returned, shared_returns) = find_returned_sales(dispatcher, constants, tables);
    let sales = join_stores_and_days(dispatcher, tables, returned, Ghost(given));
    let delays = compute_delays_of_stores(sales, Ghost(all_tables), Ghost(given));
    let stores = count_returns_of_stores(delays, constants, Ghost(all_tables));
    let ghost store_rows = counts_of_stores(all_tables, given);

    // The first stores by the columns that describe them.
    let order = vec![
        OrderBy::new(0, false, false),
        OrderBy::new(1, false, false),
        OrderBy::new(2, false, false),
        OrderBy::new(3, false, false),
        OrderBy::new(4, false, false),
        OrderBy::new(5, false, false),
        OrderBy::new(6, false, false),
        OrderBy::new(7, false, false),
        OrderBy::new(8, false, false),
        OrderBy::new(9, false, false),
    ];
    assert(sort_keys(order@) =~= by_store());
    let sorted = sort_and_limit_rows(stores, order, row_count, offset, Ghost(count_types()));
    let ghost answers = limit(sort(store_rows, by_store()), given[20], given[21]);
    assert(sends_in_order(sorted, answers, count_types()));
    // The whole plan runs with the returns that its two readers take their rows from.
    let whole = run_with_source(shared_returns, sorted);
    return_in_order(whole, Ghost(answers), Ghost(count_types()))
}

} // verus!
