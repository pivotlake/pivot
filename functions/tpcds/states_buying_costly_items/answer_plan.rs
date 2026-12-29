//! The chain that runs in place of the plan.
//!
//! The plan joins every store sale of the month with its item, its customer and the address
//! of the customer, and only then keeps the sales of the items that cost more than the factor
//! times the average price of their category: one sale in ten. The chain finds the average of
//! every category and the costly items first, from the table of items alone, and its scan of
//! the store sales only sends the sales of these items on a day of the month. The joins are
//! those of the plan, over a tenth of the rows. `cheap_sales` says why the sales that are left
//! out make no difference, and `averages_of_all_categories` why the averages of all categories do for the
//! averages of the plan, which are those of the categories with a sale.

mod averages_of_all_categories;
mod cheap_sales;
mod distinct_rows;
mod first_value_of_rows;
mod group_lost_rows;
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
mod lost_rows_of_both;
mod month_of_sales;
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

use self::averages_of_all_categories::{
    all_averages, all_categories, averages_have_texts, compared_with, has_texts_in,
    is_text_or_null, items_have_texts, plan_compares_with_all_averages,
    sold_items_have_categories,
};
use self::cheap_sales::{
    cheap_row_is_not_costly, costly_items, is_category_of_average, is_cheap,
    is_cheap_or_of_other_day, is_costly_item, is_left_out, is_not_costly, key_price_and_average,
    rated_items, row_with_cheap_price_is_cheap, rows_that_cannot_be_lost_are_sent,
    sale_left_out_is_cheap_or_of_other_day, sale_of_day_left_out_is_cheap,
};
use self::kit_compute::compute_rows;
use self::kit_expression::{
    arithmetic, cast, column, compare, constant, expression_views, fail_if, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{
    GroupFunction, aggregate_all_rows, distinct_rows, group_functions, group_rows, group_types,
};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_order::projected_rows_have_all_columns;
use self::kit_join_sides::join_keeping_first;
use self::kit_lost_rows::{
    filter_loses_no_other_rows, join_loses_no_other_rows, join_with_lost_loses_no_other_rows,
    sends_all_but,
};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::ExecNumberType;
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_value::{read_count_constant, read_int32_constant, read_int64_constant};
use self::month_of_sales::{month_and_count, month_and_count_are_right, smallest_value_and_count};
use self::page_select_for_plan::select_rows_with_keys;
use self::plan_parts::{
    address_columns, answers_for_month, answers_of_states, by_count_and_state,
    category_and_average, category_and_price, count_rows, customer_columns, days_of_month,
    first_three, first_two, has_enough, is_address_of_sale, is_average_of_category, is_costly,
    is_customer_of_sale, is_day_of_sale, is_in_month, is_item_of_sale, is_month_of_year,
    is_of_listed_category, item_columns, key_and_found_month, key_and_month, month_columns,
    months_of_plan, only_first, only_second, only_third, only_value, plan_is_its_parts,
    price_category_and_address, price_category_and_sale, price_category_and_state,
    price_state_and_average, sale_and_day, sale_columns, second_and_first, sold_in_states,
    sold_items, sold_of_plan, sold_on_days, sold_to_customers, states_of_costly, sum_and_count,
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
use sql_semantics::sql::expression::CompareType;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether these are the tables that the plan reads.
spec fn are_tables_of_plan(tables: Seq<Arc<ParquetTable>>) -> bool {
    &&& tables.len() == table_count()
    &&& forall|table: int|
        0 <= table < tables.len() ==> accepts_table_types(
            table,
            (#[trigger] tables[table]).column_types(),
        )
}

/// The types of an item: its key, its price and its category.
spec fn item_types() -> Seq<Type> {
    seq![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Utf8]
}

/// The types of an average and its category.
spec fn average_types() -> Seq<Type> {
    seq![Type::Float64, Type::Utf8]
}

/// The types of a sale: its customer, its day and its item.
spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32]
}

/// The types of a day: its key and the number of its month.
spec fn day_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32]
}

/// The types of a sold item on its day: price, category, customer, day and month.
spec fn on_day_types() -> Seq<Type> {
    seq![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]
}

/// The types of a sold item in its state: price, category and state.
spec fn sold_types() -> Seq<Type> {
    seq![Type::Decimal { precision: 7, scale: 2 }, Type::Utf8, Type::Utf8]
}

/// The types of the answer: a state and its count.
spec fn answer_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Int64]
}

/// The row of the sub-query: the number of the month that is asked for. It is the smallest of
/// the numbers that the days of the month have, and no value that can be known if they have
/// more numbers than the sub-query may return.
fn find_month(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (month: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        month.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            month,
            project(
                month_and_count(rows_of_tables(tables@)[3], constants.rows()[0]),
                only_value(constants.rows()[0][2]),
            ),
            seq![Type::Int32],
        ),
{
    let ghost given = constants.rows()[0];
    let ghost day_rows = rows_of_tables(tables@)[3];
    proof {
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(day_rows == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![6, 8, 3];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= month_columns());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[3], columns);
    let conditions = vec![
        compare(column(0), CompareType::Equal, constant(read_int32_constant(constants, 0))),
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 1))),
    ];
    assert(expression_views(conditions@) =~= is_month_of_year(given));
    let of_month = keep_rows(all_days, conditions, &types);
    let outputs = vec![column(2)];
    assert(expression_views(outputs@) =~= only_third());
    let one_number = vec![Type::Int32];
    assert(one_number@ =~= seq![Type::Int32]);
    let numbers = compute_rows(of_month, outputs, &types, &one_number);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(one_number@, columns@) =~= one_number@);
    }
    let months = pick_columns_of(numbers, columns, Ghost(one_number@));
    let keys = vec![0];
    proof {
        assert(read_columns(keys@) =~= only_first());
        assert(pick_columns(one_number@, keys@) =~= one_number@);
    }
    let each_once = distinct_rows(months, keys, &one_number);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(one_number@, columns@) =~= one_number@);
    }
    let each = pick_columns_of(each_once, columns, Ghost(one_number@));
    assert(sends_exactly(each, months_of_plan(day_rows, given), one_number@));
    let functions = vec![GroupFunction::Min(0), GroupFunction::CountStar];
    let value_and_count = vec![Type::Int32, Type::Int64];
    proof {
        assert(group_functions(functions@, one_number@) =~= smallest_value_and_count());
        assert(functions@.map_values(|function: GroupFunction| function.result_type(one_number@))
            =~= value_and_count@);
    }
    let smallest = aggregate_all_rows(each, functions, &one_number);
    let value = vec![
        fail_if(
            compare(
                column(1),
                CompareType::Greater,
                constant(read_int64_constant(constants, 2)),
            ),
            column(0),
        ),
    ];
    assert(expression_views(value@) =~= only_value(given[2]));
    compute_rows(smallest, value, &value_and_count, &one_number)
}

/// The days of the month: the key of each, and the number of the month.
fn find_days(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    month: RecordBatchOperatorSpec,
    Ghost(month_rows): Ghost<Rows>,
    Ghost(given): Ghost<Row>,
) -> (days: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        month.worker_count() == worker_count(*dispatcher),
        sends_exactly(month, project(month_rows, only_value(given[2])), seq![Type::Int32]),
    ensures
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            days,
            days_of_month(rows_of_tables(tables@)[2], month_rows, given),
            day_types(),
        ),
{
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let columns = vec![0, 3];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_and_month());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
        assert(types@ =~= day_types());
    }
    let all_days = scan_rows(dispatcher, &tables[2], columns);
    let one_number = vec![Type::Int32];
    assert(one_number@ =~= seq![Type::Int32]);
    let (keys, keys_of_month) = (vec![1], vec![0]);
    let (kept, kept_of_month) = (vec![0], vec![0]);
    proof {
        assert(equal_columns(keys@, 2, keys_of_month@) =~= is_in_month());
        assert(joined_columns(kept@, 2, kept_of_month@) =~= key_and_found_month());
        assert(pick_columns(one_number@, kept_of_month@) =~= seq![Type::Int32]);
        assert(pick_columns(types@, kept@) + pick_columns(one_number@, kept_of_month@)
            =~= day_types());
    }
    join_on_equal_columns(
        all_days,
        month,
        (&types, &one_number),
        (keys, keys_of_month),
        (kept, kept_of_month),
    )
}

/// The average price of the items of every category, and then the category.
fn find_all_averages(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (averages:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        averages.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            averages,
            all_averages(project(rows_of_tables(tables@)[6], category_and_price())),
            average_types(),
        ),
{
    let ghost items = project(rows_of_tables(tables@)[6], category_and_price());
    proof {
        assert(accepts_table_types(6, tables[6].column_types()));
        assert(rows_of_tables(tables@)[6] == table_rows(tables[6].rows_by_row_group()));
    }
    let columns = vec![12, 5];
    let types = vec![Type::Utf8, Type::Decimal { precision: 7, scale: 2 }];
    proof {
        assert(read_columns(columns@) =~= category_and_price());
        assert(pick_columns(tables[6].column_types(), columns@) =~= types@);
    }
    let all_items = scan_rows(dispatcher, &tables[6], columns);
    // The items have two readers: one lists their categories, and the join with these.
    let (mut readers, shared_items) = share_rows(all_items, 2);
    let ghost both_readers = readers@;
    let items_to_list = readers.pop().unwrap();
    let items_to_price = readers.pop().unwrap();
    assert(items_to_list == both_readers[1] && items_to_price == both_readers[0]);
    assert(sends_exactly(items_to_price, items, types@));
    assert(sends_exactly(items_to_list, items, types@));
    let keys = vec![0];
    let category_type = vec![Type::Utf8];
    proof {
        assert(read_columns(keys@) =~= only_first());
        assert(pick_columns(types@, keys@) =~= category_type@);
    }
    let categories = distinct_rows(items_to_list, keys, &types);
    assert(sends_exactly(categories, all_categories(items), category_type@));
    let (keys, keys_of_categories) = (vec![0], vec![0]);
    let (kept, kept_of_categories) = (vec![0, 1], vec![0]);
    let priced_types = vec![Type::Utf8, Type::Decimal { precision: 7, scale: 2 }, Type::Utf8];
    proof {
        assert(equal_columns(keys@, 2, keys_of_categories@) =~= is_of_listed_category());
        assert(joined_columns(kept@, 2, kept_of_categories@) =~= first_three());
        assert(pick_columns(category_type@, kept_of_categories@) =~= seq![Type::Utf8]);
        assert(pick_columns(types@, kept@) + pick_columns(category_type@, kept_of_categories@)
            =~= priced_types@);
    }
    let priced = join_on_equal_columns(
        items_to_price,
        categories,
        (&types, &category_type),
        (keys, keys_of_categories),
        (kept, kept_of_categories),
    );
    let keys = vec![0];
    let functions = vec![GroupFunction::Sum(1), GroupFunction::Count(1)];
    let sum_types = vec![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }, Type::Int64];
    proof {
        assert(read_columns(keys@) =~= only_first());
        assert(group_functions(functions@, priced_types@) =~= sum_and_count());
        assert(group_types(priced_types@, keys@, functions@) =~= sum_types@);
    }
    let sums = group_rows(priced, keys, functions, &priced_types);
    let outputs = vec![
        column(0),
        arithmetic(
            cast(column(1), ExecNumberType::Double),
            ArithmeticOperator::Divide,
            cast(column(2), ExecNumberType::Double),
            ExecNumberType::Double,
        ),
    ];
    assert(expression_views(outputs@) =~= category_and_average());
    let rated_types = vec![Type::Utf8, Type::Float64];
    let rated = compute_rows(sums, outputs, &sum_types, &rated_types);
    let columns = vec![1, 0];
    proof {
        assert(read_columns(columns@) =~= second_and_first());
        assert(pick_columns(rated_types@, columns@) =~= average_types());
    }
    let averages = pick_columns_of(rated, columns, Ghost(rated_types@));
    run_with_source(shared_items, averages)
}

/// The keys of the costly items: those whose price is more than the factor of the query times
/// the average of their category.
fn find_costly_items(
    listed: RecordBatchOperatorSpec,
    averages: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(listed_rows): Ghost<Rows>,
    Ghost(average_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        listed.worker_count() == averages.worker_count(),
        sends_exactly(listed, listed_rows, item_types()),
        sends_exactly(averages, average_rows, average_types()),
    ensures
        result matches Ok(costly) ==> {
            &&& costly.worker_count() == listed.worker_count()
            &&& sends_exactly(
                costly,
                costly_items(listed_rows, average_rows, constants.rows()[0]),
                seq![Type::Int32],
            )
        },
{
    let ghost given = constants.rows()[0];
    let types = vec![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Utf8];
    let types_of_averages = vec![Type::Float64, Type::Utf8];
    let (keys, keys_of_averages) = (vec![2], vec![1]);
    let (kept, kept_of_averages) = (vec![0, 1], vec![0]);
    let rated_types = vec![
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Float64,
    ];
    proof {
        assert(types@ =~= item_types());
        assert(types_of_averages@ =~= average_types());
        assert(equal_columns(keys@, 3, keys_of_averages@) =~= is_category_of_average());
        assert(joined_columns(kept@, 3, kept_of_averages@) =~= key_price_and_average());
        assert(pick_columns(types_of_averages@, kept_of_averages@) =~= seq![Type::Float64]);
        assert(pick_columns(types@, kept@) + pick_columns(types_of_averages@, kept_of_averages@)
            =~= rated_types@);
    }
    let rated = join_on_equal_columns(
        listed,
        averages,
        (&types, &types_of_averages),
        (keys, keys_of_averages),
        (kept, kept_of_averages),
    );
    assert(sends_exactly(rated, rated_items(listed_rows, average_rows), rated_types@));
    let factor = read_constant(constants, 3, &Type::Float64)?;
    let conditions = vec![
        compare(
            cast(column(1), ExecNumberType::Double),
            CompareType::Greater,
            arithmetic(factor, ArithmeticOperator::Multiply, column(2), ExecNumberType::Double),
        ),
    ];
    assert(expression_views(conditions@) =~= is_costly_item(given));
    let costly = keep_rows(rated, conditions, &rated_types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(rated_types@, columns@) =~= seq![Type::Int32]);
    }
    Ok(pick_columns_of(costly, columns, Ghost(rated_types@)))
}

/// The store sales of the costly items on a day of the month: the customer, the day and the
/// item of each. The items come first, because one sale in ten is of a costly item. The sales
/// are stored by their day, so the row groups of other days are left out as a whole.
fn scan_wanted_sales(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (costly, days): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    Ghost(costly_rows): Ghost<Rows>,
    Ghost(day_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        costly.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(costly, costly_rows, seq![Type::Int32]),
        sends_exactly(days, day_rows, day_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            sales,
            project(rows_of_tables(tables@)[1], sale_columns()),
            is_left_out(costly_rows, day_rows),
            sale_types(),
        ),
{
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(rows_of_tables(tables@)[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![3, 0, 2];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= sale_columns());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
        assert(types@ =~= sale_types());
    }
    let ghost key_rows = seq![costly_rows, day_rows];
    let ghost key_types = seq![seq![Type::Int32], day_types()];
    let ghost key_chains = seq![costly, days];
    let chains_with_keys = vec![costly, days];
    let (key_columns, filter_columns) = (vec![0, 0], vec![2, 1]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize]);
        assert(filter_columns@ =~= seq![2usize, 1usize]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[1],
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// The sold items of the days of the month, with the price and the category of each. The
/// chain has all of the plan's but for cheap ones.
fn find_sold_on_days(
    (listed, sales, days): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(listed_rows): Ghost<Rows>,
    Ghost(all_sales): Ghost<Rows>,
    Ghost(day_rows): Ghost<Rows>,
    Ghost(average_rows): Ghost<Rows>,
    Ghost(given): Ghost<Row>,
) -> (on_days: RecordBatchOperatorSpec)
    requires
        listed.worker_count() == sales.worker_count(),
        days.worker_count() == sales.worker_count(),
        sends_exactly(listed, listed_rows, item_types()),
        sends_all_but(
            sales,
            all_sales,
            is_left_out(costly_items(listed_rows, average_rows, given), day_rows),
            sale_types(),
        ),
        sends_exactly(days, day_rows, day_types()),
        forall|row: Row| #[trigger] listed_rows.count(row) > 0 ==> row.len() == 3,
        forall|row: Row| #[trigger] all_sales.count(row) > 0 ==> row.len() == 3,
        forall|row: Row| #[trigger] day_rows.count(row) > 0 ==> row.len() == 2,
        forall|row: Row| #[trigger] average_rows.count(row) > 0 ==> row.len() == 2,
    ensures
        on_days.worker_count() == sales.worker_count(),
        sends_all_but(
            on_days,
            sold_on_days(sold_items(listed_rows, all_sales), day_rows),
            is_cheap(average_rows, given),
            on_day_types(),
        ),
{
    let types = vec![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Utf8];
    let types_of_sales = vec![Type::Int32, Type::Int32, Type::Int32];
    let (keys, keys_of_sales) = (vec![0], vec![2]);
    let (kept, kept_of_sales) = (vec![1, 2], vec![0, 1]);
    let types_of_sold = vec![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
    ];
    proof {
        assert(types@ =~= item_types());
        assert(types_of_sales@ =~= sale_types());
        assert(equal_columns(keys@, 3, keys_of_sales@) =~= is_item_of_sale());
        assert(joined_columns(kept@, 3, kept_of_sales@) =~= price_category_and_sale());
        assert(pick_columns(types@, kept@) =~= seq![
            Type::Decimal { precision: 7, scale: 2 },
            Type::Utf8,
        ]);
        assert(pick_columns(types@, kept@) + pick_columns(types_of_sales@, kept_of_sales@)
            =~= types_of_sold@);
    }
    // The items are few, so the join keeps them in memory.
    let sold = join_keeping_first(
        listed,
        sales,
        (&types, &types_of_sales),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    let ghost costly_rows = costly_items(listed_rows, average_rows, given);
    let ghost is_lost_sale = is_left_out(costly_rows, day_rows);
    let ghost is_lost_sold = is_cheap_or_of_other_day(average_rows, given, day_rows);
    let ghost sold_rows = sold_items(listed_rows, all_sales);
    proof {
        assert forall|item: Row, sale: Row|
            #![trigger listed_rows.count(item), all_sales.count(sale)]
            all_sales.count(sale) > 0 && is_lost_sale(sale) && listed_rows.count(item) > 0
                && passes_all(is_item_of_sale(), item + sale) implies is_lost_sold(
            evaluate_each(price_category_and_sale(), item + sale),
        ) by {
            sale_left_out_is_cheap_or_of_other_day(
                listed_rows,
                average_rows,
                day_rows,
                given,
                item,
                sale,
            );
        }
        join_with_lost_loses_no_other_rows(
            sold,
            (listed, listed_rows, types@),
            (sales, all_sales, is_lost_sale, types_of_sales@),
            is_item_of_sale(),
            price_category_and_sale(),
            is_lost_sold,
            types_of_sold@,
        );
    }
    let types_of_days = vec![Type::Int32, Type::Int32];
    let (keys, keys_of_days) = (vec![3], vec![0]);
    let (kept, kept_of_days) = (vec![0, 1, 2], vec![0, 1]);
    let types_on_days = vec![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ];
    proof {
        assert(types_of_days@ =~= day_types());
        assert(equal_columns(keys@, 4, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 4, kept_of_days@) =~= sale_and_day());
        assert(pick_columns(types_of_days@, kept_of_days@) =~= day_types());
        assert(pick_columns(types_of_sold@, kept@) + pick_columns(types_of_days@, kept_of_days@)
            =~= types_on_days@);
        assert(types_on_days@ =~= on_day_types());
    }
    let on_days = join_on_equal_columns(
        sold,
        days,
        (&types_of_sold, &types_of_days),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    proof {
        projected_rows_have_all_columns(
            filter(product(listed_rows, all_sales), is_item_of_sale()),
            price_category_and_sale(),
        );
        assert forall|row: Row, day: Row|
            #![trigger sold_rows.count(row), day_rows.count(day)]
            sold_rows.count(row) > 0 && is_lost_sold(row) && day_rows.count(day) > 0 && passes_all(
                is_day_of_sale(),
                row + day,
            ) implies is_cheap(average_rows, given)(evaluate_each(sale_and_day(), row + day)) by {
            sale_of_day_left_out_is_cheap(average_rows, given, day_rows, row, day);
        }
        join_loses_no_other_rows(
            on_days,
            (sold, sold_rows, is_lost_sold, types_of_sold@),
            (days, day_rows, types_of_days@),
            is_day_of_sale(),
            sale_and_day(),
            is_cheap(average_rows, given),
            types_on_days@,
        );
    }
    on_days
}

/// The sold items with the state of the customer of each. The sold items are fewer than the
/// customers and than the addresses, so each join keeps them in memory and reads the table.
fn find_sold_in_states(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    on_days: RecordBatchOperatorSpec,
    Ghost(on_day_rows): Ghost<Rows>,
    Ghost(average_rows): Ghost<Rows>,
    Ghost(given): Ghost<Row>,
) -> (in_states: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        on_days.worker_count() == worker_count(*dispatcher),
        sends_all_but(on_days, on_day_rows, is_cheap(average_rows, given), on_day_types()),
        forall|row: Row| #[trigger] on_day_rows.count(row) > 0 ==> row.len() == 5,
    ensures
        in_states.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            in_states,
            sold_in_states(
                sold_to_customers(
                    on_day_rows,
                    project(rows_of_tables(tables@)[4], customer_columns()),
                ),
                project(rows_of_tables(tables@)[5], address_columns()),
            ),
            is_cheap(average_rows, given),
            sold_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost customer_rows = project(all_tables[4], customer_columns());
    let ghost address_rows = project(all_tables[5], address_columns());
    let ghost is_lost = is_cheap(average_rows, given);
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(all_tables[4] == table_rows(tables[4].rows_by_row_group()));
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(all_tables[5] == table_rows(tables[5].rows_by_row_group()));
    }
    let columns = vec![4, 0];
    let types_of_customers = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= customer_columns());
        assert(pick_columns(tables[4].column_types(), columns@) =~= types_of_customers@);
    }
    let customers = scan_rows(dispatcher, &tables[4], columns);
    let types_on_days = vec![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ];
    let (keys, keys_of_customers) = (vec![2], vec![1]);
    let (kept, kept_of_customers) = (vec![0, 1], vec![0]);
    let types_with_address = vec![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
    ];
    proof {
        assert(types_on_days@ =~= on_day_types());
        assert(equal_columns(keys@, 5, keys_of_customers@) =~= is_customer_of_sale());
        assert(joined_columns(kept@, 5, kept_of_customers@) =~= price_category_and_address());
        assert(pick_columns(types_on_days@, kept@) =~= seq![
            Type::Decimal { precision: 7, scale: 2 },
            Type::Utf8,
        ]);
        assert(pick_columns(types_on_days@, kept@) + pick_columns(
            types_of_customers@,
            kept_of_customers@,
        ) =~= types_with_address@);
    }
    let of_customers = join_keeping_first(
        on_days,
        customers,
        (&types_on_days, &types_of_customers),
        (keys, keys_of_customers),
        (kept, kept_of_customers),
    );
    let ghost of_customer_rows = sold_to_customers(on_day_rows, customer_rows);
    proof {
        assert forall|row: Row, customer: Row|
            #![trigger on_day_rows.count(row), customer_rows.count(customer)]
            on_day_rows.count(row) > 0 && is_lost(row) && customer_rows.count(customer) > 0
                && passes_all(is_customer_of_sale(), row + customer) implies is_lost(
            evaluate_each(price_category_and_address(), row + customer),
        ) by {
            let made = evaluate_each(price_category_and_address(), row + customer);
            assert(made[0] == row[0] && made[1] == row[1]);
            row_with_cheap_price_is_cheap(average_rows, given, row, made);
        }
        join_loses_no_other_rows(
            of_customers,
            (on_days, on_day_rows, is_lost, types_on_days@),
            (customers, customer_rows, types_of_customers@),
            is_customer_of_sale(),
            price_category_and_address(),
            is_lost,
            types_with_address@,
        );
    }
    let columns = vec![0, 8];
    let types_of_addresses = vec![Type::Int32, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= address_columns());
        assert(pick_columns(tables[5].column_types(), columns@) =~= types_of_addresses@);
    }
    let addresses = scan_rows(dispatcher, &tables[5], columns);
    let (keys, keys_of_addresses) = (vec![2], vec![0]);
    let (kept, kept_of_addresses) = (vec![0, 1], vec![1]);
    let types_in_states = vec![Type::Decimal { precision: 7, scale: 2 }, Type::Utf8, Type::Utf8];
    proof {
        assert(equal_columns(keys@, 3, keys_of_addresses@) =~= is_address_of_sale());
        assert(joined_columns(kept@, 3, kept_of_addresses@) =~= price_category_and_state());
        assert(pick_columns(types_with_address@, kept@) =~= seq![
            Type::Decimal { precision: 7, scale: 2 },
            Type::Utf8,
        ]);
        assert(pick_columns(types_with_address@, kept@) + pick_columns(
            types_of_addresses@,
            kept_of_addresses@,
        ) =~= types_in_states@);
        assert(types_in_states@ =~= sold_types());
    }
    let in_states = join_keeping_first(
        of_customers,
        addresses,
        (&types_with_address, &types_of_addresses),
        (keys, keys_of_addresses),
        (kept, kept_of_addresses),
    );
    proof {
        projected_rows_have_all_columns(
            filter(product(on_day_rows, customer_rows), is_customer_of_sale()),
            price_category_and_address(),
        );
        assert forall|row: Row, address: Row|
            #![trigger of_customer_rows.count(row), address_rows.count(address)]
            of_customer_rows.count(row) > 0 && is_lost(row) && address_rows.count(address) > 0
                && passes_all(is_address_of_sale(), row + address) implies is_lost(
            evaluate_each(price_category_and_state(), row + address),
        ) by {
            let made = evaluate_each(price_category_and_state(), row + address);
            assert(made[0] == row[0] && made[1] == row[1]);
            row_with_cheap_price_is_cheap(average_rows, given, row, made);
        }
        join_loses_no_other_rows(
            in_states,
            (of_customers, of_customer_rows, is_lost, types_with_address@),
            (addresses, address_rows, types_of_addresses@),
            is_address_of_sale(),
            price_category_and_state(),
            is_lost,
            types_in_states@,
        );
    }
    in_states
}

/// The states of the costly sales: each sold item is compared with the average of its
/// category, and no cheap one passes.
fn find_costly_states(
    in_states: RecordBatchOperatorSpec,
    averages: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(sold_rows): Ghost<Rows>,
    Ghost(average_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        in_states.worker_count() == averages.worker_count(),
        sends_all_but(
            in_states,
            sold_rows,
            is_cheap(average_rows, constants.rows()[0]),
            sold_types(),
        ),
        sends_exactly(averages, average_rows, average_types()),
        forall|row: Row| #[trigger] sold_rows.count(row) > 0 ==> row.len() == 3,
        forall|row: Row| #[trigger] average_rows.count(row) > 0 ==> row.len() == 2,
    ensures
        result matches Ok(states) ==> {
            &&& states.worker_count() == in_states.worker_count()
            &&& sends_exactly(
                states,
                states_of_costly(compared_with(sold_rows, average_rows), constants.rows()[0]),
                seq![Type::Utf8],
            )
        },
{
    let ghost given = constants.rows()[0];
    let types = vec![Type::Decimal { precision: 7, scale: 2 }, Type::Utf8, Type::Utf8];
    let types_of_averages = vec![Type::Float64, Type::Utf8];
    let (keys, keys_of_averages) = (vec![1], vec![1]);
    let (kept, kept_of_averages) = (vec![0, 2], vec![0]);
    let compared_types = vec![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Float64,
    ];
    proof {
        assert(types@ =~= sold_types());
        assert(types_of_averages@ =~= average_types());
        assert(equal_columns(keys@, 3, keys_of_averages@) =~= is_average_of_category());
        assert(joined_columns(kept@, 3, kept_of_averages@) =~= price_state_and_average());
        assert(pick_columns(types_of_averages@, kept_of_averages@) =~= seq![Type::Float64]);
        assert(pick_columns(types@, kept@) + pick_columns(types_of_averages@, kept_of_averages@)
            =~= compared_types@);
    }
    let compared = join_on_equal_columns(
        in_states,
        averages,
        (&types, &types_of_averages),
        (keys, keys_of_averages),
        (kept, kept_of_averages),
    );
    let ghost compared_rows = compared_with(sold_rows, average_rows);
    proof {
        assert forall|row: Row, average: Row|
            #![trigger sold_rows.count(row), average_rows.count(average)]
            sold_rows.count(row) > 0 && is_cheap(average_rows, given)(row) && average_rows.count(
                average,
            ) > 0 && passes_all(is_average_of_category(), row + average) implies is_not_costly(
            given,
        )(evaluate_each(price_state_and_average(), row + average)) by {
            cheap_row_is_not_costly(average_rows, given, row, average);
        }
        join_loses_no_other_rows(
            compared,
            (in_states, sold_rows, is_cheap(average_rows, given), types@),
            (averages, average_rows, types_of_averages@),
            is_average_of_category(),
            price_state_and_average(),
            is_not_costly(given),
            compared_types@,
        );
    }
    let factor = read_constant(constants, 3, &Type::Float64)?;
    let conditions = vec![
        compare(
            cast(column(0), ExecNumberType::Double),
            CompareType::Greater,
            arithmetic(factor, ArithmeticOperator::Multiply, column(2), ExecNumberType::Double),
        ),
    ];
    assert(expression_views(conditions@) =~= is_costly(given));
    let costly = keep_rows(compared, conditions, &compared_types);
    proof {
        filter_loses_no_other_rows(
            costly,
            compared,
            compared_rows,
            is_costly(given),
            is_not_costly(given),
            compared_types@,
        );
        rows_that_cannot_be_lost_are_sent(
            costly,
            filter(compared_rows, is_costly(given)),
            is_not_costly(given),
            compared_types@,
        );
    }
    let columns = vec![1];
    proof {
        assert(read_columns(columns@) =~= only_second());
        assert(pick_columns(compared_types@, columns@) =~= seq![Type::Utf8]);
    }
    Ok(pick_columns_of(costly, columns, Ghost(compared_types@)))
}

/// The states that have as many costly sales as the query asks for, with their counts, in the
/// order of the answer.
fn count_states(
    states: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(state_rows): Ghost<Rows>,
) -> (counted: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        sends_exactly(states, state_rows, seq![Type::Utf8]),
    ensures
        counted.worker_count() == states.worker_count(),
        sends_in_order(
            counted,
            answers_of_states(state_rows, constants.rows()[0]),
            answer_types(),
        ),
{
    let ghost given = constants.rows()[0];
    let state_type = vec![Type::Utf8];
    assert(state_type@ =~= seq![Type::Utf8]);
    let keys = vec![0];
    let functions = vec![GroupFunction::CountStar];
    let counted_types = vec![Type::Utf8, Type::Int64];
    proof {
        assert(read_columns(keys@) =~= only_first());
        assert(group_functions(functions@, state_type@) =~= count_rows());
        assert(group_types(state_type@, keys@, functions@) =~= counted_types@);
        assert(counted_types@ =~= answer_types());
    }
    let counts = group_rows(states, keys, functions, &state_type);
    let conditions = vec![
        compare(
            column(1),
            CompareType::GreaterEqual,
            constant(read_int64_constant(constants, 4)),
        ),
    ];
    assert(expression_views(conditions@) =~= has_enough(given));
    let enough = keep_rows(counts, conditions, &counted_types);
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= first_two());
        assert(pick_columns(counted_types@, columns@) =~= counted_types@);
    }
    let picked = pick_columns_of(enough, columns, Ghost(counted_types@));
    let row_count = read_count_constant(constants, 5);
    let offset = read_count_constant(constants, 6);
    let order = vec![OrderBy::new(1, false, true), OrderBy::new(0, false, true)];
    assert(sort_keys(order@) =~= by_count_and_state());
    sort_and_limit_rows(picked, order, row_count, offset, Ghost(counted_types@))
}

/// The answer of the plan for the smallest number of the month.
fn answer_for_smallest_month(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
        forall|row: Row|
            #[trigger] rows_of_tables(tables@)[6].count(row) > 0 ==> is_text_or_null(row[12]),
        tables[6] == tables[0],
    ensures
        result matches Ok(answer) ==> sends_in_order(
            answer,
            answers_for_month(
                rows_of_tables(tables@),
                constants.rows()[0],
                month_and_count(rows_of_tables(tables@)[3], constants.rows()[0]),
            ),
            answer_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost month_rows = month_and_count(all_tables[3], given);
    let ghost day_rows = days_of_month(all_tables[2], month_rows, given);
    let ghost items = project(all_tables[6], category_and_price());
    let ghost average_rows = all_averages(items);
    let ghost listed_rows = project(all_tables[0], item_columns());
    let ghost costly_rows = costly_items(listed_rows, average_rows, given);
    let ghost all_sales = project(all_tables[1], sale_columns());
    let ghost sold_rows = sold_of_plan(all_tables, month_rows, given);
    let ghost on_day_rows = sold_on_days(sold_items(listed_rows, all_sales), day_rows);
    proof {
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
        assert(all_tables[6] == table_rows(tables[6].rows_by_row_group()));
        assert(all_tables[6] == all_tables[0]);
        items_have_texts(all_tables[6]);
        averages_have_texts(items);
        sold_items_have_categories(all_tables, all_sales, month_rows, given);
        plan_compares_with_all_averages(sold_rows, items, given);
        projected_rows_have_all_columns(all_tables[0], item_columns());
        projected_rows_have_all_columns(all_tables[1], sale_columns());
        projected_rows_have_all_columns(
            filter(
                product(
                    project(all_tables[2], key_and_month()),
                    project(month_rows, only_value(given[2])),
                ),
                is_in_month(),
            ),
            key_and_found_month(),
        );
        projected_rows_have_all_columns(
            filter(product(sold_items(listed_rows, all_sales), day_rows), is_day_of_sale()),
            sale_and_day(),
        );
    }
    // The month and its days. The days have two readers: the scan of the sales, which has to
    // know their keys, and the join of the sales with them.
    let month = find_month(dispatcher, constants, tables);
    let all_days = find_days(dispatcher, tables, month, Ghost(month_rows), Ghost(given));
    let (mut day_readers, shared_days) = share_rows(all_days, 2);
    let ghost both_day_readers = day_readers@;
    let day_keys = day_readers.pop().unwrap();
    let days = day_readers.pop().unwrap();
    assert(day_keys == both_day_readers[1] && days == both_day_readers[0]);
    assert(sends_exactly(days, day_rows, day_types()));
    assert(sends_exactly(day_keys, day_rows, day_types()));

    // The average of every category, for the costly items and for the comparison at the end.
    let all_of_averages = find_all_averages(dispatcher, tables);
    let (mut average_readers, shared_averages) = share_rows(all_of_averages, 2);
    let ghost both_average_readers = average_readers@;
    let averages_to_rate = average_readers.pop().unwrap();
    let averages = average_readers.pop().unwrap();
    assert(averages_to_rate == both_average_readers[1] && averages == both_average_readers[0]);
    assert(sends_exactly(averages, average_rows, average_types()));
    assert(sends_exactly(averages_to_rate, average_rows, average_types()));

    // The items, for their keys and for the join with the sales.
    let columns = vec![0, 5, 12];
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(read_columns(columns@) =~= item_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= item_types());
    }
    let all_listed = scan_rows(dispatcher, &tables[0], columns);
    let (mut listed_readers, shared_listed) = share_rows(all_listed, 2);
    let ghost both_listed_readers = listed_readers@;
    let listed_to_rate = listed_readers.pop().unwrap();
    let listed = listed_readers.pop().unwrap();
    assert(listed_to_rate == both_listed_readers[1] && listed == both_listed_readers[0]);
    assert(sends_exactly(listed, listed_rows, item_types()));
    assert(sends_exactly(listed_to_rate, listed_rows, item_types()));
    let costly = find_costly_items(
        listed_to_rate,
        averages_to_rate,
        constants,
        Ghost(listed_rows),
        Ghost(average_rows),
    )?;

    let sales = scan_wanted_sales(
        dispatcher,
        tables,
        (costly, day_keys),
        Ghost(costly_rows),
        Ghost(day_rows),
    );
    let on_days = find_sold_on_days(
        (listed, sales, days),
        Ghost(listed_rows),
        Ghost(all_sales),
        Ghost(day_rows),
        Ghost(average_rows),
        Ghost(given),
    );
    let in_states = find_sold_in_states(
        dispatcher,
        tables,
        on_days,
        Ghost(on_day_rows),
        Ghost(average_rows),
        Ghost(given),
    );
    let states = find_costly_states(
        in_states,
        averages,
        constants,
        Ghost(sold_rows),
        Ghost(average_rows),
    )?;
    let ghost state_rows = states_of_costly(compared_with(sold_rows, average_rows), given);
    let counted = count_states(states, constants, Ghost(state_rows));
    // The whole plan runs with the three sources that its readers take their rows from.
    let with_listed = run_with_source(shared_listed, counted);
    let with_averages = run_with_source(shared_averages, with_listed);
    Ok(run_with_source(shared_days, with_averages))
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
        tables[3] == tables[2],
        tables[6] == tables[0],
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost month_rows = month_and_count(all_tables[3], given);
    let ghost answers = answers_for_month(all_tables, given, month_rows);
    proof {
        assert(all_tables[3] == table_rows(tables[3].rows_by_row_group()));
        assert(all_tables[6] == table_rows(tables[6].rows_by_row_group()));
        each_row_is_in_a_row_group(tables[3].rows_by_row_group(), |row: Row| accepts_row(3, row));
        each_row_is_in_a_row_group(tables[6].rows_by_row_group(), |row: Row| accepts_row(6, row));
        assert forall|row: Row| #[trigger] all_tables[3].count(row) > 0 implies is_null_or::<i32>(
            row,
            3,
        ) by {
            assert(accepts_row(3, row));
        }
        assert forall|row: Row| #[trigger] all_tables[6].count(row) > 0 implies is_text_or_null(
            row[12],
        ) by {
            assert(accepts_row(6, row));
            assert(is_null_or::<&[u8]>(row, 12));
        }
        month_and_count_are_right(all_tables[3], given);
    }
    match answer_for_smallest_month(dispatcher, constants, tables) {
        Ok(found) => {
            let answer = return_in_order(found, Ghost(answers), Ghost(answer_types()));
            proof {
                assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                    answer.can_send(sent, true) implies is_an_answer(
                    sent,
                    plan_answers(all_tables, given, functions@),
                ) by {
                    assert(is_an_answer(sent, answers));
                    let output = choose|output: Seq<Row>| #[trigger]
                        arrive_in_order(sent, output) && answers(output);
                    plan_is_its_parts(all_tables, given, functions@, month_rows, output);
                }
            }
            answer
        },
        Err(_) => fail_plan(dispatcher, "a constant of the query cannot be read"),
    }
}

} // verus!
