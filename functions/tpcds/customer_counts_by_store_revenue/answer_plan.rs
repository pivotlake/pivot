//! The chain that runs in place of the plan. It joins what the plan joins, on fewer rows:
//!
//! - the scans of the sales by catalog and on the web only send the sales of an item of the
//!   class on a day of the month, and each kind is joined with the items and the days before
//!   the two are taken together,
//! - the stores are joined with the addresses first, which leaves the few addresses in a
//!   county with a store, and the scan of the customers only sends the customers at one of
//!   those addresses,
//! - the first and the last month of the store sales, which are two sub-queries of one value,
//!   are joined with the days before the store sales are read, and the scan of the store sales
//!   only sends the sales to one of the customers on one of these days (the customers are
//!   the filter that is tested for every row, since they are few),
//! - the store sales are joined with the addresses near stores, and the join keeps only the
//!   price and the customer of a sale.

mod addresses_near_stores;
mod cast_to_whole_number;
mod column_types;
mod customers_of_sales;
mod distinct_rows;
mod first_value_of_rows;
mod join_of_united_rows;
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
mod kit_join_ranges;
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
mod lost_rows_of_both;
mod lost_rows_of_filters;
mod months_of_sales;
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
mod regrouped_joins;
mod rows_with_keys_of_joins;
mod sales_of_customers;
mod steps_of_revenues;
mod unread_columns;

use self::cast_to_whole_number::cast_floats_to_whole_numbers;
use self::column_types::{
    answer_types, count_types, create_address_types, create_answer_types,
    create_count_types, create_float_types, create_four_number_types, create_item_types,
    create_one_number_types, create_price_and_customer_types, create_revenue_only_types,
    create_sale_in_months_types, create_sale_of_item_types,
    create_sale_on_day_types, create_sale_to_customer_types, create_sale_with_customer_types,
    create_store_sale_types, create_store_types, create_three_number_types,
    create_two_number_types, create_value_and_count_types, float_types, four_number_types,
    item_types, one_number_types, price_and_customer_types, revenue_only_types, revenue_types,
    sale_in_months_types, sale_of_item_types, sale_on_day_types,
    sale_to_customer_types, sale_with_customer_types, store_sale_types, three_number_types, two_number_types, value_and_count_types,
};
use self::addresses_near_stores::{
    customer_of_price, is_address_near_store, is_sale_at_near_address,
    key_of_address, price_and_customer_of_sale, prices_at_near_addresses, sum_of_first_column,
};
use self::customers_of_sales::{
    customers_at_near_addresses, customers_near_stores, customers_near_stores_are_of_plan,
    remote_sales_in_month, selected_remote_sales, selected_sales_in_month,
};
use self::kit_compute::compute_rows;
use self::kit_expression::{
    arithmetic, cast, column, compare, constant, expression_views, fail_if,
    read_constant, round,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{
    GroupFunction, aggregate_all_rows, distinct_rows, group_functions, group_rows, group_types,
};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_ranges::{compared_columns, join_on_compared_columns};
use self::kit_join_sides::join_keeping_first;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, int32_numbers};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::{read_count_constant, read_int32_constant, read_int64_constant};
use self::months_of_sales::{
    month_and_count, month_and_count_are_right, smallest_value_and_count,
};
use self::page_select_for_plan::{select_rows_with_keys};
use self::plan_parts::{
    address_columns, by_step, catalog_sale_columns, count_of_rows,
    counts_by_step, counts_for_right_months_are_an_answer, customer_and_address, customer_columns,
    customer_of_sale, day_and_month, day_columns, days_of_month, first_column,
    first_counts, first_eleven_columns, first_five_columns, first_four_columns,
    first_months_of_plan, first_nine_columns, first_six_columns, first_three_columns,
    is_customer_of_remote_sale, is_customer_of_sale, is_day_of_remote_sale, is_day_of_sale,
    is_in_month, is_item_of_sale, is_month_of_year, is_of_class, item_columns, items_of_class, last_months_of_plan, later_month,
    later_months, month_columns, only_value, revenue_in_steps,
    revenue_only, step_count_and_start, steps_of_customers, store_columns,
    store_sale_columns, store_sales_of_plan, sum_of_prices, web_sale_columns,
};
use self::sales_of_customers::{
    days_from_month, days_in_months, days_of_store_sales, is_day_from_month, is_day_until_month,
    kept_sales_make_the_revenues_of_plan, near_addresses_of_plan, revenues_near_stores,
    sales_in_months, selected_sales_in_months, selected_store_sales,
};
use self::steps_of_revenues::steps_are_of_plan;
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RangeCompare, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::facts::table_rows::each_row_is_in_a_row_group;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::CompareType;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{project, read_columns};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Whether these are the eleven tables of the plan, with the types that pivot says they have.
pub open spec fn are_tables_of_plan(tables: Seq<Arc<ParquetTable>>) -> bool {
    &&& tables.len() == table_count()
    &&& forall|table: int|
        0 <= table < tables.len() ==> accepts_table_types(
            table,
            (#[trigger] tables[table]).column_types(),
        )
}

/// The items of the category and the class that are asked for.
fn find_items_of_class(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(items) ==> {
            &&& items.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                items,
                items_of_class(rows_of_tables(tables@)[5], constants.rows()[0]),
                item_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(rows_of_tables(tables@)[5] == table_rows(tables[5].rows_by_row_group()));
    }
    let columns = vec![0, 12, 10];
    let types = create_item_types();
    proof {
        assert(read_columns(columns@) =~= item_columns());
        assert(pick_columns(tables[5].column_types(), columns@) =~= types@);
    }
    let all_items = scan_rows(dispatcher, &tables[5], columns);
    let category = read_constant(constants, 0, &Type::Utf8)?;
    let class = read_constant(constants, 1, &Type::Utf8)?;
    let conditions = vec![
        compare(column(1), CompareType::Equal, category),
        compare(column(2), CompareType::Equal, class),
    ];
    assert(expression_views(conditions@) =~= is_of_class(given));
    Ok(keep_rows(all_items, conditions, &types))
}

/// The days of the month that is asked for.
fn find_days_of_month(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (days: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            days,
            days_of_month(rows_of_tables(tables@)[6], constants.rows()[0]),
            three_number_types(),
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(6, tables[6].column_types()));
        assert(rows_of_tables(tables@)[6] == table_rows(tables[6].rows_by_row_group()));
    }
    let columns = vec![0, 8, 6];
    let types = create_three_number_types();
    proof {
        assert(read_columns(columns@) =~= day_columns());
        assert(pick_columns(tables[6].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[6], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 2))),
        compare(column(2), CompareType::Equal, constant(read_int32_constant(constants, 3))),
    ];
    assert(expression_views(conditions@) =~= is_in_month(given));
    keep_rows(all_days, conditions, &types)
}

/// Of the sales of one kind, of which `columns` are the day, the customer and the item, those
/// on one of the days that `days` sends of one of the items that `items` sends. The days are
/// the first filter.
fn select_remote_sales(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    days: RecordBatchOperatorSpec,
    items: RecordBatchOperatorSpec,
    Ghost(day_rows): Ghost<Rows>,
    Ghost(item_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        columns.len() == 3,
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == three_number_types(),
        days.worker_count() == worker_count(*dispatcher),
        items.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, day_rows, three_number_types()),
        sends_exactly(items, item_rows, item_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            selected_remote_sales(
                project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
                day_rows,
                item_rows,
            ),
            three_number_types(),
        ),
{
    let types = create_three_number_types();
    let key_chains = vec![days, items];
    let key_columns = vec![0, 0];
    let filter_columns = vec![0, 2];
    let ghost key_rows = seq![day_rows, item_rows];
    let ghost key_types = seq![three_number_types(), item_types()];
    proof {
        assert(key_columns@ =~= seq![0usize, 0]);
        assert(filter_columns@ =~= seq![0usize, 2]);
    }
    select_rows_with_keys(
        dispatcher,
        table,
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// The sales with their items and their days.
fn join_remote_sales(
    sales: RecordBatchOperatorSpec,
    items: RecordBatchOperatorSpec,
    days: RecordBatchOperatorSpec,
    Ghost(sale_rows): Ghost<Rows>,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(day_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        items.worker_count() == sales.worker_count(),
        days.worker_count() == sales.worker_count(),
        sends_exactly(sales, sale_rows, three_number_types()),
        sends_exactly(items, item_rows, item_types()),
        sends_exactly(days, day_rows, three_number_types()),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(
            joined,
            remote_sales_in_month(sale_rows, item_rows, day_rows),
            sale_on_day_types(),
        ),
{
    let types = create_three_number_types();
    let types_of_items = create_item_types();
    let (keys, keys_of_items) = (vec![2], vec![0]);
    let (kept, kept_of_items) = (vec![0, 1, 2], vec![0, 1, 2]);
    proof {
        assert(equal_columns(keys@, 3, keys_of_items@) =~= is_item_of_sale());
        assert(joined_columns(kept@, 3, kept_of_items@) =~= first_six_columns());
        assert(pick_columns(types_of_items@, kept_of_items@) =~= item_types());
        assert(pick_columns(types@, kept@) + pick_columns(types_of_items@, kept_of_items@)
            =~= sale_of_item_types());
    }
    let of_items = join_on_equal_columns(
        sales,
        items,
        (&types, &types_of_items),
        (keys, keys_of_items),
        (kept, kept_of_items),
    );
    let types_of_sales = create_sale_of_item_types();
    let types_of_days = create_three_number_types();
    let (keys, keys_of_days) = (vec![0], vec![0]);
    let (kept, kept_of_days) = (vec![0, 1, 2, 3, 4, 5], vec![0, 1, 2]);
    proof {
        assert(equal_columns(keys@, 6, keys_of_days@) =~= is_day_of_remote_sale());
        assert(joined_columns(kept@, 6, kept_of_days@) =~= first_nine_columns());
        assert(pick_columns(types_of_days@, kept_of_days@) =~= three_number_types());
        assert(pick_columns(types_of_sales@, kept@) + pick_columns(types_of_days@, kept_of_days@)
            =~= sale_on_day_types());
    }
    join_on_equal_columns(
        of_items,
        days,
        (&types_of_sales, &types_of_days),
        (keys, keys_of_days),
        (kept, kept_of_days),
    )
}

/// The sales by catalog and on the web of an item of the class on a day of the month, with
/// their items and their days. The items and the days each have four readers: for each kind of
/// sale, the scan, which has to know their keys, and the join with them.
fn find_remote_sales(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    mut items: Vec<RecordBatchOperatorSpec>,
    mut days: Vec<RecordBatchOperatorSpec>,
    Ghost(given): Ghost<Row>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        items.len() == 4,
        days.len() == 4,
        forall|i: int|
            0 <= i < 4 ==> {
                &&& (#[trigger] items[i]).worker_count() == worker_count(*dispatcher)
                &&& sends_exactly(
                    items[i],
                    items_of_class(rows_of_tables(tables@)[5], given),
                    item_types(),
                )
            },
        forall|i: int|
            0 <= i < 4 ==> {
                &&& (#[trigger] days[i]).worker_count() == worker_count(*dispatcher)
                &&& sends_exactly(
                    days[i],
                    days_of_month(rows_of_tables(tables@)[6], given),
                    three_number_types(),
                )
            },
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            selected_sales_in_month(rows_of_tables(tables@), given),
            sale_on_day_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost item_rows = items_of_class(all_tables[5], given);
    let ghost day_rows = days_of_month(all_tables[6], given);
    let ghost all_items = items@;
    let ghost all_days = days@;
    let items_on_web = items.pop().unwrap();
    let items_with_keys_on_web = items.pop().unwrap();
    let items_by_catalog = items.pop().unwrap();
    let items_with_keys_by_catalog = items.pop().unwrap();
    let days_on_web = days.pop().unwrap();
    let days_with_keys_on_web = days.pop().unwrap();
    let days_by_catalog = days.pop().unwrap();
    let days_with_keys_by_catalog = days.pop().unwrap();
    proof {
        assert(items_on_web == all_items[3] && items_with_keys_on_web == all_items[2]);
        assert(items_by_catalog == all_items[1] && items_with_keys_by_catalog == all_items[0]);
        assert(days_on_web == all_days[3] && days_with_keys_on_web == all_days[2]);
        assert(days_by_catalog == all_days[1] && days_with_keys_by_catalog == all_days[0]);
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(all_tables[3] == table_rows(tables[3].rows_by_row_group()));
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(all_tables[4] == table_rows(tables[4].rows_by_row_group()));
    }

    let columns = vec![0, 3, 15];
    proof {
        assert(read_columns(columns@) =~= catalog_sale_columns());
        assert(pick_columns(tables[3].column_types(), columns@) =~= three_number_types());
    }
    let by_catalog = select_remote_sales(
        dispatcher,
        &tables[3],
        columns,
        days_with_keys_by_catalog,
        items_with_keys_by_catalog,
        Ghost(day_rows),
        Ghost(item_rows),
    );
    let ghost catalog_rows = selected_remote_sales(
        project(all_tables[3], catalog_sale_columns()),
        day_rows,
        item_rows,
    );
    assert(sends_exactly(by_catalog, catalog_rows, three_number_types()));
    let by_catalog_in_month = join_remote_sales(
        by_catalog,
        items_by_catalog,
        days_by_catalog,
        Ghost(catalog_rows),
        Ghost(item_rows),
        Ghost(day_rows),
    );

    let columns = vec![0, 4, 3];
    proof {
        assert(read_columns(columns@) =~= web_sale_columns());
        assert(pick_columns(tables[4].column_types(), columns@) =~= three_number_types());
    }
    let on_web = select_remote_sales(
        dispatcher,
        &tables[4],
        columns,
        days_with_keys_on_web,
        items_with_keys_on_web,
        Ghost(day_rows),
        Ghost(item_rows),
    );
    let ghost web_rows = selected_remote_sales(
        project(all_tables[4], web_sale_columns()),
        day_rows,
        item_rows,
    );
    assert(sends_exactly(on_web, web_rows, three_number_types()));
    let on_web_in_month = join_remote_sales(
        on_web,
        items_on_web,
        days_on_web,
        Ghost(web_rows),
        Ghost(item_rows),
        Ghost(day_rows),
    );

    let types = create_sale_on_day_types();
    proof {
        assert(sends_exactly(
            by_catalog_in_month,
            remote_sales_in_month(catalog_rows, item_rows, day_rows),
            sale_on_day_types(),
        ));
        assert(sends_exactly(
            on_web_in_month,
            remote_sales_in_month(web_rows, item_rows, day_rows),
            sale_on_day_types(),
        ));
    }
    unite_rows(by_catalog_in_month, on_web_in_month, &types)
}

/// The key of each address, once for every store in its county and state. The stores are the
/// side that is kept in memory.
fn find_addresses_near_stores(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (near:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        near.worker_count() == worker_count(*dispatcher),
        sends_exactly(near, near_addresses_of_plan(rows_of_tables(tables@)), one_number_types()),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![23, 24];
    let types_of_stores = create_store_types();
    proof {
        assert(read_columns(columns@) =~= store_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types_of_stores@);
    }
    let stores = scan_rows(dispatcher, &tables[0], columns);
    let columns = vec![0, 7, 8];
    let types_of_addresses = create_address_types();
    proof {
        assert(read_columns(columns@) =~= address_columns());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types_of_addresses@);
    }
    let addresses = scan_rows(dispatcher, &tables[1], columns);
    let (keys, keys_of_addresses) = (vec![0, 1], vec![1, 2]);
    let kept: Vec<usize> = Vec::new();
    let kept_of_addresses = vec![0];
    proof {
        assert(equal_columns(keys@, 2, keys_of_addresses@) =~= is_address_near_store());
        assert(joined_columns(kept@, 2, kept_of_addresses@) =~= key_of_address());
        assert(pick_columns(types_of_stores@, kept@) =~= Seq::<Type>::empty());
        assert(pick_columns(types_of_stores@, kept@) + pick_columns(
            types_of_addresses@,
            kept_of_addresses@,
        ) =~= one_number_types());
    }
    join_keeping_first(
        stores,
        addresses,
        (&types_of_stores, &types_of_addresses),
        (keys, keys_of_addresses),
        (kept, kept_of_addresses),
    )
}

/// The customers that the rest of the plan needs: those of one of the sales at an address near
/// a store, each once, with the key of the address. The scan of the customers only sends the
/// customers at an address near a store.
fn find_customers_near_stores(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    near: RecordBatchOperatorSpec,
    sales: RecordBatchOperatorSpec,
    Ghost(given): Ghost<Row>,
) -> (customers: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        near.worker_count() == worker_count(*dispatcher),
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(near, near_addresses_of_plan(rows_of_tables(tables@)), one_number_types()),
        sends_exactly(
            sales,
            selected_sales_in_month(rows_of_tables(tables@), given),
            sale_on_day_types(),
        ),
    ensures
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            customers,
            customers_near_stores(
                rows_of_tables(tables@),
                given,
                near_addresses_of_plan(rows_of_tables(tables@)),
            ),
            two_number_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost sale_rows = selected_sales_in_month(all_tables, given);
    let ghost near_rows = near_addresses_of_plan(all_tables);
    proof {
        assert(accepts_table_types(7, tables[7].column_types()));
        assert(all_tables[7] == table_rows(tables[7].rows_by_row_group()));
    }
    let columns = vec![0, 4];
    let types_of_customers = create_two_number_types();
    let key_chains = vec![near];
    let key_columns = vec![0];
    let filter_columns = vec![1];
    let ghost key_rows = seq![near_rows];
    let ghost key_types = seq![one_number_types()];
    proof {
        assert(read_columns(columns@) =~= customer_columns());
        assert(pick_columns(tables[7].column_types(), columns@) =~= types_of_customers@);
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![1usize]);
    }
    let customers = select_rows_with_keys(
        dispatcher,
        &tables[7],
        columns,
        &types_of_customers,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let ghost customer_rows = customers_at_near_addresses(
        near_rows,
        project(all_tables[7], customer_columns()),
    );
    assert(sends_exactly(customers, customer_rows, two_number_types()));

    let types = create_sale_on_day_types();
    let (keys, keys_of_customers) = (vec![1], vec![0]);
    let (kept, kept_of_customers) = (vec![0, 1, 2, 3, 4, 5, 6, 7, 8], vec![0, 1]);
    proof {
        assert(equal_columns(keys@, 9, keys_of_customers@) =~= is_customer_of_remote_sale());
        assert(joined_columns(kept@, 9, kept_of_customers@) =~= first_eleven_columns());
        assert(pick_columns(types_of_customers@, kept_of_customers@) =~= two_number_types());
        assert(pick_columns(types@, kept@) + pick_columns(types_of_customers@, kept_of_customers@)
            =~= sale_with_customer_types());
    }
    let with_customers = join_on_equal_columns(
        sales,
        customers,
        (&types, &types_of_customers),
        (keys, keys_of_customers),
        (kept, kept_of_customers),
    );
    let joined_types = create_sale_with_customer_types();
    let keys = vec![1, 10];
    proof {
        assert(read_columns(keys@) =~= customer_and_address());
        assert(pick_columns(joined_types@, keys@) =~= two_number_types());
    }
    distinct_rows(with_customers, keys, &joined_types)
}

/// The value of a sub-query for a month of the store sales: the number of the month that is
/// some months after the month that is asked for. `days` is the table of the days that the
/// sub-query reads, and `months_later` and `most` are where the constants have the number of
/// months and the number of rows that the sub-query may have at most. The value is the
/// smallest of the numbers that the days of the month have, and no value that can be known if
/// they have more numbers than that.
fn find_later_month(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    days: &Arc<ParquetTable>,
    months_later: usize,
    most: usize,
) -> (month: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        days.column_types().len() == 28,
        days.column_types()[6] == Type::Int32,
        days.column_types()[8] == Type::Int32,
        days.column_types()[3] == Type::Int32,
        months_later == 4 || months_later == 6,
        most == 5 || most == 7,
    ensures
        month.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            month,
            project(
                month_and_count(
                    table_rows(days.rows_by_row_group()),
                    constants.rows()[0],
                    constants.rows()[0][months_later as int],
                ),
                only_value(constants.rows()[0][most as int]),
            ),
            one_number_types(),
        ),
{
    let ghost given = constants.rows()[0];
    let ghost day_rows = table_rows(days.rows_by_row_group());
    let columns = vec![6, 8, 3];
    let types = create_three_number_types();
    proof {
        assert(read_columns(columns@) =~= month_columns());
        assert(pick_columns(days.column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, days, columns);
    let conditions = vec![
        compare(column(0), CompareType::Equal, constant(read_int32_constant(constants, 3))),
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 2))),
    ];
    assert(expression_views(conditions@) =~= is_month_of_year(given));
    let of_month = keep_rows(all_days, conditions, &types);
    let later = vec![
        arithmetic(
            column(2),
            ArithmeticOperator::Add,
            constant(read_int32_constant(constants, months_later)),
            int32_numbers(),
        ),
    ];
    assert(expression_views(later@) =~= later_month(given[months_later as int]));
    let one_number = create_one_number_types();
    let months = compute_rows(of_month, later, &types, &one_number);
    let keys = vec![0];
    proof {
        assert(read_columns(keys@) =~= first_column());
        assert(pick_columns(one_number@, keys@) =~= one_number_types());
    }
    let each_once = distinct_rows(months, keys, &one_number);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= first_column());
        assert(pick_columns(one_number_types(), columns@) =~= one_number_types());
    }
    let numbers = pick_columns_of(each_once, columns, Ghost(one_number_types()));
    assert(sends_exactly(
        numbers,
        later_months(day_rows, given, given[months_later as int]),
        one_number_types(),
    ));
    let functions = vec![GroupFunction::Min(0), GroupFunction::CountStar];
    proof {
        assert(group_functions(functions@, one_number@) =~= smallest_value_and_count());
        assert(functions@.map_values(|function: GroupFunction| function.result_type(one_number@))
            =~= value_and_count_types());
    }
    let smallest = aggregate_all_rows(numbers, functions, &one_number);
    let value = vec![
        fail_if(
            compare(
                column(1),
                CompareType::Greater,
                constant(read_int64_constant(constants, most)),
            ),
            column(0),
        ),
    ];
    assert(expression_views(value@) =~= only_value(given[most as int]));
    let value_and_count = create_value_and_count_types();
    compute_rows(smallest, value, &value_and_count, &one_number)
}

/// The days of the store sales: every day from the first month to the last one, with its
/// month and these two months.
fn find_days_of_store_sales(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (days: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            days,
            days_of_store_sales(
                rows_of_tables(tables@),
                constants.rows()[0],
                month_and_count(
                    rows_of_tables(tables@)[9],
                    constants.rows()[0],
                    constants.rows()[0][4],
                ),
                month_and_count(
                    rows_of_tables(tables@)[10],
                    constants.rows()[0],
                    constants.rows()[0][6],
                ),
            ),
            four_number_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(8, tables[8].column_types()));
        assert(all_tables[8] == table_rows(tables[8].rows_by_row_group()));
        assert(accepts_table_types(9, tables[9].column_types()));
        assert(all_tables[9] == table_rows(tables[9].rows_by_row_group()));
        assert(accepts_table_types(10, tables[10].column_types()));
        assert(all_tables[10] == table_rows(tables[10].rows_by_row_group()));
    }
    let columns = vec![0, 3];
    let types = create_two_number_types();
    proof {
        assert(read_columns(columns@) =~= day_and_month());
        assert(pick_columns(tables[8].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[8], columns);
    let first_month = find_later_month(dispatcher, constants, &tables[9], 4, 5);
    let last_month = find_later_month(dispatcher, constants, &tables[10], 6, 7);
    let ghost day_rows = project(all_tables[8], day_and_month());
    let ghost first_rows = project(
        month_and_count(all_tables[9], given, given[4]),
        only_value(given[5]),
    );
    let ghost last_rows = project(
        month_and_count(all_tables[10], given, given[6]),
        only_value(given[7]),
    );
    let one_number = create_one_number_types();
    let (kept, kept_of_month) = (vec![0, 1], vec![0]);
    proof {
        assert(sends_exactly(all_days, day_rows, two_number_types()));
        assert(sends_exactly(first_month, first_rows, one_number_types()));
        assert(sends_exactly(last_month, last_rows, one_number_types()));
        assert(compared_columns(1, RangeCompare::GreaterEq, 2, 0) =~= is_day_from_month());
        assert(joined_columns(kept@, 2, kept_of_month@) =~= first_three_columns());
        assert(pick_columns(types@, kept@) + pick_columns(one_number@, kept_of_month@)
            =~= three_number_types());
    }
    let from_month = join_on_compared_columns(
        all_days,
        first_month,
        (&types, &one_number),
        (1, RangeCompare::GreaterEq, 0),
        (kept, kept_of_month),
    );
    let types_from_month = create_three_number_types();
    let (kept, kept_of_month) = (vec![0, 1, 2], vec![0]);
    proof {
        assert(sends_exactly(
            from_month,
            days_from_month(day_rows, first_rows),
            three_number_types(),
        ));
        assert(compared_columns(1, RangeCompare::LessEq, 3, 0) =~= is_day_until_month());
        assert(joined_columns(kept@, 3, kept_of_month@) =~= first_four_columns());
        assert(pick_columns(types_from_month@, kept@) + pick_columns(one_number@, kept_of_month@)
            =~= four_number_types());
    }
    join_on_compared_columns(
        from_month,
        last_month,
        (&types_from_month, &one_number),
        (1, RangeCompare::LessEq, 0),
        (kept, kept_of_month),
    )
}

/// The store sales to one of the customers on one of the days, with the customer and the day.
/// The scan only sends the sales on one of the days to one of the customers. The customers are
/// the first filter.
fn find_store_sales_in_months(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    days_with_keys: RecordBatchOperatorSpec,
    customers_with_keys: RecordBatchOperatorSpec,
    customers: RecordBatchOperatorSpec,
    days: RecordBatchOperatorSpec,
    Ghost(customer_rows): Ghost<Rows>,
    Ghost(day_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        days_with_keys.worker_count() == worker_count(*dispatcher),
        customers_with_keys.worker_count() == worker_count(*dispatcher),
        customers.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(days_with_keys, day_rows, four_number_types()),
        sends_exactly(customers_with_keys, customer_rows, two_number_types()),
        sends_exactly(customers, customer_rows, two_number_types()),
        sends_exactly(days, day_rows, four_number_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            sales_in_months(
                selected_store_sales(
                    project(rows_of_tables(tables@)[2], store_sale_columns()),
                    day_rows,
                    customer_rows,
                ),
                customer_rows,
                day_rows,
            ),
            sale_in_months_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let columns = vec![0, 3, 15];
    let types = create_store_sale_types();
    let key_chains = vec![customers_with_keys, days_with_keys];
    let key_columns = vec![0, 0];
    let filter_columns = vec![1, 0];
    let ghost key_rows = seq![customer_rows, day_rows];
    let ghost key_types = seq![two_number_types(), four_number_types()];
    proof {
        assert(read_columns(columns@) =~= store_sale_columns());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![0usize, 0]);
        assert(filter_columns@ =~= seq![1usize, 0]);
    }
    let sales = select_rows_with_keys(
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
    let ghost sale_rows = selected_store_sales(
        project(all_tables[2], store_sale_columns()),
        day_rows,
        customer_rows,
    );
    assert(sends_exactly(sales, sale_rows, store_sale_types()));

    let types_of_customers = create_two_number_types();
    let (keys, keys_of_customers) = (vec![1], vec![0]);
    let (kept, kept_of_customers) = (vec![0, 1, 2], vec![0, 1]);
    proof {
        assert(equal_columns(keys@, 3, keys_of_customers@) =~= is_customer_of_sale());
        assert(joined_columns(kept@, 3, kept_of_customers@) =~= first_five_columns());
        assert(pick_columns(types_of_customers@, kept_of_customers@) =~= two_number_types());
        assert(pick_columns(types@, kept@) + pick_columns(types_of_customers@, kept_of_customers@)
            =~= sale_to_customer_types());
    }
    let to_customers = join_on_equal_columns(
        sales,
        customers,
        (&types, &types_of_customers),
        (keys, keys_of_customers),
        (kept, kept_of_customers),
    );
    let types_to_customers = create_sale_to_customer_types();
    let types_of_days = create_four_number_types();
    let (keys, keys_of_days) = (vec![0], vec![0]);
    let (kept, kept_of_days) = (vec![0, 1, 2, 3, 4], vec![0, 1, 2, 3]);
    proof {
        assert(equal_columns(keys@, 5, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 5, kept_of_days@) =~= first_nine_columns());
        assert(pick_columns(types_of_days@, kept_of_days@) =~= four_number_types());
        assert(pick_columns(types_to_customers@, kept@) + pick_columns(
            types_of_days@,
            kept_of_days@,
        ) =~= sale_in_months_types());
    }
    join_on_equal_columns(
        to_customers,
        days,
        (&types_to_customers, &types_of_days),
        (keys, keys_of_days),
        (kept, kept_of_days),
    )
}

/// The revenue of each customer: the sum of the prices of `sales`, once for every row of
/// `near` with the address of the customer. The join keeps the price and the customer only.
fn sum_revenues_near_stores(
    near: RecordBatchOperatorSpec,
    sales: RecordBatchOperatorSpec,
    Ghost(near_rows): Ghost<Rows>,
    Ghost(sale_rows): Ghost<Rows>,
) -> (revenues: RecordBatchOperatorSpec)
    requires
        sales.worker_count() == near.worker_count(),
        sends_exactly(near, near_rows, one_number_types()),
        sends_exactly(sales, sale_rows, sale_in_months_types()),
    ensures
        revenues.worker_count() == near.worker_count(),
        sends_exactly(
            revenues,
            aggregate(
                prices_at_near_addresses(near_rows, sale_rows),
                customer_of_price(),
                sum_of_first_column(),
            ),
            revenue_types(),
        ),
{
    let types_of_near = create_one_number_types();
    let types_of_sales = create_sale_in_months_types();
    let (keys, keys_of_sales) = (vec![0], vec![4]);
    let kept: Vec<usize> = Vec::new();
    let kept_of_sales = vec![2, 3];
    proof {
        assert(equal_columns(keys@, 1, keys_of_sales@) =~= is_sale_at_near_address());
        assert(joined_columns(kept@, 1, kept_of_sales@) =~= price_and_customer_of_sale());
        assert(pick_columns(types_of_sales@, kept_of_sales@) =~= price_and_customer_types());
        assert(pick_columns(types_of_near@, kept@) + pick_columns(types_of_sales@, kept_of_sales@)
            =~= price_and_customer_types());
    }
    let prices = join_on_equal_columns(
        near,
        sales,
        (&types_of_near, &types_of_sales),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    let types = create_price_and_customer_types();
    let keys = vec![1];
    let sums = vec![GroupFunction::Sum(0)];
    proof {
        assert(read_columns(keys@) =~= customer_of_price());
        assert(group_functions(sums@, types@) =~= sum_of_first_column());
        assert(group_types(types@, keys@, sums@) =~= revenue_types());
    }
    group_rows(prices, keys, sums, &types)
}

/// The number of customers in each step of revenue, with the revenue at which the step
/// starts, and the first of these steps, as many as the query asks for. `sales` are the sales
/// near stores of which `revenues` has the sums.
fn count_customers_by_step(
    revenues: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(sales): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        sends_exactly(
            revenues,
            aggregate(sales, customer_of_sale(), sum_of_prices()),
            revenue_types(),
        ),
    ensures
        result matches Ok(first) ==> {
            &&& first.worker_count() == revenues.worker_count()
            &&& sends_in_order(first, first_counts(sales, constants.rows()[0]), answer_types())
        },
{
    let ghost given = constants.rows()[0];
    let ghost revenue_rows = aggregate(sales, customer_of_sale(), sum_of_prices());
    let row_count = read_count_constant(constants, 10);
    let offset = read_count_constant(constants, 11);
    let step_size = read_constant(constants, 8, &Type::Float64)?;
    let columns = vec![1];
    proof {
        assert(read_columns(columns@) =~= revenue_only());
        assert(pick_columns(revenue_types(), columns@) =~= revenue_only_types());
    }
    let only_revenues = pick_columns_of(revenues, columns, Ghost(revenue_types()));
    let in_steps = vec![
        round(
            arithmetic(
                cast(column(0), ExecNumberType::Double),
                ArithmeticOperator::Divide,
                step_size,
                ExecNumberType::Double,
            ),
            0,
            ExecNumberType::Double,
        ),
    ];
    assert(expression_views(in_steps@) =~= seq![revenue_in_steps(given[8])]);
    let types_of_revenues = create_revenue_only_types();
    let floats = create_float_types();
    let floats_of_steps = compute_rows(only_revenues, in_steps, &types_of_revenues, &floats);
    assert(sends_exactly(
        floats_of_steps,
        project(project(revenue_rows, revenue_only()), seq![revenue_in_steps(given[8])]),
        float_types(),
    ));
    let steps = cast_floats_to_whole_numbers(floats_of_steps, 0, &floats);
    proof {
        steps_are_of_plan(revenue_rows, given[8]);
    }
    assert(sends_exactly(steps, steps_of_customers(sales, given), one_number_types()));

    let one_number = create_one_number_types();
    let keys = vec![0];
    let counts = vec![GroupFunction::CountStar];
    proof {
        assert(read_columns(keys@) =~= first_column());
        assert(group_functions(counts@, one_number@) =~= count_of_rows());
        assert(group_types(one_number@, keys@, counts@) =~= count_types());
    }
    let groups = group_rows(steps, keys, counts, &one_number);
    let outputs = vec![
        column(0),
        column(1),
        arithmetic(
            column(0),
            ArithmeticOperator::Multiply,
            constant(read_int32_constant(constants, 9)),
            int32_numbers(),
        ),
    ];
    assert(expression_views(outputs@) =~= step_count_and_start(given[9]));
    let types_of_counts = create_count_types();
    let types_of_answer = create_answer_types();
    let with_starts = compute_rows(groups, outputs, &types_of_counts, &types_of_answer);
    assert(sends_exactly(with_starts, counts_by_step(sales, given), answer_types()));
    let order = vec![OrderBy::new(0, false, true)];
    assert(sort_keys(order@) =~= by_step());
    Ok(sort_and_limit_rows(with_starts, order, row_count, offset, Ghost(answer_types())))
}

/// The whole plan, unless a constant of the query cannot be read. Each sub-query has the
/// smallest value that it can have.
fn answer_with_smallest_months(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(answer) ==> sends_in_order(
            answer,
            first_counts(
                store_sales_of_plan(
                    rows_of_tables(tables@),
                    constants.rows()[0],
                    month_and_count(
                        rows_of_tables(tables@)[9],
                        constants.rows()[0],
                        constants.rows()[0][4],
                    ),
                    month_and_count(
                        rows_of_tables(tables@)[10],
                        constants.rows()[0],
                        constants.rows()[0][6],
                    ),
                ),
                constants.rows()[0],
            ),
            answer_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost first_month = month_and_count(all_tables[9], given, given[4]);
    let ghost last_month = month_and_count(all_tables[10], given, given[6]);
    let ghost item_rows = items_of_class(all_tables[5], given);
    let ghost day_rows = days_of_month(all_tables[6], given);

    // The customers who bought an item of the class by catalog or on the web in the month.
    let items = find_items_of_class(dispatcher, constants, tables)?;
    let days = find_days_of_month(dispatcher, constants, tables);
    let (item_readers, shared_items) = share_rows(items, 4);
    let (day_readers, shared_days) = share_rows(days, 4);
    proof {
        assert forall|i: int| 0 <= i < 4 implies sends_exactly(
            #[trigger] item_readers[i],
            item_rows,
            item_types(),
        ) by {
            assert(sends_exactly(items, item_rows, item_types()));
        }
        assert forall|i: int| 0 <= i < 4 implies sends_exactly(
            #[trigger] day_readers[i],
            day_rows,
            three_number_types(),
        ) by {
            assert(sends_exactly(days, day_rows, three_number_types()));
        }
    }
    let remote_sales = find_remote_sales(dispatcher, tables, item_readers, day_readers, Ghost(given));
    let near = find_addresses_near_stores(dispatcher, tables);
    let ghost near_rows = near_addresses_of_plan(all_tables);
    let (mut near_readers, shared_near) = share_rows(near, 2);
    let ghost all_near_readers = near_readers@;
    let near_of_sales = near_readers.pop().unwrap();
    let near_with_keys = near_readers.pop().unwrap();
    proof {
        assert(near_of_sales == all_near_readers[1]);
        assert(near_with_keys == all_near_readers[0]);
        assert(sends_exactly(near_of_sales, near_rows, one_number_types()));
        assert(sends_exactly(near_with_keys, near_rows, one_number_types()));
    }
    let customers = find_customers_near_stores(
        dispatcher,
        tables,
        near_with_keys,
        remote_sales,
        Ghost(given),
    );
    let ghost customer_rows = customers_near_stores(all_tables, given, near_rows);
    let (mut customer_readers, shared_customers) = share_rows(customers, 2);
    let ghost all_customer_readers = customer_readers@;
    let customers_of_sales = customer_readers.pop().unwrap();
    let customers_with_keys = customer_readers.pop().unwrap();
    proof {
        assert(customers_of_sales == all_customer_readers[1]);
        assert(customers_with_keys == all_customer_readers[0]);
        assert(sends_exactly(customers_of_sales, customer_rows, two_number_types()));
        assert(sends_exactly(customers_with_keys, customer_rows, two_number_types()));
    }

    // Their store sales from the first month to the last one.
    let days_of_sales = find_days_of_store_sales(dispatcher, constants, tables);
    let ghost month_rows = days_of_store_sales(all_tables, given, first_month, last_month);
    let (mut month_readers, shared_months) = share_rows(days_of_sales, 2);
    let ghost all_month_readers = month_readers@;
    let days_in_months = month_readers.pop().unwrap();
    let days_with_keys = month_readers.pop().unwrap();
    proof {
        assert(days_in_months == all_month_readers[1]);
        assert(days_with_keys == all_month_readers[0]);
        assert(sends_exactly(days_in_months, month_rows, four_number_types()));
        assert(sends_exactly(days_with_keys, month_rows, four_number_types()));
    }
    let store_sales = find_store_sales_in_months(
        dispatcher,
        tables,
        days_with_keys,
        customers_with_keys,
        customers_of_sales,
        days_in_months,
        Ghost(customer_rows),
        Ghost(month_rows),
    );
    let ghost sale_rows = selected_sales_in_months(
        all_tables,
        given,
        first_month,
        last_month,
        customer_rows,
    );
    assert(sends_exactly(store_sales, sale_rows, sale_in_months_types()));

    // The revenue of each customer, and the customers by step of revenue.
    let revenues = sum_revenues_near_stores(
        near_of_sales,
        store_sales,
        Ghost(near_rows),
        Ghost(sale_rows),
    );
    let ghost sales_near_stores = store_sales_of_plan(all_tables, given, first_month, last_month);
    proof {
        customers_near_stores_are_of_plan(all_tables, given, near_rows);
        kept_sales_make_the_revenues_of_plan(
            all_tables,
            given,
            first_month,
            last_month,
            customer_rows,
        );
        assert(sends_exactly(
            revenues,
            revenues_near_stores(all_tables, sale_rows),
            revenue_types(),
        ));
    }
    let first = count_customers_by_step(revenues, constants, Ghost(sales_near_stores))?;

    // The customers read the addresses near stores, and the items and the days of the month
    // through the sales by catalog and on the web, so each of these comes after its readers.
    let with_months = run_with_source(shared_months, first);
    let with_customers = run_with_source(shared_customers, with_months);
    let with_near = run_with_source(shared_near, with_customers);
    let with_days = run_with_source(shared_days, with_near);
    Ok(run_with_source(shared_items, with_days))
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
    let ghost first_month = month_and_count(all_tables[9], given, given[4]);
    let ghost last_month = month_and_count(all_tables[10], given, given[6]);
    let ghost counts = first_counts(
        store_sales_of_plan(all_tables, given, first_month, last_month),
        given,
    );
    proof {
        assert(all_tables[9] == table_rows(tables[9].rows_by_row_group()));
        assert(all_tables[10] == table_rows(tables[10].rows_by_row_group()));
        each_row_is_in_a_row_group(tables[9].rows_by_row_group(), |row: Row| accepts_row(9, row));
        each_row_is_in_a_row_group(tables[10].rows_by_row_group(), |row: Row| accepts_row(10, row));
        assert(is_null_or::<i32>(given, 4) && is_null_or::<i32>(given, 6));
        month_and_count_are_right(all_tables[9], given, given[4]);
        month_and_count_are_right(all_tables[10], given, given[6]);
        assert(first_months_of_plan(all_tables, given) == later_months(all_tables[9], given, given[4]));
        assert(last_months_of_plan(all_tables, given) == later_months(all_tables[10], given, given[6]));
    }
    match answer_with_smallest_months(dispatcher, constants, tables) {
        Ok(first) => {
            let answer = return_in_order(first, Ghost(counts), Ghost(answer_types()));
            proof {
                assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                    answer.can_send(sent, true) implies is_an_answer(
                    sent,
                    plan_answers(all_tables, given, functions@),
                ) by {
                    assert(is_an_answer(sent, counts));
                    let output = choose|output: Seq<Row>| #[trigger]
                        arrive_in_order(sent, output) && counts(output);
                    counts_for_right_months_are_an_answer(
                        all_tables,
                        given,
                        functions@,
                        first_month,
                        last_month,
                        output,
                    );
                }
            }
            answer
        },
        Err(_) => fail_plan(dispatcher, "a constant of the query cannot be read"),
    }
}

} // verus!
