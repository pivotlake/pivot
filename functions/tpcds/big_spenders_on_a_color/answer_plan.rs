//! The chain that runs in place of the plan: every step of the plan, one after the other. The
//! scans of the customers, the sales and the returns only send the rows that can be a part of a
//! row of the last join: the customers who live where a store of the market is, their sales in
//! these stores, and the returns of those.

mod column_types;
mod filter_after_join;
mod home_join;
mod joined_pairs;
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
mod kit_join_kinds;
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
mod kit_value;
mod left_out_rows;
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
mod page_select_pairs;
mod page_select_requested;
mod page_select_rows;
mod page_sparse_keys;
mod plan_parts;

use self::column_types::{
    address_types, answer_types, create_address_types, create_answer_types,
    create_customer_sale_types, create_customer_types, create_item_sale_types, create_item_types,
    create_near_home_types, create_return_types, create_returned_sale_types, create_sale_types,
    create_spending_types, create_store_sale_types, create_store_types, customer_sale_types,
    customer_types, item_sale_types, item_types, near_home_types, return_types,
    returned_sale_types, sale_types, spending_types, store_sale_types, store_types,
};
use self::home_join::{
    address_and_call, columns_without_countries, home_join_is_filtered_later, is_born_elsewhere,
};
use self::kit_call::call_function;
use self::kit_compute::compute_rows;
use self::kit_distinct_keys::scanned_numbers_are_numbers;
use self::kit_expression::{
    arithmetic, cast, column, compare, constant, expression_views, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{
    GroupFunction, aggregate_all_rows, group_functions, group_rows, group_types,
};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_kinds::keep_rows_with_match;
use self::kit_join_order::projected_rows_have_all_columns;
use self::kit_join_ranges::{compared_columns, join_on_compared_columns};
use self::kit_join_sides::join_keeping_first;
use self::kit_order::{sort_keys, sort_rows};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, int32_numbers};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_value::{ExecValue, read_int32_constant};
use self::left_out_rows::{
    STORE_FACTOR, addresses_near_stores, customer_and_store, customer_and_zip, customer_with_store,
    customers_near_stores, has_numbers, has_zip_of_store, have_widths, is_buyer, is_home,
    is_home_at_zip, is_store_at_zip, keys_of_sales, neighbors_of_stores, number_of_pair,
    numbers_of_neighbors, returns_of_neighbors, rows_that_matter, rows_that_matter_make_the_same,
    sales_to_neighbors, store_sales_to_neighbors, ticket_alone, ticket_zip_and_address,
    tickets_near_home, tickets_of_neighbors, zips_of_customers,
};
use self::page_select_for_plan::select_rows_with_keys;
use self::page_select_pairs::select_rows_with_keys_and_pairs;
use self::page_select_rows::PairOfFilters;
use self::plan_parts::{
    JoinedRows, address_columns, all_five_columns, average_of_sums, big_spenders,
    big_spenders_in_order, bound_of_sums, by_names, customer_columns, customer_store_and_item,
    has_color, is_above_bound, is_customer_of_sale, is_in_market, is_return_of_sale,
    is_sale_of_item, is_sale_of_store, item_and_sale, item_columns, names_and_sum,
    names_color_and_sum, names_only, names_sum_and_bound, names_sum_and_float, return_columns,
    returned_sales, rows_of_plan, sale_and_customer, sale_and_return, sale_columns,
    sales_near_home, sales_of_stores, sales_with_customers, sales_with_items, share_of_average,
    sorted_big_spenders, spending, spending_on_color, store_and_sale, store_columns,
    store_without_market, stores_of_market, sum_and_count, sum_of_amounts,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RangeCompare, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{product, semi_join};
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::evaluate_each;
use sql_semantics::sql::operator::{filter, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is the big spenders in their order.
proof fn plan_is_sorted_big_spenders(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
)
    ensures
        plan_answers(tables, constants, functions) == sorted_big_spenders(
            tables,
            constants,
            functions,
        ),
{
}

/// Whether these are the six tables of the plan, with the types that pivot says they have.
pub open spec fn are_tables_of_plan(tables: Seq<Arc<ParquetTable>>) -> bool {
    &&& tables.len() == table_count()
    &&& forall|table: int|
        0 <= table < tables.len() ==> accepts_table_types(
            table,
            (#[trigger] tables[table]).column_types(),
        )
}

/// The stores of the market that is asked for.
fn find_stores_of_market(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (stores: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        stores.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            stores,
            stores_of_market(rows_of_tables(tables@), constants.rows()[0]),
            store_types(),
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(rows_of_tables(tables@)[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![0, 25, 10, 5, 24];
    let types = vec![Type::Int32, Type::Utf8, Type::Int32, Type::Utf8, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= store_columns());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
    }
    let all_stores = scan_rows(dispatcher, &tables[1], columns);
    let conditions = vec![
        compare(column(2), CompareType::Equal, constant(read_int32_constant(constants, 0))),
    ];
    assert(expression_views(conditions@) =~= is_in_market(given));
    let in_market = keep_rows(all_stores, conditions, &types);
    let columns = vec![0, 1, 3, 4];
    proof {
        assert(read_columns(columns@) =~= store_without_market());
        assert(pick_columns(types@, columns@) =~= store_types());
    }
    pick_columns_of(in_market, columns, Ghost(types@))
}

/// The type of the number of a pair.
spec fn number_types() -> Seq<Type> {
    seq![Type::Int32]
}

/// The numbers of the customers near stores, each with the stores that have the zip of the
/// address.
fn number_neighbors(
    customers: RecordBatchOperatorSpec,
    addresses: RecordBatchOperatorSpec,
    stores: RecordBatchOperatorSpec,
    Ghost(all): Ghost<JoinedRows>,
) -> (numbers: RecordBatchOperatorSpec)
    requires
        customers.worker_count() == addresses.worker_count() == stores.worker_count(),
        sends_exactly(customers, customers_near_stores(all), customer_types()),
        sends_exactly(addresses, addresses_near_stores(all), address_types()),
        sends_exactly(stores, all.stores, store_types()),
    ensures
        numbers.worker_count() == customers.worker_count(),
        sends_exactly(numbers, numbers_of_neighbors(all), number_types()),
{
    let customer_types = create_customer_types();
    let address_types = create_address_types();
    let store_types = create_store_types();
    let (keys, keys_of_addresses) = (vec![1], vec![0]);
    let (kept, kept_of_addresses) = (vec![0], vec![2]);
    let with_zip_types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(equal_columns(keys@, 5, keys_of_addresses@) =~= is_home());
        assert(joined_columns(kept@, 5, kept_of_addresses@) =~= customer_and_zip());
        assert(pick_columns(customer_types@, kept@) + pick_columns(
            address_types@,
            kept_of_addresses@,
        ) =~= with_zip_types@);
    }
    let with_zips = join_on_equal_columns(
        customers,
        addresses,
        (&customer_types, &address_types),
        (keys, keys_of_addresses),
        (kept, kept_of_addresses),
    );
    assert(sends_exactly(with_zips, zips_of_customers(all), with_zip_types@));
    let (keys, keys_of_stores) = (vec![1], vec![1]);
    let (kept, kept_of_stores) = (vec![0], vec![0]);
    let pair_types = vec![Type::Int32, Type::Int32];
    proof {
        assert(equal_columns(keys@, 2, keys_of_stores@) =~= is_store_at_zip());
        assert(joined_columns(kept@, 2, kept_of_stores@) =~= customer_and_store());
        assert(pick_columns(with_zip_types@, kept@) + pick_columns(store_types@, kept_of_stores@)
            =~= pair_types@);
    }
    let pairs = join_on_equal_columns(
        with_zips,
        stores,
        (&with_zip_types, &store_types),
        (keys, keys_of_stores),
        (kept, kept_of_stores),
    );
    assert(sends_exactly(pairs, neighbors_of_stores(all), pair_types@));
    let moved = arithmetic(
        column(1),
        ArithmeticOperator::Multiply,
        constant(ExecValue::Integer(STORE_FACTOR as i128)),
        int32_numbers(),
    );
    let outputs = vec![arithmetic(column(0), ArithmeticOperator::Add, moved, int32_numbers())];
    assert(expression_views(outputs@) =~= number_of_pair());
    let types = vec![Type::Int32];
    assert(types@ =~= number_types());
    compute_rows(pairs, outputs, &pair_types, &types)
}

/// The sales of the stores to the customers near them: of all sales, those with the key of a
/// store in the column of the store and the key of such a customer in that of the customer,
/// and with the number of a pair that belongs together.
/// The stores are the first filter, which is tested for every sale. With the customers first
/// it takes as long.
fn select_sales_to_neighbors(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    stores: RecordBatchOperatorSpec,
    customers: RecordBatchOperatorSpec,
    numbers: RecordBatchOperatorSpec,
    Ghost(all): Ghost<JoinedRows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        stores.worker_count() == worker_count(*dispatcher),
        customers.worker_count() == worker_count(*dispatcher),
        numbers.worker_count() == worker_count(*dispatcher),
        sends_exactly(stores, all.stores, store_types()),
        sends_exactly(customers, customers_near_stores(all), customer_types()),
        sends_exactly(numbers, numbers_of_neighbors(all), number_types()),
        all.sales == project(rows_of_tables(tables@)[2], sale_columns()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(sales, sales_to_neighbors(all), sale_types()),
{
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let columns = vec![9, 2, 3, 7, 20];
    let types = create_sale_types();
    let key_chains = vec![stores, customers, numbers];
    let key_columns = vec![0, 0, 0];
    let filter_columns = vec![3, 2];
    let pair = PairOfFilters { first: 1, second: 0, factor: STORE_FACTOR };
    let ghost key_rows = keys_of_sales(all);
    let ghost key_types = seq![store_types(), customer_types(), number_types()];
    proof {
        assert(read_columns(columns@) =~= sale_columns());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
        assert(pair == customer_with_store());
        assert(key_columns@ =~= seq![0usize, 0, 0]);
        assert(filter_columns@ =~= seq![3usize, 2]);
    }
    select_rows_with_keys_and_pairs(
        dispatcher,
        &tables[2],
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        pair,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// The type of a ticket alone.
spec fn ticket_types() -> Seq<Type> {
    seq![Type::Int32]
}

/// The tickets of the sales to customers whose address has the zip of the store: the sales to
/// the neighbors are joined with their customers, and then with the address of the customer
/// that has the zip of the store.
fn find_tickets_near_home(
    sales: RecordBatchOperatorSpec,
    customers: RecordBatchOperatorSpec,
    addresses: RecordBatchOperatorSpec,
    Ghost(all): Ghost<JoinedRows>,
) -> (tickets: RecordBatchOperatorSpec)
    requires
        sales.worker_count() == customers.worker_count() == addresses.worker_count(),
        sends_exactly(sales, store_sales_to_neighbors(all), store_sale_types()),
        sends_exactly(customers, customers_near_stores(all), customer_types()),
        sends_exactly(addresses, addresses_near_stores(all), address_types()),
    ensures
        tickets.worker_count() == sales.worker_count(),
        sends_exactly(tickets, tickets_near_home(all), ticket_types()),
{
    let sale_types = create_store_sale_types();
    let customer_types = create_customer_types();
    let address_types = create_address_types();
    let (keys, keys_of_customers) = (vec![5], vec![0]);
    let (kept, kept_of_customers) = (vec![3, 0], vec![1]);
    let with_address_types = vec![Type::Int32, Type::Utf8, Type::Int32];
    proof {
        assert(equal_columns(keys@, 7, keys_of_customers@) =~= is_buyer());
        assert(joined_columns(kept@, 7, kept_of_customers@) =~= ticket_zip_and_address());
        assert(pick_columns(sale_types@, kept@) + pick_columns(
            customer_types@,
            kept_of_customers@,
        ) =~= with_address_types@);
    }
    let with_addresses = join_on_equal_columns(
        sales,
        customers,
        (&sale_types, &customer_types),
        (keys, keys_of_customers),
        (kept, kept_of_customers),
    );
    proof {
        assert(sends_exactly(with_addresses, tickets_of_neighbors(all), with_address_types@));
    }
    let (keys, keys_of_addresses) = (vec![2, 1], vec![0, 2]);
    let kept = vec![0];
    let kept_of_addresses: Vec<usize> = Vec::new();
    proof {
        assert(equal_columns(keys@, 3, keys_of_addresses@) =~= is_home_at_zip());
        assert(kept_of_addresses@ =~= Seq::<usize>::empty());
        assert(joined_columns(kept@, 3, kept_of_addresses@) =~= ticket_alone());
        assert(pick_columns(address_types@, kept_of_addresses@) =~= Seq::<Type>::empty());
        assert(pick_columns(with_address_types@, kept@) + pick_columns(
            address_types@,
            kept_of_addresses@,
        ) =~= ticket_types());
    }
    join_on_equal_columns(
        with_addresses,
        addresses,
        (&with_address_types, &address_types),
        (keys, keys_of_addresses),
        (kept, kept_of_addresses),
    )
}

/// The returns that matter: of all returns, those with one of these tickets.
fn select_returns_of_neighbors(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    tickets: RecordBatchOperatorSpec,
    Ghost(all): Ghost<JoinedRows>,
) -> (returns_of_sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        tickets.worker_count() == worker_count(*dispatcher),
        sends_exactly(tickets, tickets_near_home(all), ticket_types()),
        all.returns == project(rows_of_tables(tables@)[3], return_columns()),
    ensures
        returns_of_sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(returns_of_sales, returns_of_neighbors(all), return_types()),
{
    proof {
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(rows_of_tables(tables@)[3] == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![9, 2];
    let types = create_return_types();
    let key_chains = vec![tickets];
    let key_columns = vec![0];
    let filter_columns = vec![0];
    let ghost key_rows = seq![tickets_near_home(all)];
    let ghost key_types = seq![ticket_types()];
    proof {
        assert(read_columns(columns@) =~= return_columns());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![0usize]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[3],
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// Every item.
fn scan_items(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (items:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        items.worker_count() == worker_count(*dispatcher),
        sends_exactly(items, project(rows_of_tables(tables@)[0], item_columns()), item_types()),
{
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![0, 17, 5, 20, 18, 15];
    proof {
        assert(read_columns(columns@) =~= item_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= item_types());
    }
    scan_rows(dispatcher, &tables[0], columns)
}

/// The customers who live near a store: of all customers, those with the key of one of the
/// addresses in the column of their address.
fn select_customers_near_stores(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    addresses: RecordBatchOperatorSpec,
    Ghost(all): Ghost<JoinedRows>,
) -> (customers: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(addresses, addresses_near_stores(all), address_types()),
        all.customers == project(rows_of_tables(tables@)[4], customer_columns()),
    ensures
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(customers, customers_near_stores(all), customer_types()),
{
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 4, 14, 9, 8];
    let types = create_customer_types();
    let key_chains = vec![addresses];
    let key_columns = vec![0];
    let filter_columns = vec![1];
    let ghost key_rows = seq![addresses_near_stores(all)];
    let ghost key_types = seq![address_types()];
    proof {
        assert(read_columns(columns@) =~= customer_columns());
        assert(pick_columns(tables[4].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![1usize]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[4],
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// Every address.
fn scan_addresses(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (addresses:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            addresses,
            project(rows_of_tables(tables@)[5], address_columns()),
            address_types(),
        ),
{
    proof {
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(rows_of_tables(tables@)[5] == table_rows(tables[5].rows_by_row_group()));
    }
    let columns = vec![0, 10, 9, 8];
    proof {
        assert(read_columns(columns@) =~= address_columns());
        assert(pick_columns(tables[5].column_types(), columns@) =~= address_types());
    }
    scan_rows(dispatcher, &tables[5], columns)
}

/// The addresses that have the zip of a store.
fn find_addresses_near_stores(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    stores: RecordBatchOperatorSpec,
    Ghost(all): Ghost<JoinedRows>,
) -> (addresses: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        stores.worker_count() == worker_count(*dispatcher),
        sends_exactly(stores, all.stores, store_types()),
        all.addresses == project(rows_of_tables(tables@)[5], address_columns()),
    ensures
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(addresses, addresses_near_stores(all), address_types()),
{
    let all_addresses = scan_addresses(dispatcher, tables);
    let types = create_address_types();
    let types_of_stores = create_store_types();
    let (keys, keys_of_stores) = (vec![2], vec![1]);
    let columns = vec![0, 1, 2, 3];
    proof {
        assert(keys@ =~= seq![2usize]);
        assert(keys_of_stores@ =~= seq![1usize]);
        assert(columns@ =~= seq![0usize, 1, 2, 3]);
        assert(pick_columns(types@, columns@) =~= address_types());
    }
    keep_rows_with_match(
        all_addresses,
        stores,
        (&types, &types_of_stores),
        (keys, keys_of_stores),
        columns,
    )
}

/// The rows that the plan reads of each table have the columns that it reads, and numbers as
/// their keys.
proof fn rows_of_plan_have_widths(tables: Seq<Arc<ParquetTable>>, constants: Row)
    requires
        are_tables_of_plan(tables),
    ensures
        have_widths(rows_of_plan(rows_of_tables(tables), constants)),
{
    let all_tables = rows_of_tables(tables);
    let all = rows_of_plan(all_tables, constants);
    let in_market = filter(project(all_tables[1], store_columns()), is_in_market(constants));
    projected_rows_have_all_columns(in_market, store_without_market());
    projected_rows_have_all_columns(all_tables[2], sale_columns());
    projected_rows_have_all_columns(all_tables[3], return_columns());
    projected_rows_have_all_columns(all_tables[0], item_columns());
    projected_rows_have_all_columns(all_tables[4], customer_columns());
    projected_rows_have_all_columns(all_tables[5], address_columns());
    assert(accepts_table_types(1, tables[1].column_types()));
    assert(accepts_table_types(2, tables[2].column_types()));
    assert(accepts_table_types(4, tables[4].column_types()));
    assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
    assert(all_tables[4] == table_rows(tables[4].rows_by_row_group()));
    let of_stores = seq![0usize, 25, 10, 5, 24];
    assert(read_columns(of_stores) =~= store_columns());
    assert forall|store: Row| #[trigger] all.stores.count(store) > 0 implies store[0] == Value::Null
        || store[0] is Integer by {
        projected_row_has_a_source(in_market, store_without_market(), store);
        let source = choose|source: Row| #[trigger]
            in_market.count(source) > 0 && evaluate_each(store_without_market(), source) == store;
        assert(project(all_tables[1], store_columns()).count(source) > 0);
        scanned_numbers_are_numbers(&*tables[1], of_stores, source);
        assert(tables[1].column_types()[of_stores[0] as int] == Type::Int32);
        assert(is_null_or::<i32>(source, 0));
        assert(store[0] == source[0]);
    }
    let of_customers = seq![0usize, 4, 14, 9, 8];
    assert(read_columns(of_customers) =~= customer_columns());
    assert forall|customer: Row| #[trigger] all.customers.count(customer) > 0 implies customer[0]
        == Value::Null || customer[0] is Integer by {
        scanned_numbers_are_numbers(&*tables[4], of_customers, customer);
        assert(tables[4].column_types()[of_customers[0] as int] == Type::Int32);
        assert(is_null_or::<i32>(customer, 0));
    }
    let of_sales = seq![9usize, 2, 3, 7, 20];
    assert(read_columns(of_sales) =~= sale_columns());
    assert forall|sale: Row| #[trigger] all.sales.count(sale) > 0 implies (sale[2] == Value::Null
        || sale[2] is Integer) && (sale[3] == Value::Null || sale[3] is Integer) by {
        scanned_numbers_are_numbers(&*tables[2], of_sales, sale);
        assert(tables[2].column_types()[of_sales[2] as int] == Type::Int32);
        assert(tables[2].column_types()[of_sales[3] as int] == Type::Int32);
        assert(is_null_or::<i32>(sale, 2));
        assert(is_null_or::<i32>(sale, 3));
    }
    assert(has_numbers(all.stores, 0));
    assert(has_numbers(all.customers, 0));
    assert(has_numbers(all.sales, 2));
    assert(has_numbers(all.sales, 3));
}

/// The sales of the stores. The plan has the stores first: they are the side that is kept in
/// memory.
fn join_stores_with_sales(
    stores: RecordBatchOperatorSpec,
    sales: RecordBatchOperatorSpec,
    Ghost(store_rows): Ghost<Rows>,
    Ghost(sale_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        stores.worker_count() == sales.worker_count(),
        sends_exactly(stores, store_rows, store_types()),
        sends_exactly(sales, sale_rows, sale_types()),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(joined, sales_of_stores(store_rows, sale_rows), store_sale_types()),
{
    let store_types = create_store_types();
    let sale_types = create_sale_types();
    let (keys, keys_of_sales) = (vec![0], vec![3]);
    let (kept, kept_of_sales) = (vec![1, 2, 3], vec![0, 1, 2, 4]);
    proof {
        assert(equal_columns(keys@, 4, keys_of_sales@) =~= is_sale_of_store());
        assert(joined_columns(kept@, 4, kept_of_sales@) =~= store_and_sale());
        assert(pick_columns(store_types@, kept@) + pick_columns(sale_types@, kept_of_sales@)
            =~= store_sale_types());
    }
    join_keeping_first(
        stores,
        sales,
        (&store_types, &sale_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    )
}

/// The sales that were returned, once for each return of their item and ticket.
fn join_sales_with_returns(
    sales: RecordBatchOperatorSpec,
    all_returns: RecordBatchOperatorSpec,
    Ghost(sale_rows): Ghost<Rows>,
    Ghost(return_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        sales.worker_count() == all_returns.worker_count(),
        sends_exactly(sales, sale_rows, store_sale_types()),
        sends_exactly(all_returns, return_rows, return_types()),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(joined, returned_sales(sale_rows, return_rows), returned_sale_types()),
{
    let sale_types = create_store_sale_types();
    let return_types = create_return_types();
    let (keys, keys_of_returns) = (vec![4, 3], vec![1, 0]);
    let (kept, kept_of_returns) = (vec![0, 1, 2, 4, 5, 6], vec![0, 1]);
    proof {
        assert(equal_columns(keys@, 7, keys_of_returns@) =~= is_return_of_sale());
        assert(joined_columns(kept@, 7, kept_of_returns@) =~= sale_and_return());
        assert(pick_columns(sale_types@, kept@) + pick_columns(return_types@, kept_of_returns@)
            =~= returned_sale_types());
    }
    join_on_equal_columns(
        sales,
        all_returns,
        (&sale_types, &return_types),
        (keys, keys_of_returns),
        (kept, kept_of_returns),
    )
}

/// The returned sales with their items. The plan has the items first: they are the side that
/// is kept in memory.
fn join_items_with_sales(
    items: RecordBatchOperatorSpec,
    sales: RecordBatchOperatorSpec,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(sale_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        items.worker_count() == sales.worker_count(),
        sends_exactly(items, item_rows, item_types()),
        sends_exactly(sales, sale_rows, returned_sale_types()),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(joined, sales_with_items(item_rows, sale_rows), item_sale_types()),
{
    let item_types = create_item_types();
    let sale_types = create_returned_sale_types();
    let (keys, keys_of_sales) = (vec![0], vec![3]);
    let (kept, kept_of_sales) = (vec![1, 2, 3, 4, 5], vec![0, 1, 2, 4, 5]);
    proof {
        assert(equal_columns(keys@, 6, keys_of_sales@) =~= is_sale_of_item());
        assert(joined_columns(kept@, 6, kept_of_sales@) =~= item_and_sale());
        assert(pick_columns(item_types@, kept@) + pick_columns(sale_types@, kept_of_sales@)
            =~= item_sale_types());
    }
    join_keeping_first(
        items,
        sales,
        (&item_types, &sale_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    )
}

/// The sales with their customers.
fn join_sales_with_customers(
    sales: RecordBatchOperatorSpec,
    customers: RecordBatchOperatorSpec,
    Ghost(sale_rows): Ghost<Rows>,
    Ghost(customer_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        sales.worker_count() == customers.worker_count(),
        sends_exactly(sales, sale_rows, item_sale_types()),
        sends_exactly(customers, customer_rows, customer_types()),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(
            joined,
            sales_with_customers(sale_rows, customer_rows),
            customer_sale_types(),
        ),
{
    let sale_types = create_item_sale_types();
    let customer_types = create_customer_types();
    let (keys, keys_of_customers) = (vec![8], vec![0]);
    let (kept, kept_of_customers) = (vec![0, 1, 2, 3, 4, 5, 6, 7, 9], vec![1, 2, 3, 4]);
    proof {
        assert(equal_columns(keys@, 10, keys_of_customers@) =~= is_customer_of_sale());
        assert(joined_columns(kept@, 10, kept_of_customers@) =~= sale_and_customer());
        assert(pick_columns(sale_types@, kept@) + pick_columns(
            customer_types@,
            kept_of_customers@,
        ) =~= customer_sale_types());
    }
    join_on_equal_columns(
        sales,
        customers,
        (&sale_types, &customer_types),
        (keys, keys_of_customers),
        (kept, kept_of_customers),
    )
}

/// The sales to customers who live where the store is, and were born in another country than
/// what `function` makes of the country of their address. The function is called for every
/// address, the join is on the zip and the key of the address, and the countries are compared
/// after it.
fn keep_sales_near_home(
    sales: RecordBatchOperatorSpec,
    addresses: RecordBatchOperatorSpec,
    function: &PivotFunction,
    Ghost(sale_rows): Ghost<Rows>,
    Ghost(address_rows): Ghost<Rows>,
) -> (near_home: RecordBatchOperatorSpec)
    requires
        sales.worker_count() == addresses.worker_count(),
        sends_exactly(sales, sale_rows, customer_sale_types()),
        sends_exactly(addresses, address_rows, address_types()),
        forall|sale: Row| #[trigger] sale_rows.count(sale) > 0 ==> sale.len() == 13,
        forall|address: Row| #[trigger] address_rows.count(address) > 0 ==> address.len() == 4,
        function.argument_types() == seq![Type::Utf8],
        function.result_type() == Type::Utf8,
    ensures
        near_home.worker_count() == sales.worker_count(),
        sends_exactly(
            near_home,
            sales_near_home(sale_rows, address_rows, *function),
            near_home_types(),
        ),
{
    let address_types = create_address_types();
    let arguments = vec![1];
    proof {
        assert(arguments@ =~= seq![1usize]);
        assert(function.argument_types() =~= pick_columns(address_types@, arguments@));
    }
    let called = call_function(addresses, function, arguments, Ghost(address_types@));
    let called_types = vec![Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8];
    let ghost called_rows = project(address_rows, address_and_call(*function));
    proof {
        assert(called_types@ =~= address_types@.push(function.result_type()));
        assert(sends_exactly(called, called_rows, called_types@));
    }

    let sale_types = create_customer_sale_types();
    let (keys, keys_of_addresses) = (vec![5, 9], vec![2, 0]);
    let (kept, kept_of_addresses) = (vec![0, 1, 2, 3, 4, 6, 7, 8, 11, 12, 10], vec![3, 4]);
    let joined_types = vec![
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ];
    proof {
        assert(keys@ =~= seq![5usize, 9]);
        assert(keys_of_addresses@ =~= seq![2usize, 0]);
        assert(kept@ =~= seq![0usize, 1, 2, 3, 4, 6, 7, 8, 11, 12, 10]);
        assert(kept_of_addresses@ =~= seq![3usize, 4]);
        assert(pick_columns(sale_types@, kept@) + pick_columns(
            called_types@,
            kept_of_addresses@,
        ) =~= joined_types@);
    }
    let joined = join_on_equal_columns(
        sales,
        called,
        (&sale_types, &called_types),
        (keys, keys_of_addresses),
        (kept, kept_of_addresses),
    );
    let conditions = vec![compare(column(10), CompareType::NotEqual, column(12))];
    assert(expression_views(conditions@) =~= is_born_elsewhere());
    let born_elsewhere = keep_rows(joined, conditions, &joined_types);
    let columns = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11];
    proof {
        assert(columns@ =~= columns_without_countries());
        assert(pick_columns(joined_types@, columns@) =~= near_home_types());
        home_join_is_filtered_later(sale_rows, address_rows, *function);
    }
    pick_columns_of(born_elsewhere, columns, Ghost(joined_types@))
}

/// What each customer paid in each store for the items with the same color, price, manager,
/// units and size.
fn sum_spending(sales: RecordBatchOperatorSpec, Ghost(sale_rows): Ghost<Rows>) -> (sums:
    RecordBatchOperatorSpec)
    requires
        sends_exactly(sales, sale_rows, near_home_types()),
    ensures
        sums.worker_count() == sales.worker_count(),
        sends_exactly(sums, spending(sale_rows), spending_types()),
{
    let types = create_near_home_types();
    let keys = vec![8, 9, 5, 10, 6, 0, 1, 2, 3, 4];
    let sums = vec![GroupFunction::Sum(7)];
    let ghost summed_types = seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(read_columns(keys@) =~= customer_store_and_item());
        assert(group_functions(sums@, types@) =~= seq![sum_of_amounts(7)]);
        assert(group_types(types@, keys@, sums@) =~= summed_types);
    }
    let groups = group_rows(sales, keys, sums, &types);
    let columns = vec![0, 1, 2, 5, 10];
    proof {
        assert(read_columns(columns@) =~= names_color_and_sum());
        assert(pick_columns(summed_types, columns@) =~= spending_types());
    }
    let named = pick_columns_of(groups, columns, Ghost(summed_types));
    let columns = vec![0, 1, 2, 3, 4];
    proof {
        assert(read_columns(columns@) =~= all_five_columns());
        assert(pick_columns(spending_types(), columns@) =~= spending_types());
    }
    pick_columns_of(named, columns, Ghost(spending_types()))
}

/// The customers and stores whose sum for the color that is asked for is above the share of
/// the average of all sums, in the order of their names. The sums are read twice: once for
/// those of the color, and once for the average.
fn find_big_spenders(
    sums: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(sum_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(sums, sum_rows, spending_types()),
    ensures
        result matches Ok(spenders) ==> {
            &&& spenders.worker_count() == sums.worker_count()
            &&& sends_in_order(
                spenders,
                big_spenders_in_order(sum_rows, constants.rows()[0]),
                answer_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let color = read_constant(constants, 1, &Type::Utf8)?;
    let share = read_constant(constants, 2, &Type::Float64)?;
    let types = create_spending_types();
    let (mut readers, shared_sums) = share_rows(sums, 2);
    let ghost both_readers = readers@;
    let all_sums = readers.pop().unwrap();
    let sums_of_colors = readers.pop().unwrap();
    assert(all_sums == both_readers[1] && sums_of_colors == both_readers[0]);
    assert(sends_exactly(all_sums, sum_rows, spending_types()));
    assert(sends_exactly(sums_of_colors, sum_rows, spending_types()));

    // The sums of the color, added up for each customer and store.
    let conditions = vec![compare(column(3), CompareType::Equal, color)];
    assert(expression_views(conditions@) =~= has_color(given));
    let of_color = keep_rows(sums_of_colors, conditions, &types);
    let keys = vec![0, 1, 2];
    let functions = vec![GroupFunction::Sum(4)];
    let summed_types = create_answer_types();
    proof {
        assert(read_columns(keys@) =~= names_only());
        assert(group_functions(functions@, types@) =~= seq![sum_of_amounts(4)]);
        assert(group_types(types@, keys@, functions@) =~= answer_types());
    }
    let summed = group_rows(of_color, keys, functions, &types);
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        cast(column(3), ExecNumberType::Double),
    ];
    assert(expression_views(outputs@) =~= names_sum_and_float());
    let float_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Float64,
    ];
    let with_floats = compute_rows(summed, outputs, &summed_types, &float_types);
    assert(sends_exactly(with_floats, spending_on_color(sum_rows, given), float_types@));

    // The bound: the share of the average of all sums.
    let functions = vec![GroupFunction::Sum(4), GroupFunction::Count(4)];
    let total_types = vec![Type::Decimal { precision: 38, scale: 2 }, Type::Int64];
    proof {
        assert(group_functions(functions@, types@) =~= sum_and_count());
        assert(functions@.map_values(|function: GroupFunction| function.result_type(types@))
            =~= total_types@);
        assert(Seq::<Expression>::empty() =~= seq![]);
    }
    let totals = aggregate_all_rows(all_sums, functions, &types);
    let outputs = vec![
        arithmetic(
            cast(column(0), ExecNumberType::Double),
            ArithmeticOperator::Divide,
            cast(column(1), ExecNumberType::Double),
            ExecNumberType::Double,
        ),
    ];
    assert(expression_views(outputs@) =~= average_of_sums());
    let float_type = vec![Type::Float64];
    let average = compute_rows(totals, outputs, &total_types, &float_type);
    let outputs = vec![
        arithmetic(share, ArithmeticOperator::Multiply, column(0), ExecNumberType::Double),
    ];
    assert(expression_views(outputs@) =~= share_of_average(given));
    let bound = compute_rows(average, outputs, &float_type, &float_type);
    assert(sends_exactly(bound, bound_of_sums(sum_rows, given), float_type@));

    // The sums above the bound.
    let (kept, kept_of_bound) = (vec![0, 1, 2, 3], vec![0]);
    let ghost above_types = seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Float64,
    ];
    proof {
        assert(compared_columns(4, RangeCompare::Greater, 5, 0) =~= is_above_bound());
        assert(joined_columns(kept@, 5, kept_of_bound@) =~= names_sum_and_bound());
        assert(pick_columns(float_types@, kept@) + pick_columns(float_type@, kept_of_bound@)
            =~= above_types);
    }
    let above = join_on_compared_columns(
        with_floats,
        bound,
        (&float_types, &float_type),
        (4, RangeCompare::Greater, 0),
        (kept, kept_of_bound),
    );
    let columns = vec![0, 1, 2, 3];
    proof {
        assert(read_columns(columns@) =~= names_and_sum());
        assert(pick_columns(above_types, columns@) =~= answer_types());
    }
    let spenders = pick_columns_of(above, columns, Ghost(above_types));
    assert(sends_exactly(spenders, big_spenders(sum_rows, given), answer_types()));

    // In the order of their names.
    let order = vec![
        OrderBy::new(0, false, false),
        OrderBy::new(1, false, false),
        OrderBy::new(2, false, false),
    ];
    assert(sort_keys(order@) =~= by_names());
    let sorted = sort_rows(spenders, order, Ghost(answer_types()));
    let columns = vec![0, 1, 2, 3];
    proof {
        assert(read_columns(columns@) =~= names_and_sum());
        assert(pick_columns(answer_types(), columns@) =~= answer_types());
    }
    let in_order = pick_columns_of(sorted, columns, Ghost(answer_types()));
    assert(sends_in_order(in_order, big_spenders_in_order(sum_rows, given), answer_types()));
    // The whole plan runs with the sums that its two readers take their rows from.
    Ok(run_with_source(shared_sums, in_order))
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
    let ghost all = rows_of_plan(all_tables, given);
    let ghost kept = rows_that_matter(all);
    proof {
        plan_is_sorted_big_spenders(all_tables, given, functions@);
        assert(functions[0].argument_types() =~= seq![Type::Utf8]);
        rows_of_plan_have_widths(tables@, given);
    }

    // The stores of the market have four readers: the addresses with their zips, the scan of
    // the sales, which has to know their keys, the pairs with their customers, and the join of
    // the sales with them.
    let stores = find_stores_of_market(dispatcher, constants, tables);
    let (mut store_readers, shared_stores) = share_rows(stores, 4);
    let ghost all_store_readers = store_readers@;
    let stores_of_pairs = store_readers.pop().unwrap();
    let stores_of_sales = store_readers.pop().unwrap();
    let stores_with_keys = store_readers.pop().unwrap();
    let stores_with_zips = store_readers.pop().unwrap();
    proof {
        assert(stores_of_pairs == all_store_readers[3]);
        assert(stores_of_sales == all_store_readers[2]);
        assert(sends_exactly(stores_of_pairs, all.stores, store_types()));
        assert(stores_with_keys == all_store_readers[1]);
        assert(stores_with_zips == all_store_readers[0]);
        assert(sends_exactly(stores_of_sales, all.stores, store_types()));
        assert(sends_exactly(stores_with_keys, all.stores, store_types()));
        assert(sends_exactly(stores_with_zips, all.stores, store_types()));
    }

    // The addresses with the zip of such a store: for the scan of the customers, for the pairs
    // and the tickets, and for the last join.
    let near_addresses = find_addresses_near_stores(
        dispatcher,
        tables,
        stores_with_zips,
        Ghost(all),
    );
    let (mut address_readers, shared_addresses) = share_rows(near_addresses, 4);
    let ghost all_address_readers = address_readers@;
    let addresses_of_pairs = address_readers.pop().unwrap();
    let addresses_of_tickets = address_readers.pop().unwrap();
    let addresses_of_sales = address_readers.pop().unwrap();
    let addresses_with_keys = address_readers.pop().unwrap();
    proof {
        assert(addresses_of_pairs == all_address_readers[3]);
        assert(addresses_of_tickets == all_address_readers[2]);
        assert(sends_exactly(addresses_of_pairs, kept.addresses, address_types()));
        assert(addresses_of_sales == all_address_readers[1]);
        assert(addresses_with_keys == all_address_readers[0]);
        assert(sends_exactly(addresses_of_tickets, kept.addresses, address_types()));
        assert(sends_exactly(addresses_of_sales, kept.addresses, address_types()));
        assert(sends_exactly(addresses_with_keys, kept.addresses, address_types()));
    }

    // The customers who live at one of these addresses: for the scan of the sales, and for the
    // join with the customers.
    let near_customers = select_customers_near_stores(
        dispatcher,
        tables,
        addresses_with_keys,
        Ghost(all),
    );
    let (mut customer_readers, shared_customers) = share_rows(near_customers, 4);
    let ghost all_customer_readers = customer_readers@;
    let customers_of_pairs = customer_readers.pop().unwrap();
    let customers_of_tickets = customer_readers.pop().unwrap();
    let customers_of_sales = customer_readers.pop().unwrap();
    let customers_with_keys = customer_readers.pop().unwrap();
    proof {
        assert(customers_of_pairs == all_customer_readers[3]);
        assert(customers_of_tickets == all_customer_readers[2]);
        assert(sends_exactly(customers_of_pairs, kept.customers, customer_types()));
        assert(customers_of_sales == all_customer_readers[1]);
        assert(customers_with_keys == all_customer_readers[0]);
        assert(sends_exactly(customers_of_tickets, kept.customers, customer_types()));
        assert(sends_exactly(customers_of_sales, kept.customers, customer_types()));
        assert(sends_exactly(customers_with_keys, kept.customers, customer_types()));
    }

    // The sales of the stores to these customers: for the scan of the returns, which has to
    // know their tickets, and for the join with the returns. The scan is also given which
    // customer lives near which store, so that it reads the other columns only of sales to a
    // customer who lives near the store of the sale.
    let numbers = number_neighbors(
        customers_of_pairs,
        addresses_of_pairs,
        stores_of_pairs,
        Ghost(all),
    );
    let sales = select_sales_to_neighbors(
        dispatcher,
        tables,
        stores_with_keys,
        customers_with_keys,
        numbers,
        Ghost(all),
    );
    let sales_of_market = join_stores_with_sales(
        stores_of_sales,
        sales,
        Ghost(all.stores),
        Ghost(kept.sales),
    );
    let ghost market_rows = store_sales_to_neighbors(all);
    let (mut sale_readers, shared_sales) = share_rows(sales_of_market, 2);
    let ghost all_sale_readers = sale_readers@;
    let sales_with_returns = sale_readers.pop().unwrap();
    let sales_with_tickets = sale_readers.pop().unwrap();
    proof {
        assert(sales_with_returns == all_sale_readers[1]);
        assert(sales_with_tickets == all_sale_readers[0]);
        assert(sends_exactly(sales_with_returns, market_rows, store_sale_types()));
        assert(sends_exactly(sales_with_tickets, market_rows, store_sale_types()));
    }

    // Those that were returned, with their items and customers. Only the returns of the
    // sales to customers who live where the store is are read.
    let tickets = find_tickets_near_home(
        sales_with_tickets,
        customers_of_tickets,
        addresses_of_tickets,
        Ghost(all),
    );
    let returns_of_sales = select_returns_of_neighbors(dispatcher, tables, tickets, Ghost(all));
    let returned = join_sales_with_returns(
        sales_with_returns,
        returns_of_sales,
        Ghost(market_rows),
        Ghost(kept.returns),
    );
    let ghost returned_rows = returned_sales(market_rows, kept.returns);
    let items = scan_items(dispatcher, tables);
    let with_items = join_items_with_sales(items, returned, Ghost(all.items), Ghost(returned_rows));
    let ghost item_rows = kept.returned_sales_with_items();
    let with_customers = join_sales_with_customers(
        with_items,
        customers_of_sales,
        Ghost(item_rows),
        Ghost(kept.customers),
    );
    let ghost customer_rows = sales_with_customers(item_rows, kept.customers);

    // Those of customers who live where the store is.
    proof {
        projected_rows_have_all_columns(
            filter(product(item_rows, kept.customers), is_customer_of_sale()),
            sale_and_customer(),
        );
        projected_rows_have_all_columns(
            semi_join(all.addresses, all.stores, has_zip_of_store()),
            read_columns(seq![0usize, 1, 2, 3]),
        );
    }
    let near_home = keep_sales_near_home(
        with_customers,
        addresses_of_sales,
        &functions[0],
        Ghost(customer_rows),
        Ghost(kept.addresses),
    );
    // The rows that the scans left out are a part of no row of this join.
    let ghost near_home_rows = all.returned_sales_near_home(functions[0]);
    proof {
        rows_that_matter_make_the_same(all, functions[0]);
        assert(sends_exactly(near_home, near_home_rows, near_home_types()));
    }

    let sums = sum_spending(near_home, Ghost(near_home_rows));
    let ghost sum_rows = spending(near_home_rows);
    match find_big_spenders(sums, constants, Ghost(sum_rows)) {
        Ok(spenders) => {
            // The plan runs with the chains that are read more than once. One whose readers are
            // a part of another of them comes after that one.
            let with_sales = run_with_source(shared_sales, spenders);
            let with_customers = run_with_source(shared_customers, with_sales);
            let with_addresses = run_with_source(shared_addresses, with_customers);
            let whole = run_with_source(shared_stores, with_addresses);
            return_in_order(
                whole,
                Ghost(big_spenders_in_order(sum_rows, given)),
                Ghost(answer_types()),
            )
        },
        Err(_) => fail_plan(dispatcher, "a constant of the query cannot be read"),
    }
}

} // verus!
