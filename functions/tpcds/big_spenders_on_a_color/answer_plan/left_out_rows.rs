//! The rows that the scans leave out, and why the plan returns the same rows without them.
//!
//! The last join of the plan keeps a sale only with the address of its customer, and only if
//! that address has the zip of the store. So:
//! - an address matters only if it has the zip of a store of the market,
//! - a customer matters only if the address is such an address,
//! - a sale matters only if it is of a store of the market and of such a customer,
//! - a return matters only if it has the ticket of such a sale.
//!
//! `rows_that_matter` are these rows, as the scans send them, and
//! `rows_that_matter_make_the_same` says that the joins of the plan return the same rows for
//! them as for all rows.

use super::home_join::plan_joins_near_home;
use super::joined_pairs::{
    item_and_sale_are_joined, sale_and_customer_are_joined, sale_and_return_are_joined,
    store_and_sale_are_joined,
};
use super::kit_join::{equal_columns, keys_are_compared, one_key_matches};
use super::kit_join_order::projected_rows_have_all_columns;
use super::kit_join_sides::{have_width, values_match_either_way};
use super::kit_lost_rows::{has_all_but, is_never_lost};
use super::lost_rows_of_both::{
    find_pair_of_joined_row, join_has_all_but, join_of_both_lost_has_all_but,
    join_with_lost_has_all_but, rows_never_lost_are_all, rows_with_keys_have_all_but,
};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    JoinedRows, is_customer_of_sale, is_home_near_store, is_return_of_sale, is_sale_of_item,
    is_sale_of_store, item_and_sale, returned_sales, sale_and_customer, sale_and_return,
    sale_and_state, sales_near_home, sales_of_stores, sales_with_customers, store_and_sale,
};
use sql_semantics::facts::projected_rows::all_columns_are_the_row;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{has_match, product, semi_join};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether a store, which comes after the four columns of an address, has the zip of the
/// address.
pub open spec fn has_zip_of_store() -> Seq<Expression> {
    equal_columns(seq![2usize], 4, seq![1usize])
}

/// The addresses that have the zip of a store.
pub open spec fn addresses_near_stores(all: JoinedRows) -> Rows {
    project(
        semi_join(all.addresses, all.stores, has_zip_of_store()),
        read_columns(seq![0usize, 1, 2, 3]),
    )
}

/// The customers whose address has the zip of a store.
pub open spec fn customers_near_stores(all: JoinedRows) -> Rows {
    rows_with_keys(all.customers, seq![addresses_near_stores(all)], seq![0usize], seq![1usize])
}

/// The sales of the stores to these customers.
pub open spec fn sales_to_neighbors(all: JoinedRows) -> Rows {
    rows_with_keys(
        all.sales,
        seq![all.stores, customers_near_stores(all)],
        seq![0usize, 0],
        seq![3usize, 2],
    )
}

/// These sales with their stores.
pub open spec fn store_sales_to_neighbors(all: JoinedRows) -> Rows {
    sales_of_stores(all.stores, sales_to_neighbors(all))
}

/// The returns with the ticket of one of these sales.
pub open spec fn returns_of_neighbors(all: JoinedRows) -> Rows {
    rows_with_keys(all.returns, seq![store_sales_to_neighbors(all)], seq![3usize], seq![0usize])
}

/// The rows that the scans send: every store and item, and of the other tables the rows that
/// can be a part of a row of the last join.
pub open spec fn rows_that_matter(all: JoinedRows) -> JoinedRows {
    JoinedRows {
        stores: all.stores,
        sales: sales_to_neighbors(all),
        returns: returns_of_neighbors(all),
        items: all.items,
        customers: customers_near_stores(all),
        addresses: addresses_near_stores(all),
    }
}

/// Whether the rows of every input have as many columns as the plan reads of its table.
pub open spec fn have_widths(all: JoinedRows) -> bool {
    &&& have_width(all.stores, 4)
    &&& have_width(all.sales, 5)
    &&& have_width(all.returns, 2)
    &&& have_width(all.items, 6)
    &&& have_width(all.customers, 5)
    &&& have_width(all.addresses, 4)
}

/// Whether a row has in `column` the key of no customer near a store.
pub open spec fn lacks_customer(all: JoinedRows, column: int) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[column], customers_near_stores(all), 0)
}

/// Whether a row has in `column` the key of no address near a store.
pub open spec fn lacks_address(all: JoinedRows, column: int) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[column], addresses_near_stores(all), 0)
}

/// Whether an address has the zip of no store.
pub open spec fn has_no_store(all: JoinedRows) -> spec_fn(Row) -> bool {
    |address: Row| !has_match(address, all.stores, has_zip_of_store())
}

/// The addresses near stores are all addresses but those with the zip of no store.
proof fn addresses_are_kept(all: JoinedRows)
    requires
        have_widths(all),
    ensures
        has_all_but(addresses_near_stores(all), all.addresses, has_no_store(all)),
        forall|address: Row|
            #![trigger all.addresses.count(address)]
            all.addresses.count(address) > 0 && !has_no_store(all)(address)
                ==> addresses_near_stores(all).count(address) > 0,
{
    let with_stores = semi_join(all.addresses, all.stores, has_zip_of_store());
    let columns = read_columns(seq![0usize, 1, 2, 3]);
    assert forall|address: Row| #[trigger] with_stores.count(address) > 0 implies evaluate_each(
        columns,
        address,
    ) == address by {
        assert(all.addresses.count(address) > 0);
        assert(evaluate_each(columns, address) =~= address);
    }
    all_columns_are_the_row(with_stores, columns);
}

/// The sales of the stores to the neighbors are all sales of the stores, but for sales to
/// other customers.
proof fn sales_of_stores_are_kept(all: JoinedRows)
    requires
        have_widths(all),
    ensures
        has_all_but(
            store_sales_to_neighbors(all),
            sales_of_stores(all.stores, all.sales),
            lacks_customer(all, 5),
        ),
{
    let neighbors = customers_near_stores(all);
    let key_rows = seq![all.stores, neighbors];
    let key_columns = seq![0usize, 0];
    let filter_columns = seq![3usize, 2];
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let is_lost_after = lacks_customer(all, 5);
    rows_with_keys_have_all_but(all.sales, key_rows, key_columns, filter_columns);
    assert forall|store: Row, sale: Row|
        #![trigger all.stores.count(store), all.sales.count(sale)]
        all.sales.count(sale) > 0 && is_lost(sale) && all.stores.count(store) > 0 && passes_all(
            is_sale_of_store(),
            store + sale,
        ) implies is_lost_after(evaluate_each(store_and_sale(), store + sale)) by {
        store_and_sale_are_joined(store, sale);
        let f = choose|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                sale[filter_columns[f] as int],
                #[trigger] key_rows[f],
                key_columns[f] as int,
            );
        if f == 0 {
            equal_values_have_a_key(all.stores, 0, store, sale[3]);
            assert(false);
        }
        assert(f == 1);
        assert(evaluate_each(store_and_sale(), store + sale)[5] == sale[2]);
    }
    join_with_lost_has_all_but(
        all.stores,
        sales_to_neighbors(all),
        all.sales,
        is_sale_of_store(),
        store_and_sale(),
        is_lost,
        is_lost_after,
    );
}

/// The returned sales to the neighbors are all returned sales of the stores, but for sales to
/// other customers.
proof fn returned_sales_are_kept(all: JoinedRows)
    requires
        have_widths(all),
    ensures
        has_all_but(
            returned_sales(store_sales_to_neighbors(all), returns_of_neighbors(all)),
            returned_sales(sales_of_stores(all.stores, all.sales), all.returns),
            lacks_customer(all, 4),
        ),
{
    let kept_sales = store_sales_to_neighbors(all);
    let all_sales = sales_of_stores(all.stores, all.sales);
    sales_of_stores_are_kept(all);
    projected_rows_have_all_columns(
        filter(product(all.stores, sales_to_neighbors(all)), is_sale_of_store()),
        store_and_sale(),
    );
    projected_rows_have_all_columns(
        filter(product(all.stores, all.sales), is_sale_of_store()),
        store_and_sale(),
    );
    let key_rows = seq![kept_sales];
    let key_columns = seq![3usize];
    let filter_columns = seq![0usize];
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    rows_with_keys_have_all_but(all.returns, key_rows, key_columns, filter_columns);

    // A return that is left out is of none of the kept sales.
    assert forall|sale: Row, returned: Row|
        #![trigger kept_sales.count(sale), all.returns.count(returned)]
        all.returns.count(returned) > 0 && is_lost(returned) && kept_sales.count(sale) > 0
            && passes_all(is_return_of_sale(), sale + returned) implies is_never_lost()(
        evaluate_each(sale_and_return(), sale + returned),
    ) by {
        sale_and_return_are_joined(sale, returned);
        equal_values_have_a_key(kept_sales, 3, sale, returned[0]);
        let f = choose|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                returned[filter_columns[f] as int],
                #[trigger] key_rows[f],
                key_columns[f] as int,
            );
        assert(f == 0);
        assert(false);
    }
    join_with_lost_has_all_but(
        kept_sales,
        returns_of_neighbors(all),
        all.returns,
        is_return_of_sale(),
        sale_and_return(),
        is_lost,
        is_never_lost(),
    );
    rows_never_lost_are_all(
        returned_sales(kept_sales, returns_of_neighbors(all)),
        returned_sales(kept_sales, all.returns),
    );

    // A sale that is left out stays one to another customer.
    assert forall|sale: Row, returned: Row|
        #![trigger all_sales.count(sale), all.returns.count(returned)]
        all_sales.count(sale) > 0 && lacks_customer(all, 5)(sale) && all.returns.count(returned) > 0
            && passes_all(is_return_of_sale(), sale + returned) implies lacks_customer(all, 4)(
        evaluate_each(sale_and_return(), sale + returned),
    ) by {
        sale_and_return_are_joined(sale, returned);
        assert(evaluate_each(sale_and_return(), sale + returned)[4] == sale[5]);
    }
    join_has_all_but(
        kept_sales,
        all_sales,
        all.returns,
        is_return_of_sale(),
        sale_and_return(),
        lacks_customer(all, 5),
        lacks_customer(all, 4),
    );
}

/// The same with their items.
proof fn sales_with_items_are_kept(all: JoinedRows)
    requires
        have_widths(all),
    ensures
        has_all_but(
            rows_that_matter(all).returned_sales_with_items(),
            all.returned_sales_with_items(),
            lacks_customer(all, 8),
        ),
{
    let kept_sales = returned_sales(store_sales_to_neighbors(all), returns_of_neighbors(all));
    let all_sales = returned_sales(sales_of_stores(all.stores, all.sales), all.returns);
    returned_sales_are_kept(all);
    projected_rows_have_all_columns(
        filter(
            product(sales_of_stores(all.stores, all.sales), all.returns),
            is_return_of_sale(),
        ),
        sale_and_return(),
    );
    assert forall|item: Row, sale: Row|
        #![trigger all.items.count(item), all_sales.count(sale)]
        all_sales.count(sale) > 0 && lacks_customer(all, 4)(sale) && all.items.count(item) > 0
            && passes_all(is_sale_of_item(), item + sale) implies lacks_customer(all, 8)(
        evaluate_each(item_and_sale(), item + sale),
    ) by {
        item_and_sale_are_joined(item, sale);
        assert(evaluate_each(item_and_sale(), item + sale)[8] == sale[4]);
    }
    join_with_lost_has_all_but(
        all.items,
        kept_sales,
        all_sales,
        is_sale_of_item(),
        item_and_sale(),
        lacks_customer(all, 4),
        lacks_customer(all, 8),
    );
}

/// Whether a customer is left out by the scan: the address is the key of no address near a
/// store.
pub open spec fn is_far_customer(all: JoinedRows) -> spec_fn(Row) -> bool {
    has_key_of_no_row(seq![addresses_near_stores(all)], seq![0usize], seq![1usize])
}

/// A sale with its customer, of which one is left out, has an address that is not near a
/// store: a sale that is left out has the key of no customer near a store, so its customer is
/// left out too.
proof fn pair_left_out_has_far_address(all: JoinedRows, sale: Row, customer: Row)
    requires
        sale.len() == 10,
        customer.len() == 5,
        all.customers.count(customer) > 0,
        lacks_customer(all, 8)(sale) || is_far_customer(all)(customer),
        passes_all(is_customer_of_sale(), sale + customer),
    ensures
        lacks_address(all, 9)(evaluate_each(sale_and_customer(), sale + customer)),
{
    let neighbors = customers_near_stores(all);
    let key_rows = seq![addresses_near_stores(all)];
    let key_columns = seq![0usize];
    let filter_columns = seq![1usize];
    rows_with_keys_have_all_but(all.customers, key_rows, key_columns, filter_columns);
    sale_and_customer_are_joined(sale, customer);
    if !is_far_customer(all)(customer) {
        // The customer is a neighbor, so the sale has the key of one.
        assert(neighbors.count(customer) > 0);
        equal_values_have_a_key(neighbors, 0, customer, sale[8]);
        assert(false);
    }
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            customer[filter_columns[f] as int],
            #[trigger] key_rows[f],
            key_columns[f] as int,
        );
    assert(f == 0);
    assert(evaluate_each(sale_and_customer(), sale + customer)[9] == customer[1]);
}

/// The sales to the neighbors with their customers are all sales with their customers, but for
/// those of customers whose address is not near a store.
proof fn sales_with_customers_are_kept(all: JoinedRows)
    requires
        have_widths(all),
    ensures
        has_all_but(
            sales_with_customers(
                rows_that_matter(all).returned_sales_with_items(),
                customers_near_stores(all),
            ),
            sales_with_customers(all.returned_sales_with_items(), all.customers),
            lacks_address(all, 9),
        ),
{
    let neighbors = customers_near_stores(all);
    let is_lost_customer = is_far_customer(all);
    rows_with_keys_have_all_but(
        all.customers,
        seq![addresses_near_stores(all)],
        seq![0usize],
        seq![1usize],
    );
    sales_with_items_are_kept(all);
    let kept_sales = rows_that_matter(all).returned_sales_with_items();
    let all_sales = all.returned_sales_with_items();
    projected_rows_have_all_columns(
        filter(
            product(
                all.items,
                returned_sales(sales_of_stores(all.stores, all.sales), all.returns),
            ),
            is_sale_of_item(),
        ),
        item_and_sale(),
    );
    assert forall|sale: Row, customer: Row|
        #![trigger all_sales.count(sale), all.customers.count(customer)]
        all_sales.count(sale) > 0 && all.customers.count(customer) > 0 && (lacks_customer(all, 8)(
            sale,
        ) || is_lost_customer(customer)) && passes_all(is_customer_of_sale(), sale + customer)
        implies lacks_address(all, 9)(evaluate_each(sale_and_customer(), sale + customer)) by {
        pair_left_out_has_far_address(all, sale, customer);
    }
    join_of_both_lost_has_all_but(
        (kept_sales, all_sales, lacks_customer(all, 8)),
        (neighbors, all.customers, is_lost_customer),
        is_customer_of_sale(),
        sale_and_customer(),
        lacks_address(all, 9),
    );
}

/// The store of a sale of the stores: the sale has its zip in column 0.
proof fn find_store_of_store_sale(all: JoinedRows, sale: Row) -> (store: Row)
    requires
        have_widths(all),
        sales_of_stores(all.stores, all.sales).count(sale) > 0,
    ensures
        all.stores.count(store) > 0,
        store[1] == sale[0],
        sale.len() == 7,
{
    let pair = find_pair_of_joined_row(
        all.stores,
        all.sales,
        is_sale_of_store(),
        store_and_sale(),
        sale,
    );
    store_and_sale_are_joined(pair.0, pair.1);
    pair.0
}

/// The store of a returned sale: the sale has its zip in column 0.
proof fn find_store_of_returned_sale(all: JoinedRows, sale: Row) -> (store: Row)
    requires
        have_widths(all),
        returned_sales(sales_of_stores(all.stores, all.sales), all.returns).count(sale) > 0,
    ensures
        all.stores.count(store) > 0,
        store[1] == sale[0],
        sale.len() == 8,
{
    let pair = find_pair_of_joined_row(
        sales_of_stores(all.stores, all.sales),
        all.returns,
        is_return_of_sale(),
        sale_and_return(),
        sale,
    );
    let store = find_store_of_store_sale(all, pair.0);
    sale_and_return_are_joined(pair.0, pair.1);
    store
}

/// The store of a returned sale with its item: the sale has its zip in column 5.
proof fn find_store_of_sale_with_item(all: JoinedRows, sale: Row) -> (store: Row)
    requires
        have_widths(all),
        all.returned_sales_with_items().count(sale) > 0,
    ensures
        all.stores.count(store) > 0,
        store[1] == sale[5],
        sale.len() == 10,
{
    let pair = find_pair_of_joined_row(
        all.items,
        returned_sales(sales_of_stores(all.stores, all.sales), all.returns),
        is_sale_of_item(),
        item_and_sale(),
        sale,
    );
    let store = find_store_of_returned_sale(all, pair.1);
    item_and_sale_are_joined(pair.0, pair.1);
    store
}

/// The store of a sale with its customer: the sale has its zip in column 5.
proof fn find_store_of_sale(all: JoinedRows, sale: Row) -> (store: Row)
    requires
        have_widths(all),
        sales_with_customers(all.returned_sales_with_items(), all.customers).count(sale) > 0,
    ensures
        all.stores.count(store) > 0,
        store[1] == sale[5],
        sale.len() == 13,
{
    let pair = find_pair_of_joined_row(
        all.returned_sales_with_items(),
        all.customers,
        is_customer_of_sale(),
        sale_and_customer(),
        sale,
    );
    let store = find_store_of_sale_with_item(all, pair.0);
    sale_and_customer_are_joined(pair.0, pair.1);
    store
}

/// The joins of the plan return the same rows for the rows that matter as for all rows.
pub proof fn rows_that_matter_make_the_same(all: JoinedRows, function: PivotFunction)
    requires
        have_widths(all),
    ensures
        rows_that_matter(all).returned_sales_near_home(function) == all.returned_sales_near_home(
            function,
        ),
{
    let kept = rows_that_matter(all);
    let near = addresses_near_stores(all);
    let kept_sales = sales_with_customers(kept.returned_sales_with_items(), kept.customers);
    let all_sales = sales_with_customers(all.returned_sales_with_items(), all.customers);
    addresses_are_kept(all);
    sales_with_customers_are_kept(all);
    assert forall|sale: Row, address: Row|
        #![trigger all_sales.count(sale), all.addresses.count(address)]
        all_sales.count(sale) > 0 && all.addresses.count(address) > 0 && (lacks_address(all, 9)(
            sale,
        ) || has_no_store(all)(address)) && passes_all(
            is_home_near_store(function),
            sale + address,
        ) implies is_never_lost()(evaluate_each(sale_and_state(), sale + address)) by {
        let store = find_store_of_sale(all, sale);
        plan_joins_near_home(function, sale, address);
        // The address has the zip of the store of the sale, so it is near a store, and the
        // sale has its key.
        keys_are_compared(address, store, seq![2usize], seq![1usize]);
        one_key_matches(address, 2, store, 1);
        values_match_either_way(sale[5], address[2]);
        assert(passes_all(has_zip_of_store(), address + store));
        assert(has_match(address, all.stores, has_zip_of_store()));
        assert(near.count(address) > 0);
        equal_values_have_a_key(near, 0, address, sale[9]);
        assert(false);
    }
    join_of_both_lost_has_all_but(
        (kept_sales, all_sales, lacks_address(all, 9)),
        (near, all.addresses, has_no_store(all)),
        is_home_near_store(function),
        sale_and_state(),
        is_never_lost(),
    );
    rows_never_lost_are_all(
        sales_near_home(kept_sales, near, function),
        sales_near_home(all_sales, all.addresses, function),
    );
}

} // verus!
