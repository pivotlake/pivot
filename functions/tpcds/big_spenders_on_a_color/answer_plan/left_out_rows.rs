//! The rows that the scans leave out, and why the plan returns the same rows without them.
//!
//! The last join of the plan keeps a sale only with the address of its customer, and only if
//! that address has the zip of the store. So:
//! - an address matters only if it has the zip of a store of the market,
//! - a customer matters only if the address is such an address,
//! - a sale matters only if it is of a store of the market and of such a customer, and only if
//!   the address of the customer has the zip of that same store,
//! - a return matters only if it has the ticket of such a sale to a customer whose address has
//!   the zip of the store of that sale.
//!
//! `rows_that_matter` are these rows, as the scans send them, and
//! `rows_that_matter_make_the_same` says that the joins of the plan return the same rows for
//! them as for all rows.

use super::home_join::plan_joins_near_home;
use super::joined_pairs::{
    item_and_sale_are_joined, sale_and_customer_are_joined, sale_and_return_are_joined,
    store_and_sale_are_joined,
};
use super::kit_join::{
    columns_are_kept, equal_columns, joined_columns, keys_are_compared, one_key_matches,
    two_keys_match, values_match,
};
use super::kit_join_order::projected_rows_have_all_columns;
use super::kit_join_sides::{have_width, values_match_either_way};
use super::kit_lost_rows::{
    find_pair_of_joined_row, has_all_but, is_never_lost, join_has_all_but,
    join_with_lost_has_all_but,
};
use super::lost_rows_of_both::{
    join_of_both_lost_has_all_but, pair_is_joined, rows_are_lost_in_two_steps,
    rows_never_lost_are_all, rows_with_keys_have_all_but,
};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::page_select_pairs::{has_no_key_or_pair, rows_with_keys_and_pairs};
use super::page_select_rows::{PairOfFilters, combined_value};
use super::plan_parts::{
    JoinedRows, is_customer_of_sale, is_home_near_store, is_return_of_sale, is_sale_of_item,
    is_sale_of_store, item_and_sale, returned_sales, sale_and_customer, sale_and_return,
    sale_and_state, sales_near_home, sales_of_stores, sales_with_customers, store_and_sale,
};
use sql_semantics::facts::projected_rows::all_columns_are_the_row;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{has_match, product, semi_join};
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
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

/// Whether an address, which comes after the five columns of a customer, is the one of the
/// customer.
pub open spec fn is_home() -> Seq<Expression> {
    equal_columns(seq![1usize], 5, seq![0usize])
}

/// The key of a customer, and the zip of an address after the five columns of the customer.
pub open spec fn customer_and_zip() -> Seq<Expression> {
    joined_columns(seq![0usize], 5, seq![2usize])
}

/// The customers near stores, each with the zip of the address.
pub open spec fn zips_of_customers(all: JoinedRows) -> Rows {
    project(
        filter(product(customers_near_stores(all), addresses_near_stores(all)), is_home()),
        customer_and_zip(),
    )
}

/// Whether a store, which comes after a customer with a zip, has that zip.
pub open spec fn is_store_at_zip() -> Seq<Expression> {
    equal_columns(seq![1usize], 2, seq![1usize])
}

/// The key of a customer, who has a zip, and the key of a store after these two columns.
pub open spec fn customer_and_store() -> Seq<Expression> {
    joined_columns(seq![0usize], 2, seq![0usize])
}

/// Each customer near stores with each store that has the zip of the address.
pub open spec fn neighbors_of_stores(all: JoinedRows) -> Rows {
    project(
        filter(product(zips_of_customers(all), all.stores), is_store_at_zip()),
        customer_and_store(),
    )
}

/// What the key of a store is multiplied with before the key of a customer is added. The
/// numbers of the pairs are then spread over a range that is not much larger than that of the
/// customers, and few pairs have the same one.
pub const STORE_FACTOR: i32 = 12007;

pub open spec fn whole_number() -> NumberType {
    NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int }
}

/// The number of a customer and a store together, as `combine` makes it.
pub open spec fn number_of_pair() -> Seq<Expression> {
    seq![
        Expression::Arithmetic {
            left: Box::new(Expression::Column(0)),
            operator: ArithmeticOperator::Add,
            right: Box::new(
                Expression::Arithmetic {
                    left: Box::new(Expression::Column(1)),
                    operator: ArithmeticOperator::Multiply,
                    right: Box::new(Expression::Constant(Value::Integer(STORE_FACTOR as int))),
                    result: whole_number(),
                },
            ),
            result: whole_number(),
        },
    ]
}

/// The numbers of the customers near stores with the stores that have their zip.
pub open spec fn numbers_of_neighbors(all: JoinedRows) -> Rows {
    project(neighbors_of_stores(all), number_of_pair())
}

/// The filters of the sales whose keys are tested together: the customer and the store.
pub open spec fn customer_with_store() -> PairOfFilters {
    PairOfFilters { first: 1, second: 0, factor: STORE_FACTOR }
}

/// The keys that the scan of the sales is given.
pub open spec fn keys_of_sales(all: JoinedRows) -> Seq<Rows> {
    seq![all.stores, customers_near_stores(all), numbers_of_neighbors(all)]
}

/// The sales of the stores to these customers, but for some to customers whose address does not
/// have the zip of the store.
pub open spec fn sales_to_neighbors(all: JoinedRows) -> Rows {
    rows_with_keys_and_pairs(
        all.sales,
        keys_of_sales(all),
        seq![0usize, 0, 0],
        seq![3usize, 2],
        customer_with_store(),
    )
}

/// These sales with their stores.
pub open spec fn store_sales_to_neighbors(all: JoinedRows) -> Rows {
    sales_of_stores(all.stores, sales_to_neighbors(all))
}

/// Whether a customer, who comes after the seven columns of a sale of a store, is the customer
/// of the sale.
pub open spec fn is_buyer() -> Seq<Expression> {
    equal_columns(seq![5usize], 7, seq![0usize])
}

/// The ticket of a sale of a store and the zip of the store, and the address of a customer,
/// who comes after the seven columns of the sale.
pub open spec fn ticket_zip_and_address() -> Seq<Expression> {
    joined_columns(seq![3usize, 0], 7, seq![1usize])
}

/// The tickets of the sales to the neighbors, each with the zip of its store and the address
/// of its customer.
pub open spec fn tickets_of_neighbors(all: JoinedRows) -> Rows {
    project(
        filter(product(store_sales_to_neighbors(all), customers_near_stores(all)), is_buyer()),
        ticket_zip_and_address(),
    )
}

/// Whether an address, which comes after a ticket with a zip and the key of an address, has
/// that key and that zip.
pub open spec fn is_home_at_zip() -> Seq<Expression> {
    equal_columns(seq![2usize, 1], 3, seq![0usize, 2])
}

/// The ticket alone, of a ticket with a zip and the key of an address, and an address after
/// these three columns.
pub open spec fn ticket_alone() -> Seq<Expression> {
    joined_columns(seq![0usize], 3, Seq::<usize>::empty())
}

/// The tickets of the sales to customers whose address has the zip of the store.
pub open spec fn tickets_near_home(all: JoinedRows) -> Rows {
    project(
        filter(product(tickets_of_neighbors(all), addresses_near_stores(all)), is_home_at_zip()),
        ticket_alone(),
    )
}

/// The returns with one of these tickets.
pub open spec fn returns_of_neighbors(all: JoinedRows) -> Rows {
    rows_with_keys(all.returns, seq![tickets_near_home(all)], seq![0usize], seq![0usize])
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

/// Whether every row has a number or NULL in a column.
pub open spec fn has_numbers(rows: Rows, column: int) -> bool {
    forall|row: Row| #[trigger]
        rows.count(row) > 0 ==> row[column] == Value::Null || row[column] is Integer
}

/// Whether the rows of every input have as many columns as the plan reads of its table, and
/// numbers as the keys of the stores and the customers.
pub open spec fn have_widths(all: JoinedRows) -> bool {
    &&& have_width(all.stores, 4)
    &&& have_width(all.sales, 5)
    &&& have_width(all.returns, 2)
    &&& have_width(all.items, 6)
    &&& have_width(all.customers, 5)
    &&& have_width(all.addresses, 4)
    &&& has_numbers(all.stores, 0)
    &&& has_numbers(all.customers, 0)
    &&& has_numbers(all.sales, 2)
    &&& has_numbers(all.sales, 3)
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

/// Whether no customer near a store with the key `customer` lives at an address near a store
/// that has `zip`.
pub open spec fn lives_elsewhere(all: JoinedRows, customer: Value, zip: Value) -> bool {
    forall|buyer: Row, address: Row|
        #![trigger customers_near_stores(all).count(buyer), addresses_near_stores(all).count(address)]
        customers_near_stores(all).count(buyer) > 0 && addresses_near_stores(all).count(address) > 0
            ==> !(values_match(customer, buyer[0]) && values_match(buyer[1], address[0])
            && values_match(zip, address[2]))
}

/// Whether no address near a store has the key `key` and `zip`.
pub open spec fn is_home_elsewhere(all: JoinedRows, key: Value, zip: Value) -> bool {
    forall|address: Row| #[trigger]
        addresses_near_stores(all).count(address) > 0 ==> !(values_match(key, address[0])
            && values_match(zip, address[2]))
}

/// Whether a row cannot be a part of a row of the last join: it has in `customer_column` the
/// key of no customer near a store, or of customers who do not live where the zip in
/// `zip_column` is.
pub open spec fn is_sale_elsewhere(all: JoinedRows, customer_column: int, zip_column: int) -> spec_fn(
    Row,
) -> bool {
    |row: Row|
        lacks_customer(all, customer_column)(row) || lives_elsewhere(
            all,
            row[customer_column],
            row[zip_column],
        )
}

/// The same for a row with the address of its customer in `address_column`.
pub open spec fn has_home_elsewhere(all: JoinedRows, address_column: int, zip_column: int) -> spec_fn(
    Row,
) -> bool {
    |row: Row|
        lacks_address(all, address_column)(row) || is_home_elsewhere(
            all,
            row[address_column],
            row[zip_column],
        )
}

/// A sale of a store and a customer: whether the join that looks for the tickets takes the
/// pair, and the row that it makes of it.
proof fn sale_and_buyer_are_joined(sale: Row, buyer: Row)
    requires
        sale.len() == 7,
        buyer.len() == 5,
    ensures
        passes_all(is_buyer(), sale + buyer) == values_match(sale[5], buyer[0]),
        evaluate_each(ticket_zip_and_address(), sale + buyer) == seq![sale[3], sale[0], buyer[1]],
{
    let (kept, kept_of_buyer) = (seq![3usize, 0], seq![1usize]);
    keys_are_compared(sale, buyer, seq![5usize], seq![0usize]);
    one_key_matches(sale, 5, buyer, 0);
    columns_are_kept(sale, buyer, kept, kept_of_buyer);
    assert(pick_columns(sale, kept) + pick_columns(buyer, kept_of_buyer) =~= seq![
        sale[3],
        sale[0],
        buyer[1],
    ]);
}

/// A ticket with a zip and the key of an address, and an address: whether the second join
/// takes the pair, and the row that it makes of it.
proof fn ticket_and_home_are_joined(ticket: Row, address: Row)
    requires
        ticket.len() == 3,
        address.len() == 4,
    ensures
        passes_all(is_home_at_zip(), ticket + address) == (values_match(ticket[2], address[0])
            && values_match(ticket[1], address[2])),
        evaluate_each(ticket_alone(), ticket + address) == seq![ticket[0]],
{
    let (kept, kept_of_address) = (seq![0usize], Seq::<usize>::empty());
    keys_are_compared(ticket, address, seq![2usize, 1], seq![0usize, 2]);
    two_keys_match(ticket, (2, 1), address, (0, 2));
    columns_are_kept(ticket, address, kept, kept_of_address);
    assert(pick_columns(ticket, kept) + pick_columns(address, kept_of_address) =~= seq![ticket[0]]);
}

/// The ticket of a sale to a customer whose address has the zip of the store is one of the
/// tickets near home.
proof fn ticket_of_sale_at_home_is_near_home(all: JoinedRows, sale: Row, buyer: Row, address: Row)
    requires
        store_sales_to_neighbors(all).count(sale) > 0,
        customers_near_stores(all).count(buyer) > 0,
        addresses_near_stores(all).count(address) > 0,
        sale.len() == 7,
        buyer.len() == 5,
        address.len() == 4,
        values_match(sale[5], buyer[0]),
        values_match(buyer[1], address[0]),
        values_match(sale[0], address[2]),
    ensures
        tickets_near_home(all).count(seq![sale[3]]) > 0,
{
    let with_address = seq![sale[3], sale[0], buyer[1]];
    sale_and_buyer_are_joined(sale, buyer);
    pair_is_joined(
        store_sales_to_neighbors(all),
        customers_near_stores(all),
        is_buyer(),
        ticket_zip_and_address(),
        sale,
        buyer,
    );
    assert(tickets_of_neighbors(all).count(with_address) > 0);
    ticket_and_home_are_joined(with_address, address);
    pair_is_joined(
        tickets_of_neighbors(all),
        addresses_near_stores(all),
        is_home_at_zip(),
        ticket_alone(),
        with_address,
        address,
    );
}

/// The addresses near stores have four columns, and the customers near stores five.
proof fn neighbors_have_widths(all: JoinedRows)
    requires
        have_widths(all),
    ensures
        have_width(addresses_near_stores(all), 4),
        have_width(customers_near_stores(all), 5),
{
    projected_rows_have_all_columns(
        semi_join(all.addresses, all.stores, has_zip_of_store()),
        read_columns(seq![0usize, 1, 2, 3]),
    );
}

/// A sale to a neighbor with the ticket of a return that is left out is to a customer who does
/// not live where the store is.
proof fn sale_of_return_left_out_is_elsewhere(all: JoinedRows, sale: Row, returned: Row)
    requires
        have_widths(all),
        store_sales_to_neighbors(all).count(sale) > 0,
        sale.len() == 7,
        has_key_of_no_row(seq![tickets_near_home(all)], seq![0usize], seq![0usize])(returned),
        values_match(sale[3], returned[0]),
    ensures
        lives_elsewhere(all, sale[5], sale[0]),
{
    let tickets = tickets_near_home(all);
    let key_rows = seq![tickets];
    let key_columns = seq![0usize];
    let filter_columns = seq![0usize];
    neighbors_have_widths(all);
    assert forall|buyer: Row, address: Row|
        #![trigger customers_near_stores(all).count(buyer), addresses_near_stores(all).count(address)]
        customers_near_stores(all).count(buyer) > 0 && addresses_near_stores(all).count(address)
            > 0 implies !(values_match(sale[5], buyer[0]) && values_match(buyer[1], address[0])
        && values_match(sale[0], address[2])) by {
        if values_match(sale[5], buyer[0]) && values_match(buyer[1], address[0]) && values_match(
            sale[0],
            address[2],
        ) {
            ticket_of_sale_at_home_is_near_home(all, sale, buyer, address);
            let ticket = seq![sale[3]];
            equal_values_have_a_key(tickets, 0, ticket, returned[0]);
            let f = choose|f: int|
                0 <= f < key_rows.len() && !is_equal_to_a_key(
                    returned[filter_columns[f] as int],
                    #[trigger] key_rows[f],
                    key_columns[f] as int,
                );
            assert(f == 0);
            assert(false);
        }
    }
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

/// A customer near stores, the address and a store with its zip are one of the pairs that the
/// scan of the sales is given.
proof fn neighbor_has_a_number(all: JoinedRows, buyer: Row, address: Row, store: Row)
    requires
        have_widths(all),
        customers_near_stores(all).count(buyer) > 0,
        addresses_near_stores(all).count(address) > 0,
        all.stores.count(store) > 0,
        values_match(buyer[1], address[0]),
        values_match(address[2], store[1]),
        buyer[0] is Integer,
        store[0] is Integer,
    ensures
        numbers_of_neighbors(all).count(
            seq![combined_value(buyer[0], store[0], STORE_FACTOR as int)],
        ) > 0,
{
    neighbors_have_widths(all);
    let with_zip = seq![buyer[0], address[2]];
    keys_are_compared(buyer, address, seq![1usize], seq![0usize]);
    one_key_matches(buyer, 1, address, 0);
    columns_are_kept(buyer, address, seq![0usize], seq![2usize]);
    assert(pick_columns(buyer, seq![0usize]) + pick_columns(address, seq![2usize]) =~= with_zip);
    pair_is_joined(
        customers_near_stores(all),
        addresses_near_stores(all),
        is_home(),
        customer_and_zip(),
        buyer,
        address,
    );
    let pair = seq![buyer[0], store[0]];
    keys_are_compared(with_zip, store, seq![1usize], seq![1usize]);
    one_key_matches(with_zip, 1, store, 1);
    columns_are_kept(with_zip, store, seq![0usize], seq![0usize]);
    assert(pick_columns(with_zip, seq![0usize]) + pick_columns(store, seq![0usize]) =~= pair);
    pair_is_joined(
        zips_of_customers(all),
        all.stores,
        is_store_at_zip(),
        customer_and_store(),
        with_zip,
        store,
    );
    let pairs = neighbors_of_stores(all);
    let others = pairs.remove(pair);
    assert(others.insert(pair) =~= pairs);
    project_adds_a_row(others, number_of_pair(), pair);
    reveal_with_fuel(evaluate, 3);
    assert(evaluate_each(number_of_pair(), pair) =~= seq![
        combined_value(buyer[0], store[0], STORE_FACTOR as int),
    ]);
}

/// A sale that the scan leaves out is one of no store, to a customer who is not near one, or to
/// a customer who does not live where the store is.
proof fn sale_left_out_is_elsewhere(all: JoinedRows, store: Row, sale: Row)
    requires
        have_widths(all),
        all.sales.count(sale) > 0,
        all.stores.count(store) > 0,
        values_match(store[0], sale[3]),
        has_no_key_or_pair(
            keys_of_sales(all),
            seq![0usize, 0, 0],
            seq![3usize, 2],
            customer_with_store(),
        )(sale),
    ensures
        !is_equal_to_a_key(sale[2], customers_near_stores(all), 0) || lives_elsewhere(
            all,
            sale[2],
            store[1],
        ),
{
    let neighbors = customers_near_stores(all);
    let numbers = numbers_of_neighbors(all);
    let key_rows = seq![all.stores, neighbors];
    let key_columns = seq![0usize, 0];
    let filter_columns = seq![3usize, 2];
    assert(keys_of_sales(all).drop_last() =~= key_rows);
    assert(seq![0usize, 0, 0].drop_last() =~= key_columns);
    if has_key_of_no_row(key_rows, key_columns, filter_columns)(sale) {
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
    } else {
        let number = combined_value(sale[2], sale[3], STORE_FACTOR as int);
        assert(!is_equal_to_a_key(number, numbers, 0));
        assert forall|buyer: Row, address: Row|
            #![trigger neighbors.count(buyer), addresses_near_stores(all).count(address)]
            neighbors.count(buyer) > 0 && addresses_near_stores(all).count(address) > 0 implies !(
        values_match(sale[2], buyer[0]) && values_match(buyer[1], address[0]) && values_match(
            store[1],
            address[2],
        )) by {
            if values_match(sale[2], buyer[0]) && values_match(buyer[1], address[0])
                && values_match(store[1], address[2]) {
                assert(all.customers.count(buyer) > 0);
                values_match_either_way(store[1], address[2]);
                assert(sale[2] == buyer[0] && sale[3] == store[0]);
                assert(buyer[0] is Integer && store[0] is Integer);
                neighbor_has_a_number(all, buyer, address, store);
                equal_values_have_a_key(numbers, 0, seq![number], number);
                assert(false);
            }
        }
    }
}

/// The sales of the stores to the neighbors are all sales of the stores, but for sales to
/// other customers and to customers who do not live where the store is.
proof fn sales_of_stores_are_kept(all: JoinedRows)
    requires
        have_widths(all),
    ensures
        has_all_but(
            store_sales_to_neighbors(all),
            sales_of_stores(all.stores, all.sales),
            is_sale_elsewhere(all, 5, 0),
        ),
{
    let is_lost = has_no_key_or_pair(
        keys_of_sales(all),
        seq![0usize, 0, 0],
        seq![3usize, 2],
        customer_with_store(),
    );
    let is_lost_after = is_sale_elsewhere(all, 5, 0);
    assert(has_all_but(sales_to_neighbors(all), all.sales, is_lost));
    assert forall|store: Row, sale: Row|
        #![trigger all.stores.count(store), all.sales.count(sale)]
        all.sales.count(sale) > 0 && is_lost(sale) && all.stores.count(store) > 0 && passes_all(
            is_sale_of_store(),
            store + sale,
        ) implies is_lost_after(evaluate_each(store_and_sale(), store + sale)) by {
        store_and_sale_are_joined(store, sale);
        sale_left_out_is_elsewhere(all, store, sale);
        let joined = evaluate_each(store_and_sale(), store + sale);
        assert(joined[5] == sale[2]);
        assert(joined[0] == store[1]);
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
/// other customers and to customers who do not live where the store is.
proof fn returned_sales_are_kept(all: JoinedRows)
    requires
        have_widths(all),
    ensures
        has_all_but(
            returned_sales(store_sales_to_neighbors(all), returns_of_neighbors(all)),
            returned_sales(sales_of_stores(all.stores, all.sales), all.returns),
            is_sale_elsewhere(all, 4, 0),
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
    let key_rows = seq![tickets_near_home(all)];
    let key_columns = seq![0usize];
    let filter_columns = seq![0usize];
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let is_lost_after = is_sale_elsewhere(all, 4, 0);
    rows_with_keys_have_all_but(all.returns, key_rows, key_columns, filter_columns);

    // A kept sale with a return that is left out is to a customer who lives elsewhere.
    assert forall|sale: Row, returned: Row|
        #![trigger kept_sales.count(sale), all.returns.count(returned)]
        all.returns.count(returned) > 0 && is_lost(returned) && kept_sales.count(sale) > 0
            && passes_all(is_return_of_sale(), sale + returned) implies is_lost_after(
        evaluate_each(sale_and_return(), sale + returned),
    ) by {
        sale_and_return_are_joined(sale, returned);
        sale_of_return_left_out_is_elsewhere(all, sale, returned);
        let joined = evaluate_each(sale_and_return(), sale + returned);
        assert(joined[4] == sale[5]);
        assert(joined[0] == sale[0]);
    }
    join_with_lost_has_all_but(
        kept_sales,
        returns_of_neighbors(all),
        all.returns,
        is_return_of_sale(),
        sale_and_return(),
        is_lost,
        is_lost_after,
    );

    // A sale that is left out stays one to another customer, or to one who lives elsewhere.
    assert forall|sale: Row, returned: Row|
        #![trigger all_sales.count(sale), all.returns.count(returned)]
        all_sales.count(sale) > 0 && is_sale_elsewhere(all, 5, 0)(sale) && all.returns.count(
            returned,
        ) > 0 && passes_all(is_return_of_sale(), sale + returned) implies is_lost_after(
        evaluate_each(sale_and_return(), sale + returned),
    ) by {
        sale_and_return_are_joined(sale, returned);
        let joined = evaluate_each(sale_and_return(), sale + returned);
        assert(joined[4] == sale[5]);
        assert(joined[0] == sale[0]);
    }
    join_has_all_but(
        kept_sales,
        all_sales,
        all.returns,
        is_return_of_sale(),
        sale_and_return(),
        is_sale_elsewhere(all, 5, 0),
        is_lost_after,
    );
    rows_are_lost_in_two_steps(
        returned_sales(kept_sales, returns_of_neighbors(all)),
        returned_sales(kept_sales, all.returns),
        returned_sales(all_sales, all.returns),
        is_lost_after,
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
            is_sale_elsewhere(all, 8, 5),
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
        all_sales.count(sale) > 0 && is_sale_elsewhere(all, 4, 0)(sale) && all.items.count(item) > 0
            && passes_all(is_sale_of_item(), item + sale) implies is_sale_elsewhere(all, 8, 5)(
        evaluate_each(item_and_sale(), item + sale),
    ) by {
        item_and_sale_are_joined(item, sale);
        assert(evaluate_each(item_and_sale(), item + sale)[8] == sale[4]);
        assert(evaluate_each(item_and_sale(), item + sale)[5] == sale[0]);
    }
    join_with_lost_has_all_but(
        all.items,
        kept_sales,
        all_sales,
        is_sale_of_item(),
        item_and_sale(),
        is_sale_elsewhere(all, 4, 0),
        is_sale_elsewhere(all, 8, 5),
    );
}

/// Whether a customer is left out by the scan: the address is the key of no address near a
/// store.
pub open spec fn is_far_customer(all: JoinedRows) -> spec_fn(Row) -> bool {
    has_key_of_no_row(seq![addresses_near_stores(all)], seq![0usize], seq![1usize])
}

/// A sale with its customer, of which one is left out, has an address that is not near a
/// store, or not one with the zip of the store: a sale that is left out has the key of no
/// customer near a store, so its customer is left out too, or the key of customers who do not
/// live where the store is.
proof fn pair_left_out_has_far_address(all: JoinedRows, sale: Row, customer: Row)
    requires
        sale.len() == 10,
        customer.len() == 5,
        all.customers.count(customer) > 0,
        is_sale_elsewhere(all, 8, 5)(sale) || is_far_customer(all)(customer),
        passes_all(is_customer_of_sale(), sale + customer),
    ensures
        has_home_elsewhere(all, 9, 5)(evaluate_each(sale_and_customer(), sale + customer)),
{
    let neighbors = customers_near_stores(all);
    let key_rows = seq![addresses_near_stores(all)];
    let key_columns = seq![0usize];
    let filter_columns = seq![1usize];
    rows_with_keys_have_all_but(all.customers, key_rows, key_columns, filter_columns);
    sale_and_customer_are_joined(sale, customer);
    let joined = evaluate_each(sale_and_customer(), sale + customer);
    let near = addresses_near_stores(all);
    assert(joined[9] == customer[1]);
    assert(joined[5] == sale[5]);
    if !is_far_customer(all)(customer) {
        // The customer is a neighbor, so the sale has the key of one, who lives elsewhere.
        assert(neighbors.count(customer) > 0);
        equal_values_have_a_key(neighbors, 0, customer, sale[8]);
        assert(lives_elsewhere(all, sale[8], sale[5]));
        assert forall|address: Row| #[trigger] near.count(address) > 0 implies !(values_match(
            joined[9],
            address[0],
        ) && values_match(joined[5], address[2])) by {
            if values_match(customer[1], address[0]) && values_match(sale[5], address[2]) {
                assert(neighbors.count(customer) > 0 && near.count(address) > 0);
                assert(false);
            }
        }
        assert(is_home_elsewhere(all, joined[9], joined[5]));
    } else {
        let f = choose|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                customer[filter_columns[f] as int],
                #[trigger] key_rows[f],
                key_columns[f] as int,
            );
        assert(f == 0);
    }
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
            has_home_elsewhere(all, 9, 5),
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
        all_sales.count(sale) > 0 && all.customers.count(customer) > 0 && (is_sale_elsewhere(
            all,
            8,
            5,
        )(sale) || is_lost_customer(customer)) && passes_all(
            is_customer_of_sale(),
            sale + customer,
        ) implies has_home_elsewhere(all, 9, 5)(
        evaluate_each(sale_and_customer(), sale + customer),
    ) by {
        pair_left_out_has_far_address(all, sale, customer);
    }
    join_of_both_lost_has_all_but(
        (kept_sales, all_sales, is_sale_elsewhere(all, 8, 5)),
        (neighbors, all.customers, is_lost_customer),
        is_customer_of_sale(),
        sale_and_customer(),
        has_home_elsewhere(all, 9, 5),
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
        all_sales.count(sale) > 0 && all.addresses.count(address) > 0 && (has_home_elsewhere(
            all,
            9,
            5,
        )(sale) || has_no_store(all)(address)) && passes_all(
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
        // And it is the address of the customer with the zip of the store.
        assert(values_match(sale[9], address[0]) && values_match(sale[5], address[2]));
        assert(false);
    }
    join_of_both_lost_has_all_but(
        (kept_sales, all_sales, has_home_elsewhere(all, 9, 5)),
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
