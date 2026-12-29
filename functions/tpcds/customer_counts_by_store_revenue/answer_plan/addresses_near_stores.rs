//! The stores and the addresses of the plan. The plan joins the store sales with the addresses
//! of their customers, and then with the stores in the county of the address. Few addresses
//! are in a county with a store, so the chain joins the stores with the addresses first, and
//! only reads customers at an address that this join has:
//!
//! - `prices_are_joined_with_near_addresses`: the join of the sales with the addresses near
//!   stores makes the prices that the two joins of the plan make,
//! - `sales_far_from_stores_have_no_price`: sales to an address that is not near a store can be
//!   missing,
//! - `revenue_is_summed_from_prices`: the sum for each customer does not read the county and
//!   the state of the store.

use super::kit_group_columns::aggregate_reads_projection;
use super::kit_join::values_match;
use super::kit_join_order::{
    joins_can_be_regrouped, projected_rows_have_all_columns, rows_of_first_two_joined,
    rows_of_last_two_joined,
};
use super::kit_join_sides::have_width;
use super::kit_lost_rows::{has_all_but, is_never_lost};
use super::lost_rows_of_both::{join_with_lost_has_all_but, rows_never_lost_are_all};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::equal_values_have_a_key;
use super::plan_parts::{
    compares, customer_of_sale, is_sale_at_address, is_sale_near_store, joined_rows,
    place_price_and_customer, sales_at_addresses, sales_near_stores, store_price_and_customer,
    sum_of_prices,
};
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, evaluate_group_key};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether the second row is an address in the county and the state of the store.
pub open spec fn is_address_near_store() -> Seq<Expression> {
    seq![compares(0, CompareType::Equal, 3), compares(1, CompareType::Equal, 4)]
}

/// The key of an address near a store.
pub open spec fn key_of_address() -> Seq<Expression> {
    seq![Expression::Column(2)]
}

/// The key of each address, once for every store in its county.
pub open spec fn addresses_near_stores(stores: Rows, addresses: Rows) -> Rows {
    joined_rows(stores, addresses, is_address_near_store(), key_of_address())
}

/// Whether the second row is a sale to a customer at the address.
pub open spec fn is_sale_at_near_address() -> Seq<Expression> {
    seq![compares(0, CompareType::Equal, 5)]
}

/// The price and the customer of a sale at an address near a store.
pub open spec fn price_and_customer_of_sale() -> Seq<Expression> {
    seq![Expression::Column(3), Expression::Column(4)]
}

/// The price and the customer of each sale, once for every row of `near` with the address of
/// its customer.
pub open spec fn prices_at_near_addresses(near: Rows, sales: Rows) -> Rows {
    joined_rows(near, sales, is_sale_at_near_address(), price_and_customer_of_sale())
}

/// Whether the address that a row has in `column` is the key of none of `near`, the addresses
/// near stores.
pub open spec fn is_far_from_stores(near: Rows, column: int) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[column], near, 0)
}

/// The price and the customer of a sale near a store.
pub open spec fn price_and_customer() -> Seq<Expression> {
    seq![Expression::Column(4), Expression::Column(5)]
}

/// The price and the customer of each sale, once for every store in the county of its
/// customer.
pub open spec fn prices_near_stores(stores: Rows, sales: Rows) -> Rows {
    joined_rows(stores, sales, is_sale_near_store(), price_and_customer())
}

/// The customer of a price near a store.
pub open spec fn customer_of_price() -> Seq<Expression> {
    seq![Expression::Column(1)]
}

/// The sum of the prices near stores.
pub open spec fn sum_of_first_column() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: Expression::Column(0), scale: 2 }]
}

/// The addresses near stores have one column.
pub proof fn near_addresses_have_one_column(stores: Rows, addresses: Rows)
    ensures
        have_width(addresses_near_stores(stores, addresses), 1),
{
    projected_rows_have_all_columns(
        filter(product(stores, addresses), is_address_near_store()),
        key_of_address(),
    );
}

/// The join of the sales with the addresses near stores makes the prices that the plan makes
/// with a join of the sales with all addresses and a join with the stores. The stores have two
/// columns, the addresses three, and the sales nine.
pub proof fn prices_are_joined_with_near_addresses(stores: Rows, addresses: Rows, sales: Rows)
    requires
        have_width(stores, 2),
        have_width(addresses, 3),
        have_width(sales, 9),
    ensures
        prices_near_stores(stores, sales_at_addresses(addresses, sales))
            == prices_at_near_addresses(addresses_near_stores(stores, addresses), sales),
{
    assert forall|store: Row, address: Row, sale: Row|
        stores.count(store) > 0 && addresses.count(address) > 0 && sales.count(sale)
            > 0 implies #[trigger] rows_of_first_two_joined(
        is_address_near_store(),
        key_of_address(),
        is_sale_at_near_address(),
        price_and_customer_of_sale(),
        store,
        address,
        sale,
    ) == rows_of_last_two_joined(
        is_sale_at_address(),
        place_price_and_customer(),
        is_sale_near_store(),
        price_and_customer(),
        store,
        address,
        sale,
    ) by {
        reveal_with_fuel(evaluate, 2);
        assert(store.len() == 2 && address.len() == 3 && sale.len() == 9);
        let near = evaluate_each(key_of_address(), store + address);
        let at_address = evaluate_each(place_price_and_customer(), address + sale);
        let is_near = values_match(store[0], address[1]) && values_match(store[1], address[2]);
        assert(near =~= seq![address[0]]);
        assert(at_address =~= seq![address[1], address[2], sale[2], sale[3]]);
        assert(passes_all(is_address_near_store(), store + address) == is_near) by {
            let conditions = is_address_near_store();
            assert(evaluate(conditions[0], store + address) == compare(
                store[0],
                CompareType::Equal,
                address[1],
            ));
            assert(evaluate(conditions[1], store + address) == compare(
                store[1],
                CompareType::Equal,
                address[2],
            ));
        }
        assert(passes_all(is_sale_near_store(), store + at_address) == is_near) by {
            let conditions = is_sale_near_store();
            assert(evaluate(conditions[0], store + at_address) == compare(
                store[0],
                CompareType::Equal,
                address[1],
            ));
            assert(evaluate(conditions[1], store + at_address) == compare(
                store[1],
                CompareType::Equal,
                address[2],
            ));
        }
        assert(passes_all(is_sale_at_near_address(), near + sale) == values_match(
            address[0],
            sale[4],
        )) by {
            assert(evaluate(is_sale_at_near_address()[0], near + sale) == compare(
                address[0],
                CompareType::Equal,
                sale[4],
            ));
        }
        assert(passes_all(is_sale_at_address(), address + sale) == values_match(
            address[0],
            sale[4],
        )) by {
            assert(evaluate(is_sale_at_address()[0], address + sale) == compare(
                address[0],
                CompareType::Equal,
                sale[4],
            ));
        }
        assert(evaluate_each(price_and_customer_of_sale(), near + sale) =~= seq![sale[2], sale[3]]);
        assert(evaluate_each(price_and_customer(), store + at_address) =~= seq![sale[2], sale[3]]);
    }
    joins_can_be_regrouped(
        stores,
        addresses,
        sales,
        is_address_near_store(),
        key_of_address(),
        is_sale_at_near_address(),
        price_and_customer_of_sale(),
        is_sale_at_address(),
        place_price_and_customer(),
        is_sale_near_store(),
        price_and_customer(),
    );
}

/// Sales of which some are lost, all of them to an address that is far from the stores, have
/// the prices at the addresses near stores that all sales have. The sales have nine columns
/// with the address in the fifth.
pub proof fn sales_far_from_stores_have_no_price(near: Rows, kept: Rows, all: Rows)
    requires
        have_width(near, 1),
        have_width(all, 9),
        has_all_but(kept, all, is_far_from_stores(near, 4)),
    ensures
        prices_at_near_addresses(near, kept) == prices_at_near_addresses(near, all),
{
    let is_far = is_far_from_stores(near, 4);
    assert forall|address: Row, sale: Row|
        #![trigger near.count(address), all.count(sale)]
        all.count(sale) > 0 && is_far(sale) && near.count(address) > 0 && passes_all(
            is_sale_at_near_address(),
            address + sale,
        ) implies is_never_lost()(
        evaluate_each(price_and_customer_of_sale(), address + sale),
    ) by {
        reveal_with_fuel(evaluate, 2);
        assert(address.len() == 1);
        assert(evaluate(is_sale_at_near_address()[0], address + sale) == compare(
            address[0],
            CompareType::Equal,
            sale[4],
        ));
        equal_values_have_a_key(near, 0, address, sale[4]);
    }
    join_with_lost_has_all_but(
        near,
        kept,
        all,
        is_sale_at_near_address(),
        price_and_customer_of_sale(),
        is_far,
        is_never_lost(),
    );
    rows_never_lost_are_all(
        prices_at_near_addresses(near, kept),
        prices_at_near_addresses(near, all),
    );
}

/// The sum of the prices for each customer is the same without the county and the state of
/// the store.
pub proof fn revenue_is_summed_from_prices(stores: Rows, sales: Rows)
    ensures
        aggregate(prices_near_stores(stores, sales), customer_of_price(), sum_of_first_column())
            == aggregate(sales_near_stores(stores, sales), customer_of_sale(), sum_of_prices()),
{
    let pairs = filter(product(stores, sales), is_sale_near_store());
    let customer = seq![Expression::Column(5)];
    let sum = seq![AggregateFunction::SumOfDecimals { argument: Expression::Column(4), scale: 2 }];
    assert forall|row: Row| #[trigger]
        evaluate_group_key(customer_of_sale(), evaluate_each(store_price_and_customer(), row))
            == evaluate_group_key(customer, row) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_group_key(
            customer_of_sale(),
            evaluate_each(store_price_and_customer(), row),
        ) =~= evaluate_group_key(customer, row));
    }
    assert forall|row: Row| #[trigger]
        evaluate(Expression::Column(2), evaluate_each(store_price_and_customer(), row)) == evaluate(
            Expression::Column(4),
            row,
        ) by {
        reveal_with_fuel(evaluate, 1);
    }
    aggregate_reads_projection(
        pairs,
        store_price_and_customer(),
        customer,
        sum,
        customer_of_sale(),
        sum_of_prices(),
    );
    assert forall|row: Row| #[trigger]
        evaluate_group_key(customer_of_price(), evaluate_each(price_and_customer(), row))
            == evaluate_group_key(customer, row) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_group_key(customer_of_price(), evaluate_each(price_and_customer(), row))
            =~= evaluate_group_key(customer, row));
    }
    assert forall|row: Row| #[trigger]
        evaluate(Expression::Column(0), evaluate_each(price_and_customer(), row)) == evaluate(
            Expression::Column(4),
            row,
        ) by {
        reveal_with_fuel(evaluate, 1);
    }
    aggregate_reads_projection(
        pairs,
        price_and_customer(),
        customer,
        sum,
        customer_of_price(),
        sum_of_first_column(),
    );
}

} // verus!
