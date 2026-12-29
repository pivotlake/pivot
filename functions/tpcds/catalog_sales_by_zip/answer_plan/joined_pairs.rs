//! What each join of the plan says about one row of each of its inputs: whether it takes the
//! pair, and the row that it makes of it. And each join for inputs of which some rows are lost:
//! it has all rows of the plan's join but those made of a lost row, given what a lost row makes
//! with a row that it matches.

use super::kit_join::{
    columns_are_kept, equal_columns, joined_columns, keys_are_compared, one_key_matches,
    values_match,
};
use super::kit_join_order::projected_rows_have_all_columns;
use super::kit_join_sides::have_width;
use super::kit_lost_rows::has_all_but;
use super::lost_rows_of_both::{
    find_pair_of_joined_row, join_has_all_but, join_of_both_lost_has_all_but,
};
use super::plan_parts::{
    address_and_price, is_day_of_sale, is_sale_to_address, is_sale_to_customer, sale_and_day,
    sales_on_days, sales_to_addresses, sales_to_customers, zip_state_mark_and_price,
};
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

/// A sale and a day.
pub proof fn sale_and_day_are_joined(sale: Row, day: Row)
    requires
        sale.len() == 3,
        day.len() == 1,
    ensures
        passes_all(is_day_of_sale(), sale + day) == values_match(sale[2], day[0]),
        evaluate_each(sale_and_day(), sale + day) == seq![sale[0], sale[1], day[0]],
{
    let (kept, kept_of_day) = (seq![0usize, 1], seq![0usize]);
    assert(equal_columns(seq![2usize], 3, seq![0usize]) =~= is_day_of_sale());
    keys_are_compared(sale, day, seq![2usize], seq![0usize]);
    one_key_matches(sale, 2, day, 0);
    assert(joined_columns(kept, 3, kept_of_day) =~= sale_and_day());
    columns_are_kept(sale, day, kept, kept_of_day);
    assert(pick_columns(sale, kept) + pick_columns(day, kept_of_day) =~= seq![
        sale[0],
        sale[1],
        day[0],
    ]);
}

/// A customer and a sale on a day.
pub proof fn customer_and_sale_are_joined(customer: Row, sale: Row)
    requires
        customer.len() == 2,
        sale.len() == 3,
    ensures
        passes_all(is_sale_to_customer(), customer + sale) == values_match(customer[0], sale[0]),
        evaluate_each(address_and_price(), customer + sale) == seq![customer[1], sale[1]],
{
    let (kept, kept_of_sale) = (seq![1usize], seq![1usize]);
    assert(equal_columns(seq![0usize], 2, seq![0usize]) =~= is_sale_to_customer());
    keys_are_compared(customer, sale, seq![0usize], seq![0usize]);
    one_key_matches(customer, 0, sale, 0);
    assert(joined_columns(kept, 2, kept_of_sale) =~= address_and_price());
    columns_are_kept(customer, sale, kept, kept_of_sale);
    assert(pick_columns(customer, kept) + pick_columns(sale, kept_of_sale) =~= seq![
        customer[1],
        sale[1],
    ]);
}

/// An address with its mark and a sale to a customer.
pub proof fn address_and_sale_are_joined(address: Row, sale: Row)
    requires
        address.len() == 4,
        sale.len() == 2,
    ensures
        passes_all(is_sale_to_address(), address + sale) == values_match(address[0], sale[0]),
        evaluate_each(zip_state_mark_and_price(), address + sale) == seq![
            address[1],
            address[2],
            address[3],
            sale[1],
        ],
{
    let (kept, kept_of_sale) = (seq![1usize, 2, 3], seq![1usize]);
    assert(equal_columns(seq![0usize], 4, seq![0usize]) =~= is_sale_to_address());
    keys_are_compared(address, sale, seq![0usize], seq![0usize]);
    one_key_matches(address, 0, sale, 0);
    assert(joined_columns(kept, 4, kept_of_sale) =~= zip_state_mark_and_price());
    columns_are_kept(address, sale, kept, kept_of_sale);
    assert(pick_columns(address, kept) + pick_columns(sale, kept_of_sale) =~= seq![
        address[1],
        address[2],
        address[3],
        sale[1],
    ]);
}

/// The sales on the days have three columns, and the sales to customers two.
pub proof fn joined_rows_have_widths(sales: Rows, days: Rows, customers: Rows)
    ensures
        have_width(sales_on_days(sales, days), 3),
        have_width(sales_to_customers(customers, sales_on_days(sales, days)), 2),
{
    projected_rows_have_all_columns(filter(product(sales, days), is_day_of_sale()), sale_and_day());
    projected_rows_have_all_columns(
        filter(product(customers, sales_on_days(sales, days)), is_sale_to_customer()),
        address_and_price(),
    );
}

/// The sales on the days, of sales with lost rows. `is_lost_after` has to be true for what a
/// lost sale and its day make.
pub proof fn sales_on_days_have_all_but(
    kept: Rows,
    all: Rows,
    days: Rows,
    is_lost: spec_fn(Row) -> bool,
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        have_width(all, 3),
        have_width(days, 1),
        forall|sale: Row, day: Row|
            #![trigger all.count(sale), days.count(day)]
            all.count(sale) > 0 && is_lost(sale) && days.count(day) > 0 && values_match(
                sale[2],
                day[0],
            ) ==> is_lost_after(seq![sale[0], sale[1], day[0]]),
    ensures
        has_all_but(sales_on_days(kept, days), sales_on_days(all, days), is_lost_after),
{
    assert forall|sale: Row, day: Row|
        #![trigger all.count(sale), days.count(day)]
        all.count(sale) > 0 && is_lost(sale) && days.count(day) > 0 && passes_all(
            is_day_of_sale(),
            sale + day,
        ) implies is_lost_after(evaluate_each(sale_and_day(), sale + day)) by {
        sale_and_day_are_joined(sale, day);
    }
    join_has_all_but(kept, all, days, is_day_of_sale(), sale_and_day(), is_lost, is_lost_after);
}

/// The sales to the customers, of customers and sales that both have lost rows.
/// `is_lost_after` has to be true for what a customer and a sale to that customer make, if one
/// of the two is lost.
pub proof fn sales_to_customers_have_all_but(
    (kept, all, is_lost): (Rows, Rows, spec_fn(Row) -> bool),
    (kept_sales, all_sales, is_lost_sale): (Rows, Rows, spec_fn(Row) -> bool),
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        has_all_but(kept_sales, all_sales, is_lost_sale),
        have_width(all, 2),
        have_width(all_sales, 3),
        forall|customer: Row, sale: Row|
            #![trigger all.count(customer), all_sales.count(sale)]
            all.count(customer) > 0 && all_sales.count(sale) > 0 && (is_lost(customer)
                || is_lost_sale(sale)) && values_match(customer[0], sale[0]) ==> is_lost_after(
                seq![customer[1], sale[1]],
            ),
    ensures
        has_all_but(
            sales_to_customers(kept, kept_sales),
            sales_to_customers(all, all_sales),
            is_lost_after,
        ),
{
    assert forall|customer: Row, sale: Row|
        #![trigger all.count(customer), all_sales.count(sale)]
        all.count(customer) > 0 && all_sales.count(sale) > 0 && (is_lost(customer) || is_lost_sale(
            sale,
        )) && passes_all(is_sale_to_customer(), customer + sale) implies is_lost_after(
        evaluate_each(address_and_price(), customer + sale),
    ) by {
        customer_and_sale_are_joined(customer, sale);
    }
    join_of_both_lost_has_all_but(
        (kept, all, is_lost),
        (kept_sales, all_sales, is_lost_sale),
        is_sale_to_customer(),
        address_and_price(),
        is_lost_after,
    );
}

/// The sales to the addresses, of addresses and sales that both have lost rows.
/// `is_lost_after` has to be true for what an address and a sale to it make, if one of the two
/// is lost.
pub proof fn sales_to_addresses_have_all_but(
    (kept, all, is_lost): (Rows, Rows, spec_fn(Row) -> bool),
    (kept_sales, all_sales, is_lost_sale): (Rows, Rows, spec_fn(Row) -> bool),
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        has_all_but(kept_sales, all_sales, is_lost_sale),
        have_width(all, 4),
        have_width(all_sales, 2),
        forall|address: Row, sale: Row|
            #![trigger all.count(address), all_sales.count(sale)]
            all.count(address) > 0 && all_sales.count(sale) > 0 && (is_lost(address)
                || is_lost_sale(sale)) && values_match(address[0], sale[0]) ==> is_lost_after(
                seq![address[1], address[2], address[3], sale[1]],
            ),
    ensures
        has_all_but(
            sales_to_addresses(kept, kept_sales),
            sales_to_addresses(all, all_sales),
            is_lost_after,
        ),
{
    assert forall|address: Row, sale: Row|
        #![trigger all.count(address), all_sales.count(sale)]
        all.count(address) > 0 && all_sales.count(sale) > 0 && (is_lost(address) || is_lost_sale(
            sale,
        )) && passes_all(is_sale_to_address(), address + sale) implies is_lost_after(
        evaluate_each(zip_state_mark_and_price(), address + sale),
    ) by {
        address_and_sale_are_joined(address, sale);
    }
    join_of_both_lost_has_all_but(
        (kept, all, is_lost),
        (kept_sales, all_sales, is_lost_sale),
        is_sale_to_address(),
        zip_state_mark_and_price(),
        is_lost_after,
    );
}

/// The address and the sale to a customer that a sale to an address is made of.
pub proof fn find_address_and_sale(addresses: Rows, sales: Rows, joined: Row) -> (pair: (Row, Row))
    requires
        sales_to_addresses(addresses, sales).count(joined) > 0,
        have_width(addresses, 4),
        have_width(sales, 2),
    ensures
        addresses.count(pair.0) > 0,
        sales.count(pair.1) > 0,
        values_match(pair.0[0], pair.1[0]),
        joined == seq![pair.0[1], pair.0[2], pair.0[3], pair.1[1]],
{
    let pair = find_pair_of_joined_row(
        addresses,
        sales,
        is_sale_to_address(),
        zip_state_mark_and_price(),
        joined,
    );
    address_and_sale_are_joined(pair.0, pair.1);
    pair
}

/// The customer and the sale on a day that a sale to a customer is made of.
pub proof fn find_customer_and_sale(customers: Rows, sales: Rows, joined: Row) -> (pair: (Row, Row))
    requires
        sales_to_customers(customers, sales).count(joined) > 0,
        have_width(customers, 2),
        have_width(sales, 3),
    ensures
        customers.count(pair.0) > 0,
        sales.count(pair.1) > 0,
        values_match(pair.0[0], pair.1[0]),
        joined == seq![pair.0[1], pair.1[1]],
{
    let pair = find_pair_of_joined_row(
        customers,
        sales,
        is_sale_to_customer(),
        address_and_price(),
        joined,
    );
    customer_and_sale_are_joined(pair.0, pair.1);
    pair
}

/// The sale and the day that a sale on a day is made of.
pub proof fn find_sale_and_day(sales: Rows, days: Rows, joined: Row) -> (pair: (Row, Row))
    requires
        sales_on_days(sales, days).count(joined) > 0,
        have_width(sales, 3),
        have_width(days, 1),
    ensures
        sales.count(pair.0) > 0,
        days.count(pair.1) > 0,
        values_match(pair.0[2], pair.1[0]),
        joined == seq![pair.0[0], pair.0[1], pair.1[0]],
{
    let pair = find_pair_of_joined_row(sales, days, is_day_of_sale(), sale_and_day(), joined);
    sale_and_day_are_joined(pair.0, pair.1);
    pair
}

} // verus!
