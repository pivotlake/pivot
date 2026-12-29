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
    address_and_sale, is_customer_of_sale, is_day_of_sale, is_item_of_sale, is_sale_to_address,
    sale_and_address, sale_and_day, sale_and_item_mark, sales_on_days, sales_to_addresses,
    sales_with_customers, sales_with_items, zip_city_and_price_of_sale,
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
        sale.len() == 4,
        day.len() == 1,
    ensures
        passes_all(is_day_of_sale(), sale + day) == values_match(sale[2], day[0]),
        evaluate_each(sale_and_day(), sale + day) == seq![sale[0], sale[1], sale[3], day[0]],
{
    let (kept, kept_of_day) = (seq![0usize, 1, 3], seq![0usize]);
    assert(equal_columns(seq![2usize], 4, seq![0usize]) =~= is_day_of_sale());
    keys_are_compared(sale, day, seq![2usize], seq![0usize]);
    one_key_matches(sale, 2, day, 0);
    assert(joined_columns(kept, 4, kept_of_day) =~= sale_and_day());
    columns_are_kept(sale, day, kept, kept_of_day);
    assert(pick_columns(sale, kept) + pick_columns(day, kept_of_day) =~= seq![
        sale[0],
        sale[1],
        sale[3],
        day[0],
    ]);
}

/// A sale on a day and a customer.
pub proof fn sale_and_customer_are_joined(sale: Row, customer: Row)
    requires
        sale.len() == 4,
        customer.len() == 2,
    ensures
        passes_all(is_customer_of_sale(), sale + customer) == values_match(sale[0], customer[0]),
        evaluate_each(sale_and_address(), sale + customer) == seq![sale[1], sale[2], customer[1]],
{
    let (kept, kept_of_customer) = (seq![1usize, 2], seq![1usize]);
    assert(equal_columns(seq![0usize], 4, seq![0usize]) =~= is_customer_of_sale());
    keys_are_compared(sale, customer, seq![0usize], seq![0usize]);
    one_key_matches(sale, 0, customer, 0);
    assert(joined_columns(kept, 4, kept_of_customer) =~= sale_and_address());
    columns_are_kept(sale, customer, kept, kept_of_customer);
    assert(pick_columns(sale, kept) + pick_columns(customer, kept_of_customer) =~= seq![
        sale[1],
        sale[2],
        customer[1],
    ]);
}

/// An address with its mark and a sale with the address of its customer.
pub proof fn address_and_sale_are_joined(address: Row, sale: Row)
    requires
        address.len() == 4,
        sale.len() == 3,
    ensures
        passes_all(is_sale_to_address(), address + sale) == values_match(address[0], sale[2]),
        evaluate_each(address_and_sale(), address + sale) == seq![
            address[1],
            address[2],
            address[3],
            sale[0],
            sale[1],
        ],
{
    let (kept, kept_of_sale) = (seq![1usize, 2, 3], seq![0usize, 1]);
    assert(equal_columns(seq![0usize], 4, seq![2usize]) =~= is_sale_to_address());
    keys_are_compared(address, sale, seq![0usize], seq![2usize]);
    one_key_matches(address, 0, sale, 2);
    assert(joined_columns(kept, 4, kept_of_sale) =~= address_and_sale());
    columns_are_kept(address, sale, kept, kept_of_sale);
    assert(pick_columns(address, kept) + pick_columns(sale, kept_of_sale) =~= seq![
        address[1],
        address[2],
        address[3],
        sale[0],
        sale[1],
    ]);
}

/// A sale to an address and an item with its mark.
pub proof fn sale_and_item_are_joined(sale: Row, item: Row)
    requires
        sale.len() == 5,
        item.len() == 2,
    ensures
        passes_all(is_item_of_sale(), sale + item) == values_match(sale[3], item[0]),
        evaluate_each(sale_and_item_mark(), sale + item) == seq![
            sale[0],
            sale[1],
            sale[2],
            sale[4],
            item[1],
        ],
{
    let (kept, kept_of_item) = (seq![0usize, 1, 2, 4], seq![1usize]);
    assert(equal_columns(seq![3usize], 5, seq![0usize]) =~= is_item_of_sale());
    keys_are_compared(sale, item, seq![3usize], seq![0usize]);
    one_key_matches(sale, 3, item, 0);
    assert(joined_columns(kept, 5, kept_of_item) =~= sale_and_item_mark());
    columns_are_kept(sale, item, kept, kept_of_item);
    assert(pick_columns(sale, kept) + pick_columns(item, kept_of_item) =~= seq![
        sale[0],
        sale[1],
        sale[2],
        sale[4],
        item[1],
    ]);
}

/// A sale to an address and a row that starts with the key of an item: a join that only keeps
/// the zip, the city and the price of the sale.
pub proof fn sale_and_item_key_are_joined(sale: Row, item: Row)
    requires
        sale.len() == 5,
        item.len() >= 1,
    ensures
        passes_all(is_item_of_sale(), sale + item) == values_match(sale[3], item[0]),
        evaluate_each(zip_city_and_price_of_sale(), sale + item) == seq![sale[0], sale[1], sale[4]],
{
    let (kept, kept_of_item) = (seq![0usize, 1, 4], Seq::<usize>::empty());
    assert(equal_columns(seq![3usize], 5, seq![0usize]) =~= is_item_of_sale());
    keys_are_compared(sale, item, seq![3usize], seq![0usize]);
    one_key_matches(sale, 3, item, 0);
    assert(joined_columns(kept, 5, kept_of_item) =~= zip_city_and_price_of_sale());
    columns_are_kept(sale, item, kept, kept_of_item);
    assert(pick_columns(sale, kept) + pick_columns(item, kept_of_item) =~= seq![
        sale[0],
        sale[1],
        sale[4],
    ]);
}

/// The sales on the days have four columns, the sales with the addresses of their customers
/// three, and the sales to the addresses five.
pub proof fn joined_rows_have_widths(addresses: Rows, sales: Rows, days: Rows, customers: Rows)
    ensures
        have_width(sales_on_days(sales, days), 4),
        have_width(sales_with_customers(sales_on_days(sales, days), customers), 3),
        have_width(
            sales_to_addresses(
                addresses,
                sales_with_customers(sales_on_days(sales, days), customers),
            ),
            5,
        ),
{
    let on_days = sales_on_days(sales, days);
    let with_customers = sales_with_customers(on_days, customers);
    projected_rows_have_all_columns(filter(product(sales, days), is_day_of_sale()), sale_and_day());
    projected_rows_have_all_columns(
        filter(product(on_days, customers), is_customer_of_sale()),
        sale_and_address(),
    );
    projected_rows_have_all_columns(
        filter(product(addresses, with_customers), is_sale_to_address()),
        address_and_sale(),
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
        have_width(all, 4),
        have_width(days, 1),
        forall|sale: Row, day: Row|
            #![trigger all.count(sale), days.count(day)]
            all.count(sale) > 0 && is_lost(sale) && days.count(day) > 0 && values_match(
                sale[2],
                day[0],
            ) ==> is_lost_after(seq![sale[0], sale[1], sale[3], day[0]]),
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

/// The sales with the addresses of their customers, of sales and customers that both have
/// lost rows. `is_lost_after` has to be true for what a sale and its customer make, if one of
/// the two is lost.
pub proof fn sales_with_customers_have_all_but(
    (kept, all, is_lost): (Rows, Rows, spec_fn(Row) -> bool),
    (kept_customers, all_customers, is_lost_customer): (Rows, Rows, spec_fn(Row) -> bool),
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        has_all_but(kept_customers, all_customers, is_lost_customer),
        have_width(all, 4),
        have_width(all_customers, 2),
        forall|sale: Row, customer: Row|
            #![trigger all.count(sale), all_customers.count(customer)]
            all.count(sale) > 0 && all_customers.count(customer) > 0 && (is_lost(sale)
                || is_lost_customer(customer)) && values_match(sale[0], customer[0])
                ==> is_lost_after(seq![sale[1], sale[2], customer[1]]),
    ensures
        has_all_but(
            sales_with_customers(kept, kept_customers),
            sales_with_customers(all, all_customers),
            is_lost_after,
        ),
{
    assert forall|sale: Row, customer: Row|
        #![trigger all.count(sale), all_customers.count(customer)]
        all.count(sale) > 0 && all_customers.count(customer) > 0 && (is_lost(sale)
            || is_lost_customer(customer)) && passes_all(
            is_customer_of_sale(),
            sale + customer,
        ) implies is_lost_after(evaluate_each(sale_and_address(), sale + customer)) by {
        sale_and_customer_are_joined(sale, customer);
    }
    join_of_both_lost_has_all_but(
        (kept, all, is_lost),
        (kept_customers, all_customers, is_lost_customer),
        is_customer_of_sale(),
        sale_and_address(),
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
        have_width(all_sales, 3),
        forall|address: Row, sale: Row|
            #![trigger all.count(address), all_sales.count(sale)]
            all.count(address) > 0 && all_sales.count(sale) > 0 && (is_lost(address)
                || is_lost_sale(sale)) && values_match(address[0], sale[2]) ==> is_lost_after(
                seq![address[1], address[2], address[3], sale[0], sale[1]],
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
        evaluate_each(address_and_sale(), address + sale),
    ) by {
        address_and_sale_are_joined(address, sale);
    }
    join_of_both_lost_has_all_but(
        (kept, all, is_lost),
        (kept_sales, all_sales, is_lost_sale),
        is_sale_to_address(),
        address_and_sale(),
        is_lost_after,
    );
}

/// The sales with the marks of their items, of sales and items that both have lost rows.
/// `is_lost_after` has to be true for what a sale and its item make, if one of the two is
/// lost.
pub proof fn sales_with_items_have_all_but(
    (kept, all, is_lost): (Rows, Rows, spec_fn(Row) -> bool),
    (kept_items, all_items, is_lost_item): (Rows, Rows, spec_fn(Row) -> bool),
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        has_all_but(kept_items, all_items, is_lost_item),
        have_width(all, 5),
        have_width(all_items, 2),
        forall|sale: Row, item: Row|
            #![trigger all.count(sale), all_items.count(item)]
            all.count(sale) > 0 && all_items.count(item) > 0 && (is_lost(sale) || is_lost_item(
                item,
            )) && values_match(sale[3], item[0]) ==> is_lost_after(
                seq![sale[0], sale[1], sale[2], sale[4], item[1]],
            ),
    ensures
        has_all_but(
            sales_with_items(kept, kept_items),
            sales_with_items(all, all_items),
            is_lost_after,
        ),
{
    assert forall|sale: Row, item: Row|
        #![trigger all.count(sale), all_items.count(item)]
        all.count(sale) > 0 && all_items.count(item) > 0 && (is_lost(sale) || is_lost_item(item))
            && passes_all(is_item_of_sale(), sale + item) implies is_lost_after(
        evaluate_each(sale_and_item_mark(), sale + item),
    ) by {
        sale_and_item_are_joined(sale, item);
    }
    join_of_both_lost_has_all_but(
        (kept, all, is_lost),
        (kept_items, all_items, is_lost_item),
        is_item_of_sale(),
        sale_and_item_mark(),
        is_lost_after,
    );
}

/// The address and the sale that a sale to an address is made of.
pub proof fn find_address_and_sale(addresses: Rows, sales: Rows, joined: Row) -> (pair: (Row, Row))
    requires
        sales_to_addresses(addresses, sales).count(joined) > 0,
        have_width(addresses, 4),
        have_width(sales, 3),
    ensures
        addresses.count(pair.0) > 0,
        sales.count(pair.1) > 0,
        values_match(pair.0[0], pair.1[2]),
        joined == seq![pair.0[1], pair.0[2], pair.0[3], pair.1[0], pair.1[1]],
{
    let pair = find_pair_of_joined_row(
        addresses,
        sales,
        is_sale_to_address(),
        address_and_sale(),
        joined,
    );
    address_and_sale_are_joined(pair.0, pair.1);
    pair
}

/// The sale to an address and the item that a sale with the mark of its item is made of.
pub proof fn find_sale_and_item(sales: Rows, items: Rows, joined: Row) -> (pair: (Row, Row))
    requires
        sales_with_items(sales, items).count(joined) > 0,
        have_width(sales, 5),
        have_width(items, 2),
    ensures
        sales.count(pair.0) > 0,
        items.count(pair.1) > 0,
        values_match(pair.0[3], pair.1[0]),
        joined == seq![pair.0[0], pair.0[1], pair.0[2], pair.0[4], pair.1[1]],
{
    let pair = find_pair_of_joined_row(
        sales,
        items,
        is_item_of_sale(),
        sale_and_item_mark(),
        joined,
    );
    sale_and_item_are_joined(pair.0, pair.1);
    pair
}

} // verus!
