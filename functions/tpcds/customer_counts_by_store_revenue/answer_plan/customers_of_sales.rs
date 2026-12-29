//! The customers of the plan from fewer rows. The scans of the sales by catalog and on the web
//! only send the sales of an item of the class on a day of the month, and the scan of the
//! customers only sends the customers at an address near a store.
//! `customers_near_stores_are_of_plan` says that the joins of the plan make of these rows the
//! customers of the plan, but for customers at an address that is far from the stores.

use super::addresses_near_stores::is_far_from_stores;
use super::distinct_rows::{distinct_rows_have_all_but, distinct_values};
use super::join_of_united_rows::join_of_united_rows_is_united;
use super::kit_join_order::projected_rows_have_all_columns;
use super::kit_join_sides::have_width;
use super::kit_lost_rows::has_all_but;
use super::lost_rows_of_both::{join_with_lost_has_all_but, rows_with_keys_have_all_but};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    catalog_sale_columns, customer_and_address, customer_columns, customers_of_plan, day_columns,
    days_of_month, first_eleven_columns,
    first_nine_columns, first_six_columns, first_three_columns, is_customer_of_remote_sale,
    is_day_of_remote_sale, is_item_of_sale, item_columns,
    items_of_class, remote_sales, remote_sales_of_plan, sales_of_items, sales_of_items_on_days,
    sales_with_customers, web_sale_columns,
};
use super::rows_with_keys_of_joins::joins_read_rows_with_both_keys;
use super::unread_columns::rows_can_be_projected_at_once;
use sql_semantics::sql::aggregate::evaluate_group_key;
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, union_all};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Of the sales of one kind, those on one of `days` of one of `items`. The days are tested
/// first.
pub open spec fn selected_remote_sales(sales: Rows, days: Rows, items: Rows) -> Rows {
    rows_with_keys(sales, seq![days, items], seq![0usize, 0], seq![0usize, 2])
}

/// The sales of `items` on `days`, with the item and the day of each.
pub open spec fn remote_sales_in_month(sales: Rows, items: Rows, days: Rows) -> Rows {
    sales_of_items_on_days(sales_of_items(sales, items), days)
}

/// The sales of both kinds that the scans send, joined with the items and the days.
pub open spec fn selected_sales_in_month(tables: Seq<Rows>, constants: Row) -> Rows {
    let items = items_of_class(tables[5], constants);
    let days = days_of_month(tables[6], constants);
    union_all(
        remote_sales_in_month(
            selected_remote_sales(project(tables[3], catalog_sale_columns()), days, items),
            items,
            days,
        ),
        remote_sales_in_month(
            selected_remote_sales(project(tables[4], web_sale_columns()), days, items),
            items,
            days,
        ),
    )
}

/// Of `customers`, those at an address that is the key of one of `near`.
pub open spec fn customers_at_near_addresses(near: Rows, customers: Rows) -> Rows {
    rows_with_keys(customers, seq![near], seq![0usize], seq![1usize])
}

/// The customers that the chain has: each customer of one of the sales at an address that is
/// the key of one of `near`, once, with the key of the address.
pub open spec fn customers_near_stores(tables: Seq<Rows>, constants: Row, near: Rows) -> Rows {
    let sales = selected_sales_in_month(tables, constants);
    distinct_values(
        sales_with_customers(
            sales,
            customers_at_near_addresses(near, project(tables[7], customer_columns())),
        ),
        customer_and_address(),
    )
}

/// The joins with the items and the days make of the selected sales what they make of all.
proof fn selected_remote_sales_make_all(sales: Rows, items: Rows, days: Rows)
    requires
        have_width(sales, 3),
        have_width(items, 3),
        have_width(days, 3),
    ensures
        remote_sales_in_month(selected_remote_sales(sales, days, items), items, days)
            == remote_sales_in_month(sales, items, days),
{
    let key_rows = seq![days, items];
    assert(key_rows[0] == days && key_rows[1] == items);
    joins_read_rows_with_both_keys(
        sales,
        3,
        (key_rows, seq![0usize, 0], seq![0usize, 2]),
        1,
        (is_item_of_sale(), first_six_columns()),
        0,
        (is_day_of_remote_sale(), first_nine_columns()),
    );
}

/// The sales of each kind in the month, taken together, are what the plan makes of the union
/// of the sales.
proof fn united_sales_are_remote_sales(
    catalog_sales: Rows,
    web_sales: Rows,
    items: Rows,
    days: Rows,
)
    ensures
        union_all(
            remote_sales_in_month(project(catalog_sales, catalog_sale_columns()), items, days),
            remote_sales_in_month(project(web_sales, web_sale_columns()), items, days),
        ) == sales_of_items_on_days(
            sales_of_items(remote_sales(catalog_sales, web_sales), items),
            days,
        ),
{
    let by_catalog = project(catalog_sales, catalog_sale_columns());
    let on_web = project(web_sales, web_sale_columns());
    assert forall|row: Row| #[trigger] catalog_sales.count(row) > 0 implies evaluate_each(
        first_three_columns(),
        evaluate_each(catalog_sale_columns(), row),
    ) == evaluate_each(catalog_sale_columns(), row) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_each(first_three_columns(), evaluate_each(catalog_sale_columns(), row))
            =~= evaluate_each(catalog_sale_columns(), row));
    }
    rows_can_be_projected_at_once(
        catalog_sales,
        catalog_sale_columns(),
        first_three_columns(),
        catalog_sale_columns(),
    );
    assert forall|row: Row| #[trigger] web_sales.count(row) > 0 implies evaluate_each(
        first_three_columns(),
        evaluate_each(web_sale_columns(), row),
    ) == evaluate_each(web_sale_columns(), row) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_each(first_three_columns(), evaluate_each(web_sale_columns(), row))
            =~= evaluate_each(web_sale_columns(), row));
    }
    rows_can_be_projected_at_once(
        web_sales,
        web_sale_columns(),
        first_three_columns(),
        web_sale_columns(),
    );
    assert(remote_sales(catalog_sales, web_sales) == union_all(by_catalog, on_web));
    join_of_united_rows_is_united(by_catalog, on_web, items, is_item_of_sale(), first_six_columns());
    join_of_united_rows_is_united(
        sales_of_items(by_catalog, items),
        sales_of_items(on_web, items),
        days,
        is_day_of_remote_sale(),
        first_nine_columns(),
    );
}

/// The items of the class and the days of the month have three columns.
pub proof fn items_and_days_have_three_columns(tables: Seq<Rows>, constants: Row)
    ensures
        have_width(items_of_class(tables[5], constants), 3),
        have_width(days_of_month(tables[6], constants), 3),
{
    projected_rows_have_all_columns(tables[5], item_columns());
    projected_rows_have_all_columns(tables[6], day_columns());
    let items = items_of_class(tables[5], constants);
    assert forall|row: Row| #[trigger] items.count(row) > 0 implies row.len() == 3 by {
        assert(project(tables[5], item_columns()).count(row) > 0);
    }
    let days = days_of_month(tables[6], constants);
    assert forall|row: Row| #[trigger] days.count(row) > 0 implies row.len() == 3 by {
        assert(project(tables[6], day_columns()).count(row) > 0);
    }
}

/// The joins with the items and the days make of the sales that the scans send the sales of
/// the plan in the month.
proof fn selected_sales_are_of_plan(tables: Seq<Rows>, constants: Row)
    ensures
        selected_sales_in_month(tables, constants) == sales_of_items_on_days(
            sales_of_items(
                remote_sales(tables[3], tables[4]),
                items_of_class(tables[5], constants),
            ),
            days_of_month(tables[6], constants),
        ),
        have_width(selected_sales_in_month(tables, constants), 9),
{
    let items = items_of_class(tables[5], constants);
    let days = days_of_month(tables[6], constants);
    let by_catalog = project(tables[3], catalog_sale_columns());
    let on_web = project(tables[4], web_sale_columns());
    items_and_days_have_three_columns(tables, constants);
    projected_rows_have_all_columns(tables[3], catalog_sale_columns());
    projected_rows_have_all_columns(tables[4], web_sale_columns());
    selected_remote_sales_make_all(by_catalog, items, days);
    selected_remote_sales_make_all(on_web, items, days);
    united_sales_are_remote_sales(tables[3], tables[4], items, days);
    let all_sales = sales_of_items(remote_sales(tables[3], tables[4]), items);
    projected_rows_have_all_columns(
        filter(product(all_sales, days), is_day_of_remote_sale()),
        first_nine_columns(),
    );
}

/// The customers of `sales` at an address that is the key of one of `near`, each once, are
/// all customers of the sales, each once, but for customers at an address that is the key of
/// none. The sales have nine columns and the customers two.
proof fn customers_far_from_stores_are_lost(near: Rows, sales: Rows, customers: Rows)
    requires
        have_width(sales, 9),
        have_width(customers, 2),
    ensures
        has_all_but(
            distinct_values(
                sales_with_customers(sales, customers_at_near_addresses(near, customers)),
                customer_and_address(),
            ),
            distinct_values(sales_with_customers(sales, customers), customer_and_address()),
            is_far_from_stores(near, 1),
        ),
{
    // A sale and a customer who is left out: the customer is at an address far from the stores.
    let (key_rows, key_columns, filter_columns) = (seq![near], seq![0usize], seq![1usize]);
    let kept_customers = customers_at_near_addresses(near, customers);
    let has_no_key = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let is_far = is_far_from_stores(near, 10);
    rows_with_keys_have_all_but(customers, key_rows, key_columns, filter_columns);
    assert forall|sale: Row, customer: Row|
        #![trigger sales.count(sale), customers.count(customer)]
        customers.count(customer) > 0 && has_no_key(customer) && sales.count(sale) > 0
            && passes_all(is_customer_of_remote_sale(), sale + customer) implies is_far(
        evaluate_each(first_eleven_columns(), sale + customer),
    ) by {
        reveal_with_fuel(evaluate, 1);
        assert(sale.len() == 9 && customer.len() == 2);
        assert(evaluate_each(first_eleven_columns(), sale + customer)[10] == customer[1]);
        let f = choose|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                customer[filter_columns[f] as int],
                #[trigger] key_rows[f],
                key_columns[f] as int,
            );
        assert(f == 0);
    }
    join_with_lost_has_all_but(
        sales,
        kept_customers,
        customers,
        is_customer_of_remote_sale(),
        first_eleven_columns(),
        has_no_key,
        is_far,
    );
    let with_customers = sales_with_customers(sales, customers);
    assert forall|row: Row|
        #![trigger with_customers.count(row)]
        with_customers.count(row) > 0 && is_far(row) implies is_far_from_stores(near, 1)(
        evaluate_group_key(customer_and_address(), row),
    ) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_group_key(customer_and_address(), row)[1] == row[10]);
    }
    distinct_rows_have_all_but(
        sales_with_customers(sales, kept_customers),
        with_customers,
        customer_and_address(),
        is_far,
        is_far_from_stores(near, 1),
    );
}

/// The customers that the chain has are the customers of the plan, but for customers at an
/// address that is the key of none of `near`.
pub proof fn customers_near_stores_are_of_plan(tables: Seq<Rows>, constants: Row, near: Rows)
    ensures
        has_all_but(
            customers_near_stores(tables, constants, near),
            customers_of_plan(tables, constants),
            is_far_from_stores(near, 1),
        ),
{
    let sales = selected_sales_in_month(tables, constants);
    let customers = project(tables[7], customer_columns());
    selected_sales_are_of_plan(tables, constants);
    projected_rows_have_all_columns(tables[7], customer_columns());
    customers_far_from_stores_are_lost(near, sales, customers);
    assert(sales_with_customers(sales, customers) == remote_sales_of_plan(tables, constants));
}

} // verus!
