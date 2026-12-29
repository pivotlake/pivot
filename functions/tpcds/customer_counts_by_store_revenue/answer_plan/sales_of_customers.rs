//! The store sales of the plan from fewer rows. The scan of the store sales only sends the
//! sales to a customer of the plan on a day of the months that are asked for. These days are
//! found before the scan, so the days are joined with the two months first, and the sales with
//! the days that are left:
//!
//! - `sales_in_months_are_of_plan`: the plan's joins of the sales with all days, the first
//!   month and the last month are one join with the days in the months,
//! - `kept_sales_make_the_revenues_of_plan`: all of it together, for the tables of the plan
//!   and for customers of whom the chain only has those at an address near a store
//!   (`addresses_near_stores.rs`).

use super::addresses_near_stores::{
    addresses_near_stores, customer_of_price, is_far_from_stores, near_addresses_have_one_column,
    prices_are_joined_with_near_addresses, prices_at_near_addresses,
    revenue_is_summed_from_prices, sales_far_from_stores_have_no_price, sum_of_first_column,
};
use super::kit_group_keys::find_row_of_group;
use super::kit_join_order::projected_rows_have_all_columns;
use super::kit_join_sides::have_width;
use super::kit_lost_rows::has_all_but;
use super::lost_rows_of_both::{
    join_has_all_but, join_of_both_lost_has_all_but, rows_with_keys_have_all_but,
};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    address_columns, compares, customer_and_address, customer_of_sale, customers_of_plan,
    day_and_month, first_eight_columns, first_five_columns, first_four_columns, first_nine_columns,
    first_seven_columns, first_three_columns, is_customer_of_sale, is_day_of_sale, is_from_month,
    is_until_month, joined_rows, only_value, remote_sales_of_plan, sales_at_addresses,
    sales_from_month, sales_on_days, sales_to_customers, sales_until_month, store_columns,
    store_sale_columns, store_sales_of_plan, sum_of_prices,
};
use super::regrouped_joins::{compared_rows_can_be_joined_first, compares_columns, every_column};
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether the month of the day is not before the month in the second row.
pub open spec fn is_day_from_month() -> Seq<Expression> {
    seq![compares(1, CompareType::GreaterEqual, 2)]
}

/// Whether the month of the day is not after the month in the second row.
pub open spec fn is_day_until_month() -> Seq<Expression> {
    seq![compares(1, CompareType::LessEqual, 3)]
}

/// The days that are not before the first month.
pub open spec fn days_from_month(days: Rows, first_month: Rows) -> Rows {
    joined_rows(days, first_month, is_day_from_month(), first_three_columns())
}

/// The days from the first month to the last month, each with its month and the two months.
pub open spec fn days_in_months(days: Rows, first_month: Rows, last_month: Rows) -> Rows {
    joined_rows(
        days_from_month(days, first_month),
        last_month,
        is_day_until_month(),
        first_four_columns(),
    )
}

/// Of the store sales, those on one of `days` to one of `customers`. The customers are tested
/// first.
pub open spec fn selected_store_sales(sales: Rows, days: Rows, customers: Rows) -> Rows {
    rows_with_keys(sales, seq![customers, days], seq![0usize, 0], seq![1usize, 0])
}

/// The store sales to `customers` on `days`, which are days in the months.
pub open spec fn sales_in_months(sales: Rows, customers: Rows, days: Rows) -> Rows {
    joined_rows(
        sales_to_customers(sales, customers),
        days,
        is_day_of_sale(),
        first_nine_columns(),
    )
}

/// The days in the months have four columns.
pub proof fn days_in_months_have_four_columns(days: Rows, first_month: Rows, last_month: Rows)
    ensures
        have_width(days_in_months(days, first_month, last_month), 4),
{
    projected_rows_have_all_columns(
        filter(product(days_from_month(days, first_month), last_month), is_day_until_month()),
        first_four_columns(),
    );
}

/// The join of the sales with the days in the months is what the plan makes of the sales, all
/// days, the first month and the last month. The sales have five columns, the days two, and
/// each month one.
pub proof fn sales_in_months_are_of_plan(sales: Rows, days: Rows, first_month: Rows, last_month: Rows)
    requires
        have_width(sales, 5),
        have_width(days, 2),
        have_width(first_month, 1),
        have_width(last_month, 1),
    ensures
        joined_rows(
            sales,
            days_in_months(days, first_month, last_month),
            is_day_of_sale(),
            first_nine_columns(),
        ) == sales_until_month(sales_from_month(sales_on_days(sales, days), first_month), last_month),
{
    let from_month = days_from_month(days, first_month);
    assert(compares_columns(0, CompareType::Equal, 5) =~= is_day_of_sale());
    assert(compares_columns(6, CompareType::GreaterEqual, 7) =~= is_from_month());
    assert(compares_columns(1, CompareType::GreaterEqual, 2) =~= is_day_from_month());
    assert(compares_columns(6, CompareType::LessEqual, 8) =~= is_until_month());
    assert(compares_columns(1, CompareType::LessEqual, 3) =~= is_day_until_month());
    assert(every_column(3) =~= first_three_columns());
    assert(every_column(4) =~= first_four_columns());
    assert(every_column(7) =~= first_seven_columns());
    assert(every_column(8) =~= first_eight_columns());
    assert(every_column(9) =~= first_nine_columns());
    compared_rows_can_be_joined_first(
        sales,
        days,
        first_month,
        (5, 2, 1),
        (0, 0),
        (1, CompareType::GreaterEqual, 0),
    );
    assert(sales_from_month(sales_on_days(sales, days), first_month) == joined_rows(
        sales,
        from_month,
        is_day_of_sale(),
        first_eight_columns(),
    ));
    projected_rows_have_all_columns(
        filter(product(days, first_month), is_day_from_month()),
        first_three_columns(),
    );
    compared_rows_can_be_joined_first(
        sales,
        from_month,
        last_month,
        (5, 3, 1),
        (0, 0),
        (1, CompareType::LessEqual, 0),
    );
}

/// The days of the store sales of the plan: every day from the first month to the last one,
/// which are the values of the two sub-queries.
pub open spec fn days_of_store_sales(
    tables: Seq<Rows>,
    constants: Row,
    first_month: Rows,
    last_month: Rows,
) -> Rows {
    days_in_months(
        project(tables[8], day_and_month()),
        project(first_month, only_value(constants[5])),
        project(last_month, only_value(constants[7])),
    )
}

/// The store sales that the scan sends, joined with `customers` and the days of the store
/// sales. `customers` are the customers that the chain has.
pub open spec fn selected_sales_in_months(
    tables: Seq<Rows>,
    constants: Row,
    first_month: Rows,
    last_month: Rows,
    customers: Rows,
) -> Rows {
    let days = days_of_store_sales(tables, constants, first_month, last_month);
    sales_in_months(
        selected_store_sales(project(tables[2], store_sale_columns()), days, customers),
        customers,
        days,
    )
}

/// The key of each address of the plan, once for every store in its county.
pub open spec fn near_addresses_of_plan(tables: Seq<Rows>) -> Rows {
    addresses_near_stores(
        project(tables[0], store_columns()),
        project(tables[1], address_columns()),
    )
}

/// The revenue of each customer, summed from the prices of `sales`, once for every store in
/// the county of the customer.
pub open spec fn revenues_near_stores(tables: Seq<Rows>, sales: Rows) -> Rows {
    aggregate(
        prices_at_near_addresses(near_addresses_of_plan(tables), sales),
        customer_of_price(),
        sum_of_first_column(),
    )
}

/// Whether a sale to a customer is on none of `days`, or to an address that is far from the
/// stores.
spec fn has_no_day_or_store(days: Rows, near: Rows) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[0], days, 0) || is_far_from_stores(near, 4)(row)
}

/// The store sales to customers of whom some are lost, all of them far from the stores: the
/// sales that the scan sends for them make all sales in the months, but for sales to an
/// address that is far from the stores.
proof fn sales_to_kept_customers_have_all_but(
    sales: Rows,
    kept_customers: Rows,
    customers: Rows,
    days: Rows,
    near: Rows,
)
    requires
        have_width(sales, 3),
        have_width(customers, 2),
        have_width(days, 4),
        has_all_but(kept_customers, customers, is_far_from_stores(near, 1)),
    ensures
        has_all_but(
            sales_in_months(
                selected_store_sales(sales, days, kept_customers),
                kept_customers,
                days,
            ),
            sales_in_months(sales, customers, days),
            is_far_from_stores(near, 4),
        ),
{
    let (key_rows, key_columns, filter_columns) = (
        seq![kept_customers, days],
        seq![0usize, 0],
        seq![1usize, 0],
    );
    let kept_sales = selected_store_sales(sales, days, kept_customers);
    let has_no_key = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let is_far = is_far_from_stores(near, 1);
    let is_lost_after = has_no_day_or_store(days, near);
    rows_with_keys_have_all_but(sales, key_rows, key_columns, filter_columns);
    assert forall|sale: Row, customer: Row|
        #![trigger sales.count(sale), customers.count(customer)]
        sales.count(sale) > 0 && customers.count(customer) > 0 && (has_no_key(sale) || is_far(
            customer,
        )) && passes_all(is_customer_of_sale(), sale + customer) implies is_lost_after(
        evaluate_each(first_five_columns(), sale + customer),
    ) by {
        reveal_with_fuel(evaluate, 2);
        let joined = evaluate_each(first_five_columns(), sale + customer);
        assert(sale.len() == 3 && customer.len() == 2);
        assert(evaluate(is_customer_of_sale()[0], sale + customer) == compare(
            sale[1],
            CompareType::Equal,
            customer[0],
        ));
        assert(joined[0] == sale[0] && joined[4] == customer[1]);
        if !is_far(customer) {
            let f = choose|f: int|
                0 <= f < key_rows.len() && !is_equal_to_a_key(
                    sale[filter_columns[f] as int],
                    #[trigger] key_rows[f],
                    key_columns[f] as int,
                );
            if f == 0 {
                // The customer is kept, so the sale has the key of a kept customer.
                assert(kept_customers.count(customer) > 0);
                equal_values_have_a_key(kept_customers, 0, customer, sale[1]);
                assert(false);
            }
            assert(f == 1);
        }
    }
    join_of_both_lost_has_all_but(
        (kept_sales, sales, has_no_key),
        (kept_customers, customers, is_far),
        is_customer_of_sale(),
        first_five_columns(),
        is_lost_after,
    );
    let to_customers = sales_to_customers(sales, customers);
    projected_rows_have_all_columns(
        filter(product(sales, customers), is_customer_of_sale()),
        first_five_columns(),
    );
    assert forall|sale: Row, day: Row|
        #![trigger to_customers.count(sale), days.count(day)]
        to_customers.count(sale) > 0 && is_lost_after(sale) && days.count(day) > 0 && passes_all(
            is_day_of_sale(),
            sale + day,
        ) implies is_far_from_stores(near, 4)(evaluate_each(first_nine_columns(), sale + day)) by {
        reveal_with_fuel(evaluate, 2);
        assert(sale.len() == 5 && day.len() == 4);
        assert(evaluate(is_day_of_sale()[0], sale + day) == compare(
            sale[0],
            CompareType::Equal,
            day[0],
        ));
        assert(evaluate_each(first_nine_columns(), sale + day)[4] == sale[4]);
        equal_values_have_a_key(days, 0, day, sale[0]);
    }
    join_has_all_but(
        sales_to_customers(kept_sales, kept_customers),
        to_customers,
        days,
        is_day_of_sale(),
        first_nine_columns(),
        is_lost_after,
        is_far_from_stores(near, 4),
    );
}

/// The revenues that are summed from the store sales that the scan sends are the revenues of
/// the plan. `kept_customers` are the customers that the chain has: those of the plan, but
/// for customers at an address that is far from the stores.
pub proof fn kept_sales_make_the_revenues_of_plan(
    tables: Seq<Rows>,
    constants: Row,
    first_month: Rows,
    last_month: Rows,
    kept_customers: Rows,
)
    requires
        has_all_but(
            kept_customers,
            customers_of_plan(tables, constants),
            is_far_from_stores(near_addresses_of_plan(tables), 1),
        ),
    ensures
        revenues_near_stores(
            tables,
            selected_sales_in_months(tables, constants, first_month, last_month, kept_customers),
        ) == aggregate(
            store_sales_of_plan(tables, constants, first_month, last_month),
            customer_of_sale(),
            sum_of_prices(),
        ),
{
    let customers = customers_of_plan(tables, constants);
    let all_days = project(tables[8], day_and_month());
    let first = project(first_month, only_value(constants[5]));
    let last = project(last_month, only_value(constants[7]));
    let days = days_of_store_sales(tables, constants, first_month, last_month);
    let sales = project(tables[2], store_sale_columns());
    let stores = project(tables[0], store_columns());
    let addresses = project(tables[1], address_columns());
    let near = near_addresses_of_plan(tables);
    let keys = seq![1usize, 10];
    assert(read_columns(keys) =~= customer_and_address());
    assert forall|row: Row| #[trigger] customers.count(row) > 0 implies row.len() == 2 by {
        let source = find_row_of_group(
            remote_sales_of_plan(tables, constants),
            keys,
            Seq::<AggregateFunction>::empty(),
            row,
        );
    }
    projected_rows_have_all_columns(tables[2], store_sale_columns());
    projected_rows_have_all_columns(tables[8], day_and_month());
    projected_rows_have_all_columns(first_month, only_value(constants[5]));
    projected_rows_have_all_columns(last_month, only_value(constants[7]));
    projected_rows_have_all_columns(tables[0], store_columns());
    projected_rows_have_all_columns(tables[1], address_columns());
    days_in_months_have_four_columns(all_days, first, last);

    // The sales that the chain has are all sales in the months, but for sales far from the
    // stores, which have no price near a store.
    let kept_in_months = selected_sales_in_months(
        tables,
        constants,
        first_month,
        last_month,
        kept_customers,
    );
    let in_months = sales_in_months(sales, customers, days);
    sales_to_kept_customers_have_all_but(sales, kept_customers, customers, days, near);
    near_addresses_have_one_column(stores, addresses);
    projected_rows_have_all_columns(
        filter(product(sales_to_customers(sales, customers), days), is_day_of_sale()),
        first_nine_columns(),
    );
    sales_far_from_stores_have_no_price(near, kept_in_months, in_months);
    prices_are_joined_with_near_addresses(stores, addresses, in_months);

    // All sales in the months are the sales of the plan.
    let to_customers = sales_to_customers(sales, customers);
    projected_rows_have_all_columns(
        filter(product(sales, customers), is_customer_of_sale()),
        first_five_columns(),
    );
    sales_in_months_are_of_plan(to_customers, all_days, first, last);
    revenue_is_summed_from_prices(stores, sales_at_addresses(addresses, in_months));
}

} // verus!
