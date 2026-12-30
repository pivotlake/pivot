//! The columns that the query sorts by can be compared: the names and the cities are texts and
//! the ticket is a number, or they are NULL. Each of them is followed from the table that it
//! comes from through the steps of the plan.

use super::column_values::{
    aggregated_are_wide, aggregated_have, all_are_wide, all_have, joined_have,
    joined_have_of_second, projected_are_wide, projected_have,
};
use super::plan_for_customers::{
    away_from_home, shoppers_among, tickets_from, with_city, with_customers,
};
use super::plan_parts::{
    all_addresses, all_sales, by_names_cities_and_ticket, city_and_sale, customer_and_ticket,
    is_address_of_sale, is_current_address_elsewhere, is_customer_of_ticket, is_day_of_sale,
    is_household_of_sale, is_store_of_sale, names_cities_ticket_and_sums, sale_after_day,
    sale_after_household, sale_after_store, sales_in_stores, sales_on_days, sums_of_amounts,
    ticket_and_current_city, ticket_customer_address_and_city, wanted_days, wanted_households,
    wanted_sales, wanted_stores,
};
use sql_semantics::facts::sorted_rows::{can_be_compared, can_be_ordered, have_comparable_keys};
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::filter;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for a text and for NULL.
pub open spec fn is_text_or_null() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null || value is Text
}

/// True for a whole number and for NULL.
pub open spec fn is_integer_or_null() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null || value is Integer
}

/// Whether the columns that the query sorts by have values that can be compared where they
/// are read.
pub open spec fn can_sort_columns_be_compared(tables: Seq<Rows>, customers: Rows) -> bool {
    &&& all_have(all_sales(tables), 4, is_integer_or_null())
    &&& all_are_wide(all_addresses(tables, 1), 2)
    &&& all_have(all_addresses(tables, 1), 1, is_text_or_null())
    &&& all_have(all_addresses(tables, 6), 1, is_text_or_null())
    &&& all_are_wide(customers, 4)
    &&& all_have(customers, 2, is_text_or_null())
    &&& all_have(customers, 3, is_text_or_null())
}

/// The ticket of a sale that the plan asks for is a number or NULL.
proof fn wanted_sales_have_numbers(tables: Seq<Rows>, constants: Row)
    requires
        all_have(all_sales(tables), 4, is_integer_or_null()),
    ensures
        all_have(wanted_sales(tables, constants), 1, is_integer_or_null()),
{
    let is_good = is_integer_or_null();
    let (sales, days) = (all_sales(tables), wanted_days(tables, constants));
    joined_have(sales, days, is_day_of_sale(), 4, is_good);
    projected_have(filter(product(sales, days), is_day_of_sale()), sale_after_day(), 4, 3, is_good);
    let (on_days, stores) = (sales_on_days(tables, constants), wanted_stores(tables, constants));
    joined_have(on_days, stores, is_store_of_sale(), 3, is_good);
    projected_have(
        filter(product(on_days, stores), is_store_of_sale()),
        sale_after_store(),
        3,
        2,
        is_good,
    );
    let (in_stores, households) = (
        sales_in_stores(tables, constants),
        wanted_households(tables, constants),
    );
    joined_have(in_stores, households, is_household_of_sale(), 2, is_good);
    projected_have(
        filter(product(in_stores, households), is_household_of_sale()),
        sale_after_household(),
        2,
        1,
        is_good,
    );
}

/// The ticket and the city of a ticket of the plan can be compared.
proof fn tickets_have_values(tables: Seq<Rows>, constants: Row, customers: Rows)
    requires
        can_sort_columns_be_compared(tables, customers),
    ensures
        ({
            let tickets = tickets_from(tables, wanted_sales(tables, constants));
            &&& all_have(tickets, 0, is_integer_or_null())
            &&& all_have(tickets, 3, is_text_or_null())
        }),
{
    let (is_text, is_number) = (is_text_or_null(), is_integer_or_null());
    let (addresses, sales) = (all_addresses(tables, 1), wanted_sales(tables, constants));
    let conditions = is_address_of_sale();
    let pairs = filter(product(addresses, sales), conditions);
    wanted_sales_have_numbers(tables, constants);
    joined_have(addresses, sales, conditions, 1, is_text);
    projected_have(pairs, city_and_sale(), 1, 0, is_text);
    joined_have_of_second(addresses, sales, conditions, 2, 1, is_number);
    projected_have(pairs, city_and_sale(), 3, 2, is_number);
    let (groups, sums) = (ticket_customer_address_and_city(), sums_of_amounts());
    aggregated_have(with_city(tables, sales), groups, sums, 2, 0, is_number);
    aggregated_have(with_city(tables, sales), groups, sums, 0, 3, is_text);
}

/// The names, the cities and the ticket of a row of the plan can be compared.
proof fn shoppers_have_values(tables: Seq<Rows>, constants: Row, customers: Rows)
    requires
        can_sort_columns_be_compared(tables, customers),
    ensures
        ({
            let all = shoppers_among(tables, constants, customers);
            &&& all_have(all, 0, is_text_or_null())
            &&& all_have(all, 1, is_text_or_null())
            &&& all_have(all, 2, is_text_or_null())
            &&& all_have(all, 3, is_text_or_null())
            &&& all_have(all, 4, is_integer_or_null())
        }),
{
    let (is_text, is_number) = (is_text_or_null(), is_integer_or_null());
    let tickets = tickets_from(tables, wanted_sales(tables, constants));
    tickets_have_values(tables, constants, customers);
    let (conditions, outputs) = (is_customer_of_ticket(), customer_and_ticket());
    let pairs = filter(product(customers, tickets), conditions);
    joined_have(customers, tickets, conditions, 2, is_text);
    joined_have(customers, tickets, conditions, 3, is_text);
    joined_have_of_second(customers, tickets, conditions, 4, 0, is_number);
    joined_have_of_second(customers, tickets, conditions, 4, 3, is_text);
    projected_have(pairs, outputs, 2, 1, is_text);
    projected_have(pairs, outputs, 3, 2, is_text);
    projected_have(pairs, outputs, 4, 3, is_number);
    projected_have(pairs, outputs, 7, 4, is_text);
    projected_are_wide(pairs, outputs);
    let (named, addresses) = (with_customers(tickets, customers), all_addresses(tables, 6));
    let (conditions, outputs) = (is_current_address_elsewhere(), ticket_and_current_city());
    let pairs = filter(product(named, addresses), conditions);
    joined_have(named, addresses, conditions, 1, is_text);
    joined_have(named, addresses, conditions, 2, is_text);
    joined_have(named, addresses, conditions, 3, is_number);
    joined_have(named, addresses, conditions, 4, is_text);
    joined_have_of_second(named, addresses, conditions, 7, 1, is_text);
    projected_have(pairs, outputs, 1, 0, is_text);
    projected_have(pairs, outputs, 2, 1, is_text);
    projected_have(pairs, outputs, 3, 2, is_number);
    projected_have(pairs, outputs, 4, 3, is_text);
    projected_have(pairs, outputs, 8, 6, is_text);
    let away = away_from_home(tables, tickets, customers);
    let outputs = names_cities_ticket_and_sums();
    projected_have(away, outputs, 0, 0, is_text);
    projected_have(away, outputs, 1, 1, is_text);
    projected_have(away, outputs, 6, 2, is_text);
    projected_have(away, outputs, 3, 3, is_text);
    projected_have(away, outputs, 2, 4, is_number);
}

/// The rows of the plan for `customers` can be put in the order of the query.
pub proof fn shoppers_can_be_ordered(tables: Seq<Rows>, constants: Row, customers: Rows)
    requires
        can_sort_columns_be_compared(tables, customers),
    ensures
        can_be_ordered(
            shoppers_among(tables, constants, customers),
            by_names_cities_and_ticket(),
        ),
{
    let all = shoppers_among(tables, constants, customers);
    let keys = by_names_cities_and_ticket();
    let (is_text, is_number) = (is_text_or_null(), is_integer_or_null());
    shoppers_have_values(tables, constants, customers);
    assert forall|row: Row, other: Row|
        #![trigger all.count(row), all.count(other)]
        all.count(row) > 0 && all.count(other) > 0 implies have_comparable_keys(
        keys,
        row,
        other,
    ) by {
        assert(is_text(row[0]) && is_text(other[0]));
        assert(is_text(row[1]) && is_text(other[1]));
        assert(is_text(row[2]) && is_text(other[2]));
        assert(is_text(row[3]) && is_text(other[3]));
        assert(is_number(row[4]) && is_number(other[4]));
        assert forall|i: int| 0 <= i < keys.len() implies can_be_compared(
            evaluate((#[trigger] keys[i]).expression, row),
            evaluate(keys[i].expression, other),
        ) by {
            assert(evaluate(keys[i].expression, row) == row[i]);
            assert(evaluate(keys[i].expression, other) == other[i]);
            assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4);
        }
    }
}

} // verus!
