//! The columns that the query sorts by can be compared: the names and the city are texts, the
//! profit is a sum of decimals and the ticket is a number, or they are NULL. Each of them is
//! followed from the table that it comes from through the steps of the plan.

use super::column_values::{
    aggregated_are_wide, aggregated_have, all_are_wide, all_have, is_decimal_or_null, joined_have,
    joined_have_of_second, projected_are_wide, projected_have, sums_are_decimals,
};
use super::plan_for_customers::{shoppers_among, tickets_of};
use super::plan_parts::{
    all_sales, by_names_city_and_profit, city_and_sale, has_wanted_employees,
    is_customer_of_ticket, is_day_of_sale, is_household_of_sale, is_store_of_sale, key_and_city,
    key_employees_and_city, names_city_and_sums, sale_after_day, sale_after_household,
    sales_in_stores, sales_on_days, sums_of_amounts, ticket_and_names,
    ticket_customer_address_and_city, tickets, wanted_days, wanted_households, wanted_sales,
    wanted_stores,
};
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::facts::sorted_rows::{can_be_compared, can_be_ordered, have_comparable_keys};
use sql_semantics::pipeline::column_value::{is_null_or, only_returns};
use sql_semantics::sql::expression::{Expression, evaluate, evaluate_operands};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, project};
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
/// are read: the ticket of a sale is a number or NULL, the names of a customer are texts or
/// NULL and so is what the function of the query returns.
pub open spec fn can_sort_columns_be_compared(
    tables: Seq<Rows>,
    functions: Seq<PivotFunction>,
    customers: Rows,
) -> bool {
    &&& all_have(all_sales(tables), 3, is_integer_or_null())
    &&& all_are_wide(customers, 3)
    &&& all_have(customers, 1, is_text_or_null())
    &&& all_have(customers, 2, is_text_or_null())
    &&& functions.len() == 1
    &&& only_returns::<&[u8]>(functions[0])
}

/// The ticket of a ticket of the plan is a number or NULL, and its profit a decimal or NULL.
proof fn tickets_have_numbers(tables: Seq<Rows>, constants: Row)
    requires
        all_have(all_sales(tables), 3, is_integer_or_null()),
    ensures
        all_have(tickets(tables, constants), 0, is_integer_or_null()),
        all_have(tickets(tables, constants), 5, is_decimal_or_null(2)),
        all_are_wide(tickets(tables, constants), 6),
{
    let is_good = is_integer_or_null();
    let (sales, days) = (all_sales(tables), wanted_days(tables, constants));
    joined_have(sales, days, is_day_of_sale(), 3, is_good);
    projected_have(filter(product(sales, days), is_day_of_sale()), sale_after_day(), 3, 2, is_good);
    let (stores, on_days) = (wanted_stores(tables, constants), sales_on_days(tables, constants));
    projected_are_wide(
        filter(project(tables[0], key_employees_and_city()), has_wanted_employees(constants)),
        key_and_city(),
    );
    joined_have_of_second(stores, on_days, is_store_of_sale(), 2, 2, is_good);
    projected_have(
        filter(product(stores, on_days), is_store_of_sale()),
        city_and_sale(),
        4,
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
    let wanted = wanted_sales(tables, constants);
    let (groups, sums) = (ticket_customer_address_and_city(), sums_of_amounts());
    aggregated_have(wanted, groups, sums, 1, 0, is_good);
    sums_are_decimals(wanted, groups, sums, 1, Expression::Column(5), 2);
    aggregated_are_wide(wanted, groups, sums);
}

/// The rows of the plan for `customers` can be put in the order of the query.
pub proof fn shoppers_can_be_ordered(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    customers: Rows,
)
    requires
        can_sort_columns_be_compared(tables, functions, customers),
    ensures
        can_be_ordered(
            shoppers_among(tables, constants, functions, customers),
            by_names_city_and_profit(),
        ),
{
    let all = shoppers_among(tables, constants, functions, customers);
    let keys = by_names_city_and_profit();
    let all_tickets = tickets(tables, constants);
    let (conditions, outputs) = (is_customer_of_ticket(), ticket_and_names());
    let pairs = filter(product(all_tickets, customers), conditions);
    let named = tickets_of(tables, constants, customers);
    let last = names_city_and_sums(functions);
    let (is_text, is_number, is_money) = (
        is_text_or_null(),
        is_integer_or_null(),
        is_decimal_or_null(2),
    );
    tickets_have_numbers(tables, constants);
    joined_have(all_tickets, customers, conditions, 0, is_number);
    projected_have(pairs, outputs, 0, 0, is_number);
    projected_have(named, last, 0, 3, is_number);
    joined_have(all_tickets, customers, conditions, 5, is_money);
    projected_have(pairs, outputs, 5, 3, is_money);
    projected_have(named, last, 3, 5, is_money);
    joined_have_of_second(all_tickets, customers, conditions, 6, 1, is_text);
    projected_have(pairs, outputs, 7, 4, is_text);
    projected_have(named, last, 4, 0, is_text);
    joined_have_of_second(all_tickets, customers, conditions, 6, 2, is_text);
    projected_have(pairs, outputs, 8, 5, is_text);
    projected_have(named, last, 5, 1, is_text);
    assert(all_have(all, 2, is_text)) by {
        assert forall|row: Row| #[trigger] all.count(row) > 0 implies 0 <= 2 < row.len() && is_text(
            row[2],
        ) by {
            projected_row_has_a_source(named, last, row);
            let source = choose|source: Row| #[trigger]
                named.count(source) > 0 && evaluate_each(last, source) == row;
            let arguments = evaluate_operands(seq![Expression::Column(1)], source);
            assert(row[2] == evaluate(last[2], source));
            assert(evaluate(last[2], source) == functions[0].call(arguments));
            let returned = seq![functions[0].call(arguments)];
            assert(is_null_or::<&[u8]>(returned, 0));
            assert(returned[0] == row[2]);
        }
    }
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
        assert(is_money(row[5]) && is_money(other[5]));
        assert(is_number(row[3]) && is_number(other[3]));
        assert(evaluate(keys[0].expression, row) == row[0]);
        assert(evaluate(keys[0].expression, other) == other[0]);
        assert(evaluate(keys[1].expression, row) == row[1]);
        assert(evaluate(keys[1].expression, other) == other[1]);
        assert(evaluate(keys[2].expression, row) == row[2]);
        assert(evaluate(keys[2].expression, other) == other[2]);
        assert(evaluate(keys[3].expression, row) == row[5]);
        assert(evaluate(keys[3].expression, other) == other[5]);
        assert(evaluate(keys[4].expression, row) == row[3]);
        assert(evaluate(keys[4].expression, other) == other[3]);
        assert forall|i: int| 0 <= i < keys.len() implies can_be_compared(
            evaluate((#[trigger] keys[i]).expression, row),
            evaluate(keys[i].expression, other),
        ) by {
            assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4);
        }
    }
}

} // verus!
