//! The rows that the chain sorts, and why the first of them are the first of the plan: they are
//! the rows of the customers without names if these are enough, and else all rows of the plan.

use super::column_values::{all_are_wide, projected_are_wide};
use super::fallback_gate::{
    c, closed_gate_lets_no_row_through, gate_for, one_gate_is_open, open_gate_lets_rows_through,
    rows_through_gate,
};
use super::no_names::{
    customers_with_a_name_are_lost, customers_without_names, rows_without_names_are_enough,
};
use super::plan_for_customers::{
    all_customers_have_all_shoppers, away_from_home, no_sales_have_no_shoppers, shoppers_among,
    shoppers_from, tickets_from, tickets_of_customers_are_enough, wanted_days_if, wanted_sales_if,
    wanted_sales_to,
};
use super::plan_parts::{
    all_customers, by_names_cities_and_ticket, is_wanted_day, key_weekday_and_year,
    names_cities_ticket_and_sums, only_key, shoppers, wanted_days, wanted_sales,
};
use super::sort_columns::{can_sort_columns_be_compared, shoppers_can_be_ordered};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::{filter, project, union_all};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The one column of a day.
pub open spec fn one_column() -> Seq<Expression> {
    seq![c(0)]
}

/// The seven columns of a row of the answer.
pub open spec fn seven_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5), c(6)]
}

/// The rows that are found first: those of the plan for the customers without names, from the
/// sales to them.
pub open spec fn found_first(tables: Seq<Rows>, constants: Row) -> Rows {
    let customers = customers_without_names(all_customers(tables));
    shoppers_from(
        tables,
        tickets_from(tables, wanted_sales_to(tables, constants, customers)),
        customers,
    )
}

/// Whether the first run has fewer rows than are asked for.
pub open spec fn is_second_run_needed(tables: Seq<Rows>, constants: Row, least: int) -> bool {
    found_first(tables, constants).len() < least
}

/// The rows of the second run.
pub open spec fn found_again(tables: Seq<Rows>, constants: Row, least: int) -> Rows {
    let is_needed = is_second_run_needed(tables, constants, least);
    shoppers_from(
        tables,
        tickets_from(tables, wanted_sales_if(tables, constants, is_needed)),
        all_customers(tables),
    )
}

/// The rows that the chain sorts.
pub open spec fn rows_to_sort(tables: Seq<Rows>, constants: Row, least: int) -> Rows {
    let found = found_first(tables, constants);
    union_all(
        rows_through_gate(found, seven_columns(), gate_for(found, least, true)),
        found_again(tables, constants, least),
    )
}

/// The days that go through the gate for a second run are all of them if it is needed, and
/// else none.
pub proof fn days_go_through_gate_if_needed(tables: Seq<Rows>, constants: Row, least: int)
    ensures
        rows_through_gate(
            wanted_days(tables, constants),
            one_column(),
            gate_for(found_first(tables, constants), least, false),
        ) == wanted_days_if(tables, constants, is_second_run_needed(tables, constants, least)),
{
    let days = wanted_days(tables, constants);
    one_gate_is_open(found_first(tables, constants), least, false);
    projected_are_wide(
        filter(project(tables[3], key_weekday_and_year()), is_wanted_day(constants)),
        only_key(),
    );
    open_gate_lets_rows_through(days, one_column());
    closed_gate_lets_no_row_through(days, one_column());
}

/// The first of the rows that the chain sorts are the first of the plan's rows.
pub proof fn sorted_rows_give_the_answer(
    tables: Seq<Rows>,
    constants: Row,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        can_sort_columns_be_compared(tables, all_customers(tables)),
        0 <= row_count,
        0 <= skipped,
        limit(
            sort(
                rows_to_sort(tables, constants, row_count + skipped),
                by_names_cities_and_ticket(),
            ),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(shoppers(tables, constants), by_names_cities_and_ticket()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let least = row_count + skipped;
    let customers = all_customers(tables);
    let nameless = customers_without_names(customers);
    let tickets = tickets_from(tables, wanted_sales(tables, constants));
    let found = found_first(tables, constants);
    let all = shoppers_among(tables, constants, customers);
    let sorted = rows_to_sort(tables, constants, least);
    let keys = by_names_cities_and_ticket();
    all_customers_have_all_shoppers(tables, constants);
    one_gate_is_open(found, least, true);
    projected_are_wide(
        away_from_home(
            tables,
            tickets_from(tables, wanted_sales_to(tables, constants, nameless)),
            nameless,
        ),
        names_cities_ticket_and_sums(),
    );
    if found.len() >= least {
        open_gate_lets_rows_through(found, seven_columns());
        no_sales_have_no_shoppers(tables, customers);
        assert(sorted =~= found);
        assert(all_are_wide(nameless, 4)) by {
            assert forall|row: Row| #[trigger] nameless.count(row) > 0 implies row.len() == 4 by {
                assert(customers.count(row) > 0);
            }
        }
        tickets_of_customers_are_enough(tables, constants, nameless);
        customers_with_a_name_are_lost(tables, tickets, customers);
        shoppers_can_be_ordered(tables, constants, customers);
        rows_without_names_are_enough(all, found, keys, (row_count, skipped), output);
    } else {
        closed_gate_lets_no_row_through(found, seven_columns());
        assert(sorted =~= all);
    }
}

} // verus!
