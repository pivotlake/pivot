//! What the chain sorts, and why the first of those rows are the first of the plan's rows. The
//! plan runs up to three times: for the stores without a short city and the customers without
//! names, for the customers without a last name in all stores, and for all customers. A run
//! that is not needed, because those before it found enough rows, is given no day and finds
//! nothing. It is the plan on tables without days (`tables_if`).

use super::column_values::{all_are_wide, projected_are_wide};
use super::fallback_gate::{
    c, closed_gate_lets_no_row_through, gate_for, one_gate_is_open, open_gate_lets_rows_through,
    rows_through_gate,
};
use super::group_lost_rows::aggregate_returns_row_of_each_group;
use super::no_last_name::{
    customers_with_last_name_are_lost, customers_without_last_name,
    rows_without_last_name_are_enough,
};
use super::no_names_or_city::{
    customers_without_names, rows_with_name_or_city_are_lost, rows_without_name_or_city_are_enough,
    tables_of_nameless_stores,
};
use super::plan_for_customers::{shoppers_among, tickets_of};
use super::plan_parts::{
    all_customers, all_sales, by_names_city_and_profit, city_and_sale, is_customer_of_ticket,
    is_day_of_sale, is_household_of_sale, is_store_of_sale, is_wanted_day, key_weekday_and_year,
    names_city_and_sums, only_key, sale_after_day, sale_after_household, sales_in_stores,
    sales_on_days, shoppers, sums_of_amounts, ticket_and_names, ticket_customer_address_and_city,
    tickets, wanted_days, wanted_households, wanted_sales, wanted_stores,
};
use super::sort_columns::{can_sort_columns_be_compared, shoppers_can_be_ordered};
use sql_semantics::facts::joined_rows::product_with_nothing;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, project, union_all};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The one column of a day.
pub open spec fn one_column() -> Seq<Expression> {
    seq![c(0)]
}

/// The six columns of a row of the answer.
pub open spec fn six_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5)]
}

/// The tables of the query if a run is needed, and else these tables without any day.
pub open spec fn tables_if(tables: Seq<Rows>, is_needed: bool) -> Seq<Rows> {
    tables.update(
        2,
        if is_needed {
            tables[2]
        } else {
            Multiset::empty()
        },
    )
}

/// The rows of the first run: those of the plan for the stores without a short city and the
/// customers without names.
pub open spec fn found_first(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
) -> Rows {
    shoppers_among(
        tables_of_nameless_stores(tables, functions[0]),
        constants,
        functions,
        customers_without_names(all_customers(tables)),
    )
}

/// The rows of the second run: those of the plan for the customers without a last name.
pub open spec fn found_second(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    least: int,
) -> Rows {
    shoppers_among(
        tables_if(tables, found_first(tables, constants, functions).len() < least),
        constants,
        functions,
        customers_without_last_name(all_customers(tables)),
    )
}

/// The rows of the first run if they are enough, and else those of the second.
pub open spec fn found_early(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    least: int,
) -> Rows {
    let found = found_first(tables, constants, functions);
    union_all(
        rows_through_gate(found, six_columns(), gate_for(found, least, true)),
        found_second(tables, constants, functions, least),
    )
}

/// The rows of the last run: those of the plan.
pub open spec fn found_last(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    least: int,
) -> Rows {
    shoppers_among(
        tables_if(tables, found_early(tables, constants, functions, least).len() < least),
        constants,
        functions,
        all_customers(tables),
    )
}

/// The rows that the chain sorts.
pub open spec fn rows_to_sort(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    least: int,
) -> Rows {
    let found = found_early(tables, constants, functions, least);
    union_all(
        rows_through_gate(found, six_columns(), gate_for(found, least, true)),
        found_last(tables, constants, functions, least),
    )
}

/// Tables without days have no day that is asked for.
proof fn no_day_is_wanted(tables: Seq<Rows>, constants: Row)
    requires
        tables.len() == 5,
    ensures
        wanted_days(tables_if(tables, false), constants) == Multiset::<Row>::empty(),
{
    let none = Multiset::<Row>::empty();
    assert(tables_if(tables, false)[2] == none);
    assert(project(none, key_weekday_and_year()) == none);
    assert(filter(none, is_wanted_day(constants)) =~= none);
    assert(project(none, only_key()) == none);
}

/// The days that go through the gate for a run that `found` may make needless are the days
/// that are asked for of the tables of that run.
pub proof fn days_go_through_gate_if_needed(
    tables: Seq<Rows>,
    constants: Row,
    found: Rows,
    least: int,
)
    requires
        tables.len() == 5,
    ensures
        rows_through_gate(
            wanted_days(tables, constants),
            one_column(),
            gate_for(found, least, false),
        ) == wanted_days(tables_if(tables, found.len() < least), constants),
{
    let days = wanted_days(tables, constants);
    one_gate_is_open(found, least, false);
    projected_are_wide(
        filter(project(tables[2], key_weekday_and_year()), is_wanted_day(constants)),
        only_key(),
    );
    if found.len() < least {
        open_gate_lets_rows_through(days, one_column());
        assert(tables_if(tables, true)[2] == tables[2]);
    } else {
        closed_gate_lets_no_row_through(days, one_column());
        no_day_is_wanted(tables, constants);
    }
}

/// A run without days finds no row.
proof fn no_days_have_no_shoppers(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    customers: Rows,
)
    requires
        tables.len() == 5,
    ensures
        shoppers_among(tables_if(tables, false), constants, functions, customers) == Multiset::<
            Row,
        >::empty(),
{
    let none = Multiset::<Row>::empty();
    let dayless = tables_if(tables, false);
    no_day_is_wanted(tables, constants);
    product_with_nothing(all_sales(dayless));
    assert(filter(none, is_day_of_sale()) =~= none);
    assert(project(none, sale_after_day()) == none);
    assert(sales_on_days(dayless, constants) == none);
    product_with_nothing(wanted_stores(dayless, constants));
    assert(filter(none, is_store_of_sale()) =~= none);
    assert(project(none, city_and_sale()) == none);
    assert(sales_in_stores(dayless, constants) == none);
    assert(product(none, wanted_households(dayless, constants)) == none);
    assert(filter(none, is_household_of_sale()) =~= none);
    assert(project(none, sale_after_household()) == none);
    assert(wanted_sales(dayless, constants) == none);
    let (groups, sums) = (ticket_customer_address_and_city(), sums_of_amounts());
    let no_tickets = tickets(dayless, constants);
    assert forall|row: Row| #[trigger] no_tickets.count(row) == 0 by {
        aggregate_returns_row_of_each_group(none, groups, sums, row);
    }
    assert(no_tickets =~= none);
    assert(product(none, customers) == none);
    assert(filter(none, is_customer_of_ticket()) =~= none);
    assert(project(none, ticket_and_names()) == none);
    assert(tickets_of(dayless, constants, customers) == none);
    assert(project(none, names_city_and_sums(functions)) == none);
}

/// A needed run is the plan on the tables of the query.
proof fn needed_run_has_all_tables(tables: Seq<Rows>)
    requires
        tables.len() == 5,
    ensures
        tables_if(tables, true) == tables,
{
    assert(tables_if(tables, true) =~= tables);
}

/// The rows of the plan for any customers have six columns.
proof fn shoppers_have_six_columns(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    customers: Rows,
)
    ensures
        all_are_wide(shoppers_among(tables, constants, functions, customers), 6),
{
    projected_are_wide(tickets_of(tables, constants, customers), names_city_and_sums(functions));
}

/// The rows of the first two runs are the rows of the first if they are enough, and else those
/// of the plan for the customers without a last name.
proof fn one_early_run_is_left(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    least: int,
)
    requires
        tables.len() == 5,
    ensures
        found_early(tables, constants, functions, least) == if found_first(
            tables,
            constants,
            functions,
        ).len() >= least {
            found_first(tables, constants, functions)
        } else {
            shoppers_among(
                tables,
                constants,
                functions,
                customers_without_last_name(all_customers(tables)),
            )
        },
        all_are_wide(found_early(tables, constants, functions, least), 6),
{
    let customers = all_customers(tables);
    let found = found_first(tables, constants, functions);
    let nameless = customers_without_last_name(customers);
    let early = found_early(tables, constants, functions, least);
    one_gate_is_open(found, least, true);
    shoppers_have_six_columns(
        tables_of_nameless_stores(tables, functions[0]),
        constants,
        functions,
        customers_without_names(customers),
    );
    shoppers_have_six_columns(tables, constants, functions, nameless);
    if found.len() >= least {
        open_gate_lets_rows_through(found, six_columns());
        no_days_have_no_shoppers(tables, constants, functions, nameless);
        assert(early =~= found);
    } else {
        closed_gate_lets_no_row_through(found, six_columns());
        needed_run_has_all_tables(tables);
        assert(early =~= shoppers_among(tables, constants, functions, nameless));
    }
}

/// The first of the rows that the chain sorts are the first of the plan's rows.
pub proof fn sorted_rows_give_the_answer(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        tables.len() == 5,
        can_sort_columns_be_compared(tables, functions, all_customers(tables)),
        0 <= row_count,
        0 <= skipped,
        limit(
            sort(
                rows_to_sort(tables, constants, functions, row_count + skipped),
                by_names_city_and_profit(),
            ),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(shoppers(tables, constants, functions), by_names_city_and_profit()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let least = row_count + skipped;
    let customers = all_customers(tables);
    let first = found_first(tables, constants, functions);
    let early = found_early(tables, constants, functions, least);
    let all = shoppers_among(tables, constants, functions, customers);
    let sorted = rows_to_sort(tables, constants, functions, least);
    let keys = by_names_city_and_profit();
    assert(all == shoppers(tables, constants, functions));
    one_early_run_is_left(tables, constants, functions, least);
    one_gate_is_open(early, least, true);
    shoppers_can_be_ordered(tables, constants, functions, customers);
    if early.len() >= least {
        open_gate_lets_rows_through(early, six_columns());
        no_days_have_no_shoppers(tables, constants, functions, customers);
        assert(sorted =~= early);
        if first.len() >= least {
            rows_with_name_or_city_are_lost(tables, constants, functions, customers);
            rows_without_name_or_city_are_enough(all, first, keys, (row_count, skipped), output);
        } else {
            customers_with_last_name_are_lost(tables, constants, functions, customers);
            rows_without_last_name_are_enough(all, early, keys, (row_count, skipped), output);
        }
    } else {
        closed_gate_lets_no_row_through(early, six_columns());
        needed_run_has_all_tables(tables);
        assert(sorted =~= all);
    }
}

} // verus!
