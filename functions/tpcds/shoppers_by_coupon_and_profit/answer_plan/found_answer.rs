//! What the chain sorts, and why the first of those rows are the first of the plan's rows: it
//! is the rows that were found for the customers without a last name if those are enough, and
//! the rows of the plan itself if they are not.

use super::column_values::{all_are_wide, projected_are_wide};
use super::fallback_gate::{
    c, closed_gate_lets_no_row_through, gate_for, one_gate_is_open, open_gate_lets_rows_through,
    rows_through_gate,
};
use super::no_last_name::{
    customers_with_last_name_are_lost, customers_without_last_name,
    rows_without_last_name_are_enough,
};
use super::plan_parts::{all_customers, by_names_city_and_profit, names_city_and_sums, shoppers};
use super::plan_for_customers::{shoppers_among, tickets_of};
use super::sort_columns::{can_sort_columns_be_compared, shoppers_can_be_ordered};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::union_all;
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The three columns of a customer.
pub open spec fn three_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2)]
}

/// The six columns of a row of the answer.
pub open spec fn six_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5)]
}

/// The rows that are found first: those of the plan for the customers without a last name.
pub open spec fn found_first(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
) -> Rows {
    shoppers_among(
        tables,
        constants,
        functions,
        customers_without_last_name(all_customers(tables)),
    )
}

/// The customers that the plan runs for again if too few rows were found: all of them then,
/// and else none.
pub open spec fn customers_to_read_again(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    least: int,
) -> Rows {
    rows_through_gate(
        all_customers(tables),
        three_columns(),
        gate_for(found_first(tables, constants, functions), least, false),
    )
}

/// The rows that the chain sorts.
pub open spec fn rows_to_sort(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    least: int,
) -> Rows {
    let found = found_first(tables, constants, functions);
    let again = customers_to_read_again(tables, constants, functions, least);
    union_all(
        rows_through_gate(found, six_columns(), gate_for(found, least, true)),
        rows_through_gate(
            shoppers_among(tables, constants, functions, again),
            six_columns(),
            gate_for(found, least, false),
        ),
    )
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

/// The first of the rows that the chain sorts are the first of the plan's rows.
pub proof fn sorted_rows_give_the_answer(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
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
    let found = found_first(tables, constants, functions);
    let all = shoppers_among(tables, constants, functions, customers);
    let again = customers_to_read_again(tables, constants, functions, least);
    let found_again = shoppers_among(tables, constants, functions, again);
    let sorted = rows_to_sort(tables, constants, functions, least);
    let keys = by_names_city_and_profit();
    assert(all == shoppers(tables, constants, functions));
    one_gate_is_open(found, least, true);
    one_gate_is_open(found, least, false);
    shoppers_have_six_columns(
        tables,
        constants,
        functions,
        customers_without_last_name(customers),
    );
    shoppers_have_six_columns(tables, constants, functions, customers);
    if found.len() >= least {
        open_gate_lets_rows_through(found, six_columns());
        closed_gate_lets_no_row_through(found_again, six_columns());
        assert(sorted =~= found);
        customers_with_last_name_are_lost(tables, constants, functions, customers);
        shoppers_can_be_ordered(tables, constants, functions, customers);
        rows_without_last_name_are_enough(all, found, keys, (row_count, skipped), output);
    } else {
        closed_gate_lets_no_row_through(found, six_columns());
        open_gate_lets_rows_through(customers, three_columns());
        assert(again == customers);
        open_gate_lets_rows_through(all, six_columns());
        assert(sorted =~= all);
    }
}

} // verus!
