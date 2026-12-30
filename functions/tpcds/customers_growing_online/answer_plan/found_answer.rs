//! What the chain sorts, and why the first of those rows are the first of the plan's rows: it
//! is the rows that were found for the first customers if those are enough, and the rows of
//! the plan itself if they are not.

use super::column_values::{all_are_wide, all_have, projected_are_wide};
use super::fallback_gate::{
    closed_gate_lets_no_row_through, open_gate_lets_rows_through, rows_through_gate,
};
use super::first_customers::found_customers_are_enough;
use super::later_ids::{
    gate_up_to, is_text_or_null, is_within, one_gate_up_to_is_open, rows_up_to,
};
use super::plan_parts::{by_id, c, growing_customers, three_columns, year_totals};
use super::totals_of_first_customers::{first_customers_lose_later_ids, rows_with_four_totals};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::{filter, union_all};
use sql_semantics::sql::order::{Answers, limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The four columns of a customer.
pub open spec fn four_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3)]
}

/// The growing customers among `customers`, who buy in stores and on the web.
pub open spec fn growing_among(customers: Rows, tables: Seq<Rows>, constants: Row) -> Rows {
    growing_customers(year_totals(customers, customers, tables, constants), constants)
}

/// The customers that the plan runs for again if too few rows were found: all of them then,
/// and else none.
pub open spec fn customers_to_read_again(
    customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
    bound: Seq<u8>,
    least: int,
) -> Rows {
    let found = growing_among(rows_up_to(customers, 1, bound), tables, constants);
    rows_through_gate(customers, four_columns(), gate_up_to(found, bound, least, false))
}

/// The rows that the chain sorts.
pub open spec fn rows_to_sort(
    customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
    bound: Seq<u8>,
    least: int,
) -> Rows {
    let found = growing_among(rows_up_to(customers, 1, bound), tables, constants);
    let again = customers_to_read_again(customers, tables, constants, bound, least);
    union_all(
        rows_through_gate(found, three_columns(), gate_up_to(found, bound, least, true)),
        rows_through_gate(
            growing_among(again, tables, constants),
            three_columns(),
            gate_up_to(found, bound, least, false),
        ),
    )
}

/// The growing customers have three columns.
proof fn growing_have_three_columns(customers: Rows, tables: Seq<Rows>, constants: Row)
    ensures
        all_are_wide(growing_among(customers, tables, constants), 3),
{
    projected_are_wide(
        rows_with_four_totals(year_totals(customers, customers, tables, constants), constants),
        three_columns(),
    );
}

/// The first of the rows that the chain sorts are the first of the plan's rows.
pub proof fn sorted_rows_give_the_answer(
    customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
    bound: Seq<u8>,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        all_have(customers, 1, is_text_or_null()),
        all_are_wide(customers, 4),
        0 <= row_count,
        0 <= skipped,
        limit(
            sort(rows_to_sort(customers, tables, constants, bound, row_count + skipped), by_id()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(growing_among(customers, tables, constants), by_id()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let least = row_count + skipped;
    let found = growing_among(rows_up_to(customers, 1, bound), tables, constants);
    let all = growing_among(customers, tables, constants);
    let again = customers_to_read_again(customers, tables, constants, bound, least);
    let found_again = growing_among(again, tables, constants);
    let sorted = rows_to_sort(customers, tables, constants, bound, least);
    one_gate_up_to_is_open(found, bound, least, true);
    one_gate_up_to_is_open(found, bound, least, false);
    growing_have_three_columns(rows_up_to(customers, 1, bound), tables, constants);
    growing_have_three_columns(customers, tables, constants);
    if filter(found, is_within(0, bound)).len() >= least {
        open_gate_lets_rows_through(found, three_columns());
        closed_gate_lets_no_row_through(found_again, three_columns());
        assert(sorted =~= found);
        first_customers_lose_later_ids(customers, tables, constants, bound);
        found_customers_are_enough(all, found, bound, (row_count, skipped), output);
    } else {
        closed_gate_lets_no_row_through(found, three_columns());
        open_gate_lets_rows_through(customers, four_columns());
        assert(again == customers);
        open_gate_lets_rows_through(all, three_columns());
        assert(sorted =~= all);
    }
}

/// The answers by the rows that the chain sorts are answers of the plan.
pub proof fn sorted_answers_are_right(
    customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
    bound: Seq<u8>,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        all_have(customers, 1, is_text_or_null()),
        all_are_wide(customers, 4),
        0 <= row_count,
        0 <= skipped,
        project_in_order(
            limit(
                sort(
                    rows_to_sort(customers, tables, constants, bound, row_count + skipped),
                    by_id(),
                ),
                Value::Integer(row_count),
                Value::Integer(skipped),
            ),
            three_columns(),
        )(output),
    ensures
        project_in_order(
            limit(
                sort(growing_among(customers, tables, constants), by_id()),
                Value::Integer(row_count),
                Value::Integer(skipped),
            ),
            three_columns(),
        )(output),
{
    let sorted = rows_to_sort(customers, tables, constants, bound, row_count + skipped);
    let first = limit(sort(sorted, by_id()), Value::Integer(row_count), Value::Integer(skipped));
    assert forall|rows: Seq<Row>| #[trigger] first(rows) implies limit(
        sort(growing_among(customers, tables, constants), by_id()),
        Value::Integer(row_count),
        Value::Integer(skipped),
    )(rows) by {
        sorted_rows_give_the_answer(
            customers,
            tables,
            constants,
            bound,
            (row_count, skipped),
            rows,
        );
    }
}

} // verus!
