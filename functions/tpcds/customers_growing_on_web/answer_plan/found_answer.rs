//! What the chain sorts, and why the first of those rows are the first of the plan's rows: it
//! is the rows that were found for the first customers if those are enough, and the rows of
//! the plan itself if they are not.

use super::column_values::{all_are_wide, all_have, projected_are_wide};
use super::fallback_gate::{
    closed_gate_lets_no_row_through, open_gate_lets_rows_through, rows_through_gate,
};
use super::first_rows::found_rows_are_enough;
use super::later_ids::{
    gate_up_to, is_text_or_null, is_within, one_gate_up_to_is_open, rows_up_to,
};
use super::plan_parts::{
    by_names, c, four_columns, growing_customers, rows_with_four_totals, year_totals,
};
use super::totals_of_first_customers::{first_customers_lose_later_ids, plan_rows_have_texts};
use sql_semantics::facts::sorted_rows::{can_be_compared, can_be_ordered, have_comparable_keys};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{filter, union_all};
use sql_semantics::sql::order::{Answers, limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The eight columns of a customer.
pub open spec fn eight_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5), c(6), c(7)]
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
    rows_through_gate(customers, eight_columns(), gate_up_to(found, bound, least, false))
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
        rows_through_gate(found, four_columns(), gate_up_to(found, bound, least, true)),
        rows_through_gate(
            growing_among(again, tables, constants),
            four_columns(),
            gate_up_to(found, bound, least, false),
        ),
    )
}

/// The growing customers have four columns.
proof fn growing_have_four_columns(customers: Rows, tables: Seq<Rows>, constants: Row)
    ensures
        all_are_wide(growing_among(customers, tables, constants), 4),
{
    projected_are_wide(
        rows_with_four_totals(year_totals(customers, customers, tables, constants), constants),
        four_columns(),
    );
}

/// Whether the id, the names and the flag of each of `customers` are texts or NULL.
pub open spec fn have_text_names(customers: Rows) -> bool {
    forall|column: int|
        0 <= column < 4 ==> #[trigger] all_have(customers, column + 1, is_text_or_null())
}

/// The rows that the plan returns can be put in the order of the query: each column that it
/// sorts by is a text or NULL.
proof fn growing_can_be_ordered(customers: Rows, tables: Seq<Rows>, constants: Row)
    requires
        have_text_names(customers),
    ensures
        can_be_ordered(growing_among(customers, tables, constants), by_names()),
{
    let all = growing_among(customers, tables, constants);
    let keys = by_names();
    assert forall|column: int| 0 <= column < 4 implies #[trigger] all_have(
        all,
        column,
        is_text_or_null(),
    ) by {
        assert(all_have(customers, column + 1, is_text_or_null()));
        plan_rows_have_texts(customers, tables, constants, column);
    }
    assert forall|row: Row, other: Row|
        #![trigger all.count(row), all.count(other)]
        all.count(row) > 0 && all.count(other) > 0 implies have_comparable_keys(
        keys,
        row,
        other,
    ) by {
        assert forall|i: int| 0 <= i < keys.len() implies can_be_compared(
            evaluate((#[trigger] keys[i]).expression, row),
            evaluate(keys[i].expression, other),
        ) by {
            assert(all_have(all, i, is_text_or_null()));
            assert(keys[i].expression == c(i));
            assert(evaluate(keys[i].expression, row) == row[i]);
            assert(evaluate(keys[i].expression, other) == other[i]);
        }
    }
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
        have_text_names(customers),
        all_are_wide(customers, 8),
        0 <= row_count,
        0 <= skipped,
        limit(
            sort(rows_to_sort(customers, tables, constants, bound, row_count + skipped), by_names()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(growing_among(customers, tables, constants), by_names()),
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
    growing_have_four_columns(rows_up_to(customers, 1, bound), tables, constants);
    growing_have_four_columns(customers, tables, constants);
    if filter(found, is_within(0, bound)).len() >= least {
        open_gate_lets_rows_through(found, four_columns());
        closed_gate_lets_no_row_through(found_again, four_columns());
        assert(sorted =~= found);
        assert(all_have(customers, 0int + 1, is_text_or_null()));
        first_customers_lose_later_ids(customers, tables, constants, bound);
        growing_can_be_ordered(customers, tables, constants);
        found_rows_are_enough(all, found, bound, by_names(), (row_count, skipped), output);
    } else {
        closed_gate_lets_no_row_through(found, four_columns());
        open_gate_lets_rows_through(customers, eight_columns());
        assert(again == customers);
        open_gate_lets_rows_through(all, four_columns());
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
        have_text_names(customers),
        all_are_wide(customers, 8),
        0 <= row_count,
        0 <= skipped,
        project_in_order(
            limit(
                sort(
                    rows_to_sort(customers, tables, constants, bound, row_count + skipped),
                    by_names(),
                ),
                Value::Integer(row_count),
                Value::Integer(skipped),
            ),
            four_columns(),
        )(output),
    ensures
        project_in_order(
            limit(
                sort(growing_among(customers, tables, constants), by_names()),
                Value::Integer(row_count),
                Value::Integer(skipped),
            ),
            four_columns(),
        )(output),
{
    let sorted = rows_to_sort(customers, tables, constants, bound, row_count + skipped);
    let first = limit(sort(sorted, by_names()), Value::Integer(row_count), Value::Integer(skipped));
    assert forall|rows: Seq<Row>| #[trigger] first(rows) implies limit(
        sort(growing_among(customers, tables, constants), by_names()),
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
