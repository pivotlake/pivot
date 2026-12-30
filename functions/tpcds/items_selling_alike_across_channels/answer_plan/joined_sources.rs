//! The rows that a row of a join is made of.

use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::{pair_with_each, product};
use sql_semantics::sql::operator::{evaluate_each, filter, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

proof fn a_pair_has_two_rows(row: Row, others: Rows, pair: Row) -> (other: Row)
    requires
        pair_with_each(row, others).count(pair) > 0,
    ensures
        others.count(other) > 0,
        pair == row + other,
    decreases others.len(),
{
    let other = others.choose();
    assert(others.count(other) > 0);
    if pair == row + other {
        other
    } else {
        a_pair_has_two_rows(row, others.remove(other), pair)
    }
}

/// A row of a product is a row of the first and one of the second.
pub proof fn find_rows_of_pair(left: Rows, right: Rows, pair: Row) -> (rows: (Row, Row))
    requires
        product(left, right).count(pair) > 0,
    ensures
        left.count(rows.0) > 0,
        right.count(rows.1) > 0,
        pair == rows.0 + rows.1,
    decreases left.len(),
{
    let row = left.choose();
    assert(left.count(row) > 0);
    if pair_with_each(row, right).count(pair) > 0 {
        (row, a_pair_has_two_rows(row, right, pair))
    } else {
        find_rows_of_pair(left.remove(row), right, pair)
    }
}

/// A row of a join was made from a row of the first and one of the second.
pub proof fn find_joined_rows(
    left: Rows,
    right: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    row: Row,
) -> (rows: (Row, Row))
    requires
        project(filter(product(left, right), conditions), outputs).count(row) > 0,
    ensures
        left.count(rows.0) > 0,
        right.count(rows.1) > 0,
        row == evaluate_each(outputs, rows.0 + rows.1),
{
    let pairs = filter(product(left, right), conditions);
    projected_row_has_a_source(pairs, outputs, row);
    let pair = choose|pair: Row| #[trigger]
        pairs.count(pair) > 0 && evaluate_each(outputs, pair) == row;
    assert(product(left, right).count(pair) > 0);
    find_rows_of_pair(left, right, pair)
}

} // verus!
