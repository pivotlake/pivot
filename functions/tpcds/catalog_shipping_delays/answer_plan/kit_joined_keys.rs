//! What a join on equal columns says about the keys of its rows, for the plans that read a
//! table with `page_select_for_plan::select_rows_with_keys`: the scan leaves out the rows that
//! have the key of no row of a chain, and the lemmas of `kit_lost_rows` ask what a join with
//! that chain makes of such a row. In a pair of rows that passes `column = other column`, each
//! of the two has the key of the other, so a row with the key of no row is in no pair.

use super::page_key_chains::{are_equal, is_equal_to_a_key};
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::operator::{passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// The condition on a pair of rows that column `column` of the first row, which has `width`
/// columns, is equal to column `other_column` of the second.
pub open spec fn has_equal_columns(column: int, width: int, other_column: int) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Column(width + other_column)),
    }
}

/// A row of a projection has one column for each expression.
pub proof fn projected_row_has_all_columns(rows: Rows, expressions: Seq<Expression>, row: Row)
    requires
        project(rows, expressions).count(row) > 0,
    ensures
        row.len() == expressions.len(),
{
    projected_row_has_a_source(rows, expressions, row);
}

/// In a pair that passes `column = other_column` as the first of its conditions, the first row
/// has in `column` the key of a row of `rows`, if the second row is one of them.
pub proof fn first_of_pair_has_a_key(
    first: Row,
    second: Row,
    conditions: Seq<Expression>,
    column: int,
    other_column: int,
    rows: Rows,
)
    requires
        passes_all(conditions, first + second),
        conditions.len() > 0,
        conditions[0] == has_equal_columns(column, first.len() as int, other_column),
        0 <= column < first.len(),
        0 <= other_column < second.len(),
        rows.count(second) > 0,
    ensures
        is_equal_to_a_key(first[column], rows, other_column),
{
    let pair = first + second;
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(conditions[0], pair) == Value::Boolean(true));
    assert(pair[column] == first[column]);
    assert(pair[first.len() + other_column] == second[other_column]);
    assert(are_equal(second[other_column], first[column]));
}

/// In a pair that passes `column = other_column` as the first of its conditions, the second
/// row has in `other_column` the key of a row of `rows`, if the first row is one of them.
pub proof fn second_of_pair_has_a_key(
    first: Row,
    second: Row,
    conditions: Seq<Expression>,
    column: int,
    other_column: int,
    rows: Rows,
)
    requires
        passes_all(conditions, first + second),
        conditions.len() > 0,
        conditions[0] == has_equal_columns(column, first.len() as int, other_column),
        0 <= column < first.len(),
        0 <= other_column < second.len(),
        rows.count(first) > 0,
    ensures
        is_equal_to_a_key(second[other_column], rows, column),
{
    let pair = first + second;
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(conditions[0], pair) == Value::Boolean(true));
    assert(pair[column] == first[column]);
    assert(pair[first.len() + other_column] == second[other_column]);
    assert(are_equal(first[column], second[other_column]));
}

} // verus!
