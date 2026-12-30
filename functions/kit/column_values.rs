//! What is known of the values in one column of the rows of a step, from what is known of a
//! column of the rows that it reads.

use super::group_lost_rows::{
    aggregate_returns_row_of_each_group, is_row_of_a_group, row_of_group,
};
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregate, evaluate_aggregates, evaluate_group_key,
    select_group,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::{pair_with_each, product};
use sql_semantics::sql::operator::{evaluate_each, filter, project, union_all};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether every row has a column `column`, with a value there for which `is_good` is true.
pub open spec fn all_have(rows: Rows, column: int, is_good: spec_fn(Value) -> bool) -> bool {
    forall|row: Row| #[trigger]
        rows.count(row) > 0 ==> 0 <= column < row.len() && is_good(row[column])
}

/// Whether every row has `width` columns.
pub open spec fn all_are_wide(rows: Rows, width: int) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> row.len() == width
}

/// A projected row has as many columns as there are expressions.
pub proof fn projected_are_wide(rows: Rows, expressions: Seq<Expression>)
    ensures
        all_are_wide(project(rows, expressions), expressions.len() as int),
{
    assert forall|row: Row| #[trigger]
        project(rows, expressions).count(row) > 0 implies row.len() == expressions.len() by {
        projected_row_has_a_source(rows, expressions, row);
    }
}

/// A column that a projection only reads has the values of the column that it reads.
pub proof fn projected_have(
    rows: Rows,
    expressions: Seq<Expression>,
    column: int,
    result_column: int,
    is_good: spec_fn(Value) -> bool,
)
    requires
        all_have(rows, column, is_good),
        0 <= result_column < expressions.len(),
        expressions[result_column] == Expression::Column(column),
    ensures
        all_have(project(rows, expressions), result_column, is_good),
{
    assert forall|row: Row| #[trigger]
        project(rows, expressions).count(row) > 0 implies 0 <= result_column < row.len()
        && is_good(row[result_column]) by {
        projected_row_has_a_source(rows, expressions, row);
        let source = choose|source: Row| #[trigger]
            rows.count(source) > 0 && evaluate_each(expressions, source) == row;
        assert(row[result_column] == evaluate(expressions[result_column], source));
    }
}

/// A filter returns rows that it was given.
pub proof fn filtered_have(
    rows: Rows,
    conditions: Seq<Expression>,
    column: int,
    is_good: spec_fn(Value) -> bool,
)
    requires
        all_have(rows, column, is_good),
    ensures
        all_have(filter(rows, conditions), column, is_good),
{
    assert forall|row: Row| #[trigger]
        filter(rows, conditions).count(row) > 0 implies 0 <= column < row.len() && is_good(
        row[column],
    ) by {
        assert(rows.count(row) > 0);
    }
}

/// The rows of both inputs of a `UNION ALL`.
pub proof fn united_have(first: Rows, second: Rows, column: int, is_good: spec_fn(Value) -> bool)
    requires
        all_have(first, column, is_good),
        all_have(second, column, is_good),
    ensures
        all_have(union_all(first, second), column, is_good),
{
    assert forall|row: Row| #[trigger]
        union_all(first, second).count(row) > 0 implies 0 <= column < row.len() && is_good(
        row[column],
    ) by {
        assert(first.count(row) > 0 || second.count(row) > 0);
    }
}

/// A pair of `row` with one of `others` is `row` and then that one.
proof fn find_other_of_pair(row: Row, others: Rows, pair: Row) -> (other: Row)
    requires
        pair_with_each(row, others).count(pair) > 0,
    ensures
        others.count(other) > 0,
        pair == row + other,
    decreases others.len(),
{
    let one = others.choose();
    if pair == row + one {
        one
    } else {
        let other = find_other_of_pair(row, others.remove(one), pair);
        other
    }
}

/// A row of a product is a row of the left input and then one of the right input.
pub proof fn find_sides_of_pair(left: Rows, right: Rows, pair: Row) -> (sides: (Row, Row))
    requires
        product(left, right).count(pair) > 0,
    ensures
        left.count(sides.0) > 0,
        right.count(sides.1) > 0,
        pair == sides.0 + sides.1,
    decreases left.len(),
{
    let row = left.choose();
    if pair_with_each(row, right).count(pair) > 0 {
        let other = find_other_of_pair(row, right, pair);
        (row, other)
    } else {
        let sides = find_sides_of_pair(left.remove(row), right, pair);
        sides
    }
}

/// The pairs that pass the conditions of a join have, in a column of the left input, the
/// values of that input.
pub proof fn joined_have(
    left: Rows,
    right: Rows,
    conditions: Seq<Expression>,
    column: int,
    is_good: spec_fn(Value) -> bool,
)
    requires
        all_have(left, column, is_good),
    ensures
        all_have(filter(product(left, right), conditions), column, is_good),
{
    assert forall|pair: Row| #[trigger]
        filter(product(left, right), conditions).count(pair) > 0 implies 0 <= column < pair.len()
        && is_good(pair[column]) by {
        assert(product(left, right).count(pair) > 0);
        let sides = find_sides_of_pair(left, right, pair);
        assert(left.count(sides.0) > 0);
        assert(pair[column] == sides.0[column]);
    }
}

/// A key column of an aggregate that is a column of its input has the values of that column.
pub proof fn aggregated_have(
    rows: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    column: int,
    result_column: int,
    is_good: spec_fn(Value) -> bool,
)
    requires
        all_have(rows, column, is_good),
        0 <= result_column < groups.len(),
        groups[result_column] == Expression::Column(column),
    ensures
        all_have(aggregate(rows, groups, functions), result_column, is_good),
{
    assert forall|row: Row| #[trigger]
        aggregate(rows, groups, functions).count(row) > 0 implies 0 <= result_column < row.len()
        && is_good(row[result_column]) by {
        aggregate_returns_row_of_each_group(rows, groups, functions, row);
        assert(is_row_of_a_group(rows, groups, functions, row));
        let source = choose|source: Row|
            #![trigger rows.count(source)]
            rows.count(source) > 0 && row == row_of_group(
                rows,
                groups,
                functions,
                evaluate_group_key(groups, source),
            );
        let key = evaluate_group_key(groups, source);
        assert(key[result_column] == evaluate(groups[result_column], source));
        assert(row[result_column] == key[result_column]);
    }
}

/// True for a decimal with `scale` and for NULL.
pub open spec fn is_decimal_or_null(scale: int) -> spec_fn(Value) -> bool {
    |value: Value|
        value == Value::Null || (value matches Value::Decimal { scale: other, .. } && other
            == scale)
}

/// The pairs that pass the conditions of a join have, after the `width` columns of the left
/// input, the values of the right input.
pub proof fn joined_have_of_second(
    left: Rows,
    right: Rows,
    conditions: Seq<Expression>,
    width: int,
    column: int,
    is_good: spec_fn(Value) -> bool,
)
    requires
        all_are_wide(left, width),
        all_have(right, column, is_good),
    ensures
        all_have(filter(product(left, right), conditions), width + column, is_good),
{
    assert forall|pair: Row| #[trigger]
        filter(product(left, right), conditions).count(pair) > 0 implies 0 <= width + column
        < pair.len() && is_good(pair[width + column]) by {
        assert(product(left, right).count(pair) > 0);
        let sides = find_sides_of_pair(left, right, pair);
        assert(left.count(sides.0) > 0);
        assert(right.count(sides.1) > 0);
        assert(sides.0.len() == width);
        assert(pair[width + column] == sides.1[column]);
    }
}

/// A row of an aggregate with keys has a column for each key and then one for each function.
pub proof fn aggregated_are_wide(
    rows: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
)
    requires
        groups.len() > 0,
    ensures
        all_are_wide(aggregate(rows, groups, functions), (groups.len() + functions.len()) as int),
{
    assert forall|row: Row| #[trigger]
        aggregate(rows, groups, functions).count(row) > 0 implies row.len() == groups.len()
        + functions.len() by {
        aggregate_returns_row_of_each_group(rows, groups, functions, row);
        assert(is_row_of_a_group(rows, groups, functions, row));
        let source = choose|source: Row|
            #![trigger rows.count(source)]
            rows.count(source) > 0 && row == row_of_group(
                rows,
                groups,
                functions,
                evaluate_group_key(groups, source),
            );
        let key = evaluate_group_key(groups, source);
        assert(key.len() == groups.len());
        assert(evaluate_aggregates(functions, select_group(rows, groups, key)).len()
            == functions.len());
    }
}

/// A sum of decimals that an aggregate with keys returns is a decimal with the scale of the
/// sum, or NULL.
pub proof fn sums_are_decimals(
    rows: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    function: int,
    argument: Expression,
    scale: int,
)
    requires
        groups.len() > 0,
        0 <= function < functions.len(),
        functions[function] == (AggregateFunction::SumOfDecimals { argument, scale }),
    ensures
        all_have(
            aggregate(rows, groups, functions),
            groups.len() + function,
            is_decimal_or_null(scale),
        ),
{
    let column = groups.len() + function;
    assert forall|row: Row| #[trigger]
        aggregate(rows, groups, functions).count(row) > 0 implies 0 <= column < row.len()
        && is_decimal_or_null(scale)(row[column]) by {
        aggregate_returns_row_of_each_group(rows, groups, functions, row);
        assert(is_row_of_a_group(rows, groups, functions, row));
        let source = choose|source: Row|
            #![trigger rows.count(source)]
            rows.count(source) > 0 && row == row_of_group(
                rows,
                groups,
                functions,
                evaluate_group_key(groups, source),
            );
        let key = evaluate_group_key(groups, source);
        let group = select_group(rows, groups, key);
        let results = evaluate_aggregates(functions, group);
        assert(key.len() == groups.len());
        assert(results.len() == functions.len());
        assert(row[column] == results[function]);
        assert(results[function] == evaluate_aggregate(functions[function], group));
    }
}

} // verus!
