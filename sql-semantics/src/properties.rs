//! Facts that must hold if the definitions are right, proved for every input.

use crate::expression::{CompareType, Expression, compare, evaluate};
use crate::operator::{
    AggregateFunction, aggregate, evaluate_aggregate, evaluate_aggregates, evaluate_each,
    evaluate_group_key, filter, passes_all, project, select_group,
};
use crate::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::multiset::Multiset::dom_ensures,
    vstd::set::group_set_lemmas,
    vstd::set::Set::lemma_map_contains,
};

/// `WHERE column = constant` and `WHERE column <> constant` both drop a row
/// whose column is NULL.
proof fn a_comparison_with_null_drops_the_row(
    input: Rows,
    row: Row,
    column: int,
    compare_type: CompareType,
    constant: Value,
)
    requires
        0 <= column < row.len(),
        row[column] == Value::Null,
    ensures
        filter(
            input,
            seq![
                Expression::Compare {
                    left: Box::new(Expression::Column(column)),
                    compare_type,
                    right: Box::new(Expression::Constant(constant)),
                },
            ],
        ).count(row) == 0,
{
    let left = Box::new(Expression::Column(column));
    let right = Box::new(Expression::Constant(constant));
    let conditions = seq![Expression::Compare { left, compare_type, right }];
    assert(evaluate(*left, row) == Value::Null);
    assert(evaluate(conditions[0], row) == Value::Null);
}

/// A row that passes is kept as many times as the input holds it.
proof fn a_filter_keeps_duplicates(input: Rows, conditions: Seq<Expression>, row: Row)
    requires
        passes_all(conditions, row),
    ensures
        filter(input, conditions).count(row) == input.count(row),
{
}

/// Every input row is in the group of its key, and that group is in the output
/// once.
proof fn every_row_is_in_a_returned_group(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    row: Row,
)
    requires
        groups.len() > 0,
        input.contains(row),
    ensures
        ({
            let key = evaluate_group_key(groups, row);
            let group = select_group(input, groups, key);
            group.count(row) == input.count(row) && aggregate(input, groups, functions).count(
                key + evaluate_aggregates(functions, group),
            ) == 1
        }),
{
    let key = evaluate_group_key(groups, row);
    let keys = input.dom().map(|row: Row| evaluate_group_key(groups, row));
    assert(input.dom().contains(row));
    assert(keys.contains(key));
}

/// No group is in the output twice, not even with different aggregates.
proof fn a_group_is_returned_once(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    first: Row,
    second: Row,
)
    requires
        groups.len() > 0,
        aggregate(input, groups, functions).contains(first),
        aggregate(input, groups, functions).contains(second),
        first.take(groups.len() as int) == second.take(groups.len() as int),
    ensures
        first == second,
{
    let keys = input.dom().map(|row: Row| evaluate_group_key(groups, row));
    let output_row = |key: Row|
        key + evaluate_aggregates(functions, select_group(input, groups, key));
    assert(keys.map(output_row).contains(first));
    assert(keys.map(output_row).contains(second));
    let first_key = choose|key: Row| keys.contains(key) && first == output_row(key);
    let second_key = choose|key: Row| keys.contains(key) && second == output_row(key);
    assert(first.take(groups.len() as int) == first_key);
    assert(second.take(groups.len() as int) == second_key);
}

/// A row whose value is NULL adds one to `count(*)` and nothing to
/// `count(column)`.
proof fn only_count_star_counts_nulls(group: Rows, row: Row, column: int)
    requires
        0 <= column < row.len(),
        row[column] == Value::Null,
    ensures
        evaluate_aggregate(AggregateFunction::CountStar, group.insert(row)) == Value::Integer(
            group.len() as int + 1,
        ),
        evaluate_aggregate(
            AggregateFunction::Count(Expression::Column(column)),
            group.insert(row),
        ) == evaluate_aggregate(AggregateFunction::Count(Expression::Column(column)), group),
{
    let is_counted = |row: Row| evaluate(Expression::Column(column), row) != Value::Null;
    assert(group.insert(row).filter(is_counted) =~= group.filter(is_counted));
}

/// Rows whose group key is NULL are counted together.
proof fn null_keys_are_one_group(input: Rows, column: int, first: Row, second: Row)
    requires
        0 <= column < first.len(),
        0 <= column < second.len(),
        first[column] == Value::Null,
        second[column] == Value::Null,
    ensures
        evaluate_group_key(seq![Expression::Column(column)], first) == evaluate_group_key(
            seq![Expression::Column(column)],
            second,
        ),
{
}

/// With no input rows, `count(*)` alone returns one row with 0, and with a
/// `GROUP BY` returns no row.
proof fn count_of_no_rows(groups: Seq<Expression>)
    ensures
        aggregate(Multiset::empty(), Seq::empty(), seq![AggregateFunction::CountStar])
            == Multiset::singleton(seq![Value::Integer(0)]),
        groups.len() > 0 ==> aggregate(
            Multiset::empty(),
            groups,
            seq![AggregateFunction::CountStar],
        ) == Multiset::<Row>::empty(),
{
    let functions = seq![AggregateFunction::CountStar];
    assert(evaluate_aggregates(functions, Multiset::empty()) =~= seq![Value::Integer(0)]);
    if groups.len() > 0 {
        assert(aggregate(Multiset::empty(), groups, functions) =~= Multiset::<Row>::empty());
    }
}

/// Projecting one more row adds the values on that row, whichever row the definition of
/// `project` starts with.
pub proof fn project_adds_a_row(input: Rows, expressions: Seq<Expression>, row: Row)
    ensures
        project(input.insert(row), expressions) == project(input, expressions).insert(
            evaluate_each(expressions, row),
        ),
    decreases input.len(),
{
    let all = input.insert(row);
    let first = all.choose();
    assert(all.count(row) > 0);
    assert(all.len() > 0);
    if first == row {
        assert(all.remove(row) =~= input);
    } else {
        let others = input.remove(first);
        assert(all.count(first) > 0);
        assert(all.remove(first) =~= others.insert(row));
        assert(others.insert(first) =~= input);
        project_adds_a_row(others, expressions, row);
        project_adds_a_row(others, expressions, first);
        let projected = project(others, expressions);
        let (value, first_value) = (
            evaluate_each(expressions, row),
            evaluate_each(expressions, first),
        );
        assert(projected.insert(value).insert(first_value) =~= projected.insert(
            first_value,
        ).insert(value));
    }
}

} // verus!
