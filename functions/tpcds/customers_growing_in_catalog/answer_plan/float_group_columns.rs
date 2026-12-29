//! A sum of floats over a column that was calculated first is the plan's sum of the expression
//! that the column was calculated from: every right output of the one is a right output of the
//! other.

use super::float_groups::sum_of_floats;
use super::kit_group_columns::keys_of_expressions;
use super::possible_totals::{
    find_results_of_output, floats_of_projected_rows, group_keys_are_keys_of_rows, is_group_key,
    is_right_output, right_results_give_a_right_output, rows_with_results,
    same_floats_have_the_same_sums,
};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::sql::aggregate::{
    AggregateFunction, are_right_results, can_return, evaluate_group_key, find_group_keys,
    select_group,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{evaluate_each, project, read_columns};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::multiset::Multiset::dom_ensures,
    vstd::set::group_set_lemmas,
    vstd::set::Set::lemma_map_contains,
};

/// A projection has as many rows as its input.
proof fn projection_has_as_many_rows(rows: Rows, expressions: Seq<Expression>)
    ensures
        project(rows, expressions).len() == rows.len(),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        let others = rows.remove(row);
        projection_has_as_many_rows(others, expressions);
        project_adds_a_row(others, expressions, row);
        assert(rows =~= others.insert(row));
    } else {
        assert(rows =~= Multiset::empty());
    }
}

/// The group of a key in a projection is the projection of the group of the key.
proof fn group_of_projection_is_projected(
    rows: Rows,
    expressions: Seq<Expression>,
    keys: Seq<Expression>,
    projected_keys: Seq<Expression>,
    key: Row,
)
    requires
        forall|row: Row| #[trigger]
            evaluate_group_key(projected_keys, evaluate_each(expressions, row))
                == evaluate_group_key(keys, row),
    ensures
        select_group(project(rows, expressions), projected_keys, key) == project(
            select_group(rows, keys, key),
            expressions,
        ),
    decreases rows.len(),
{
    let group = select_group(rows, keys, key);
    let projected_group = select_group(project(rows, expressions), projected_keys, key);
    if rows.len() == 0 {
        assert(group =~= Multiset::empty());
        assert(projected_group =~= Multiset::empty());
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        let projected_row = evaluate_each(expressions, row);
        group_of_projection_is_projected(others, expressions, keys, projected_keys, key);
        let other_group = select_group(others, keys, key);
        let other_projected = select_group(project(others, expressions), projected_keys, key);
        project_adds_a_row(others, expressions, row);
        assert(rows =~= others.insert(row));
        assert(evaluate_group_key(projected_keys, projected_row) == evaluate_group_key(keys, row));
        if evaluate_group_key(keys, row) == key {
            assert(group =~= other_group.insert(row));
            assert(projected_group =~= other_projected.insert(projected_row));
            project_adds_a_row(other_group, expressions, row);
        } else {
            assert(group =~= other_group);
            assert(projected_group =~= other_projected);
        }
    }
}

/// Rows have a group for a key exactly if the group has rows.
proof fn key_is_of_a_group_with_rows(rows: Rows, keys: Seq<Expression>, key: Row)
    ensures
        is_group_key(rows, keys, key) == (select_group(rows, keys, key).len() > 0),
{
    let group = select_group(rows, keys, key);
    if is_group_key(rows, keys, key) {
        let row = choose|row: Row| #[trigger]
            rows.count(row) > 0 && evaluate_group_key(keys, row) == key;
        assert(group.count(row) > 0);
    }
    if group.len() > 0 {
        let row = group.choose();
        assert(group.count(row) > 0);
        assert(rows.count(row) > 0);
    }
}

/// A right output of `sum(column)` by the columns `keys`, over the values of `expressions`, is
/// a right output of the sum of the expression of that column by the expressions of the keys.
pub proof fn float_sums_read_computed_columns(
    rows: Rows,
    expressions: Seq<Expression>,
    keys: Seq<usize>,
    column: usize,
    output: Rows,
)
    requires
        keys.len() > 0,
        forall|i: int| 0 <= i < keys.len() ==> #[trigger] keys[i] < expressions.len(),
        column < expressions.len(),
        is_right_output(project(rows, expressions), read_columns(keys), sum_of_floats(column), output),
    ensures
        is_right_output(
            rows,
            keys_of_expressions(keys, expressions),
            seq![AggregateFunction::SumOfFloats(expressions[column as int])],
            output,
        ),
{
    reveal_with_fuel(evaluate, 2);
    let projected = project(rows, expressions);
    let projected_keys = read_columns(keys);
    let plan_keys = keys_of_expressions(keys, expressions);
    let read = Expression::Column(column as int);
    let argument = expressions[column as int];
    let plan_functions = seq![AggregateFunction::SumOfFloats(argument)];
    let results = find_results_of_output(projected, projected_keys, sum_of_floats(column), output);
    assert forall|row: Row| #[trigger]
        evaluate_group_key(projected_keys, evaluate_each(expressions, row)) == evaluate_group_key(
            plan_keys,
            row,
        ) by {
        assert(evaluate_group_key(projected_keys, evaluate_each(expressions, row))
            =~= evaluate_group_key(plan_keys, row));
    }
    assert forall|key: Row| is_group_key(rows, plan_keys, key) == #[trigger] is_group_key(
        projected,
        projected_keys,
        key,
    ) by {
        group_of_projection_is_projected(rows, expressions, plan_keys, projected_keys, key);
        projection_has_as_many_rows(select_group(rows, plan_keys, key), expressions);
        key_is_of_a_group_with_rows(rows, plan_keys, key);
        key_is_of_a_group_with_rows(projected, projected_keys, key);
    }
    assert forall|key: Row| #[trigger] find_group_keys(rows, plan_keys).contains(key) implies {
        &&& results(key).len() == plan_functions.len()
        &&& forall|i: int|
            0 <= i < plan_functions.len() ==> can_return(
                #[trigger] plan_functions[i],
                select_group(rows, plan_keys, key),
                results(key)[i],
            )
    } by {
        group_keys_are_keys_of_rows(rows, plan_keys, key);
        group_keys_are_keys_of_rows(projected, projected_keys, key);
        assert(is_group_key(projected, projected_keys, key));
        assert(find_group_keys(projected, projected_keys).contains(key));
        let group = select_group(rows, plan_keys, key);
        group_of_projection_is_projected(rows, expressions, plan_keys, projected_keys, key);
        assert(select_group(projected, projected_keys, key) == project(group, expressions));
        floats_of_projected_rows(group, expressions, read, argument);
        same_floats_have_the_same_sums(
            read,
            project(group, expressions),
            argument,
            group,
            results(key)[0],
        );
        assert(sum_of_floats(column)[0] == AggregateFunction::SumOfFloats(read));
        assert(can_return(
            sum_of_floats(column)[0],
            select_group(projected, projected_keys, key),
            results(key)[0],
        ));
    }
    assert(are_right_results(results, rows, plan_keys, plan_functions));
    let key_of = |row: Row| evaluate_group_key(plan_keys, row);
    let projected_key_of = |row: Row| evaluate_group_key(projected_keys, row);
    assert forall|key: Row|
        rows.dom().map(key_of).contains(key) == #[trigger] projected.dom().map(
            projected_key_of,
        ).contains(key) by {
        group_keys_are_keys_of_rows(rows, plan_keys, key);
        group_keys_are_keys_of_rows(projected, projected_keys, key);
        assert(is_group_key(rows, plan_keys, key) == is_group_key(projected, projected_keys, key));
    }
    assert(rows.dom().map(key_of) =~= projected.dom().map(projected_key_of));
    assert(rows_with_results(rows, plan_keys, results) == rows_with_results(
        projected,
        projected_keys,
        results,
    ));
    right_results_give_a_right_output(rows, plan_keys, plan_functions, results, output);
}

} // verus!
