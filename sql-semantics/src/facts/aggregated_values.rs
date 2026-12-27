//! Facts about the values that aggregate functions have for a group.

use crate::sql::aggregate::{
    AggregateFunction, aggregate, aggregate_to_any, are_right_results, evaluate_aggregate,
    evaluate_aggregates, evaluate_group_key, find_extreme, find_floats, find_group_keys,
    find_summand, has_values, is_extreme, select_group, sum,
};
use crate::sql::expression::{CompareType, Expression, compare, evaluate};
use crate::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// One more row adds its value, whichever row the definition of `sum` starts with.
pub proof fn sum_adds_a_row(argument: Expression, group: Rows, row: Row)
    ensures
        sum(argument, group.insert(row)) == sum(argument, group) + find_summand(
            evaluate(argument, row),
        ),
    decreases group.len(),
{
    let all = group.insert(row);
    let first = all.choose();
    assert(all.count(row) > 0);
    assert(all.len() > 0);
    if first == row {
        assert(all.remove(row) =~= group);
    } else {
        let others = group.remove(first);
        assert(all.count(first) > 0);
        assert(all.remove(first) =~= others.insert(row));
        assert(others.insert(first) =~= group);
        sum_adds_a_row(argument, others, row);
        sum_adds_a_row(argument, others, first);
    }
}

/// The same for the floats that a sum adds up.
pub proof fn floats_have_the_value_of_each_row(argument: Expression, group: Rows, row: Row)
    ensures
        evaluate(argument, row) == Value::Null ==> find_floats(argument, group.insert(row))
            == find_floats(argument, group),
        evaluate(argument, row) != Value::Null ==> find_floats(argument, group.insert(row))
            == find_floats(argument, group).insert(evaluate(argument, row)),
    decreases group.len(),
{
    let all = group.insert(row);
    let first = all.choose();
    assert(all.count(row) > 0);
    assert(all.len() > 0);
    if first == row {
        assert(all.remove(row) =~= group);
    } else {
        let others = group.remove(first);
        assert(all.count(first) > 0);
        assert(all.remove(first) =~= others.insert(row));
        assert(others.insert(first) =~= group);
        floats_have_the_value_of_each_row(argument, others, row);
        floats_have_the_value_of_each_row(argument, others, first);
        let (value, first_value) = (evaluate(argument, row), evaluate(argument, first));
        let floats = find_floats(argument, others);
        assert(floats.insert(value).insert(first_value) =~= floats.insert(first_value).insert(
            value,
        ));
    }
}

pub proof fn sums_add_up(argument: Expression, first: Rows, second: Rows)
    ensures
        sum(argument, first.add(second)) == sum(argument, first) + sum(argument, second),
    decreases second.len(),
{
    if second.len() == 0 {
        assert(first.add(second) =~= first);
    } else {
        let row = second.choose();
        let others = second.remove(row);
        sums_add_up(argument, first, others);
        sum_adds_a_row(argument, first.add(others), row);
        assert(first.add(others).insert(row) =~= first.add(second));
    }
}

/// Whether `argument` is an integer or NULL on every row.
pub open spec fn has_only_integers(argument: Expression, group: Rows) -> bool {
    forall|row: Row| #[trigger]
        group.count(row) > 0 ==> evaluate(argument, row) == Value::Null || evaluate(
            argument,
            row,
        ) is Integer
}

/// No other integer is the smallest or largest one.
pub proof fn extreme_is_found(
    value: int,
    argument: Expression,
    compare_type: CompareType,
    group: Rows,
)
    requires
        compare_type == CompareType::LessEqual || compare_type == CompareType::GreaterEqual,
        has_only_integers(argument, group),
        is_extreme(Value::Integer(value), argument, compare_type, group),
    ensures
        find_extreme(argument, compare_type, group) == Value::Integer(value),
{
    let found = find_extreme(argument, compare_type, group);
    assert(is_extreme(found, argument, compare_type, group));
    assert(found is Integer);
}

/// The smaller of two smallest values, or the larger of two largest, is that of all rows.
pub proof fn extreme_of_both(
    values: (int, int),
    argument: Expression,
    compare_type: CompareType,
    groups: (Rows, Rows),
)
    requires
        compare_type == CompareType::LessEqual || compare_type == CompareType::GreaterEqual,
        has_only_integers(argument, groups.0),
        has_only_integers(argument, groups.1),
        is_extreme(Value::Integer(values.0), argument, compare_type, groups.0),
        is_extreme(Value::Integer(values.1), argument, compare_type, groups.1),
    ensures
        ({
            let is_first = if compare_type == CompareType::LessEqual {
                values.0 <= values.1
            } else {
                values.0 >= values.1
            };
            let value = if is_first {
                values.0
            } else {
                values.1
            };
            is_extreme(Value::Integer(value), argument, compare_type, groups.0.add(groups.1))
        }),
{
    let all = groups.0.add(groups.1);
    let rows = (
        choose|row: Row| #[trigger]
            groups.0.count(row) > 0 && evaluate(argument, row) == Value::Integer(values.0),
        choose|row: Row| #[trigger]
            groups.1.count(row) > 0 && evaluate(argument, row) == Value::Integer(values.1),
    );
    assert(all.count(rows.0) > 0 && all.count(rows.1) > 0);
    assert forall|row: Row| #[trigger] all.count(row) > 0 implies groups.0.count(row) > 0
        || groups.1.count(row) > 0 by {}
}

/// Rows without a value do not change what is the smallest or largest.
pub proof fn extreme_without_values(
    value: Value,
    argument: Expression,
    compare_type: CompareType,
    group: Rows,
    others: Rows,
)
    requires
        is_extreme(value, argument, compare_type, group),
        !has_values(argument, others),
    ensures
        is_extreme(value, argument, compare_type, group.add(others)),
{
    let all = group.add(others);
    let row = choose|row: Row| #[trigger] group.count(row) > 0 && evaluate(argument, row) == value;
    assert(all.count(row) > 0);
}

/// Where each function has one right value, [`aggregate_to_any`] allows just the output of
/// [`aggregate`].
pub proof fn one_right_value_makes_one_right_output(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
)
    requires
        forall|i: int|
            0 <= i < functions.len() ==> !((#[trigger] functions[i]) is SumOfFloats
                || functions[i] is First || functions[i] is AnyValue),
    ensures
        forall|output: Rows| #[trigger]
            aggregate_to_any(input, groups, functions)(output) <==> output == aggregate(
                input,
                groups,
                functions,
            ),
{
    let keys = find_group_keys(input, groups);
    let exact = |key: Row| evaluate_aggregates(functions, select_group(input, groups, key));
    assert(are_right_results(exact, input, groups, functions));
    let rows_of = |results: spec_fn(Row) -> Row|
        Multiset::from_set(keys.map(|key: Row| key + results(key)));
    assert forall|results: spec_fn(Row) -> Row| #[trigger]
        are_right_results(results, input, groups, functions) implies rows_of(results) == rows_of(
        exact,
    ) by {
        assert forall|key: Row| #[trigger] keys.contains(key) implies results(key) == exact(
            key,
        ) by {
            assert(results(key) =~= exact(key));
        }
        assert(keys.map(|key: Row| key + results(key)) =~= keys.map(|key: Row| key + exact(key)));
    }
    if groups.len() == 0 {
        let no_key = Seq::<Value>::empty();
        assert(select_group(input, groups, no_key) =~= input) by {
            assert forall|row: Row| evaluate_group_key(groups, row) == no_key by {
                assert(evaluate_group_key(groups, row) =~= no_key);
            }
        }
        assert(no_key + exact(no_key) =~= exact(no_key));
        let rows = keys.map(|key: Row| key + exact(key));
        assert(keys.contains(no_key));
        assert(rows.contains(no_key + exact(no_key)));
        assert(rows =~= set![exact(no_key)]);
        assert(rows_of(exact) =~= Multiset::singleton(exact(no_key)));
    } else {
        assert(keys.map(|key: Row| key + exact(key)) =~= keys.map(
            |key: Row| key + evaluate_aggregates(functions, select_group(input, groups, key)),
        ));
    }
    assert(aggregate(input, groups, functions) == rows_of(exact));
}

} // verus!
