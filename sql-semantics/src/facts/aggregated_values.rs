//! Facts about the values that aggregate functions have for a group.

use crate::sql::expression::{CompareType, Expression, compare, evaluate};
use crate::sql::operator::{find_extreme, has_values, integer_or_zero, is_extreme, sum};
use crate::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// One more row adds its value, whichever row the definition of `sum` starts with.
pub proof fn sum_adds_a_row(argument: Expression, group: Rows, row: Row)
    ensures
        sum(argument, group.insert(row)) == sum(argument, group) + integer_or_zero(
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

} // verus!
