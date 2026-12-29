//! Sums of floats that are added up in parts. A sum of floats has several right values, one for
//! each way to add them up, so the sums of two parts added to each other are a right sum of both.

use super::possible_totals::is_float_sum;
use sql_semantics::facts::aggregated_values::floats_have_the_value_of_each_row;
use sql_semantics::sql::aggregate::{Additions, find_floats, has_values};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::float::{add_floats, float_sum};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether `total` is what one way to add up `floats` gives.
pub open spec fn is_sum_of(total: f64, floats: Multiset<Value>) -> bool {
    exists|additions: Additions| #[trigger]
        additions.floats() == floats && additions.result() == total
}

/// A sum as SQL has it: NULL if nothing was added up.
pub open spec fn total_value(has_value: bool, total: f64) -> Value {
    if has_value {
        Value::Float(total)
    } else {
        Value::Null
    }
}

/// The sum of two sums, each of which is a float or NULL.
pub open spec fn add_totals(first: Value, second: Value) -> Value {
    match (first, second) {
        (Value::Float(first), Value::Float(second)) => Value::Float(float_sum(first, second)),
        (Value::Float(_), _) => first,
        _ => second,
    }
}

/// Adds two sums, each of which has a value or not.
#[inline(always)]
pub fn add_sums(has_first: bool, first: f64, has_second: bool, second: f64) -> (sum: (bool, f64))
    ensures
        total_value(sum.0, sum.1) == add_totals(
            total_value(has_first, first),
            total_value(has_second, second),
        ),
        sum.0 == (has_first || has_second),
{
    if has_first {
        if has_second {
            (true, add_floats(first, second))
        } else {
            (true, first)
        }
    } else {
        (has_second, second)
    }
}

/// One float is the sum of itself.
pub proof fn one_float_is_its_sum(value: f64)
    ensures
        is_sum_of(value, Multiset::singleton(Value::Float(value))),
{
    let additions = Additions::Float(value);
    assert(additions.floats() == Multiset::singleton(Value::Float(value)));
    assert(additions.result() == value);
}

/// Two sums added to each other are a sum of the floats of both.
pub proof fn sum_of_two_sums(
    first: f64,
    first_floats: Multiset<Value>,
    second: f64,
    second_floats: Multiset<Value>,
)
    requires
        is_sum_of(first, first_floats),
        is_sum_of(second, second_floats),
    ensures
        is_sum_of(float_sum(first, second), first_floats.add(second_floats)),
{
    let left = choose|additions: Additions| #[trigger]
        additions.floats() == first_floats && additions.result() == first;
    let right = choose|additions: Additions| #[trigger]
        additions.floats() == second_floats && additions.result() == second;
    let both = Additions::Add(Box::new(left), Box::new(right));
    assert(both.floats() == left.floats().add(right.floats()));
    assert(both.result() == float_sum(left.result(), right.result()));
}

/// A group in which every value is NULL has no floats to add up.
pub proof fn group_without_values_has_no_floats(argument: Expression, group: Rows)
    requires
        !has_values(argument, group),
    ensures
        find_floats(argument, group) == Multiset::<Value>::empty(),
    decreases group.len(),
{
    if group.len() > 0 {
        let row = group.choose();
        let others = group.remove(row);
        assert(group.count(row) > 0);
        assert(evaluate(argument, row) == Value::Null);
        if has_values(argument, others) {
            let other = choose|other: Row| #[trigger]
                others.count(other) > 0 && evaluate(argument, other) != Value::Null;
            assert(group.count(other) > 0);
        }
        group_without_values_has_no_floats(argument, others);
    }
}

/// The floats of two groups are those of each.
pub proof fn floats_of_both(argument: Expression, first: Rows, second: Rows)
    ensures
        find_floats(argument, first.add(second)) == find_floats(argument, first).add(
            find_floats(argument, second),
        ),
    decreases second.len(),
{
    if second.len() == 0 {
        assert(first.add(second) =~= first);
        assert(find_floats(argument, first).add(Multiset::empty()) =~= find_floats(
            argument,
            first,
        ));
    } else {
        let row = second.choose();
        let others = second.remove(row);
        assert(second.count(row) > 0);
        floats_of_both(argument, first, others);
        floats_have_the_value_of_each_row(argument, first.add(others), row);
        floats_have_the_value_of_each_row(argument, others, row);
        assert(first.add(others).insert(row) =~= first.add(second));
        assert(others.insert(row) =~= second);
        let value = evaluate(argument, row);
        let (of_first, of_others) = (find_floats(argument, first), find_floats(argument, others));
        assert(of_first.add(of_others).insert(value) =~= of_first.add(of_others.insert(value)));
    }
}

/// Two groups have a value if one of them has.
pub proof fn values_of_both(argument: Expression, first: Rows, second: Rows)
    ensures
        has_values(argument, first.add(second)) == (has_values(argument, first) || has_values(
            argument,
            second,
        )),
{
    let both = first.add(second);
    if has_values(argument, first) {
        let row = choose|row: Row| #[trigger]
            first.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(both.count(row) > 0);
    }
    if has_values(argument, second) {
        let row = choose|row: Row| #[trigger]
            second.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(both.count(row) > 0);
    }
    if has_values(argument, both) {
        let row = choose|row: Row| #[trigger]
            both.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(first.count(row) > 0 || second.count(row) > 0);
    }
}

/// A right sum of one group added to a right sum of another is a right sum of both groups.
pub proof fn sums_of_both(
    argument: Expression,
    first: Rows,
    second: Rows,
    first_total: Value,
    second_total: Value,
)
    requires
        is_float_sum(argument, first, first_total),
        is_float_sum(argument, second, second_total),
    ensures
        is_float_sum(argument, first.add(second), add_totals(first_total, second_total)),
{
    floats_of_both(argument, first, second);
    values_of_both(argument, first, second);
    let (of_first, of_second) = (find_floats(argument, first), find_floats(argument, second));
    if has_values(argument, first) && has_values(argument, second) {
        let left = choose|additions: Additions| #[trigger]
            additions.floats() == of_first && first_total == Value::Float(additions.result());
        let right = choose|additions: Additions| #[trigger]
            additions.floats() == of_second && second_total == Value::Float(additions.result());
        let both = Additions::Add(Box::new(left), Box::new(right));
        assert(both.floats() == left.floats().add(right.floats()));
        assert(both.result() == float_sum(left.result(), right.result()));
    } else if has_values(argument, first) {
        group_without_values_has_no_floats(argument, second);
        assert(of_first.add(Multiset::empty()) =~= of_first);
    } else if has_values(argument, second) {
        group_without_values_has_no_floats(argument, first);
        assert(Multiset::<Value>::empty().add(of_second) =~= of_second);
    }
}

} // verus!
