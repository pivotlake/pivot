//! The value of a sub-query that has to return one value. A plan reads it with
//! `aggregate_to_any` over all rows of the sub-query, with `First` for the value and
//! `CountStar` for the check that there is only one. `First` may return the value of any row.
//! The smallest value is the value of a row, so `Min` in the place of `First` returns one of
//! the rows that the plan allows: `smallest_value_can_be_first`. It is shown for whole numbers.

use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, aggregate_to_any, are_right_results, can_return,
    evaluate_aggregates, evaluate_group_key, find_extreme, find_group_keys, has_values, is_extreme,
    is_value_of_row, select_group,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The value of `argument` on any row, and the number of rows.
pub open spec fn first_and_count(argument: Expression) -> Seq<AggregateFunction> {
    seq![AggregateFunction::First(argument), AggregateFunction::CountStar]
}

/// The smallest value of `argument`, and the number of rows.
pub open spec fn smallest_and_count(argument: Expression) -> Seq<AggregateFunction> {
    seq![AggregateFunction::Min(argument), AggregateFunction::CountStar]
}

/// Whether `argument` is a whole number or NULL on every row.
pub open spec fn has_whole_numbers(argument: Expression, rows: Rows) -> bool {
    forall|row: Row| #[trigger]
        rows.count(row) > 0 ==> evaluate(argument, row) is Null || evaluate(argument, row) is Integer
}

/// Whole numbers, of which one is not NULL, have a smallest one.
proof fn smallest_number_exists(argument: Expression, rows: Rows)
    requires
        has_whole_numbers(argument, rows),
        has_values(argument, rows),
    ensures
        exists|value: Value| is_extreme(value, argument, CompareType::LessEqual, rows),
    decreases rows.len(),
{
    let with_value = choose|with_value: Row| #[trigger]
        rows.count(with_value) > 0 && evaluate(argument, with_value) != Value::Null;
    assert(rows.len() > 0) by {
        assert(rows.count(with_value) > 0);
    }
    let row = rows.choose();
    let rest = rows.remove(row);
    let value = evaluate(argument, row);
    assert(rows.count(row) > 0);
    assert forall|other: Row| #[trigger] rest.count(other) > 0 implies rows.count(other) > 0 by {}
    assert forall|other: Row| #[trigger] rows.count(other) > 0 && other != row implies rest.count(
        other,
    ) > 0 by {}
    if has_values(argument, rest) {
        smallest_number_exists(argument, rest);
        let smallest = choose|smallest: Value|
            is_extreme(smallest, argument, CompareType::LessEqual, rest);
        let holder = choose|holder: Row| #[trigger]
            rest.count(holder) > 0 && evaluate(argument, holder) == smallest;
        assert(rows.count(holder) > 0);
        assert(smallest is Integer);
        if value is Integer && value->Integer_0 < smallest->Integer_0 {
            assert forall|other: Row| #[trigger]
                rows.count(other) > 0 && evaluate(argument, other) != Value::Null implies compare(
                value,
                CompareType::LessEqual,
                evaluate(argument, other),
            ) == Value::Boolean(true) by {
                if other != row {
                    assert(rest.count(other) > 0);
                    assert(compare(smallest, CompareType::LessEqual, evaluate(argument, other))
                        == Value::Boolean(true));
                }
            }
            assert(is_extreme(value, argument, CompareType::LessEqual, rows));
        } else {
            assert forall|other: Row| #[trigger]
                rows.count(other) > 0 && evaluate(argument, other) != Value::Null implies compare(
                smallest,
                CompareType::LessEqual,
                evaluate(argument, other),
            ) == Value::Boolean(true) by {
                if other != row {
                    assert(rest.count(other) > 0);
                }
            }
            assert(is_extreme(smallest, argument, CompareType::LessEqual, rows));
        }
    } else {
        // Every other row has NULL, so this row has the only value.
        assert(with_value == row) by {
            if with_value != row {
                assert(rest.count(with_value) > 0);
            }
        }
        assert forall|other: Row| #[trigger]
            rows.count(other) > 0 && evaluate(argument, other) != Value::Null implies compare(
            value,
            CompareType::LessEqual,
            evaluate(argument, other),
        ) == Value::Boolean(true) by {
            if other != row {
                assert(rest.count(other) > 0);
            }
        }
        assert(is_extreme(value, argument, CompareType::LessEqual, rows));
    }
}

/// The smallest value is a value that `First` may return.
proof fn smallest_value_is_a_first_value(argument: Expression, rows: Rows)
    requires
        has_whole_numbers(argument, rows),
    ensures
        can_return(
            AggregateFunction::First(argument),
            rows,
            find_extreme(argument, CompareType::LessEqual, rows),
        ),
{
    let smallest = find_extreme(argument, CompareType::LessEqual, rows);
    if rows.len() == 0 {
        assert forall|row: Row| rows.count(row) == 0 by {}
        assert(!has_values(argument, rows));
    } else if has_values(argument, rows) {
        smallest_number_exists(argument, rows);
        assert(is_extreme(smallest, argument, CompareType::LessEqual, rows));
        assert(is_value_of_row(smallest, argument, rows));
    } else {
        let row = rows.choose();
        assert(rows.count(row) > 0);
        assert(evaluate(argument, row) == Value::Null);
        assert(is_value_of_row(Value::Null, argument, rows));
    }
}

/// The row that an aggregate of all rows returns with `Min` and `CountStar` is one of the rows
/// that it may return with `First` and `CountStar`.
pub proof fn smallest_value_can_be_first(argument: Expression, rows: Rows)
    requires
        has_whole_numbers(argument, rows),
    ensures
        aggregate_to_any(rows, Seq::<Expression>::empty(), first_and_count(argument))(
            aggregate(rows, Seq::<Expression>::empty(), smallest_and_count(argument)),
        ),
{
    let no_keys = Seq::<Expression>::empty();
    let no_key = Seq::<Value>::empty();
    let functions = first_and_count(argument);
    let found = evaluate_aggregates(smallest_and_count(argument), rows);
    let results = |key: Row| found;
    let keys = find_group_keys(rows, no_keys);
    let group = select_group(rows, no_keys, no_key);
    assert forall|row: Row| #[trigger] evaluate_group_key(no_keys, row) == no_key by {
        assert(evaluate_group_key(no_keys, row) =~= no_key);
    }
    assert(group =~= rows);
    assert(found.len() == 2);
    assert(found[0] == find_extreme(argument, CompareType::LessEqual, rows));
    assert(found[1] == Value::Integer(rows.len() as int));
    smallest_value_is_a_first_value(argument, rows);
    assert(can_return(functions[0], group, found[0]));
    assert(can_return(functions[1], group, found[1]));
    assert(are_right_results(results, rows, no_keys, functions)) by {
        assert forall|key: Row| #[trigger] keys.contains(key) implies {
            &&& results(key).len() == functions.len()
            &&& forall|i: int|
                0 <= i < functions.len() ==> can_return(
                    #[trigger] functions[i],
                    select_group(rows, no_keys, key),
                    results(key)[i],
                )
        } by {
            assert(key == no_key);
        }
    }
    let create = |key: Row| key + results(key);
    assert(create(no_key) =~= found);
    assert(keys.contains(no_key));
    assert(keys.map(create) =~= set![found]);
    assert(Multiset::from_set(set![found]) =~= Multiset::singleton(found));
    assert(aggregate(rows, no_keys, smallest_and_count(argument)) == Multiset::singleton(found));
}

} // verus!
