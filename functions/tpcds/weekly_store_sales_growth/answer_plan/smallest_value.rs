//! The smallest value of a column, as `Min` over all rows finds it: it is NULL if every value
//! is, and else the value of a row that no other value is before.

use super::column_values::all_have;
use super::growth_of_some::{is_number_or_null, is_text_or_null};
use super::plan_parts::c;
use sql_semantics::facts::sorted_rows::{
    bytes_are_not_before_themselves, bytes_have_an_order, different_bytes_are_in_one_order,
};
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, find_extreme, has_values, is_extreme,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::value::{Row, Rows, Value, are_bytes_before};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The smallest value of a column.
pub open spec fn smallest_of(rows: Rows, column: int) -> Value {
    find_extreme(c(column), CompareType::LessEqual, rows)
}

/// The smallest value of a column, as one row.
pub open spec fn smallest_row(rows: Rows, column: int) -> Rows {
    aggregate(rows, Seq::<Expression>::empty(), seq![AggregateFunction::Min(c(column))])
}

/// Whether `value` is not after `other`.
pub open spec fn is_at_most(value: Value, other: Value) -> bool {
    compare(value, CompareType::LessEqual, other) == Value::Boolean(true)
}

/// Whether both are numbers, or both are texts.
spec fn are_alike(value: Value, other: Value) -> bool {
    ||| value is Integer && other is Integer
    ||| value is Text && other is Text
}

pub proof fn smallest_row_has_the_smallest(rows: Rows, column: int)
    ensures
        smallest_row(rows, column) == Multiset::singleton(seq![smallest_of(rows, column)]),
{
    let functions = seq![AggregateFunction::Min(c(column))];
    assert(evaluate_aggregates(functions, rows) =~= seq![smallest_of(rows, column)]);
}

/// Of two values one is not after the other.
proof fn values_have_an_order(value: Value, other: Value)
    requires
        are_alike(value, other),
    ensures
        is_at_most(value, other) || is_at_most(other, value),
        is_at_most(value, value),
{
    if value is Text && value != other {
        different_bytes_are_in_one_order(value->Text_0, other->Text_0);
    }
}

proof fn text_is_at_most(value: Seq<u8>, other: Seq<u8>)
    ensures
        is_at_most(Value::Text(value), Value::Text(other)) == !are_bytes_before(other, value),
{
    if value == other {
        bytes_are_not_before_themselves(value);
    } else {
        different_bytes_are_in_one_order(value, other);
    }
}

proof fn order_goes_on(first: Value, second: Value, third: Value)
    requires
        are_alike(first, second),
        are_alike(second, third),
        is_at_most(first, second),
        is_at_most(second, third),
    ensures
        is_at_most(first, third),
{
    if first is Text {
        let (first, second, third) = (first->Text_0, second->Text_0, third->Text_0);
        text_is_at_most(first, second);
        text_is_at_most(second, third);
        text_is_at_most(first, third);
        bytes_have_an_order(first, second, third);
    }
}

/// Whether all values are numbers or NULL, or all are texts or NULL.
pub open spec fn have_one_kind(rows: Rows, column: int) -> bool {
    ||| all_have(rows, column, is_number_or_null())
    ||| all_have(rows, column, is_text_or_null())
}

proof fn smallest_exists(rows: Rows, column: int)
    requires
        have_one_kind(rows, column),
        has_values(c(column), rows),
    ensures
        exists|value: Value| is_extreme(value, c(column), CompareType::LessEqual, rows),
    decreases rows.len(),
{
    let argument = c(column);
    let with_value = choose|with_value: Row| #[trigger]
        rows.count(with_value) > 0 && evaluate(argument, with_value) != Value::Null;
    assert(rows.count(with_value) > 0);
    assert(rows.len() > 0);
    let row = rows.choose();
    let rest = rows.remove(row);
    let value = row[column];
    assert(rows.count(row) > 0);
    assert forall|other: Row| #[trigger] rest.count(other) > 0 implies rows.count(other) > 0 by {}
    assert forall|other: Row| #[trigger] rows.count(other) > 0 && other != row implies rest.count(
        other,
    ) > 0 by {}
    assert(evaluate(argument, row) == value);
    if has_values(argument, rest) {
        smallest_exists(rest, column);
        let smallest = choose|smallest: Value|
            is_extreme(smallest, argument, CompareType::LessEqual, rest);
        let source = choose|source: Row| #[trigger]
            rest.count(source) > 0 && evaluate(argument, source) == smallest;
        assert(rows.count(source) > 0);
        assert(source[column] == smallest);
        if value == Value::Null {
            assert(is_extreme(smallest, argument, CompareType::LessEqual, rows));
        } else {
            values_have_an_order(smallest, value);
            values_have_an_order(value, smallest);
            if is_at_most(smallest, value) {
                assert(is_extreme(smallest, argument, CompareType::LessEqual, rows));
            } else {
                assert forall|other: Row| #[trigger]
                    rows.count(other) > 0 && evaluate(argument, other)
                        != Value::Null implies compare(
                    value,
                    CompareType::LessEqual,
                    evaluate(argument, other),
                ) == Value::Boolean(true) by {
                    assert(evaluate(argument, other) == other[column]);
                    if other != row {
                        assert(rest.count(other) > 0);
                        order_goes_on(value, smallest, other[column]);
                    }
                }
                assert(is_extreme(value, argument, CompareType::LessEqual, rows));
            }
        }
    } else {
        assert(with_value == row);
        values_have_an_order(value, value);
        assert forall|other: Row| #[trigger]
            rows.count(other) > 0 && evaluate(argument, other) != Value::Null implies other
            == row by {
            if other != row {
                assert(rest.count(other) > 0);
            }
        }
        assert(is_extreme(value, argument, CompareType::LessEqual, rows));
    }
}

/// No value is before the smallest one, which is the value of a row or NULL.
pub proof fn smallest_is_before_all(rows: Rows, column: int)
    requires
        have_one_kind(rows, column),
    ensures
        forall|row: Row| #[trigger]
            rows.count(row) > 0 && row[column] != Value::Null ==> is_at_most(
                smallest_of(rows, column),
                row[column],
            ),
        smallest_of(rows, column) == Value::Null || exists|row: Row| #[trigger]
            rows.count(row) > 0 && row[column] == smallest_of(rows, column),
{
    let argument = c(column);
    let smallest = smallest_of(rows, column);
    if has_values(argument, rows) {
        smallest_exists(rows, column);
        assert(is_extreme(smallest, argument, CompareType::LessEqual, rows));
        let source = choose|source: Row| #[trigger]
            rows.count(source) > 0 && evaluate(argument, source) == smallest;
        assert(rows.count(source) > 0 && source[column] == smallest);
    }
    assert forall|row: Row| #[trigger]
        rows.count(row) > 0 && row[column] != Value::Null implies is_at_most(
        smallest,
        row[column],
    ) by {
        assert(evaluate(argument, row) == row[column]);
        assert(has_values(argument, rows));
    }
}

/// A text that is after another is not at most that one.
pub proof fn other_text_is_after(smallest: Value, value: Value)
    requires
        smallest is Text,
        value is Text,
        is_at_most(smallest, value),
        smallest != value,
    ensures
        compare(smallest, CompareType::Less, value) == Value::Boolean(true),
{
}

} // verus!
