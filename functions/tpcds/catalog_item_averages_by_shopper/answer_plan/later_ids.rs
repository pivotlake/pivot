//! The ids of items up to a bound, which the plan is first run for.

use super::column_values::all_have;
use super::kit_lost_rows::has_all_but;
use super::lost_by_column::is_lost_at;
use super::plan_parts::c;
use sql_semantics::facts::sorted_rows::{
    bytes_are_not_before_themselves, different_bytes_are_in_one_order,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::operator::{filter, passes_all};
use sql_semantics::sql::value::{Row, Rows, Value, are_bytes_before};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for a text that is not after `bound`.
pub open spec fn is_up_to(bound: Seq<u8>) -> spec_fn(Value) -> bool {
    |value: Value| value matches Value::Text(bytes) && !are_bytes_before(bound, bytes)
}

/// True for a text and for NULL.
pub open spec fn is_text_or_null() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null || value is Text
}

/// True for a text.
pub open spec fn is_text() -> spec_fn(Value) -> bool {
    |value: Value| value is Text
}

/// Whether the text in `column` is not after `bound`.
pub open spec fn is_within(column: int, bound: Seq<u8>) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(c(column)),
            compare_type: CompareType::LessEqual,
            right: Box::new(Expression::Constant(Value::Text(bound))),
        },
    ]
}

/// The items whose id is not after `bound`.
pub open spec fn first_items(items: Rows, bound: Seq<u8>) -> Rows {
    filter(items, is_within(1, bound))
}

/// A text that is not after the bound passes the comparison with it.
proof fn texts_up_to_bound_pass(value: Value, bound: Seq<u8>)
    requires
        is_up_to(bound)(value),
    ensures
        compare(value, CompareType::LessEqual, Value::Text(bound)) == Value::Boolean(true),
{
    let bytes = value->Text_0;
    if bytes != bound {
        different_bytes_are_in_one_order(bytes, bound);
    }
}

/// A text that passes the comparison with the bound is not after it.
proof fn passing_texts_are_up_to_bound(value: Value, bound: Seq<u8>)
    requires
        is_text_or_null()(value),
        compare(value, CompareType::LessEqual, Value::Text(bound)) == Value::Boolean(true),
    ensures
        is_up_to(bound)(value),
{
    let bytes = value->Text_0;
    if bytes == bound {
        bytes_are_not_before_themselves(bound);
    } else {
        different_bytes_are_in_one_order(bytes, bound);
    }
}

/// The first items are all items but for some with an id that is not up to the bound.
pub proof fn first_items_have_all_but(items: Rows, bound: Seq<u8>)
    ensures
        has_all_but(
            first_items(items, bound),
            items,
            is_lost_at(1, is_up_to(bound)),
        ),
{
    let kept = first_items(items, bound);
    let is_lost = is_lost_at(1, is_up_to(bound));
    assert forall|row: Row| #![trigger items.count(row)] #![trigger is_lost(row)]
        items.count(row) > kept.count(row) implies is_lost(row) by {
        if is_up_to(bound)(row[1]) {
            texts_up_to_bound_pass(row[1], bound);
            reveal_with_fuel(evaluate, 2);
            assert(evaluate(is_within(1, bound)[0], row) == Value::Boolean(true));
            assert(passes_all(is_within(1, bound), row));
        }
    }
}

/// The ids of the first items are not after the bound.
pub proof fn first_items_are_up_to_bound(items: Rows, bound: Seq<u8>)
    requires
        all_have(items, 1, is_text_or_null()),
    ensures
        all_have(first_items(items, bound), 1, is_up_to(bound)),
{
    assert forall|row: Row| #[trigger]
        first_items(items, bound).count(row) > 0 implies 0 <= 1 < row.len() && is_up_to(
        bound,
    )(row[1]) by {
        assert(items.count(row) > 0);
        assert(passes_all(is_within(1, bound), row));
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(is_within(1, bound)[0], row) == Value::Boolean(true));
        passing_texts_are_up_to_bound(row[1], bound);
    }
}

} // verus!
