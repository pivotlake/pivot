//! The rows whose id is not after a bound, which a plan is first run for: a query that returns
//! the first rows by their id does not need the later ids if these have enough rows. The id is a
//! text.

use super::column_values::all_have;
use super::fallback_gate::{count_of, count_rows, gate_for, one_gate_is_open, open_gate};
use super::kit_expression::{column, compare as compare_columns, expression_views, text};
use super::kit_filter::keep_rows;
use super::kit_lost_rows::has_all_but;
use super::kit_rows::sends_exactly;
use super::lost_by_column::is_lost_at;
use dispatch::RecordBatchOperatorSpec;
use planner::types::Type;
use sql_semantics::facts::sorted_rows::{
    bytes_are_not_before_themselves, different_bytes_are_in_one_order,
};
use sql_semantics::pipeline::chain::Chain;
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::operator::{filter, passes_all};
use sql_semantics::sql::value::{Row, Rows, Value, are_bytes_before};
use vstd::multiset::Multiset;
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
            left: Box::new(Expression::Column(column)),
            compare_type: CompareType::LessEqual,
            right: Box::new(Expression::Constant(Value::Text(bound))),
        },
    ]
}

/// The rows whose id, which is in `column`, is not after `bound`.
pub open spec fn rows_up_to(rows: Rows, column: int, bound: Seq<u8>) -> Rows {
    filter(rows, is_within(column, bound))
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

/// The rows up to the bound are all rows but for some with an id that is not up to the bound.
pub proof fn rows_up_to_have_all_but(rows: Rows, column: int, bound: Seq<u8>)
    ensures
        has_all_but(rows_up_to(rows, column, bound), rows, is_lost_at(column, is_up_to(bound))),
{
    let kept = rows_up_to(rows, column, bound);
    let is_lost = is_lost_at(column, is_up_to(bound));
    assert forall|row: Row| #![trigger rows.count(row)] #![trigger is_lost(row)]
        rows.count(row) > kept.count(row) implies is_lost(row) by {
        if is_up_to(bound)(row[column]) {
            texts_up_to_bound_pass(row[column], bound);
            reveal_with_fuel(evaluate, 2);
            assert(evaluate(is_within(column, bound)[0], row) == Value::Boolean(true));
            assert(passes_all(is_within(column, bound), row));
        }
    }
}

/// The ids of the rows up to the bound are not after it.
pub proof fn ids_are_up_to_bound(rows: Rows, column: int, bound: Seq<u8>)
    requires
        all_have(rows, column, is_text_or_null()),
    ensures
        all_have(rows_up_to(rows, column, bound), column, is_up_to(bound)),
{
    assert forall|row: Row| #[trigger]
        rows_up_to(rows, column, bound).count(row) > 0 implies 0 <= column < row.len() && is_up_to(
        bound,
    )(row[column]) by {
        assert(rows.count(row) > 0);
        assert(passes_all(is_within(column, bound), row));
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(is_within(column, bound)[0], row) == Value::Boolean(true));
        passing_texts_are_up_to_bound(row[column], bound);
    }
}

/// A gate for the rows that `found` has up to the bound, by the id in its first column: the gate
/// with `is_enough` is open if there are at least `least`, and the other gate if there are fewer.
pub open spec fn gate_up_to(found: Rows, bound: Seq<u8>, least: int, is_enough: bool) -> Rows {
    gate_for(rows_up_to(found, 0, bound), least, is_enough)
}

/// One of the two gates is open, and the other one has no row.
pub proof fn one_gate_up_to_is_open(found: Rows, bound: Seq<u8>, least: int, is_enough: bool)
    ensures
        gate_up_to(found, bound, least, is_enough) == if is_enough == (rows_up_to(
            found,
            0,
            bound,
        ).len() >= least) {
            open_gate()
        } else {
            Multiset::empty()
        },
{
    one_gate_is_open(rows_up_to(found, 0, bound), least, is_enough);
}

/// How many of the rows that `found` sends have an id up to `bound`, as one row.
pub fn count_rows_up_to(
    found: RecordBatchOperatorSpec,
    bound: Vec<u8>,
    types: &Vec<Type>,
    Ghost(rows): Ghost<Rows>,
) -> (counted: RecordBatchOperatorSpec)
    requires
        sends_exactly(found, rows, types@),
    ensures
        counted.worker_count() == found.worker_count(),
        sends_exactly(counted, count_of(rows_up_to(rows, 0, bound@)), seq![Type::Int64]),
{
    let conditions = vec![compare_columns(column(0), CompareType::LessEqual, text(bound))];
    assert(expression_views(conditions@) =~= is_within(0, bound@));
    let up_to_bound = keep_rows(found, conditions, types);
    count_rows(up_to_bound, types, Ghost(rows_up_to(rows, 0, bound@)))
}

} // verus!
