//! A join with conditions that are no comparison of equal columns: the join on the equal
//! columns keeps all columns of both rows, a filter checks the other conditions, and a
//! projection picks the columns of the plan. The three steps return the rows of the plan's
//! join on all the conditions.

use super::join_then_filter::{join_then_filter_is_one_join, rows_of_two_steps};
use super::kit_join_order::select_row;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// All `width` columns of a row, in their order.
pub open spec fn all_columns(width: nat) -> Seq<Expression> {
    Seq::new(width, |i: int| Expression::Column(i))
}

/// A row passes all of two lists of conditions if it passes each list.
pub proof fn both_lists_are_passed(
    conditions: Seq<Expression>,
    others: Seq<Expression>,
    row: Row,
)
    ensures
        passes_all(conditions + others, row) == (passes_all(conditions, row) && passes_all(
            others,
            row,
        )),
{
    let all = conditions + others;
    if passes_all(all, row) {
        assert forall|i: int| 0 <= i < conditions.len() implies #[trigger] evaluate(
            conditions[i],
            row,
        ) == Value::Boolean(true) by {
            assert(all[i] == conditions[i]);
        }
        assert forall|i: int| 0 <= i < others.len() implies #[trigger] evaluate(others[i], row)
            == Value::Boolean(true) by {
            assert(all[conditions.len() + i] == others[i]);
        }
    }
    if passes_all(conditions, row) && passes_all(others, row) {
        assert forall|i: int| 0 <= i < all.len() implies #[trigger] evaluate(all[i], row)
            == Value::Boolean(true) by {
            if i < conditions.len() {
                assert(all[i] == conditions[i]);
            } else {
                assert(all[i] == others[i - conditions.len()]);
            }
        }
    }
}

/// A join on `join_conditions` that keeps all `width` columns of a pair, then a filter on
/// `other_conditions` and a projection to `outputs`, return the rows of the join on all the
/// conditions with these outputs.
pub proof fn other_conditions_can_be_checked_later(
    first: Rows,
    second: Rows,
    width: nat,
    join_conditions: Seq<Expression>,
    other_conditions: Seq<Expression>,
    outputs: Seq<Expression>,
)
    requires
        forall|row: Row, other: Row|
            #![trigger first.count(row), second.count(other)]
            first.count(row) > 0 && second.count(other) > 0 ==> row.len() + other.len() == width,
    ensures
        project(
            filter(
                project(filter(product(first, second), join_conditions), all_columns(width)),
                other_conditions,
            ),
            outputs,
        ) == project(filter(product(first, second), join_conditions + other_conditions), outputs),
{
    let conditions = join_conditions + other_conditions;
    assert forall|row: Row, other: Row|
        #![trigger first.count(row), second.count(other)]
        first.count(row) > 0 && second.count(other) > 0 implies rows_of_two_steps(
        join_conditions,
        all_columns(width),
        other_conditions,
        outputs,
        row + other,
    ) == select_row(conditions, outputs, row + other) by {
        let pair = row + other;
        assert(evaluate_each(all_columns(width), pair) =~= pair);
        both_lists_are_passed(join_conditions, other_conditions, pair);
    }
    join_then_filter_is_one_join(
        first,
        second,
        (join_conditions, all_columns(width)),
        (other_conditions, outputs),
        (conditions, outputs),
    );
}

} // verus!
