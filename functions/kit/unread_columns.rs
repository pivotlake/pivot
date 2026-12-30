//! Steps of a plan that can be made with fewer columns, because what comes after them does not
//! read the others:
//!
//! - `rows_can_be_projected_at_once`: two projections in a row are one,
//! - `marked_rows_can_be_projected`: a projection of a mark join is a projection of its input,
//!   if it has the same values without the mark,
//! - `join_can_read_projected_rows`: a join can read a projection of its second input, if every
//!   pair of rows makes the same row with it.

use super::kit_join_order::{
    for_each_row_creates_the_same, match_of, matches_of, rows_are_joined_one_by_one, select_row,
};
use sql_semantics::facts::properties::{for_each_row_adds_a_row, project_adds_a_row};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::{find_mark, mark_join, product};
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Two projections in a row are one, if `both` has on every row the values that `second` has
/// on the values of `first`.
pub proof fn rows_can_be_projected_at_once(
    rows: Rows,
    first: Seq<Expression>,
    second: Seq<Expression>,
    both: Seq<Expression>,
)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> evaluate_each(second, evaluate_each(first, row))
                == evaluate_each(both, row),
    ensures
        project(project(rows, first), second) == project(rows, both),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies evaluate_each(
            second,
            evaluate_each(first, other),
        ) == evaluate_each(both, other) by {
            assert(rows.count(other) > 0);
        }
        rows_can_be_projected_at_once(rest, first, second, both);
        project_adds_a_row(project(rest, first), second, evaluate_each(first, row));
    }
}

/// The projection of a mark join is a projection of its input, if `unmarked` has on every row
/// the values that `expressions` has on the row with its mark.
pub proof fn marked_rows_can_be_projected(
    rows: Rows,
    others: Rows,
    is_same: Expression,
    expressions: Seq<Expression>,
    unmarked: Seq<Expression>,
)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> evaluate_each(
                expressions,
                row.push(find_mark(row, others, is_same)),
            ) == evaluate_each(unmarked, row),
    ensures
        project(mark_join(rows, others, is_same), expressions) == project(rows, unmarked),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies evaluate_each(
            expressions,
            other.push(find_mark(other, others, is_same)),
        ) == evaluate_each(unmarked, other) by {
            assert(rows.count(other) > 0);
        }
        marked_rows_can_be_projected(rest, others, is_same, expressions, unmarked);
        let marked = row.push(find_mark(row, others, is_same));
        assert(mark_join(rows, others, is_same) =~= mark_join(rest, others, is_same).add(
            Multiset::singleton(marked),
        ));
        assert(mark_join(rows, others, is_same) =~= mark_join(rest, others, is_same).insert(marked));
        project_adds_a_row(mark_join(rest, others, is_same), expressions, marked);
    }
}

/// Creating rows for each row of a projection creates, for each row of the input, the rows of
/// its values: `create_of_row` is what `create` returns for the values of a row.
proof fn rows_are_created_for_projected(
    input: Rows,
    expressions: Seq<Expression>,
    create: spec_fn(Row) -> Rows,
    create_of_row: spec_fn(Row) -> Rows,
)
    requires
        forall|row: Row| #[trigger]
            input.count(row) > 0 ==> create_of_row(row) == create(evaluate_each(expressions, row)),
    ensures
        for_each_row(project(input, expressions), create) == for_each_row(input, create_of_row),
    decreases input.len(),
{
    if input.len() > 0 {
        let row = input.choose();
        let rest = input.remove(row);
        assert(input.count(row) > 0);
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies create_of_row(other)
            == create(evaluate_each(expressions, other)) by {
            assert(input.count(other) > 0);
        }
        rows_are_created_for_projected(rest, expressions, create, create_of_row);
        for_each_row_adds_a_row(project(rest, expressions), create, evaluate_each(expressions, row));
    }
}

/// A join can read a projection of its second input, if every row of the first input makes
/// with the values of `expressions` on a row of the second, under `conditions_on_read` and
/// `outputs_of_read`, what it makes with the row itself.
pub proof fn join_can_read_projected_rows(
    input: Rows,
    others: Rows,
    (conditions, outputs): (Seq<Expression>, Seq<Expression>),
    expressions: Seq<Expression>,
    (conditions_on_read, outputs_of_read): (Seq<Expression>, Seq<Expression>),
)
    requires
        forall|row: Row, other: Row|
            #![trigger input.count(row), others.count(other)]
            input.count(row) > 0 && others.count(other) > 0 ==> select_row(
                conditions,
                outputs,
                row + other,
            ) == select_row(
                conditions_on_read,
                outputs_of_read,
                row + evaluate_each(expressions, other),
            ),
    ensures
        project(filter(product(input, others), conditions), outputs) == project(
            filter(product(input, project(others, expressions)), conditions_on_read),
            outputs_of_read,
        ),
{
    let read = project(others, expressions);
    rows_are_joined_one_by_one(input, others, conditions, outputs);
    rows_are_joined_one_by_one(input, read, conditions_on_read, outputs_of_read);
    let create = matches_of(others, conditions, outputs);
    let create_of_read = matches_of(read, conditions_on_read, outputs_of_read);
    assert forall|row: Row| input.count(row) > 0 implies #[trigger] create(row) == create_of_read(
        row,
    ) by {
        let of_other = match_of(conditions, outputs, row);
        let of_read = match_of(conditions_on_read, outputs_of_read, row);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies of_other(other)
            == of_read(evaluate_each(expressions, other)) by {
            assert(input.count(row) > 0 && others.count(other) > 0);
        }
        rows_are_created_for_projected(others, expressions, of_read, of_other);
    }
    for_each_row_creates_the_same(input, create, create_of_read);
}

} // verus!
