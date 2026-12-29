//! A join in two steps: a join on some of the conditions, and then a filter on the rest and a
//! projection. The two steps return the rows of the one join of a plan if, for every row of
//! each input, both make the same row or none.
//!
//! A plan uses this where pivot runs a join on two whole numbers much faster than one on three
//! columns: it joins on two of them, and compares the third pair in the filter.

use super::kit_join_order::{
    for_each_row_of_created, for_each_row_of_one, match_of, matches_of, nothing_is_created,
    project_both, rows_are_joined_one_by_one, select_row,
};
use sql_semantics::facts::properties::{for_each_row_adds_a_row, project_adds_a_row};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, passes_all, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// What a filter and a projection after it return for one row.
pub open spec fn selection_of(conditions: Seq<Expression>, outputs: Seq<Expression>) -> spec_fn(
    Row,
) -> Rows {
    |row: Row| select_row(conditions, outputs, row)
}

/// A filter and a projection after it return, for each row of the input, what they return for
/// the row.
pub proof fn rows_are_selected_one_by_one(
    input: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
)
    ensures
        project(filter(input, conditions), outputs) == for_each_row(
            input,
            selection_of(conditions, outputs),
        ),
    decreases input.len(),
{
    let nothing = Multiset::<Row>::empty();
    let create = selection_of(conditions, outputs);
    if input.len() == 0 {
        assert(filter(input, conditions) =~= nothing);
    } else {
        let row = input.choose();
        let rest = input.remove(row);
        rows_are_selected_one_by_one(rest, conditions, outputs);
        let kept = if passes_all(conditions, row) {
            Multiset::singleton(row)
        } else {
            nothing
        };
        assert(input =~= rest.insert(row));
        assert(filter(rest.insert(row), conditions) =~= filter(rest, conditions).add(kept));
        project_both(filter(rest, conditions), kept, outputs);
        for_each_row_adds_a_row(rest, create, row);
        if passes_all(conditions, row) {
            project_adds_a_row(nothing, outputs, row);
            assert(nothing.insert(row) =~= kept);
            assert(project(nothing, outputs).insert(evaluate_each(outputs, row)) =~= select_row(
                conditions,
                outputs,
                row,
            ));
        }
        assert(project(kept, outputs) == create(row));
    }
}

/// What the two steps return for a row of each input: the join on `join_conditions` makes a
/// row of `join_outputs`, and the filter keeps it if it passes `filter_conditions`.
pub open spec fn rows_of_two_steps(
    join_conditions: Seq<Expression>,
    join_outputs: Seq<Expression>,
    filter_conditions: Seq<Expression>,
    filter_outputs: Seq<Expression>,
    pair: Row,
) -> Rows {
    if passes_all(join_conditions, pair) {
        select_row(filter_conditions, filter_outputs, evaluate_each(join_outputs, pair))
    } else {
        Multiset::empty()
    }
}

/// A join on `join_conditions`, and then a filter and a projection, return the rows of the
/// join on `conditions`, if both return the same for every row of each input.
pub proof fn join_then_filter_is_one_join(
    first: Rows,
    second: Rows,
    (join_conditions, join_outputs): (Seq<Expression>, Seq<Expression>),
    (filter_conditions, filter_outputs): (Seq<Expression>, Seq<Expression>),
    (conditions, outputs): (Seq<Expression>, Seq<Expression>),
)
    requires
        forall|row: Row, other: Row|
            #![trigger first.count(row), second.count(other)]
            first.count(row) > 0 && second.count(other) > 0 ==> rows_of_two_steps(
                join_conditions,
                join_outputs,
                filter_conditions,
                filter_outputs,
                row + other,
            ) == select_row(conditions, outputs, row + other),
    ensures
        project(
            filter(
                project(filter(product(first, second), join_conditions), join_outputs),
                filter_conditions,
            ),
            filter_outputs,
        ) == project(filter(product(first, second), conditions), outputs),
{
    let nothing = Multiset::<Row>::empty();
    let joined = project(filter(product(first, second), join_conditions), join_outputs);
    let select = selection_of(filter_conditions, filter_outputs);
    let join_some = matches_of(second, join_conditions, join_outputs);
    let join_all = matches_of(second, conditions, outputs);
    rows_are_selected_one_by_one(joined, filter_conditions, filter_outputs);
    rows_are_joined_one_by_one(first, second, join_conditions, join_outputs);
    rows_are_joined_one_by_one(first, second, conditions, outputs);
    assert forall|row: Row| first.count(row) > 0 implies #[trigger] join_all(row) == for_each_row(
        join_some(row),
        select,
    ) by {
        let match_some = match_of(join_conditions, join_outputs, row);
        let match_all = match_of(conditions, outputs, row);
        assert forall|other: Row| second.count(other) > 0 implies #[trigger] match_all(other)
            == for_each_row(match_some(other), select) by {
            let pair = row + other;
            assert(first.count(row) > 0 && second.count(other) > 0);
            if passes_all(join_conditions, pair) {
                for_each_row_of_one(evaluate_each(join_outputs, pair), select);
            } else {
                assert(match_some(other) =~= nothing);
                nothing_is_created(nothing, select);
            }
        }
        for_each_row_of_created(second, match_some, select, match_all);
    }
    for_each_row_of_created(first, join_some, select, join_all);
}

} // verus!
