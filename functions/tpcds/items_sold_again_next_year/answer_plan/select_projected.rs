//! A filter with a projection after it, over rows that were projected first: it returns the
//! rows of one filter with a projection, if both return the same for every row.
//!
//! A plan uses this where an expression of a filter is calculated by a step of its own, like
//! the call of a function: the step adds the value as a column, the filter reads the column,
//! and the projection leaves the column out again.

use super::join_then_filter::{rows_are_selected_one_by_one, selection_of};
use super::kit_join_order::{for_each_row_of_created, for_each_row_of_one, select_row};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// A projection to `expressions`, and then a filter and a projection, return the rows of the
/// filter on `conditions` with the projection to `outputs`, if both return the same for every
/// row of the input.
pub proof fn selection_reads_projection(
    input: Rows,
    expressions: Seq<Expression>,
    (projected_conditions, projected_outputs): (Seq<Expression>, Seq<Expression>),
    (conditions, outputs): (Seq<Expression>, Seq<Expression>),
)
    requires
        forall|row: Row|
            #![trigger input.count(row)]
            input.count(row) > 0 ==> select_row(
                projected_conditions,
                projected_outputs,
                evaluate_each(expressions, row),
            ) == select_row(conditions, outputs, row),
    ensures
        project(
            filter(project(input, expressions), projected_conditions),
            projected_outputs,
        ) == project(filter(input, conditions), outputs),
{
    let no_conditions = Seq::<Expression>::empty();
    let create = selection_of(no_conditions, expressions);
    let select = selection_of(projected_conditions, projected_outputs);
    let both = selection_of(conditions, outputs);
    assert(filter(input, no_conditions) =~= input);
    rows_are_selected_one_by_one(input, no_conditions, expressions);
    rows_are_selected_one_by_one(
        project(input, expressions),
        projected_conditions,
        projected_outputs,
    );
    rows_are_selected_one_by_one(input, conditions, outputs);
    assert forall|row: Row| input.count(row) > 0 implies #[trigger] both(row) == for_each_row(
        create(row),
        select,
    ) by {
        assert(create(row) == Multiset::singleton(evaluate_each(expressions, row)));
        for_each_row_of_one(evaluate_each(expressions, row), select);
    }
    for_each_row_of_created(input, create, select, both);
}

} // verus!
