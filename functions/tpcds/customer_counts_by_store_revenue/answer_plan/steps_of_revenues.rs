//! The step of each revenue is computed in two parts: the revenue divided by the size of a
//! step and rounded, which is a float, and then the whole number that the float is.
//! `steps_are_of_plan` says that these are the steps of the plan.

use super::cast_to_whole_number::whole_part_of_column;
use super::kit_join_order::projected_rows_have_all_columns;
use super::plan_parts::{first_column, revenue_in_steps, revenue_only, step_of_revenue};
use super::unread_columns::rows_can_be_projected_at_once;
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// The whole numbers of the revenues in steps are the steps that the plan computes at once,
/// between two projections that keep the only column.
pub proof fn steps_are_of_plan(revenues: Rows, step_size: Value)
    ensures
        project(
            project(project(revenues, revenue_only()), seq![revenue_in_steps(step_size)]),
            whole_part_of_column(0),
        ) == project(
            project(
                project(project(revenues, revenue_only()), first_column()),
                seq![step_of_revenue(step_size)],
            ),
            first_column(),
        ),
{
    let only_revenues = project(revenues, revenue_only());
    let in_steps = seq![revenue_in_steps(step_size)];
    let steps = seq![step_of_revenue(step_size)];
    projected_rows_have_all_columns(revenues, revenue_only());
    assert forall|row: Row| #[trigger] only_revenues.count(row) > 0 implies evaluate_each(
        whole_part_of_column(0),
        evaluate_each(in_steps, row),
    ) == evaluate_each(steps, row) by {
        reveal_with_fuel(evaluate, 2);
        assert(evaluate_each(whole_part_of_column(0), evaluate_each(in_steps, row))
            =~= evaluate_each(steps, row));
    }
    rows_can_be_projected_at_once(only_revenues, in_steps, whole_part_of_column(0), steps);
    assert forall|row: Row| #[trigger] only_revenues.count(row) > 0 implies evaluate_each(
        steps,
        evaluate_each(first_column(), row),
    ) == evaluate_each(steps, row) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_each(first_column(), row) =~= row);
    }
    rows_can_be_projected_at_once(only_revenues, first_column(), steps, steps);
    assert forall|row: Row| #[trigger] only_revenues.count(row) > 0 implies evaluate_each(
        first_column(),
        evaluate_each(steps, row),
    ) == evaluate_each(steps, row) by {
        reveal_with_fuel(evaluate, 1);
        assert(evaluate_each(first_column(), evaluate_each(steps, row)) =~= evaluate_each(
            steps,
            row,
        ));
    }
    rows_can_be_projected_at_once(only_revenues, steps, first_column(), steps);
}

} // verus!
