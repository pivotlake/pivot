//! Rows that are lost by what they have in one column.
//!
//! A scan that is given the rows of a small table as keys leaves out the rows of the other
//! keys. Where the plan does not drop those rows at its next join, but at a filter many steps
//! later, each step between has to say which of its rows are made of a lost row:
//! `has_lost_value_in(column, is_lost_value)` says it by the value in one column, and
//!
//! - `join_copies_lost_column` is the step for a join that copies the column,
//! - `groups_of_lost_values_are_dropped` is the end, for a plan that groups by the column and
//!   then has a filter that no group of a lost value passes.

use super::group_lost_rows::{loses_only_lost_groups, selection_drops_lost_groups};
use super::kit_lost_rows::has_all_but;
use super::lost_rows_of_both::join_has_all_but;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, evaluate_group_key};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// True for the rows that have in `column` a value for which `is_lost_value` is true.
pub open spec fn has_lost_value_in(column: int, is_lost_value: spec_fn(Value) -> bool) -> spec_fn(
    Row,
) -> bool {
    |row: Row| 0 <= column < row.len() && is_lost_value(row[column])
}

/// The rows of a join whose first input has lost rows, by the value in `column`: all of the
/// plan's, but for rows with such a value in the column `place`, which the join copies it to.
pub proof fn join_copies_lost_column(
    kept: Rows,
    all: Rows,
    others: Rows,
    (conditions, outputs): (Seq<Expression>, Seq<Expression>),
    is_lost_value: spec_fn(Value) -> bool,
    column: int,
    place: int,
)
    requires
        has_all_but(kept, all, has_lost_value_in(column, is_lost_value)),
        0 <= place < outputs.len(),
        outputs[place] == Expression::Column(column),
    ensures
        has_all_but(
            project(filter(product(kept, others), conditions), outputs),
            project(filter(product(all, others), conditions), outputs),
            has_lost_value_in(place, is_lost_value),
        ),
{
    let is_lost = has_lost_value_in(column, is_lost_value);
    let is_lost_after = has_lost_value_in(place, is_lost_value);
    assert forall|row: Row, other: Row|
        #![trigger all.count(row), others.count(other)]
        all.count(row) > 0 && is_lost(row) && others.count(other) > 0 && passes_all(
            conditions,
            row + other,
        ) implies is_lost_after(evaluate_each(outputs, row + other)) by {
        let joined = evaluate_each(outputs, row + other);
        assert(joined[place] == evaluate(outputs[place], row + other));
        assert((row + other)[column] == row[column]);
    }
    join_has_all_but(kept, all, others, conditions, outputs, is_lost, is_lost_after);
}

/// An aggregate that groups by the column of the lost values, at `key` of its groups, and then
/// a projection, a filter and a projection: they return the rows of the plan, although the
/// aggregate ran without the lost rows, if no group of a lost value passes the filter.
pub proof fn groups_of_lost_values_are_dropped(
    kept: Rows,
    all: Rows,
    (groups, functions): (Seq<Expression>, Seq<AggregateFunction>),
    is_lost_value: spec_fn(Value) -> bool,
    (column, key): (int, int),
    columns: Seq<Expression>,
    (conditions, outputs): (Seq<Expression>, Seq<Expression>),
)
    requires
        has_all_but(kept, all, has_lost_value_in(column, is_lost_value)),
        0 <= key < groups.len(),
        groups[key] == Expression::Column(column),
        forall|row: Row| #[trigger]
            passes_all(conditions, evaluate_each(columns, row)) ==> !has_lost_value_in(
                key,
                is_lost_value,
            )(row),
    ensures
        project(
            filter(project(aggregate(kept, groups, functions), columns), conditions),
            outputs,
        ) == project(
            filter(project(aggregate(all, groups, functions), columns), conditions),
            outputs,
        ),
{
    let is_lost = has_lost_value_in(column, is_lost_value);
    let is_lost_group = has_lost_value_in(key, is_lost_value);
    assert forall|row: Row, values: Row| all.count(row) > 0 && is_lost(row) implies #[trigger]
        is_lost_group(evaluate_group_key(groups, row) + values) by {
        let group_key = evaluate_group_key(groups, row);
        assert(group_key[key] == evaluate(groups[key], row));
        assert((group_key + values)[key] == group_key[key]);
    }
    assert(loses_only_lost_groups(all, groups, is_lost, is_lost_group));
    selection_drops_lost_groups(
        kept,
        all,
        (groups, functions),
        is_lost,
        is_lost_group,
        columns,
        (conditions, outputs),
    );
}

} // verus!
