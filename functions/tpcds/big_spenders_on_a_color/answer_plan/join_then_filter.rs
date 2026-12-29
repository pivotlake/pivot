//! A join with a condition that a join on equal columns cannot check, like one that compares a
//! column with the result of a call: the plan's join returns the rows of a join on the other
//! conditions and a filter after it. What the filter reads can be computed for the rows of the
//! second input before the join, as more columns of them.
//!
//! `join_can_filter_later` asks for one thing: that for a row of each input, the plan's join
//! and the steps in its place make the same row or none. `row_is_selected_twice` says what the
//! steps make.

use super::kit_join_order::{
    match_of, matches_of, project_both, rows_are_joined_one_by_one, select_row,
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

/// What a join returns for `row` and the values of `computed` on one row of the other input.
pub open spec fn match_of_computed(
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    computed: Seq<Expression>,
    row: Row,
) -> spec_fn(Row) -> Rows {
    |other: Row| select_row(conditions, outputs, row + evaluate_each(computed, other))
}

/// Creating rows for the rows of a projection is creating, for each row of the input, the rows
/// for its values.
proof fn rows_are_created_for_projected(
    input: Rows,
    expressions: Seq<Expression>,
    create: spec_fn(Row) -> Rows,
    create_for_source: spec_fn(Row) -> Rows,
)
    requires
        forall|row: Row|
            input.count(row) > 0 ==> #[trigger] create_for_source(row) == create(
                evaluate_each(expressions, row),
            ),
    ensures
        for_each_row(project(input, expressions), create) == for_each_row(input, create_for_source),
    decreases input.len(),
{
    if input.len() > 0 {
        let row = input.choose();
        let rest = input.remove(row);
        assert forall|earlier: Row| rest.count(earlier) > 0 implies #[trigger] create_for_source(
            earlier,
        ) == create(evaluate_each(expressions, earlier)) by {
            assert(input.count(earlier) > 0);
        }
        rows_are_created_for_projected(rest, expressions, create, create_for_source);
        for_each_row_adds_a_row(project(rest, expressions), create, evaluate_each(expressions, row));
        assert(input.count(row) > 0);
    }
}

/// Filtering and projecting created rows is creating the filtered and projected rows.
proof fn created_rows_are_selected(
    input: Rows,
    create: spec_fn(Row) -> Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    create_selected: spec_fn(Row) -> Rows,
)
    requires
        forall|row: Row|
            input.count(row) > 0 ==> #[trigger] create_selected(row) == project(
                filter(create(row), conditions),
                outputs,
            ),
    ensures
        project(filter(for_each_row(input, create), conditions), outputs) == for_each_row(
            input,
            create_selected,
        ),
    decreases input.len(),
{
    if input.len() == 0 {
        assert(filter(for_each_row(input, create), conditions) =~= Multiset::<Row>::empty());
    } else {
        let row = input.choose();
        let rest = input.remove(row);
        assert forall|earlier: Row| rest.count(earlier) > 0 implies #[trigger] create_selected(
            earlier,
        ) == project(filter(create(earlier), conditions), outputs) by {
            assert(input.count(earlier) > 0);
        }
        created_rows_are_selected(rest, create, conditions, outputs, create_selected);
        let created = for_each_row(rest, create);
        assert(filter(created.add(create(row)), conditions) =~= filter(created, conditions).add(
            filter(create(row), conditions),
        ));
        project_both(filter(created, conditions), filter(create(row), conditions), outputs);
        assert(input.count(row) > 0);
    }
}

/// What a filter and a projection make of the row that a join returns for a pair: the values
/// of `later_outputs` on it if the pair passes the conditions of the join and its row those of
/// the filter, and no row otherwise.
pub proof fn row_is_selected_twice(
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    pair: Row,
    later_conditions: Seq<Expression>,
    later_outputs: Seq<Expression>,
)
    ensures
        project(filter(select_row(conditions, outputs, pair), later_conditions), later_outputs) == if {
            &&& passes_all(conditions, pair)
            &&& passes_all(later_conditions, evaluate_each(outputs, pair))
        } {
            Multiset::singleton(evaluate_each(later_outputs, evaluate_each(outputs, pair)))
        } else {
            Multiset::empty()
        },
{
    let nothing = Multiset::<Row>::empty();
    let joined = evaluate_each(outputs, pair);
    let kept = filter(select_row(conditions, outputs, pair), later_conditions);
    if passes_all(conditions, pair) && passes_all(later_conditions, joined) {
        assert(kept =~= nothing.insert(joined));
        project_adds_a_row(nothing, later_outputs, joined);
        assert(nothing.insert(evaluate_each(later_outputs, joined)) =~= Multiset::singleton(
            evaluate_each(later_outputs, joined),
        ));
    } else {
        assert(kept =~= nothing);
    }
}

/// A join returns the rows of another join with a filter and a projection after it, whose
/// second input has the values of `computed` on the rows of `others`, if for every pair of
/// rows both make the same row or none.
pub proof fn join_can_filter_later(
    rows: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    computed: Seq<Expression>,
    (join_conditions, join_outputs): (Seq<Expression>, Seq<Expression>),
    (later_conditions, later_outputs): (Seq<Expression>, Seq<Expression>),
)
    requires
        forall|row: Row, other: Row|
            #![trigger rows.count(row), others.count(other)]
            rows.count(row) > 0 && others.count(other) > 0 ==> select_row(
                conditions,
                outputs,
                row + other,
            ) == project(
                filter(
                    select_row(join_conditions, join_outputs, row + evaluate_each(computed, other)),
                    later_conditions,
                ),
                later_outputs,
            ),
    ensures
        project(filter(product(rows, others), conditions), outputs) == project(
            filter(
                project(
                    filter(product(rows, project(others, computed)), join_conditions),
                    join_outputs,
                ),
                later_conditions,
            ),
            later_outputs,
        ),
{
    let computed_rows = project(others, computed);
    let create = matches_of(computed_rows, join_conditions, join_outputs);
    let create_selected = matches_of(others, conditions, outputs);
    rows_are_joined_one_by_one(rows, others, conditions, outputs);
    rows_are_joined_one_by_one(rows, computed_rows, join_conditions, join_outputs);
    assert forall|row: Row| rows.count(row) > 0 implies #[trigger] create_selected(row) == project(
        filter(create(row), later_conditions),
        later_outputs,
    ) by {
        let of_computed = match_of_computed(join_conditions, join_outputs, computed, row);
        let of_plan = match_of(conditions, outputs, row);
        rows_are_created_for_projected(
            others,
            computed,
            match_of(join_conditions, join_outputs, row),
            of_computed,
        );
        assert forall|other: Row| others.count(other) > 0 implies #[trigger] of_plan(other)
            == project(filter(of_computed(other), later_conditions), later_outputs) by {
            assert(rows.count(row) > 0 && others.count(other) > 0);
        }
        created_rows_are_selected(others, of_computed, later_conditions, later_outputs, of_plan);
    }
    created_rows_are_selected(rows, create, later_conditions, later_outputs, create_selected);
}

} // verus!
