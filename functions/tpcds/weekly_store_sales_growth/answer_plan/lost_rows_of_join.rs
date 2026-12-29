//! A join of which one input has lost rows, for inputs whose rows are known exactly.
//!
//! `has_all_but(kept, all, is_lost)` says that `kept` has the rows of `all` but for some that
//! count as lost:
//!
//! - `join_has_all_but` and `join_with_lost_has_all_but` are for a join with lost rows in its
//!   first or its second input. They ask that a row which the join makes of a lost row counts
//!   as lost after it,
//! - `find_pair_of_joined_row` returns the two rows that a row of a join is made of.

use super::kit_join_order::{
    for_each_row_of_both, match_of, matches_of, rows_are_joined_one_by_one,
};
use super::kit_join_sides::for_each_row_creates_both;
use super::kit_lost_rows::has_all_but;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, passes_all, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The rows that are missing.
proof fn find_lost_rows(kept: Rows, all: Rows, is_lost: spec_fn(Row) -> bool) -> (lost: Rows)
    requires
        has_all_but(kept, all, is_lost),
    ensures
        all == kept.add(lost),
        forall|row: Row| lost.count(row) > 0 ==> is_lost(row),
{
    let lost = all.sub(kept);
    assert(all =~= kept.add(lost));
    assert forall|row: Row| lost.count(row) > 0 implies is_lost(row) by {
        assert(all.count(row) > kept.count(row));
    }
    lost
}

/// Rows that are some others and more rows, all of which count as lost, have all but lost rows.
proof fn rows_without_lost_have_all_but(
    kept: Rows,
    lost: Rows,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
)
    requires
        all == kept.add(lost),
        forall|row: Row| lost.count(row) > 0 ==> is_lost(row),
    ensures
        has_all_but(kept, all, is_lost),
{
    assert forall|row: Row| all.count(row) > kept.count(row) implies is_lost(row) by {
        assert(lost.count(row) > 0);
    }
}

/// A row that was created for the rows of an input was created for one of them.
proof fn find_source_of_created(input: Rows, create: spec_fn(Row) -> Rows, created: Row) -> (source:
    Row)
    requires
        for_each_row(input, create).count(created) > 0,
    ensures
        input.count(source) > 0,
        create(source).count(created) > 0,
    decreases input.len(),
{
    let row = input.choose();
    let rest = input.remove(row);
    if create(row).count(created) > 0 {
        assert(input.count(row) > 0);
        row
    } else {
        let source = find_source_of_created(rest, create, created);
        assert(input.count(source) > 0);
        source
    }
}

/// The two rows that a row of a join is made of.
pub proof fn find_pair_of_joined_row(
    rows: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    joined: Row,
) -> (pair: (Row, Row))
    requires
        project(filter(product(rows, others), conditions), outputs).count(joined) > 0,
    ensures
        rows.count(pair.0) > 0,
        others.count(pair.1) > 0,
        passes_all(conditions, pair.0 + pair.1),
        evaluate_each(outputs, pair.0 + pair.1) == joined,
{
    rows_are_joined_one_by_one(rows, others, conditions, outputs);
    let row = find_source_of_created(rows, matches_of(others, conditions, outputs), joined);
    let other = find_source_of_created(others, match_of(conditions, outputs, row), joined);
    (row, other)
}

/// The rows of a join whose first input has lost rows: all of the plan's, but for rows made of
/// a lost row. `is_lost_after` has to be true for the row that the join makes of a lost row of
/// `all` and a row of `others`.
pub proof fn join_has_all_but(
    kept: Rows,
    all: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        forall|row: Row, other: Row|
            #![trigger all.count(row), others.count(other)]
            all.count(row) > 0 && is_lost(row) && others.count(other) > 0 && passes_all(
                conditions,
                row + other,
            ) ==> is_lost_after(evaluate_each(outputs, row + other)),
    ensures
        has_all_but(
            project(filter(product(kept, others), conditions), outputs),
            project(filter(product(all, others), conditions), outputs),
            is_lost_after,
        ),
{
    let lost = find_lost_rows(kept, all, is_lost);
    let create = matches_of(others, conditions, outputs);
    rows_are_joined_one_by_one(kept, others, conditions, outputs);
    rows_are_joined_one_by_one(all, others, conditions, outputs);
    for_each_row_of_both(kept, lost, create);
    let lost_after = for_each_row(lost, create);
    assert forall|created: Row| lost_after.count(created) > 0 implies is_lost_after(created) by {
        let row = find_source_of_created(lost, create, created);
        let other = find_source_of_created(others, match_of(conditions, outputs, row), created);
        assert(all.count(row) > 0 && is_lost(row) && others.count(other) > 0);
    }
    rows_without_lost_have_all_but(
        for_each_row(kept, create),
        lost_after,
        for_each_row(all, create),
        is_lost_after,
    );
}

/// The same for a join whose second input has lost rows.
pub proof fn join_with_lost_has_all_but(
    others: Rows,
    kept: Rows,
    all: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        forall|other: Row, row: Row|
            #![trigger others.count(other), all.count(row)]
            all.count(row) > 0 && is_lost(row) && others.count(other) > 0 && passes_all(
                conditions,
                other + row,
            ) ==> is_lost_after(evaluate_each(outputs, other + row)),
    ensures
        has_all_but(
            project(filter(product(others, kept), conditions), outputs),
            project(filter(product(others, all), conditions), outputs),
            is_lost_after,
        ),
{
    let lost = find_lost_rows(kept, all, is_lost);
    let create_all = matches_of(all, conditions, outputs);
    let create_kept = matches_of(kept, conditions, outputs);
    let create_lost = matches_of(lost, conditions, outputs);
    rows_are_joined_one_by_one(others, kept, conditions, outputs);
    rows_are_joined_one_by_one(others, all, conditions, outputs);
    assert forall|other: Row| others.count(other) > 0 implies #[trigger] create_all(other)
        == create_kept(other).add(create_lost(other)) by {
        for_each_row_of_both(kept, lost, match_of(conditions, outputs, other));
    }
    for_each_row_creates_both(others, create_all, create_kept, create_lost);
    let lost_after = for_each_row(others, create_lost);
    assert forall|created: Row| lost_after.count(created) > 0 implies is_lost_after(created) by {
        let other = find_source_of_created(others, create_lost, created);
        let row = find_source_of_created(lost, match_of(conditions, outputs, other), created);
        assert(all.count(row) > 0 && is_lost(row) && others.count(other) > 0);
    }
    rows_without_lost_have_all_but(
        for_each_row(others, create_kept),
        lost_after,
        for_each_row(others, create_all),
        is_lost_after,
    );
}

} // verus!
