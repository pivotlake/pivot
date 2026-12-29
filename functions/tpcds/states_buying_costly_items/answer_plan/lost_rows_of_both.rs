//! Joins whose inputs have both lost rows, for inputs whose rows are known exactly.
//!
//! A scan that only sends the rows with a key of some chains sends the same rows every time, so
//! a plan on such scans can be compared with the plan on all rows as lists of rows, without a
//! word about chains: `has_all_but(kept, all, is_lost)` says that `kept` has the rows of `all`
//! but for some that count as lost. Each join is one lemma call:
//!
//! - `join_has_all_but` and `join_with_lost_has_all_but` are for a join with lost rows in its
//!   first or its second input,
//! - `join_of_both_lost_has_all_but` is for a join with lost rows in both. It asks that a row
//!   which the join makes of a pair with a lost row counts as lost after it,
//! - `rows_never_lost_are_all` ends it: after the join that no lost row passes, the rows are
//!   those of the plan,
//! - `find_pair_of_joined_row` returns the two rows that a row of a join is made of, for what
//!   a later join has to know about the rows that reach it.

use super::kit_join_order::{
    for_each_row_of_both, match_of, matches_of, rows_are_joined_one_by_one,
};
use super::kit_join_sides::for_each_row_creates_both;
use super::kit_lost_rows::{has_all_but, is_never_lost};
use super::page_select_for_plan::{has_key_of_no_row, rows_with_keys};
use sql_semantics::facts::properties::for_each_row_adds_a_row;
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

/// The rows of a scan that have a key of every chain are all rows but those without one, and
/// every row with its keys is among them.
pub proof fn rows_with_keys_have_all_but(
    all: Rows,
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
    filter_columns: Seq<usize>,
)
    ensures
        has_all_but(
            rows_with_keys(all, key_rows, key_columns, filter_columns),
            all,
            has_key_of_no_row(key_rows, key_columns, filter_columns),
        ),
        forall|row: Row|
            #![trigger all.count(row)]
            all.count(row) > 0 && !has_key_of_no_row(key_rows, key_columns, filter_columns)(row)
                ==> rows_with_keys(all, key_rows, key_columns, filter_columns).count(row) > 0,
{
}

/// Rows of which none counts as lost are all rows.
pub proof fn rows_never_lost_are_all(kept: Rows, all: Rows)
    requires
        has_all_but(kept, all, is_never_lost()),
    ensures
        kept == all,
{
    assert forall|row: Row| kept.count(row) == all.count(row) by {
        if all.count(row) > kept.count(row) {
            assert(is_never_lost()(row));
        }
    }
    assert(kept =~= all);
}

/// Rows that are lost in two steps are lost.
pub proof fn rows_are_lost_in_two_steps(
    kept: Rows,
    between: Rows,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, between, is_lost),
        has_all_but(between, all, is_lost),
    ensures
        has_all_but(kept, all, is_lost),
{
    assert forall|row: Row| all.count(row) > kept.count(row) implies is_lost(row) by {
        if all.count(row) > between.count(row) {
        } else {
            assert(between.count(row) > kept.count(row));
        }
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

/// A row that is created for one of the rows of an input is among those created for all of
/// them.
proof fn row_created_for_one_is_created(
    input: Rows,
    create: spec_fn(Row) -> Rows,
    source: Row,
    created: Row,
)
    requires
        input.count(source) > 0,
        create(source).count(created) > 0,
    ensures
        for_each_row(input, create).count(created) > 0,
{
    let rest = input.remove(source);
    for_each_row_adds_a_row(rest, create, source);
    assert(rest.insert(source) =~= input);
}

/// A join returns the row that it makes of a row of each input, if the pair passes its
/// conditions.
pub proof fn pair_is_joined(
    rows: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    row: Row,
    other: Row,
)
    requires
        rows.count(row) > 0,
        others.count(other) > 0,
        passes_all(conditions, row + other),
    ensures
        project(filter(product(rows, others), conditions), outputs).count(
            evaluate_each(outputs, row + other),
        ) > 0,
{
    let joined = evaluate_each(outputs, row + other);
    let of_row = match_of(conditions, outputs, row);
    rows_are_joined_one_by_one(rows, others, conditions, outputs);
    assert(of_row(other).count(joined) > 0);
    row_created_for_one_is_created(others, of_row, other, joined);
    row_created_for_one_is_created(rows, matches_of(others, conditions, outputs), row, joined);
}

/// Rows that are all but some lost rows are also all but rows of which more count as lost.
pub proof fn more_rows_count_as_lost(
    kept: Rows,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
    is_lost_or_not: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        forall|row: Row| #[trigger] is_lost(row) ==> is_lost_or_not(row),
    ensures
        has_all_but(kept, all, is_lost_or_not),
{
    assert forall|row: Row|
        #![trigger all.count(row)]
        #![trigger is_lost_or_not(row)]
        all.count(row) > kept.count(row) implies is_lost_or_not(row) by {
        assert(is_lost(row));
    }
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

/// The rows of a join whose inputs have both lost rows: all of the plan's, but for rows made of
/// a pair with a lost row. `is_lost_after` has to be true for the row that the join makes of a
/// row of each input of the plan, if one of the two is lost.
pub proof fn join_of_both_lost_has_all_but(
    (kept, all, is_lost): (Rows, Rows, spec_fn(Row) -> bool),
    (other_kept, other_all, is_other_lost): (Rows, Rows, spec_fn(Row) -> bool),
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        has_all_but(other_kept, other_all, is_other_lost),
        forall|row: Row, other: Row|
            #![trigger all.count(row), other_all.count(other)]
            all.count(row) > 0 && other_all.count(other) > 0 && (is_lost(row) || is_other_lost(
                other,
            )) && passes_all(conditions, row + other) ==> is_lost_after(
                evaluate_each(outputs, row + other),
            ),
    ensures
        has_all_but(
            project(filter(product(kept, other_kept), conditions), outputs),
            project(filter(product(all, other_all), conditions), outputs),
            is_lost_after,
        ),
{
    assert forall|row: Row, other: Row|
        #![trigger all.count(row), other_kept.count(other)]
        all.count(row) > 0 && is_lost(row) && other_kept.count(other) > 0 && passes_all(
            conditions,
            row + other,
        ) implies is_lost_after(evaluate_each(outputs, row + other)) by {
        assert(other_all.count(other) > 0);
    }
    join_has_all_but(kept, all, other_kept, conditions, outputs, is_lost, is_lost_after);
    join_with_lost_has_all_but(
        all,
        other_kept,
        other_all,
        conditions,
        outputs,
        is_other_lost,
        is_lost_after,
    );
    rows_are_lost_in_two_steps(
        project(filter(product(kept, other_kept), conditions), outputs),
        project(filter(product(all, other_kept), conditions), outputs),
        project(filter(product(all, other_all), conditions), outputs),
        is_lost_after,
    );
}

} // verus!
