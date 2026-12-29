//! A `GROUP BY` without functions returns one row for each group, however many rows the group
//! has. So it returns the same for two inputs whose rows have the same group keys
//! (`groups_only_have_their_keys`), and so for two inputs that have the same rows, each any
//! number of times (`groups_do_not_see_repeated_rows`).
//!
//! A join under such a `GROUP BY` therefore only says which rows have a match. If the group
//! keys read from the other input nothing, it can be a semi join
//! (`grouped_join_is_grouped_semi_join`). And a semi join returns the same for two other inputs
//! that have the same rows among those that match (`semi_join_reads_which_rows_match`), so the
//! other input can be read until every row that could match was seen once.
//!
//! Nothing here knows about a query.

use super::kit_join_order::{match_of, matches_of, rows_are_joined_one_by_one, select_row};
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::facts::properties::{for_each_row_adds_a_row, project_adds_a_row};
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::{has_match, product, semi_join};
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, passes_all, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether both have the same rows, each any number of times.
pub open spec fn have_the_same_rows(first: Rows, second: Rows) -> bool {
    forall|row: Row|
        #![trigger first.count(row)]
        #![trigger second.count(row)]
        first.count(row) > 0 <==> second.count(row) > 0
}

/// Whether `rows` has the row.
pub open spec fn is_row_of(rows: Rows, row: Row) -> bool {
    rows.count(row) > 0
}

/// Whether every row of `first` has the group key of a row of `second`.
pub open spec fn has_keys_among(first: Rows, second: Rows, groups: Seq<Expression>) -> bool {
    forall|row: Row| #[trigger]
        is_row_of(first, row) ==> exists|other: Row| #[trigger]
            second.count(other) > 0 && evaluate_group_key(groups, other) == evaluate_group_key(
                groups,
                row,
            )
}

/// A `GROUP BY` without functions returns the same for inputs whose rows have the same group
/// keys.
pub proof fn groups_only_have_their_keys(first: Rows, second: Rows, groups: Seq<Expression>)
    requires
        has_keys_among(first, second, groups),
        has_keys_among(second, first, groups),
    ensures
        aggregate(first, groups, Seq::<AggregateFunction>::empty()) == aggregate(
            second,
            groups,
            Seq::<AggregateFunction>::empty(),
        ),
{
    let functions = Seq::<AggregateFunction>::empty();
    if groups.len() == 0 {
        assert(evaluate_aggregates(functions, first) =~= evaluate_aggregates(functions, second));
    } else {
        first.dom_ensures();
        second.dom_ensures();
        let key_of = |row: Row| evaluate_group_key(groups, row);
        let keys = first.dom().map(key_of);
        let other_keys = second.dom().map(key_of);
        assert forall|key: Row| keys.contains(key) implies other_keys.contains(key) by {
            let row = choose|row: Row| first.dom().contains(row) && key == key_of(row);
            assert(is_row_of(first, row));
            let other = choose|other: Row| #[trigger]
                second.count(other) > 0 && evaluate_group_key(groups, other)
                    == evaluate_group_key(groups, row);
            assert(second.dom().contains(other) && key == key_of(other));
        }
        assert forall|key: Row| other_keys.contains(key) implies keys.contains(key) by {
            let row = choose|row: Row| second.dom().contains(row) && key == key_of(row);
            assert(is_row_of(second, row));
            let other = choose|other: Row| #[trigger]
                first.count(other) > 0 && evaluate_group_key(groups, other) == evaluate_group_key(
                    groups,
                    row,
                );
            assert(first.dom().contains(other) && key == key_of(other));
        }
        assert(keys =~= other_keys);
        let group_of_first = |key: Row|
            key + evaluate_aggregates(functions, select_group(first, groups, key));
        let group_of_second = |key: Row|
            key + evaluate_aggregates(functions, select_group(second, groups, key));
        assert forall|key: Row| #[trigger] group_of_first(key) == group_of_second(key) by {
            assert(evaluate_aggregates(functions, select_group(first, groups, key))
                =~= evaluate_aggregates(functions, select_group(second, groups, key)));
        }
        assert(keys.map(group_of_first) =~= keys.map(group_of_second));
    }
}

/// A `GROUP BY` without functions returns the same for inputs that have the same rows, each
/// any number of times.
pub proof fn groups_do_not_see_repeated_rows(first: Rows, second: Rows, groups: Seq<Expression>)
    requires
        have_the_same_rows(first, second),
    ensures
        aggregate(first, groups, Seq::<AggregateFunction>::empty()) == aggregate(
            second,
            groups,
            Seq::<AggregateFunction>::empty(),
        ),
{
    assert forall|row: Row| #[trigger] is_row_of(first, row) implies exists|other: Row|
        #[trigger] second.count(other) > 0 && evaluate_group_key(groups, other)
            == evaluate_group_key(groups, row) by {
        assert(second.count(row) > 0);
    }
    assert forall|row: Row| #[trigger] is_row_of(second, row) implies exists|other: Row|
        #[trigger] first.count(other) > 0 && evaluate_group_key(groups, other)
            == evaluate_group_key(groups, row) by {
        assert(first.count(row) > 0);
    }
    groups_only_have_their_keys(first, second, groups);
}

/// A created row is created for one of the rows.
pub proof fn created_row_has_a_source(input: Rows, create: spec_fn(Row) -> Rows, created: Row)
    requires
        for_each_row(input, create).count(created) > 0,
    ensures
        exists|row: Row| #[trigger] input.count(row) > 0 && create(row).count(created) > 0,
    decreases input.len(),
{
    if input.len() > 0 {
        let row = input.choose();
        assert(input.count(row) > 0);
        if create(row).count(created) == 0 {
            let rest = input.remove(row);
            created_row_has_a_source(rest, create, created);
            let source = choose|source: Row| #[trigger]
                rest.count(source) > 0 && create(source).count(created) > 0;
            assert(input.count(source) > 0);
        }
    }
}

/// What is created for one of the rows is among all that is created.
pub proof fn rows_of_a_source_are_created(
    input: Rows,
    create: spec_fn(Row) -> Rows,
    row: Row,
    created: Row,
)
    requires
        input.count(row) > 0,
        create(row).count(created) > 0,
    ensures
        for_each_row(input, create).count(created) > 0,
{
    let rest = input.remove(row);
    for_each_row_adds_a_row(rest, create, row);
    assert(rest.insert(row) =~= input);
}

/// A row of a join is made of a row of each input, which pass the conditions together.
pub proof fn joined_row_has_a_pair(
    rows: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    joined: Row,
)
    requires
        project(filter(product(rows, others), conditions), outputs).count(joined) > 0,
    ensures
        exists|row: Row, other: Row|
            #![trigger rows.count(row), others.count(other)]
            rows.count(row) > 0 && others.count(other) > 0 && passes_all(conditions, row + other)
                && evaluate_each(outputs, row + other) == joined,
{
    rows_are_joined_one_by_one(rows, others, conditions, outputs);
    let create = matches_of(others, conditions, outputs);
    created_row_has_a_source(rows, create, joined);
    let row = choose|row: Row| #[trigger] rows.count(row) > 0 && create(row).count(joined) > 0;
    let pair_with = match_of(conditions, outputs, row);
    assert(create(row) == for_each_row(others, pair_with));
    created_row_has_a_source(others, pair_with, joined);
    let other = choose|other: Row| #[trigger]
        others.count(other) > 0 && pair_with(other).count(joined) > 0;
    assert(pair_with(other) == select_row(conditions, outputs, row + other));
    assert(rows.count(row) > 0 && others.count(other) > 0);
}

/// A row of each input that pass the conditions together are joined.
pub proof fn a_pair_is_joined(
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
    rows_are_joined_one_by_one(rows, others, conditions, outputs);
    let create = matches_of(others, conditions, outputs);
    let pair_with = match_of(conditions, outputs, row);
    let joined = evaluate_each(outputs, row + other);
    assert(pair_with(other) == select_row(conditions, outputs, row + other));
    assert(pair_with(other).count(joined) > 0);
    rows_of_a_source_are_created(others, pair_with, other, joined);
    assert(create(row) == for_each_row(others, pair_with));
    rows_of_a_source_are_created(rows, create, row, joined);
}

/// The values of the expressions on a row are a row of the projection.
pub proof fn a_row_is_projected(rows: Rows, expressions: Seq<Expression>, row: Row)
    requires
        rows.count(row) > 0,
    ensures
        project(rows, expressions).count(evaluate_each(expressions, row)) > 0,
{
    let rest = rows.remove(row);
    project_adds_a_row(rest, expressions, row);
    assert(rest.insert(row) =~= rows);
}

/// Whether `columns` of a row of `rows` has the group key that `outputs` of the row and any of
/// its matches among `others` has: the group keys read nothing from the other input.
pub open spec fn group_keys_are_of_the_row(
    rows: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    columns: Seq<Expression>,
    groups: Seq<Expression>,
) -> bool {
    forall|row: Row, other: Row|
        #![trigger rows.count(row), others.count(other)]
        rows.count(row) > 0 && others.count(other) > 0 && passes_all(conditions, row + other)
            ==> evaluate_group_key(groups, evaluate_each(outputs, row + other))
            == evaluate_group_key(groups, evaluate_each(columns, row))
}

/// A row of the join has the group key of a row of the semi join.
proof fn joined_row_has_key_of_kept_row(
    rows: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    columns: Seq<Expression>,
    groups: Seq<Expression>,
    joined: Row,
) -> (kept: Row)
    requires
        group_keys_are_of_the_row(rows, others, conditions, outputs, columns, groups),
        project(filter(product(rows, others), conditions), outputs).count(joined) > 0,
    ensures
        project(semi_join(rows, others, conditions), columns).count(kept) > 0,
        evaluate_group_key(groups, kept) == evaluate_group_key(groups, joined),
{
    joined_row_has_a_pair(rows, others, conditions, outputs, joined);
    let (row, other) = choose|row: Row, other: Row|
        #![trigger rows.count(row), others.count(other)]
        rows.count(row) > 0 && others.count(other) > 0 && passes_all(conditions, row + other)
            && evaluate_each(outputs, row + other) == joined;
    assert(has_match(row, others, conditions));
    let matching = semi_join(rows, others, conditions);
    assert(matching.count(row) > 0);
    a_row_is_projected(matching, columns, row);
    evaluate_each(columns, row)
}

/// A row of the semi join has the group key of a row of the join.
proof fn kept_row_has_key_of_joined_row(
    rows: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    columns: Seq<Expression>,
    groups: Seq<Expression>,
    kept: Row,
) -> (joined: Row)
    requires
        group_keys_are_of_the_row(rows, others, conditions, outputs, columns, groups),
        project(semi_join(rows, others, conditions), columns).count(kept) > 0,
    ensures
        project(filter(product(rows, others), conditions), outputs).count(joined) > 0,
        evaluate_group_key(groups, joined) == evaluate_group_key(groups, kept),
{
    let matching = semi_join(rows, others, conditions);
    projected_row_has_a_source(matching, columns, kept);
    let row = choose|row: Row| #[trigger]
        matching.count(row) > 0 && evaluate_each(columns, row) == kept;
    assert(rows.count(row) > 0 && has_match(row, others, conditions));
    let other = choose|other: Row| #[trigger]
        others.count(other) > 0 && passes_all(conditions, row + other);
    assert(rows.count(row) > 0 && others.count(other) > 0);
    a_pair_is_joined(rows, others, conditions, outputs, row, other);
    evaluate_each(outputs, row + other)
}

/// Under a `GROUP BY` without functions, a join is a semi join, if the group keys read nothing
/// from the other input. How many matches a row has does not matter then, only whether it has
/// one.
pub proof fn grouped_join_is_grouped_semi_join(
    rows: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    columns: Seq<Expression>,
    groups: Seq<Expression>,
)
    requires
        group_keys_are_of_the_row(rows, others, conditions, outputs, columns, groups),
    ensures
        aggregate(
            project(filter(product(rows, others), conditions), outputs),
            groups,
            Seq::<AggregateFunction>::empty(),
        ) == aggregate(
            project(semi_join(rows, others, conditions), columns),
            groups,
            Seq::<AggregateFunction>::empty(),
        ),
{
    let joined = project(filter(product(rows, others), conditions), outputs);
    let read = project(semi_join(rows, others, conditions), columns);
    assert forall|result: Row| #[trigger] is_row_of(joined, result) implies exists|other: Row|
        #[trigger] read.count(other) > 0 && evaluate_group_key(groups, other)
            == evaluate_group_key(groups, result) by {
        let kept = joined_row_has_key_of_kept_row(
            rows,
            others,
            conditions,
            outputs,
            columns,
            groups,
            result,
        );
        assert(read.count(kept) > 0);
    }
    assert forall|result: Row| #[trigger] is_row_of(read, result) implies exists|other: Row|
        #[trigger] joined.count(other) > 0 && evaluate_group_key(groups, other)
            == evaluate_group_key(groups, result) by {
        let pair = kept_row_has_key_of_joined_row(
            rows,
            others,
            conditions,
            outputs,
            columns,
            groups,
            result,
        );
        assert(joined.count(pair) > 0);
    }
    groups_only_have_their_keys(joined, read, groups);
}

/// A semi join returns the same for two other inputs that have the same rows among those that
/// match a row.
pub proof fn semi_join_reads_which_rows_match(
    rows: Rows,
    others: Rows,
    seen: Rows,
    conditions: Seq<Expression>,
)
    requires
        forall|row: Row, other: Row|
            #![trigger rows.count(row), others.count(other)]
            #![trigger rows.count(row), seen.count(other)]
            rows.count(row) > 0 && passes_all(conditions, row + other) ==> (others.count(other) > 0
                <==> seen.count(other) > 0),
    ensures
        semi_join(rows, others, conditions) == semi_join(rows, seen, conditions),
{
    assert forall|row: Row| rows.count(row) > 0 implies has_match(row, others, conditions)
        == has_match(row, seen, conditions) by {
        if has_match(row, others, conditions) {
            let other = choose|other: Row| #[trigger]
                others.count(other) > 0 && passes_all(conditions, row + other);
            assert(rows.count(row) > 0 && seen.count(other) > 0);
        }
        if has_match(row, seen, conditions) {
            let other = choose|other: Row| #[trigger]
                seen.count(other) > 0 && passes_all(conditions, row + other);
            assert(rows.count(row) > 0 && others.count(other) > 0);
        }
    }
    assert(semi_join(rows, others, conditions) =~= semi_join(rows, seen, conditions));
}

} // verus!
