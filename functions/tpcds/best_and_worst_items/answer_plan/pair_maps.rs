//! Facts about what is computed from two bags of rows by pairing each row of one with each row
//! of the other, like a join.

use super::row_lists::project_one_row;
use sql_semantics::facts::joined_rows::{
    join, join_both_left, join_both_right, join_two_rows, product_with_nothing,
};
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether `map` returns for two bags of rows what it returns for each pair of a row of one and
/// a row of the other, all together.
pub open spec fn maps_each_pair(map: spec_fn(Rows, Rows) -> Rows) -> bool {
    &&& forall|right: Rows| #[trigger] map(Multiset::empty(), right) == Multiset::<Row>::empty()
    &&& forall|left: Rows| #[trigger] map(left, Multiset::empty()) == Multiset::<Row>::empty()
    &&& forall|first: Rows, second: Rows, right: Rows| #[trigger]
        map(first.add(second), right) == map(first, right).add(map(second, right))
    &&& forall|left: Rows, first: Rows, second: Rows| #[trigger]
        map(left, first.add(second)) == map(left, first).add(map(left, second))
}

/// Two such functions return the same for one row and a bag of rows, if they do for the row and
/// each row of the bag.
proof fn maps_of_one_row_agree(
    map: spec_fn(Rows, Rows) -> Rows,
    other: spec_fn(Rows, Rows) -> Rows,
    row: Row,
    right: Rows,
)
    requires
        maps_each_pair(map),
        maps_each_pair(other),
        forall|second: Row| #[trigger]
            right.count(second) > 0 ==> map(
                Multiset::singleton(row),
                Multiset::singleton(second),
            ) == other(Multiset::singleton(row), Multiset::singleton(second)),
    ensures
        map(Multiset::singleton(row), right) == other(Multiset::singleton(row), right),
    decreases right.len(),
{
    let one = Multiset::singleton(row);
    if right.len() == 0 {
        assert(right =~= Multiset::empty());
    } else {
        let second = right.choose();
        let rest = right.remove(second);
        let last = Multiset::singleton(second);
        assert(right.count(second) > 0);
        assert(right =~= rest.add(last));
        assert forall|later: Row| #[trigger] rest.count(later) > 0 implies map(
            one,
            Multiset::singleton(later),
        ) == other(one, Multiset::singleton(later)) by {
            assert(right.count(later) > 0);
        }
        maps_of_one_row_agree(map, other, row, rest);
        assert(map(one, rest.add(last)) == map(one, rest).add(map(one, last)));
        assert(other(one, rest.add(last)) == other(one, rest).add(other(one, last)));
    }
}

/// Two such functions return the same for two bags of rows, if they do for each pair of a row
/// of one and a row of the other.
pub proof fn maps_of_pairs_agree(
    map: spec_fn(Rows, Rows) -> Rows,
    other: spec_fn(Rows, Rows) -> Rows,
    left: Rows,
    right: Rows,
)
    requires
        maps_each_pair(map),
        maps_each_pair(other),
        forall|first: Row, second: Row|
            #![trigger left.count(first), right.count(second)]
            left.count(first) > 0 && right.count(second) > 0 ==> map(
                Multiset::singleton(first),
                Multiset::singleton(second),
            ) == other(Multiset::singleton(first), Multiset::singleton(second)),
    ensures
        map(left, right) == other(left, right),
    decreases left.len(),
{
    if left.len() == 0 {
        assert(left =~= Multiset::empty());
    } else {
        let first = left.choose();
        let rest = left.remove(first);
        let one = Multiset::singleton(first);
        assert(left.count(first) > 0);
        assert(left =~= rest.add(one));
        assert forall|row: Row, second: Row|
            #![trigger rest.count(row), right.count(second)]
            rest.count(row) > 0 && right.count(second) > 0 implies map(
            Multiset::singleton(row),
            Multiset::singleton(second),
        ) == other(Multiset::singleton(row), Multiset::singleton(second)) by {
            assert(left.count(row) > 0);
        }
        maps_of_pairs_agree(map, other, rest, right);
        maps_of_one_row_agree(map, other, first, right);
        assert(map(rest.add(one), right) == map(rest, right).add(map(one, right)));
        assert(other(rest.add(one), right) == other(rest, right).add(other(one, right)));
    }
}

/// What a join returns: `columns` of the pairs of rows that pass `conditions`.
pub open spec fn join_columns(
    left: Rows,
    right: Rows,
    conditions: Seq<Expression>,
    columns: Seq<Expression>,
) -> Rows {
    project(filter(product(left, right), conditions), columns)
}

/// A join returns what it returns for each pair of rows.
pub proof fn a_join_maps_each_pair(conditions: Seq<Expression>, columns: Seq<Expression>)
    ensures
        maps_each_pair(|left: Rows, right: Rows| join_columns(left, right, conditions, columns)),
{
    let map = |left: Rows, right: Rows| join_columns(left, right, conditions, columns);
    let nothing = Multiset::<Row>::empty();
    project_one_row(Seq::empty(), columns);
    assert(filter(nothing, conditions) =~= nothing);
    assert forall|right: Rows| #[trigger] map(nothing, right) == nothing by {
        assert(product(nothing, right) =~= nothing);
    }
    assert forall|left: Rows| #[trigger] map(left, nothing) == nothing by {
        product_with_nothing(left);
    }
    assert forall|first: Rows, second: Rows, right: Rows| #[trigger]
        map(first.add(second), right) == map(first, right).add(map(second, right)) by {
        join_both_left(first, second, right, conditions);
        project_both(join(first, right, conditions), join(second, right, conditions), columns);
    }
    assert forall|left: Rows, first: Rows, second: Rows| #[trigger]
        map(left, first.add(second)) == map(left, first).add(map(left, second)) by {
        join_both_right(left, first, second, conditions);
        project_both(join(left, first, conditions), join(left, second, conditions), columns);
    }
}

/// So does a join of some columns of the rows.
pub proof fn a_join_of_columns_maps_each_pair(
    left_columns: Seq<Expression>,
    right_columns: Seq<Expression>,
    conditions: Seq<Expression>,
    columns: Seq<Expression>,
)
    ensures
        maps_each_pair(
            |left: Rows, right: Rows|
                join_columns(
                    project(left, left_columns),
                    project(right, right_columns),
                    conditions,
                    columns,
                ),
        ),
{
    let whole = |left: Rows, right: Rows| join_columns(left, right, conditions, columns);
    let map = |left: Rows, right: Rows|
        join_columns(
            project(left, left_columns),
            project(right, right_columns),
            conditions,
            columns,
        );
    let nothing = Multiset::<Row>::empty();
    a_join_maps_each_pair(conditions, columns);
    project_one_row(Seq::empty(), left_columns);
    project_one_row(Seq::empty(), right_columns);
    assert forall|right: Rows| #[trigger] map(nothing, right) == nothing by {
        assert(whole(nothing, project(right, right_columns)) == nothing);
    }
    assert forall|left: Rows| #[trigger] map(left, nothing) == nothing by {
        assert(whole(project(left, left_columns), nothing) == nothing);
    }
    assert forall|first: Rows, second: Rows, right: Rows| #[trigger]
        map(first.add(second), right) == map(first, right).add(map(second, right)) by {
        project_both(first, second, left_columns);
        let (one, other) = (project(first, left_columns), project(second, left_columns));
        let picked = project(right, right_columns);
        assert(whole(one.add(other), picked) == whole(one, picked).add(whole(other, picked)));
    }
    assert forall|left: Rows, first: Rows, second: Rows| #[trigger]
        map(left, first.add(second)) == map(left, first).add(map(left, second)) by {
        project_both(first, second, right_columns);
        let (one, other) = (project(first, right_columns), project(second, right_columns));
        let picked = project(left, left_columns);
        assert(whole(picked, one.add(other)) == whole(picked, one).add(whole(picked, other)));
    }
}

/// What a join returns for one row on each side.
pub proof fn join_of_two_rows(
    row: Row,
    other: Row,
    conditions: Seq<Expression>,
    columns: Seq<Expression>,
)
    ensures
        join_columns(Multiset::singleton(row), Multiset::singleton(other), conditions, columns)
            == if passes_all(conditions, row + other) {
            Multiset::singleton(evaluate_each(columns, row + other))
        } else {
            Multiset::empty()
        },
{
    join_two_rows(row, other, conditions);
    project_one_row(row + other, columns);
}

} // verus!
