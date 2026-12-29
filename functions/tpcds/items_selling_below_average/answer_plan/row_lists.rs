//! Facts about the rows that a list of items stands for, when a step of a plan is applied to the
//! rows of each item instead of to all of them at once.

use sql_semantics::facts::joined_rows::product_with_both_left;
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether `map` returns for rows what it returns for each of them, all together.
pub open spec fn maps_each_row(map: spec_fn(Rows) -> Rows) -> bool {
    &&& map(Multiset::empty()) == Multiset::<Row>::empty()
    &&& forall|first: Rows, second: Rows| #[trigger]
        map(first.add(second)) == map(first).add(map(second))
}

/// What such a function returns for the rows of all items is what it returns for those of each
/// item, all together.
pub proof fn mapping_each_item_maps_all<T>(
    items: Seq<T>,
    rows_of: spec_fn(T) -> Rows,
    mapped_of: spec_fn(T) -> Rows,
    map: spec_fn(Rows) -> Rows,
)
    requires
        maps_each_row(map),
        forall|i: int| 0 <= i < items.len() ==> mapped_of(#[trigger] items[i]) == map(rows_of(items[i])),
    ensures
        rows_of_items(items, mapped_of) == map(rows_of_items(items, rows_of)),
    decreases items.len(),
{
    if items.len() > 0 {
        let earlier = items.drop_last();
        assert forall|i: int| 0 <= i < earlier.len() implies mapped_of(#[trigger] earlier[i]) == map(
            rows_of(earlier[i]),
        ) by {
            assert(earlier[i] == items[i]);
        }
        mapping_each_item_maps_all(earlier, rows_of, mapped_of, map);
        assert(items.last() == items[items.len() - 1]);
        assert(map(rows_of_items(earlier, rows_of).add(rows_of(items.last()))) == map(
            rows_of_items(earlier, rows_of),
        ).add(map(rows_of(items.last()))));
    }
}

/// A list with one row for each item has the rows of all items.
pub proof fn listed_rows_are_rows_of_items<T>(
    items: Seq<T>,
    row_of: spec_fn(T) -> Row,
    rows_of: spec_fn(T) -> Rows,
)
    requires
        forall|i: int|
            0 <= i < items.len() ==> rows_of(#[trigger] items[i]) == Multiset::singleton(
                row_of(items[i]),
            ),
    ensures
        items.map_values(row_of).to_multiset() == rows_of_items(items, rows_of),
    decreases items.len(),
{
    let rows = items.map_values(row_of);
    if items.len() == 0 {
        assert(rows.to_multiset() =~= Multiset::<Row>::empty());
    } else {
        let earlier = items.drop_last();
        assert forall|i: int| 0 <= i < earlier.len() implies rows_of(#[trigger] earlier[i])
            == Multiset::singleton(row_of(earlier[i])) by {
            assert(earlier[i] == items[i]);
        }
        listed_rows_are_rows_of_items(earlier, row_of, rows_of);
        assert(items.last() == items[items.len() - 1]);
        let last = row_of(items.last());
        assert(rows =~= earlier.map_values(row_of).push(last));
        assert(rows.to_multiset() =~= earlier.map_values(row_of).to_multiset().add(
            Multiset::singleton(last),
        ));
    }
}

/// `SELECT expressions` of one row.
pub proof fn project_one_row(row: Row, expressions: Seq<Expression>)
    ensures
        project(Multiset::singleton(row), expressions) == Multiset::singleton(
            evaluate_each(expressions, row),
        ),
        project(Multiset::empty(), expressions) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    project_adds_a_row(nothing, expressions, row);
    assert(nothing.insert(row) =~= Multiset::singleton(row));
    assert(nothing.insert(evaluate_each(expressions, row)) =~= Multiset::singleton(
        evaluate_each(expressions, row),
    ));
}

/// `SELECT expressions` returns for rows what it returns for each of them.
pub proof fn project_maps_each_row(expressions: Seq<Expression>)
    ensures
        maps_each_row(|rows: Rows| project(rows, expressions)),
{
    let map = |rows: Rows| project(rows, expressions);
    assert forall|first: Rows, second: Rows| #[trigger]
        map(first.add(second)) == map(first).add(map(second)) by {
        project_both(first, second, expressions);
    }
}

/// So does `WHERE conditions`.
pub proof fn filter_maps_each_row(conditions: Seq<Expression>)
    ensures
        maps_each_row(|rows: Rows| filter(rows, conditions)),
{
    let map = |rows: Rows| filter(rows, conditions);
    assert(map(Multiset::empty()) =~= Multiset::<Row>::empty());
    assert forall|first: Rows, second: Rows| #[trigger]
        map(first.add(second)) == map(first).add(map(second)) by {
        assert(filter(first.add(second), conditions) =~= filter(first, conditions).add(
            filter(second, conditions),
        ));
    }
}

/// So does pairing each row with all rows of `right`.
pub proof fn product_maps_each_row(right: Rows)
    ensures
        maps_each_row(|rows: Rows| product(rows, right)),
{
    let map = |rows: Rows| product(rows, right);
    assert forall|first: Rows, second: Rows| #[trigger]
        map(first.add(second)) == map(first).add(map(second)) by {
        product_with_both_left(first, second, right);
    }
}

} // verus!
