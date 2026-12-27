//! Facts about projections that several proofs share.

use crate::facts::properties::project_adds_a_row;
use crate::facts::row_bags::rows_of_items;
use crate::sql::expression::Expression;
use crate::sql::operator::{evaluate_each, project};
use crate::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

pub open spec fn read_columns(columns: Seq<usize>) -> Seq<Expression> {
    columns.map_values(|column: usize| Expression::Column(column as int))
}

pub proof fn project_both(first: Rows, second: Rows, expressions: Seq<Expression>)
    ensures
        project(first.add(second), expressions) == project(first, expressions).add(
            project(second, expressions),
        ),
    decreases second.len(),
{
    if second.len() == 0 {
        assert(first.add(second) =~= first);
        assert(second =~= Multiset::empty());
        assert(project(first, expressions).add(Multiset::empty()) =~= project(first, expressions));
    } else {
        let row = second.choose();
        let others = second.remove(row);
        project_both(first, others, expressions);
        project_adds_a_row(first.add(others), expressions, row);
        project_adds_a_row(others, expressions, row);
        assert(first.add(second) =~= first.add(others).insert(row));
        assert(second =~= others.insert(row));
        assert(project(first.add(second), expressions) =~= project(first, expressions).add(
            project(second, expressions),
        ));
    }
}

pub proof fn project_each(rows: Seq<Row>, expressions: Seq<Expression>)
    ensures
        project(rows.to_multiset(), expressions) == rows.map_values(
            |row: Row| evaluate_each(expressions, row),
        ).to_multiset(),
    decreases rows.len(),
{
    let evaluated = rows.map_values(|row: Row| evaluate_each(expressions, row));
    if rows.len() == 0 {
        assert(rows.to_multiset() =~= Multiset::empty());
        assert(evaluated.to_multiset() =~= Multiset::empty());
    } else {
        let earlier = rows.drop_last();
        project_each(earlier, expressions);
        project_adds_a_row(earlier.to_multiset(), expressions, rows.last());
        assert(rows =~= earlier.push(rows.last()));
        assert(evaluated =~= earlier.map_values(
            |row: Row| evaluate_each(expressions, row),
        ).push(evaluate_each(expressions, rows.last())));
    }
}

/// Selecting all columns in their order changes nothing.
pub proof fn all_columns_are_the_row(rows: Rows, expressions: Seq<Expression>)
    requires
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> evaluate_each(expressions, row) == row,
    ensures
        project(rows, expressions) == rows,
    decreases rows.len(),
{
    if rows.len() == 0 {
        assert(rows =~= Multiset::empty());
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies evaluate_each(
            expressions,
            other,
        ) == other by {
            assert(rows.count(other) > 0);
        }
        all_columns_are_the_row(others, expressions);
        assert(project(rows, expressions) =~= rows);
    }
}

pub proof fn fewer_rows_have_fewer_projected(some: Rows, all: Rows, expressions: Seq<Expression>)
    requires
        some.subset_of(all),
    ensures
        project(some, expressions).subset_of(project(all, expressions)),
{
    assert(all =~= some.add(all.sub(some)));
    project_both(some, all.sub(some), expressions);
}

/// Each row of a projection was made from some row.
pub proof fn projected_row_has_a_source(rows: Rows, expressions: Seq<Expression>, projected: Row)
    requires
        project(rows, expressions).count(projected) > 0,
    ensures
        exists|row: Row| #[trigger]
            rows.count(row) > 0 && evaluate_each(expressions, row) == projected,
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        assert(rows.count(row) > 0);
        if evaluate_each(expressions, row) != projected {
            let others = rows.remove(row);
            projected_row_has_a_source(others, expressions, projected);
            let source = choose|source: Row| #[trigger]
                others.count(source) > 0 && evaluate_each(expressions, source) == projected;
            assert(rows.count(source) > 0);
        }
    }
}

/// It does not matter whether the rows of each item are projected or those of all items together.
pub proof fn projecting_each_item_projects_all<T>(
    items: Seq<T>,
    rows_of: spec_fn(T) -> Rows,
    expressions: Seq<Expression>,
)
    ensures
        rows_of_items(items, |item: T| project(rows_of(item), expressions)) == project(
            rows_of_items(items, rows_of),
            expressions,
        ),
    decreases items.len(),
{
    if items.len() > 0 {
        projecting_each_item_projects_all(items.drop_last(), rows_of, expressions);
        project_both(rows_of_items(items.drop_last(), rows_of), rows_of(items.last()), expressions);
    }
}

} // verus!
