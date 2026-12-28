//! Facts about projections that several proofs share.

use crate::facts::properties::project_adds_a_row;
use crate::facts::row_bags::rows_of_items;
use crate::sql::expression::Expression;
use crate::sql::operator::{evaluate_each, filter, list_rows, passes_all, project};
use crate::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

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

/// Rows that are written in a query have the values of one of its lists.
pub proof fn a_listed_row_is_one_of_the_lists(rows: Seq<Seq<Expression>>, row: Row)
    ensures
        list_rows(rows).count(row) > 0 <==> exists|i: int|
            0 <= i < rows.len() && row == evaluate_each(#[trigger] rows[i], Seq::empty()),
{
    let listed = rows.map_values(|list: Seq<Expression>| evaluate_each(list, Seq::empty()));
    if list_rows(rows).count(row) > 0 {
        assert(listed.contains(row));
        let i = choose|i: int| 0 <= i < listed.len() && listed[i] == row;
        assert(row == evaluate_each(rows[i], Seq::empty()));
    }
    if exists|i: int| 0 <= i < rows.len() && row == evaluate_each(#[trigger] rows[i], Seq::empty()) {
        let i = choose|i: int|
            0 <= i < rows.len() && row == evaluate_each(#[trigger] rows[i], Seq::empty());
        assert(listed[i] == row);
        assert(listed.contains(row));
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

/// A filter can come after other calculations, as long as the same rows pass and the same values
/// are left of them.
pub proof fn filters_after_other_calculations_agree(
    input: Rows,
    (first, conditions, second): (Seq<Expression>, Seq<Expression>, Seq<Expression>),
    (columns, conditions_on_columns): (Seq<Expression>, Seq<Expression>),
)
    requires
        forall|row: Row| #[trigger]
            input.count(row) > 0 ==> {
                let between = evaluate_each(first, row);
                let read = evaluate_each(columns, row);
                &&& passes_all(conditions, between) == passes_all(conditions_on_columns, read)
                &&& evaluate_each(second, between) == read
            },
    ensures
        project(filter(project(input, first), conditions), second) == filter(
            project(input, columns),
            conditions_on_columns,
        ),
    decreases input.len(),
{
    if input.len() == 0 {
        assert(input =~= Multiset::empty());
        assert(filter(input, conditions) =~= Multiset::empty());
        assert(filter(input, conditions_on_columns) =~= Multiset::empty());
    } else {
        let row = input.choose();
        let others = input.remove(row);
        assert(input.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies input.count(other)
            > 0 by {}
        filters_after_other_calculations_agree(
            others,
            (first, conditions, second),
            (columns, conditions_on_columns),
        );
        assert(others.insert(row) =~= input);
        project_adds_a_row(others, first, row);
        project_adds_a_row(others, columns, row);
        let between = evaluate_each(first, row);
        let earlier = filter(project(others, first), conditions);
        let all = filter(project(input, first), conditions);
        let earlier_read = filter(project(others, columns), conditions_on_columns);
        let all_read = filter(project(input, columns), conditions_on_columns);
        if passes_all(conditions, between) {
            assert(all =~= earlier.insert(between));
            project_adds_a_row(earlier, second, between);
            assert(all_read =~= earlier_read.insert(evaluate_each(columns, row)));
        } else {
            assert(all =~= earlier);
            assert(all_read =~= earlier_read);
        }
    }
}

/// The rows that pass a filter after a projection are made from rows that pass `needed`, if each of
/// them does.
pub proof fn passing_rows_are_made_from_needed_rows(
    input: Rows,
    columns: Seq<Expression>,
    conditions: Seq<Expression>,
    needed: Seq<Expression>,
)
    requires
        forall|row: Row| #[trigger]
            input.count(row) > 0 && passes_all(conditions, evaluate_each(columns, row))
                ==> passes_all(needed, row),
    ensures
        filter(project(input, columns), conditions).subset_of(
            project(filter(input, needed), columns),
        ),
    decreases input.len(),
{
    if input.len() == 0 {
        assert(input =~= Multiset::empty());
        assert(filter(input, conditions) =~= Multiset::empty());
    } else {
        let row = input.choose();
        let others = input.remove(row);
        assert(input.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies input.count(other)
            > 0 by {}
        passing_rows_are_made_from_needed_rows(others, columns, conditions, needed);
        assert(others.insert(row) =~= input);
        project_adds_a_row(others, columns, row);
        let read = evaluate_each(columns, row);
        let earlier = filter(project(others, columns), conditions);
        let all = filter(project(input, columns), conditions);
        let earlier_needed = filter(others, needed);
        let all_needed = filter(input, needed);
        if passes_all(needed, row) {
            assert(all_needed =~= earlier_needed.insert(row));
            project_adds_a_row(earlier_needed, columns, row);
        } else {
            assert(all_needed =~= earlier_needed);
        }
        assert(all.subset_of(earlier.insert(read)));
        if !passes_all(conditions, read) {
            assert(all =~= earlier);
        }
    }
}

} // verus!
