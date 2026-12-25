//! Facts about projections that several proofs share.

use crate::facts::properties::project_adds_a_row;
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

} // verus!
