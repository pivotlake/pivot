//! A join whose first input is a union is the union of the joins of each part:
//! `join_of_united_rows_is_united`. With it, each part can be joined before the union is made.

use super::kit_join_order::{for_each_row_of_both, matches_of, rows_are_joined_one_by_one};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, project, union_all};
use sql_semantics::sql::value::Rows;
use vstd::prelude::*;

verus! {

/// The join of `first UNION ALL second` with `others` has the rows of the join of `first` with
/// `others` and those of the join of `second` with `others`.
pub proof fn join_of_united_rows_is_united(
    first: Rows,
    second: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
)
    ensures
        project(filter(product(union_all(first, second), others), conditions), outputs)
            == union_all(
            project(filter(product(first, others), conditions), outputs),
            project(filter(product(second, others), conditions), outputs),
        ),
{
    let matches = matches_of(others, conditions, outputs);
    rows_are_joined_one_by_one(first.add(second), others, conditions, outputs);
    rows_are_joined_one_by_one(first, others, conditions, outputs);
    rows_are_joined_one_by_one(second, others, conditions, outputs);
    for_each_row_of_both(first, second, matches);
}

} // verus!
