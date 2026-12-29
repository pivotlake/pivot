//! Rows that are left out because of the value in one column. A step of the plan that is given
//! fewer rows leaves out only rows that have such a value in the column that it copies.

use super::column_values::{all_are_wide, all_have};
use super::group_lost_rows::{aggregate_has_all_but, loses_only_lost_groups};
use super::kit_lost_rows::{
    find_lost_rows, has_all_but, join_has_all_but, join_with_lost_has_all_but,
    rows_without_lost_have_all_but,
};
use sql_semantics::facts::projected_rows::{project_both, projected_row_has_a_source};
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, evaluate_group_key};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, union_all};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for the rows whose value in `column` is not one that `is_kept` is true for.
pub open spec fn is_lost_at(column: int, is_kept: spec_fn(Value) -> bool) -> spec_fn(Row) -> bool {
    |row: Row| !is_kept(row[column])
}

/// Rows that are left out of rows that are left out.
pub proof fn fewer_of_fewer_have_all_but(
    kept: Rows,
    more: Rows,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, more, is_lost),
        has_all_but(more, all, is_lost),
    ensures
        has_all_but(kept, all, is_lost),
{
    assert forall|row: Row| #![trigger all.count(row)] #![trigger is_lost(row)]
        all.count(row) > kept.count(row) implies is_lost(row) by {
        if all.count(row) > more.count(row) {
        } else {
            assert(more.count(row) > kept.count(row));
        }
    }
}

/// A projection that copies the column.
pub proof fn projected_lose(
    kept: Rows,
    all: Rows,
    expressions: Seq<Expression>,
    column: int,
    result_column: int,
    is_kept: spec_fn(Value) -> bool,
)
    requires
        has_all_but(kept, all, is_lost_at(column, is_kept)),
        0 <= result_column < expressions.len(),
        expressions[result_column] == Expression::Column(column),
    ensures
        has_all_but(
            project(kept, expressions),
            project(all, expressions),
            is_lost_at(result_column, is_kept),
        ),
{
    let is_lost = is_lost_at(column, is_kept);
    let is_lost_after = is_lost_at(result_column, is_kept);
    let lost = find_lost_rows(kept, all, is_lost);
    project_both(kept, lost, expressions);
    assert forall|row: Row| project(lost, expressions).count(row) > 0 implies is_lost_after(
        row,
    ) by {
        projected_row_has_a_source(lost, expressions, row);
        let source = choose|source: Row| #[trigger]
            lost.count(source) > 0 && evaluate_each(expressions, source) == row;
        assert(is_lost(source));
        assert(row[result_column] == evaluate(expressions[result_column], source));
    }
    rows_without_lost_have_all_but(
        project(kept, expressions),
        project(lost, expressions),
        project(all, expressions),
        is_lost_after,
    );
}

/// A filter.
pub proof fn filtered_lose(
    kept: Rows,
    all: Rows,
    conditions: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
    ensures
        has_all_but(filter(kept, conditions), filter(all, conditions), is_lost),
{
    let (some, more) = (filter(kept, conditions), filter(all, conditions));
    assert forall|row: Row| some.count(row) <= more.count(row) by {
        assert(kept.count(row) <= all.count(row));
    }
    assert forall|row: Row| #![trigger more.count(row)] #![trigger is_lost(row)]
        more.count(row) > some.count(row) implies is_lost(row) by {
        assert(all.count(row) > kept.count(row));
    }
}

/// A `UNION ALL`.
pub proof fn united_lose(
    kept: Rows,
    all: Rows,
    other_kept: Rows,
    other_all: Rows,
    is_lost: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        has_all_but(other_kept, other_all, is_lost),
    ensures
        has_all_but(union_all(kept, other_kept), union_all(all, other_all), is_lost),
{
    let (some, more) = (union_all(kept, other_kept), union_all(all, other_all));
    assert forall|row: Row| some.count(row) <= more.count(row) by {
        assert(kept.count(row) <= all.count(row));
        assert(other_kept.count(row) <= other_all.count(row));
    }
    assert forall|row: Row| #![trigger more.count(row)] #![trigger is_lost(row)]
        more.count(row) > some.count(row) implies is_lost(row) by {
        if all.count(row) > kept.count(row) {
        } else {
            assert(other_all.count(row) > other_kept.count(row));
        }
    }
}

/// A join whose two inputs both have fewer rows.
pub proof fn joined_lose(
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
    fewer_of_fewer_have_all_but(
        project(filter(product(kept, other_kept), conditions), outputs),
        project(filter(product(all, other_kept), conditions), outputs),
        project(filter(product(all, other_all), conditions), outputs),
        is_lost_after,
    );
}

/// An aggregate with the column as one of its keys, if none of the rows that it still gets has
/// a value that others are left out for.
pub proof fn aggregated_lose(
    kept: Rows,
    all: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    column: int,
    result_column: int,
    is_kept: spec_fn(Value) -> bool,
)
    requires
        has_all_but(kept, all, is_lost_at(column, is_kept)),
        all_have(kept, column, is_kept),
        0 <= result_column < groups.len(),
        groups[result_column] == Expression::Column(column),
    ensures
        has_all_but(
            aggregate(kept, groups, functions),
            aggregate(all, groups, functions),
            is_lost_at(result_column, is_kept),
        ),
{
    let is_lost = is_lost_at(column, is_kept);
    let is_lost_group = is_lost_at(result_column, is_kept);
    assert forall|row: Row, values: Row|
        all.count(row) > 0 && is_lost(row) implies #[trigger] is_lost_group(
        evaluate_group_key(groups, row) + values,
    ) by {
        let key = evaluate_group_key(groups, row);
        assert(key[result_column] == evaluate(groups[result_column], row));
        assert((key + values)[result_column] == key[result_column]);
    }
    assert(loses_only_lost_groups(all, groups, is_lost, is_lost_group));
    assert forall|row: Row, values: Row| kept.count(row) > 0 implies !#[trigger] is_lost_group(
        evaluate_group_key(groups, row) + values,
    ) by {
        let key = evaluate_group_key(groups, row);
        assert(key[result_column] == evaluate(groups[result_column], row));
        assert((key + values)[result_column] == key[result_column]);
    }
    aggregate_has_all_but(kept, all, groups, functions, is_lost, is_lost_group);
}

} // verus!
