//! The rows of a `DISTINCT`, which a plan has as an aggregate with groups and without
//! functions: the values of the groups on each row that it reads, each once.
//!
//! - `find_source_of_distinct_row`: each of its rows has the values of a row that it read,
//! - `values_of_row_are_distinct_row`: the values of a row that it read are one of its rows,
//! - `distinct_row_is_there_once`: none of its rows is there twice,
//! - `distinct_rows_have_all_but`: read from rows of which some are lost, it has all its rows
//!   but for values of lost rows.

use super::kit_lost_rows::has_all_but;
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The values of `groups` on each of `input`, each once.
pub open spec fn distinct_values(input: Rows, groups: Seq<Expression>) -> Rows {
    aggregate(input, groups, Seq::<AggregateFunction>::empty())
}

/// A row of a `DISTINCT` has the values that `groups` have on a row of the input.
pub proof fn find_source_of_distinct_row(input: Rows, groups: Seq<Expression>, row: Row) -> (source:
    Row)
    requires
        groups.len() > 0,
        distinct_values(input, groups).count(row) > 0,
    ensures
        input.count(source) > 0,
        row == evaluate_group_key(groups, source),
{
    let no_functions = Seq::<AggregateFunction>::empty();
    let key_of = |source: Row| evaluate_group_key(groups, source);
    let keys = input.dom().map(key_of);
    let group_row = |key: Row|
        key + evaluate_aggregates(no_functions, select_group(input, groups, key));
    let group_rows = keys.map(group_row);
    assert(aggregate(input, groups, no_functions) == Multiset::from_set(group_rows));
    assert(group_rows.contains(row));
    keys.lemma_map_contains(group_row, row);
    let key = choose|key: Row| keys.contains(key) && row == group_row(key);
    input.dom().lemma_map_contains(key_of, key);
    let source = choose|source: Row| input.dom().contains(source) && key == key_of(source);
    assert(group_row(key) =~= key);
    input.dom_ensures();
    source
}

/// The values that `groups` have on a row of the input are a row of the `DISTINCT`.
pub proof fn values_of_row_are_distinct_row(input: Rows, groups: Seq<Expression>, source: Row)
    requires
        groups.len() > 0,
        input.count(source) > 0,
    ensures
        distinct_values(input, groups).count(evaluate_group_key(groups, source)) == 1,
{
    let no_functions = Seq::<AggregateFunction>::empty();
    let key_of = |source: Row| evaluate_group_key(groups, source);
    let keys = input.dom().map(key_of);
    let group_row = |key: Row|
        key + evaluate_aggregates(no_functions, select_group(input, groups, key));
    let group_rows = keys.map(group_row);
    let key = key_of(source);
    assert(aggregate(input, groups, no_functions) == Multiset::from_set(group_rows));
    input.dom_ensures();
    input.dom().lemma_map_contains(key_of, key);
    assert(input.dom().contains(source) && key == key_of(source));
    assert(keys.contains(key));
    keys.lemma_map_contains(group_row, key);
    assert(group_row(key) =~= key);
    assert(keys.contains(key) && key == group_row(key));
    assert(group_rows.contains(key));
}

/// No row of a `DISTINCT` is there twice.
pub proof fn distinct_row_is_there_once(input: Rows, groups: Seq<Expression>, row: Row)
    requires
        groups.len() > 0,
    ensures
        distinct_values(input, groups).count(row) <= 1,
{
    if distinct_values(input, groups).count(row) > 0 {
        let source = find_source_of_distinct_row(input, groups, row);
        values_of_row_are_distinct_row(input, groups, source);
    }
}

/// A `DISTINCT` of rows of which some are lost has all rows of the plan's, but for values of
/// lost rows: `is_lost_after` has to be true for the values of `groups` on a lost row.
pub proof fn distinct_rows_have_all_but(
    kept: Rows,
    all: Rows,
    groups: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        groups.len() > 0,
        has_all_but(kept, all, is_lost),
        forall|row: Row|
            #![trigger all.count(row)]
            all.count(row) > 0 && is_lost(row) ==> is_lost_after(evaluate_group_key(groups, row)),
    ensures
        has_all_but(distinct_values(kept, groups), distinct_values(all, groups), is_lost_after),
{
    let (distinct_kept, distinct_all) = (distinct_values(kept, groups), distinct_values(all, groups));
    assert forall|row: Row| distinct_kept.count(row) <= distinct_all.count(row) by {
        distinct_row_is_there_once(kept, groups, row);
        if distinct_kept.count(row) > 0 {
            let source = find_source_of_distinct_row(kept, groups, row);
            assert(kept.count(source) <= all.count(source));
            values_of_row_are_distinct_row(all, groups, source);
        }
    }
    assert forall|row: Row|
        #![trigger distinct_all.count(row)]
        #![trigger is_lost_after(row)]
        distinct_all.count(row) > distinct_kept.count(row) implies is_lost_after(row) by {
        let source = find_source_of_distinct_row(all, groups, row);
        if kept.count(source) > 0 {
            values_of_row_are_distinct_row(kept, groups, source);
            distinct_row_is_there_once(all, groups, row);
        }
        assert(all.count(source) > kept.count(source));
        assert(is_lost(source));
    }
}

} // verus!
