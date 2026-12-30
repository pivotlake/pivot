//! Lost rows under an aggregate, and under a filter with a projection.
//!
//! `has_all_but(kept, all, is_lost)` says that `kept` has the rows of `all` but for some that
//! count as lost. An aggregate over `kept` returns the row of the plan for every group that has
//! lost no row. So if a lost row is always in a group that counts as lost, by its key alone,
//! the aggregate over `kept` and the one over `all` have the same rows among those whose group
//! does not count as lost:
//!
//! - `filter_drops_lost_groups`: a filter after the aggregate that no row of a lost group
//!   passes returns the rows of the plan,
//! - `aggregate_has_all_but`: if `kept` has no row at all of a group that counts as lost, the
//!   aggregate over it has all rows of the plan's but for those of lost groups,
//! - `selection_drops_lost_groups` is `filter_drops_lost_groups` for a plan that has a
//!   projection between the aggregate and the filter,
//! - `selection_has_all_but` is the step for a filter with a projection after it.

use super::kit_join_order::project_both;
use super::kit_lost_rows::{has_all_but, is_never_lost};
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::multiset::Multiset::dom_ensures,
    vstd::set::group_set_lemmas,
    vstd::set::Set::lemma_map_contains,
};

/// The row that an aggregate returns for the group of `key`.
pub open spec fn row_of_group(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    key: Row,
) -> Row {
    key + evaluate_aggregates(functions, select_group(input, groups, key))
}

/// Whether `row` is what the aggregate returns for the group of a row of `input`.
pub open spec fn is_row_of_a_group(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    row: Row,
) -> bool {
    exists|source: Row|
        #![trigger input.count(source)]
        input.count(source) > 0 && row == row_of_group(
            input,
            groups,
            functions,
            evaluate_group_key(groups, source),
        )
}

/// An aggregate with keys returns one row for the group of each row of its input, and no
/// other row.
pub proof fn aggregate_returns_row_of_each_group(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    row: Row,
)
    requires
        groups.len() > 0,
    ensures
        aggregate(input, groups, functions).count(row) == if is_row_of_a_group(
            input,
            groups,
            functions,
            row,
        ) {
            1nat
        } else {
            0nat
        },
{
    let key_of = |row: Row| evaluate_group_key(groups, row);
    let keys = input.dom().map(key_of);
    let group_row = |key: Row|
        key + evaluate_aggregates(functions, select_group(input, groups, key));
    let returned = keys.map(group_row);
    assert(aggregate(input, groups, functions) == Multiset::from_set(returned));
    if returned.contains(row) {
        let key = choose|key: Row| keys.contains(key) && group_row(key) == row;
        let source = choose|source: Row| input.dom().contains(source) && key_of(source) == key;
        assert(input.count(source) > 0);
        assert(row == row_of_group(input, groups, functions, evaluate_group_key(groups, source)));
    }
    if is_row_of_a_group(input, groups, functions, row) {
        let source = choose|source: Row|
            #![trigger input.count(source)]
            input.count(source) > 0 && row == row_of_group(
                input,
                groups,
                functions,
                evaluate_group_key(groups, source),
            );
        assert(input.dom().contains(source));
        assert(keys.contains(key_of(source)));
        assert(group_row(key_of(source)) == row);
        assert(returned.contains(row));
    }
}

/// Whether every lost row of `all` is in a group that counts as lost, whatever the aggregate
/// returns for it.
pub open spec fn loses_only_lost_groups(
    all: Rows,
    groups: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_group: spec_fn(Row) -> bool,
) -> bool {
    forall|row: Row, values: Row|
        all.count(row) > 0 && is_lost(row) ==> #[trigger] is_lost_group(
            evaluate_group_key(groups, row) + values,
        )
}

/// The group of a key is whole in `kept` if the row that an aggregate returns for it does not
/// count as lost.
proof fn group_that_is_not_lost_is_whole(
    kept: Rows,
    all: Rows,
    groups: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_group: spec_fn(Row) -> bool,
    key: Row,
    values: Row,
)
    requires
        has_all_but(kept, all, is_lost),
        loses_only_lost_groups(all, groups, is_lost, is_lost_group),
        !is_lost_group(key + values),
    ensures
        select_group(kept, groups, key) == select_group(all, groups, key),
{
    assert forall|row: Row|
        select_group(kept, groups, key).count(row) == select_group(all, groups, key).count(
            row,
        ) by {
        if evaluate_group_key(groups, row) == key && all.count(row) > kept.count(row) {
            assert(is_lost(row));
            assert(is_lost_group(evaluate_group_key(groups, row) + values));
        }
        assert(kept.count(row) <= all.count(row));
    }
    assert(select_group(kept, groups, key) =~= select_group(all, groups, key));
}

/// The aggregate over `kept` has a row that does not count as lost as often as the aggregate
/// over `all`.
pub proof fn aggregates_have_the_same_rows_never_lost(
    kept: Rows,
    all: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_group: spec_fn(Row) -> bool,
    row: Row,
)
    requires
        groups.len() > 0,
        has_all_but(kept, all, is_lost),
        loses_only_lost_groups(all, groups, is_lost, is_lost_group),
        !is_lost_group(row),
    ensures
        aggregate(kept, groups, functions).count(row) == aggregate(all, groups, functions).count(
            row,
        ),
{
    aggregate_returns_row_of_each_group(kept, groups, functions, row);
    aggregate_returns_row_of_each_group(all, groups, functions, row);
    if is_row_of_a_group(kept, groups, functions, row) {
        let source = choose|source: Row|
            #![trigger kept.count(source)]
            kept.count(source) > 0 && row == row_of_group(
                kept,
                groups,
                functions,
                evaluate_group_key(groups, source),
            );
        let key = evaluate_group_key(groups, source);
        let values = evaluate_aggregates(functions, select_group(kept, groups, key));
        group_that_is_not_lost_is_whole(kept, all, groups, is_lost, is_lost_group, key, values);
        assert(kept.count(source) <= all.count(source));
        assert(all.count(source) > 0);
        assert(row == row_of_group(all, groups, functions, evaluate_group_key(groups, source)));
    }
    if is_row_of_a_group(all, groups, functions, row) {
        let source = choose|source: Row|
            #![trigger all.count(source)]
            all.count(source) > 0 && row == row_of_group(
                all,
                groups,
                functions,
                evaluate_group_key(groups, source),
            );
        let key = evaluate_group_key(groups, source);
        let values = evaluate_aggregates(functions, select_group(all, groups, key));
        group_that_is_not_lost_is_whole(kept, all, groups, is_lost, is_lost_group, key, values);
        if kept.count(source) == 0 {
            assert(is_lost(source));
            assert(is_lost_group(evaluate_group_key(groups, source) + values));
        }
        assert(kept.count(source) > 0);
        assert(row == row_of_group(kept, groups, functions, evaluate_group_key(groups, source)));
    }
}

/// A filter after an aggregate that no row of a lost group passes returns the rows of the
/// plan, although the aggregate ran without the lost rows.
pub proof fn filter_drops_lost_groups(
    kept: Rows,
    all: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_group: spec_fn(Row) -> bool,
    conditions: Seq<Expression>,
)
    requires
        groups.len() > 0,
        has_all_but(kept, all, is_lost),
        loses_only_lost_groups(all, groups, is_lost, is_lost_group),
        forall|row: Row| #[trigger] passes_all(conditions, row) ==> !is_lost_group(row),
    ensures
        filter(aggregate(kept, groups, functions), conditions) == filter(
            aggregate(all, groups, functions),
            conditions,
        ),
{
    let of_kept = filter(aggregate(kept, groups, functions), conditions);
    let of_all = filter(aggregate(all, groups, functions), conditions);
    assert forall|row: Row| of_kept.count(row) == of_all.count(row) by {
        if passes_all(conditions, row) {
            aggregates_have_the_same_rows_never_lost(
                kept,
                all,
                groups,
                functions,
                is_lost,
                is_lost_group,
                row,
            );
        }
    }
    assert(of_kept =~= of_all);
}

/// If `kept` has no row of a group that counts as lost, the aggregate over it has the rows of
/// the aggregate over `all`, but for those of lost groups.
pub proof fn aggregate_has_all_but(
    kept: Rows,
    all: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_group: spec_fn(Row) -> bool,
)
    requires
        groups.len() > 0,
        has_all_but(kept, all, is_lost),
        loses_only_lost_groups(all, groups, is_lost, is_lost_group),
        forall|row: Row, values: Row|
            kept.count(row) > 0 ==> !#[trigger] is_lost_group(
                evaluate_group_key(groups, row) + values,
            ),
    ensures
        has_all_but(
            aggregate(kept, groups, functions),
            aggregate(all, groups, functions),
            is_lost_group,
        ),
{
    let of_kept = aggregate(kept, groups, functions);
    let of_all = aggregate(all, groups, functions);
    assert forall|row: Row| of_kept.count(row) <= of_all.count(row) && (of_all.count(row)
        > of_kept.count(row) ==> is_lost_group(row)) by {
        if is_lost_group(row) {
            aggregate_returns_row_of_each_group(kept, groups, functions, row);
            if is_row_of_a_group(kept, groups, functions, row) {
                let source = choose|source: Row|
                    #![trigger kept.count(source)]
                    kept.count(source) > 0 && row == row_of_group(
                        kept,
                        groups,
                        functions,
                        evaluate_group_key(groups, source),
                    );
                let key = evaluate_group_key(groups, source);
                let values = evaluate_aggregates(functions, select_group(kept, groups, key));
                assert(!is_lost_group(evaluate_group_key(groups, source) + values));
            }
        } else {
            aggregates_have_the_same_rows_never_lost(
                kept,
                all,
                groups,
                functions,
                is_lost,
                is_lost_group,
                row,
            );
        }
    }
}

/// A row of a projection is made of a row of its input.
pub proof fn find_source_of_projected_row(
    input: Rows,
    expressions: Seq<Expression>,
    projected: Row,
) -> (source: Row)
    requires
        project(input, expressions).count(projected) > 0,
    ensures
        input.count(source) > 0,
        evaluate_each(expressions, source) == projected,
    decreases input.len(),
{
    let row = input.choose();
    let rest = input.remove(row);
    if evaluate_each(expressions, row) == projected {
        assert(input.count(row) > 0);
        row
    } else {
        let source = find_source_of_projected_row(rest, expressions, projected);
        assert(input.count(source) > 0);
        source
    }
}

/// A filter with a projection after it, over rows of which some are lost: it returns all rows
/// of the plan's, but for rows made of a lost row.
pub proof fn selection_has_all_but(
    kept: Rows,
    all: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        forall|row: Row|
            #![trigger all.count(row)]
            all.count(row) > 0 && is_lost(row) && passes_all(conditions, row) ==> is_lost_after(
                evaluate_each(outputs, row),
            ),
    ensures
        has_all_but(
            project(filter(kept, conditions), outputs),
            project(filter(all, conditions), outputs),
            is_lost_after,
        ),
{
    let lost = all.sub(kept);
    assert(all =~= kept.add(lost));
    assert(filter(kept.add(lost), conditions) =~= filter(kept, conditions).add(
        filter(lost, conditions),
    ));
    project_both(filter(kept, conditions), filter(lost, conditions), outputs);
    let of_kept = project(filter(kept, conditions), outputs);
    let of_lost = project(filter(lost, conditions), outputs);
    let of_all = project(filter(all, conditions), outputs);
    assert(of_all == of_kept.add(of_lost));
    assert forall|row: Row| of_all.count(row) > of_kept.count(row) implies is_lost_after(row) by {
        assert(of_lost.count(row) > 0);
        let source = find_source_of_projected_row(filter(lost, conditions), outputs, row);
        assert(lost.count(source) > 0);
        assert(all.count(source) > kept.count(source));
        assert(is_lost(source));
    }
}

/// A projection, and then a filter and a projection, over rows of which some are lost: they
/// return the rows of the plan if no row passes the filter that is made of a lost row.
proof fn rows_that_fail_later_can_be_lost(
    kept: Rows,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
    columns: Seq<Expression>,
    (conditions, outputs): (Seq<Expression>, Seq<Expression>),
)
    requires
        has_all_but(kept, all, is_lost),
        forall|row: Row| #[trigger]
            passes_all(conditions, evaluate_each(columns, row)) ==> !is_lost(row),
    ensures
        project(filter(project(kept, columns), conditions), outputs) == project(
            filter(project(all, columns), conditions),
            outputs,
        ),
{
    let fails = |row: Row| !passes_all(conditions, row);
    let no_conditions = Seq::<Expression>::empty();
    assert(filter(kept, no_conditions) =~= kept);
    assert(filter(all, no_conditions) =~= all);
    selection_has_all_but(kept, all, no_conditions, columns, is_lost, fails);
    let selected_of_kept = project(filter(project(kept, columns), conditions), outputs);
    let selected_of_all = project(filter(project(all, columns), conditions), outputs);
    selection_has_all_but(
        project(kept, columns),
        project(all, columns),
        conditions,
        outputs,
        fails,
        is_never_lost(),
    );
    assert forall|row: Row| selected_of_kept.count(row) == selected_of_all.count(row) by {
        if selected_of_all.count(row) > selected_of_kept.count(row) {
            assert(is_never_lost()(row));
        }
    }
    assert(selected_of_kept =~= selected_of_all);
}

/// A projection, a filter and a projection after an aggregate return the rows of the plan,
/// although the aggregate ran without the lost rows, if no row of a lost group passes the
/// filter. `columns` are those of the projection before the filter.
pub proof fn selection_drops_lost_groups(
    kept: Rows,
    all: Rows,
    (groups, functions): (Seq<Expression>, Seq<AggregateFunction>),
    is_lost: spec_fn(Row) -> bool,
    is_lost_group: spec_fn(Row) -> bool,
    columns: Seq<Expression>,
    (conditions, outputs): (Seq<Expression>, Seq<Expression>),
)
    requires
        groups.len() > 0,
        has_all_but(kept, all, is_lost),
        loses_only_lost_groups(all, groups, is_lost, is_lost_group),
        forall|row: Row| #[trigger]
            passes_all(conditions, evaluate_each(columns, row)) ==> !is_lost_group(row),
    ensures
        project(
            filter(project(aggregate(kept, groups, functions), columns), conditions),
            outputs,
        ) == project(
            filter(project(aggregate(all, groups, functions), columns), conditions),
            outputs,
        ),
{
    let of_kept = aggregate(kept, groups, functions);
    let of_all = aggregate(all, groups, functions);
    let is_whole = |row: Row| !is_lost_group(row);
    let whole = of_all.filter(is_whole);
    assert forall|row: Row| of_kept.filter(is_whole).count(row) == whole.count(row) by {
        if is_whole(row) {
            aggregates_have_the_same_rows_never_lost(
                kept,
                all,
                groups,
                functions,
                is_lost,
                is_lost_group,
                row,
            );
        }
    }
    assert(of_kept.filter(is_whole) =~= whole);
    rows_that_fail_later_can_be_lost(whole, of_kept, is_lost_group, columns, (conditions, outputs));
    rows_that_fail_later_can_be_lost(whole, of_all, is_lost_group, columns, (conditions, outputs));
}

} // verus!
