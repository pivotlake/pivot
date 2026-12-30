//! A plan with fewer rows: a step may leave out rows that a later join of the plan drops anyway,
//! and the plan still returns the same rows.
//!
//! `sends_all_but(chain, all, is_lost, types)` says that `chain` sends the rows `all` of the
//! plan except for some rows that are lost: those for which `is_lost` is true may be missing.
//! Which of them are missing can differ from run to run. Each step after it has a lemma here
//! that says the same of the step's chain, with what `is_lost` means for its rows. The join that
//! no lost row passes has a lemma that says its chain sends exactly the rows of the plan.

use super::kit_join_order::{
    for_each_row_of_both, match_of, matches_of, project_both, rows_are_joined_one_by_one,
};
use super::kit_join_sides::for_each_row_creates_both;
use super::kit_rows::{sends_exactly, sends_filtered, sends_joined, sends_projected};
use arrow_array::RecordBatch;
use dispatch::RecordBatchOperatorSpec;
use planner::types::Type;
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, passes_all, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether `kept` has the rows of `all`, each as often, except that rows for which `is_lost` is
/// true can be missing or be there less often.
pub open spec fn has_all_but(kept: Rows, all: Rows, is_lost: spec_fn(Row) -> bool) -> bool {
    &&& kept.subset_of(all)
    &&& forall|row: Row|
        #![trigger all.count(row)]
        #![trigger is_lost(row)]
        all.count(row) > kept.count(row) ==> is_lost(row)
}

/// Whether `chain`, whenever it is finished, has sent the rows `all` except for some of those
/// for which `is_lost` is true, and the columns of all its batches have `types`.
pub open spec fn sends_all_but(
    chain: RecordBatchOperatorSpec,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
    types: Seq<Type>,
) -> bool {
    &&& sends_types(chain, types)
    &&& forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        chain.can_send(sent, true) ==> has_all_but(rows_of_workers(sent), all, is_lost)
}

/// True for no row: no row can be missing.
pub open spec fn is_never_lost() -> spec_fn(Row) -> bool {
    |row: Row| false
}

/// A chain that sends exactly some rows has lost none of them.
pub proof fn all_rows_are_sent(
    chain: RecordBatchOperatorSpec,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
    types: Seq<Type>,
)
    requires
        sends_exactly(chain, all, types),
    ensures
        sends_all_but(chain, all, is_lost, types),
{
}

/// A chain whose rows can not be lost sends them all.
pub proof fn rows_never_lost_are_sent(chain: RecordBatchOperatorSpec, all: Rows, types: Seq<Type>)
    requires
        sends_all_but(chain, all, is_never_lost(), types),
    ensures
        sends_exactly(chain, all, types),
{
    assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        chain.can_send(sent, true) implies rows_of_workers(sent) == all by {
        let kept = rows_of_workers(sent);
        assert(has_all_but(kept, all, is_never_lost()));
        assert forall|row: Row| kept.count(row) == all.count(row) by {
            if all.count(row) > kept.count(row) {
                assert(is_never_lost()(row));
            }
        }
        assert(kept =~= all);
    }
}

/// More rows may be said to be lost than are.
pub proof fn more_rows_can_be_lost(
    chain: RecordBatchOperatorSpec,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
    is_lost_or_not: spec_fn(Row) -> bool,
    types: Seq<Type>,
)
    requires
        sends_all_but(chain, all, is_lost, types),
        forall|row: Row| #[trigger] is_lost(row) ==> is_lost_or_not(row),
    ensures
        sends_all_but(chain, all, is_lost_or_not, types),
{
    assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] chain.can_send(sent, true) implies has_all_but(
        rows_of_workers(sent),
        all,
        is_lost_or_not,
    ) by {
        let kept = rows_of_workers(sent);
        assert(has_all_but(kept, all, is_lost));
        assert forall|row: Row| all.count(row) > kept.count(row) implies is_lost_or_not(row) by {
            assert(is_lost(row));
        }
    }
}

/// The rows that are missing.
pub proof fn find_lost_rows(kept: Rows, all: Rows, is_lost: spec_fn(Row) -> bool) -> (lost: Rows)
    requires
        has_all_but(kept, all, is_lost),
    ensures
        all == kept.add(lost),
        forall|row: Row| lost.count(row) > 0 ==> is_lost(row),
{
    let lost = all.sub(kept);
    assert(all =~= kept.add(lost));
    assert forall|row: Row| lost.count(row) > 0 implies is_lost(row) by {
        assert(all.count(row) > kept.count(row));
    }
    lost
}

/// Rows that are some others and more rows, all of which count as lost, have all but lost rows.
pub proof fn rows_without_lost_have_all_but(
    kept: Rows,
    lost: Rows,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
)
    requires
        all == kept.add(lost),
        forall|row: Row| lost.count(row) > 0 ==> is_lost(row),
    ensures
        has_all_but(kept, all, is_lost),
{
    assert forall|row: Row| all.count(row) > kept.count(row) implies is_lost(row) by {
        assert(lost.count(row) > 0);
    }
}

/// A row that was created for the rows of an input was created for one of them.
pub proof fn find_source_of_created(input: Rows, create: spec_fn(Row) -> Rows, created: Row) -> (source:
    Row)
    requires
        for_each_row(input, create).count(created) > 0,
    ensures
        input.count(source) > 0,
        create(source).count(created) > 0,
    decreases input.len(),
{
    let row = input.choose();
    let rest = input.remove(row);
    if create(row).count(created) > 0 {
        assert(input.count(row) > 0);
        row
    } else {
        let source = find_source_of_created(rest, create, created);
        assert(input.count(source) > 0);
        source
    }
}

/// A row of a projection has the values of the expressions on a row of the input.
pub proof fn find_source_of_projected(input: Rows, expressions: Seq<Expression>, projected: Row) -> (source:
    Row)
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
        let source = find_source_of_projected(rest, expressions, projected);
        assert(input.count(source) > 0);
        source
    }
}

/// The rows of a join whose first input has lost rows: all of the plan's, but for rows made of
/// a lost row. `is_lost_after` has to be true for the row that the join makes of a lost row of
/// `all` and a row of `others`.
pub proof fn join_has_all_but(
    kept: Rows,
    all: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        forall|row: Row, other: Row|
            #![trigger all.count(row), others.count(other)]
            all.count(row) > 0 && is_lost(row) && others.count(other) > 0 && passes_all(
                conditions,
                row + other,
            ) ==> is_lost_after(evaluate_each(outputs, row + other)),
    ensures
        has_all_but(
            project(filter(product(kept, others), conditions), outputs),
            project(filter(product(all, others), conditions), outputs),
            is_lost_after,
        ),
{
    let lost = find_lost_rows(kept, all, is_lost);
    let create = matches_of(others, conditions, outputs);
    rows_are_joined_one_by_one(kept, others, conditions, outputs);
    rows_are_joined_one_by_one(all, others, conditions, outputs);
    for_each_row_of_both(kept, lost, create);
    let lost_after = for_each_row(lost, create);
    assert forall|created: Row| lost_after.count(created) > 0 implies is_lost_after(created) by {
        let row = find_source_of_created(lost, create, created);
        let other = find_source_of_created(others, match_of(conditions, outputs, row), created);
        assert(all.count(row) > 0 && is_lost(row) && others.count(other) > 0);
    }
    rows_without_lost_have_all_but(
        for_each_row(kept, create),
        lost_after,
        for_each_row(all, create),
        is_lost_after,
    );
}

/// The same for a join whose second input has lost rows.
pub proof fn join_with_lost_has_all_but(
    others: Rows,
    kept: Rows,
    all: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        forall|other: Row, row: Row|
            #![trigger others.count(other), all.count(row)]
            all.count(row) > 0 && is_lost(row) && others.count(other) > 0 && passes_all(
                conditions,
                other + row,
            ) ==> is_lost_after(evaluate_each(outputs, other + row)),
    ensures
        has_all_but(
            project(filter(product(others, kept), conditions), outputs),
            project(filter(product(others, all), conditions), outputs),
            is_lost_after,
        ),
{
    let lost = find_lost_rows(kept, all, is_lost);
    let create_all = matches_of(all, conditions, outputs);
    let create_kept = matches_of(kept, conditions, outputs);
    let create_lost = matches_of(lost, conditions, outputs);
    rows_are_joined_one_by_one(others, kept, conditions, outputs);
    rows_are_joined_one_by_one(others, all, conditions, outputs);
    assert forall|other: Row| others.count(other) > 0 implies #[trigger] create_all(other)
        == create_kept(other).add(create_lost(other)) by {
        for_each_row_of_both(kept, lost, match_of(conditions, outputs, other));
    }
    for_each_row_creates_both(others, create_all, create_kept, create_lost);
    let lost_after = for_each_row(others, create_lost);
    assert forall|created: Row| lost_after.count(created) > 0 implies is_lost_after(created) by {
        let other = find_source_of_created(others, create_lost, created);
        let row = find_source_of_created(lost, match_of(conditions, outputs, other), created);
        assert(all.count(row) > 0 && is_lost(row) && others.count(other) > 0);
    }
    rows_without_lost_have_all_but(
        for_each_row(others, create_kept),
        lost_after,
        for_each_row(others, create_all),
        is_lost_after,
    );
}

/// A join whose first input has lost rows sends all rows of the plan's join, but for the rows
/// made of a lost row: `is_lost_after` has to be true for the row that the join makes of a lost
/// row and a row of `others`.
pub proof fn join_loses_no_other_rows(
    joined: RecordBatchOperatorSpec,
    (first, all, is_lost, first_types): (
        RecordBatchOperatorSpec,
        Rows,
        spec_fn(Row) -> bool,
        Seq<Type>,
    ),
    (second, others, second_types): (RecordBatchOperatorSpec, Rows, Seq<Type>),
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    is_lost_after: spec_fn(Row) -> bool,
    joined_types: Seq<Type>,
)
    requires
        sends_joined(joined, first, second, conditions, outputs),
        sends_types(joined, joined_types),
        sends_all_but(first, all, is_lost, first_types),
        sends_exactly(second, others, second_types),
        forall|row: Row, other: Row|
            #![trigger all.count(row), others.count(other)]
            all.count(row) > 0 && is_lost(row) && others.count(other) > 0 && passes_all(
                conditions,
                row + other,
            ) ==> is_lost_after(evaluate_each(outputs, row + other)),
    ensures
        sends_all_but(
            joined,
            project(filter(product(all, others), conditions), outputs),
            is_lost_after,
            joined_types,
        ),
{
    assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] joined.can_send(sent, true) implies has_all_but(
        rows_of_workers(sent),
        project(filter(product(all, others), conditions), outputs),
        is_lost_after,
    ) by {
        let (first_taken, second_taken) = choose|
            first_taken: Seq<Seq<RecordBatch>>,
            second_taken: Seq<Seq<RecordBatch>>,
        |
            {
                &&& #[trigger] first.can_send(first_taken, true)
                &&& #[trigger] second.can_send(second_taken, true)
                &&& rows_of_workers(sent) == project(
                    filter(
                        product(rows_of_workers(first_taken), rows_of_workers(second_taken)),
                        conditions,
                    ),
                    outputs,
                )
            };
        join_has_all_but(
            rows_of_workers(first_taken),
            all,
            others,
            conditions,
            outputs,
            is_lost,
            is_lost_after,
        );
    }
}

/// The same for a join whose second input has lost rows.
pub proof fn join_with_lost_loses_no_other_rows(
    joined: RecordBatchOperatorSpec,
    (first, others, first_types): (RecordBatchOperatorSpec, Rows, Seq<Type>),
    (second, all, is_lost, second_types): (
        RecordBatchOperatorSpec,
        Rows,
        spec_fn(Row) -> bool,
        Seq<Type>,
    ),
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    is_lost_after: spec_fn(Row) -> bool,
    joined_types: Seq<Type>,
)
    requires
        sends_joined(joined, first, second, conditions, outputs),
        sends_types(joined, joined_types),
        sends_exactly(first, others, first_types),
        sends_all_but(second, all, is_lost, second_types),
        forall|other: Row, row: Row|
            #![trigger others.count(other), all.count(row)]
            all.count(row) > 0 && is_lost(row) && others.count(other) > 0 && passes_all(
                conditions,
                other + row,
            ) ==> is_lost_after(evaluate_each(outputs, other + row)),
    ensures
        sends_all_but(
            joined,
            project(filter(product(others, all), conditions), outputs),
            is_lost_after,
            joined_types,
        ),
{
    assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] joined.can_send(sent, true) implies has_all_but(
        rows_of_workers(sent),
        project(filter(product(others, all), conditions), outputs),
        is_lost_after,
    ) by {
        let (first_taken, second_taken) = choose|
            first_taken: Seq<Seq<RecordBatch>>,
            second_taken: Seq<Seq<RecordBatch>>,
        |
            {
                &&& #[trigger] first.can_send(first_taken, true)
                &&& #[trigger] second.can_send(second_taken, true)
                &&& rows_of_workers(sent) == project(
                    filter(
                        product(rows_of_workers(first_taken), rows_of_workers(second_taken)),
                        conditions,
                    ),
                    outputs,
                )
            };
        join_with_lost_has_all_but(
            others,
            rows_of_workers(second_taken),
            all,
            conditions,
            outputs,
            is_lost,
            is_lost_after,
        );
    }
}

/// A join whose first input has lost only rows that match no row of `others` sends exactly the
/// rows of the plan's join.
pub proof fn join_misses_no_row(
    joined: RecordBatchOperatorSpec,
    (first, all, is_lost, first_types): (
        RecordBatchOperatorSpec,
        Rows,
        spec_fn(Row) -> bool,
        Seq<Type>,
    ),
    (second, others, second_types): (RecordBatchOperatorSpec, Rows, Seq<Type>),
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    joined_types: Seq<Type>,
)
    requires
        sends_joined(joined, first, second, conditions, outputs),
        sends_types(joined, joined_types),
        sends_all_but(first, all, is_lost, first_types),
        sends_exactly(second, others, second_types),
        forall|row: Row, other: Row|
            #![trigger all.count(row), others.count(other)]
            all.count(row) > 0 && is_lost(row) && others.count(other) > 0 ==> !passes_all(
                conditions,
                row + other,
            ),
    ensures
        sends_exactly(
            joined,
            project(filter(product(all, others), conditions), outputs),
            joined_types,
        ),
{
    join_loses_no_other_rows(
        joined,
        (first, all, is_lost, first_types),
        (second, others, second_types),
        conditions,
        outputs,
        is_never_lost(),
        joined_types,
    );
    rows_never_lost_are_sent(
        joined,
        project(filter(product(all, others), conditions), outputs),
        joined_types,
    );
}

/// The same for a join whose second input has lost rows.
pub proof fn join_with_lost_misses_no_row(
    joined: RecordBatchOperatorSpec,
    (first, others, first_types): (RecordBatchOperatorSpec, Rows, Seq<Type>),
    (second, all, is_lost, second_types): (
        RecordBatchOperatorSpec,
        Rows,
        spec_fn(Row) -> bool,
        Seq<Type>,
    ),
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    joined_types: Seq<Type>,
)
    requires
        sends_joined(joined, first, second, conditions, outputs),
        sends_types(joined, joined_types),
        sends_exactly(first, others, first_types),
        sends_all_but(second, all, is_lost, second_types),
        forall|other: Row, row: Row|
            #![trigger others.count(other), all.count(row)]
            all.count(row) > 0 && is_lost(row) && others.count(other) > 0 ==> !passes_all(
                conditions,
                other + row,
            ),
    ensures
        sends_exactly(
            joined,
            project(filter(product(others, all), conditions), outputs),
            joined_types,
        ),
{
    join_with_lost_loses_no_other_rows(
        joined,
        (first, others, first_types),
        (second, all, is_lost, second_types),
        conditions,
        outputs,
        is_never_lost(),
        joined_types,
    );
    rows_never_lost_are_sent(
        joined,
        project(filter(product(others, all), conditions), outputs),
        joined_types,
    );
}

/// A filter of a chain that has lost rows sends all rows of the plan's filter, but for lost
/// rows.
pub proof fn filter_loses_no_other_rows(
    kept: RecordBatchOperatorSpec,
    chain: RecordBatchOperatorSpec,
    all: Rows,
    conditions: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    types: Seq<Type>,
)
    requires
        sends_filtered(kept, chain, conditions),
        sends_types(kept, types),
        sends_all_but(chain, all, is_lost, types),
    ensures
        sends_all_but(kept, filter(all, conditions), is_lost, types),
{
    assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] kept.can_send(sent, true) implies has_all_but(
        rows_of_workers(sent),
        filter(all, conditions),
        is_lost,
    ) by {
        let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
            chain.can_send(taken, true) && rows_of_workers(sent) == filter(
                rows_of_workers(taken),
                conditions,
            );
        let rows = rows_of_workers(taken);
        assert(has_all_but(rows, all, is_lost));
        assert forall|row: Row|
            filter(all, conditions).count(row) > filter(rows, conditions).count(row) implies is_lost(
            row,
        ) by {
            assert(all.count(row) > rows.count(row));
        }
    }
}

/// A projection of a chain that has lost rows sends all rows of the plan's projection, but for
/// those of lost rows: `is_lost_after` has to be true for the values of the expressions on a
/// lost row.
pub proof fn projection_loses_no_other_rows(
    projected: RecordBatchOperatorSpec,
    chain: RecordBatchOperatorSpec,
    all: Rows,
    expressions: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_after: spec_fn(Row) -> bool,
    types: Seq<Type>,
    projected_types: Seq<Type>,
)
    requires
        sends_projected(projected, chain, expressions),
        sends_types(projected, projected_types),
        sends_all_but(chain, all, is_lost, types),
        forall|row: Row|
            #![trigger all.count(row)]
            all.count(row) > 0 && is_lost(row) ==> is_lost_after(evaluate_each(expressions, row)),
    ensures
        sends_all_but(projected, project(all, expressions), is_lost_after, projected_types),
{
    assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        projected.can_send(sent, true) implies has_all_but(
        rows_of_workers(sent),
        project(all, expressions),
        is_lost_after,
    ) by {
        let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
            chain.can_send(taken, true) && rows_of_workers(sent) == project(
                rows_of_workers(taken),
                expressions,
            );
        let rows = rows_of_workers(taken);
        let lost = find_lost_rows(rows, all, is_lost);
        project_both(rows, lost, expressions);
        let lost_after = project(lost, expressions);
        assert forall|row: Row| lost_after.count(row) > 0 implies is_lost_after(row) by {
            let source = find_source_of_projected(lost, expressions, row);
            assert(all.count(source) > 0 && is_lost(source));
        }
        rows_without_lost_have_all_but(
            project(rows, expressions),
            lost_after,
            project(all, expressions),
            is_lost_after,
        );
    }
}

/// The two rows that a row of a join is made of.
pub proof fn find_pair_of_joined_row(
    rows: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    joined: Row,
) -> (pair: (Row, Row))
    requires
        project(filter(product(rows, others), conditions), outputs).count(joined) > 0,
    ensures
        rows.count(pair.0) > 0,
        others.count(pair.1) > 0,
        passes_all(conditions, pair.0 + pair.1),
        evaluate_each(outputs, pair.0 + pair.1) == joined,
{
    rows_are_joined_one_by_one(rows, others, conditions, outputs);
    let row = find_source_of_created(rows, matches_of(others, conditions, outputs), joined);
    let other = find_source_of_created(others, match_of(conditions, outputs, row), joined);
    (row, other)
}

} // verus!
