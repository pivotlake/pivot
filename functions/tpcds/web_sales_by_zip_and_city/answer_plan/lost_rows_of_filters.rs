//! Filters, projections and marks of rows of which some are lost, and a filter in two parts,
//! for inputs whose rows are known exactly. This goes with `lost_rows_of_both`, which has the
//! joins.
//!
//! - `filter_has_all_but`: a filter has all rows but those that fail its conditions,
//! - `passing_rows_are_the_filter`: rows that all pass the conditions, and lack only rows that
//!   fail them, are the filter of all rows,
//! - `filter_drops_lost_rows`: a filter that no lost row passes returns the rows of the plan,
//! - `projected_rows_have_all_but`, `marked_rows_have_all_but`: a projection and a mark join of
//!   rows with lost rows,
//! - `more_rows_count_as_lost`, `rows_are_lost_for_either`: a wider meaning of "lost",
//! - `filter_is_in_two_parts`: the rows that pass some conditions are those of them that pass
//!   `first`, and those that pass `others`, if every row passes exactly one of the two.

use super::kit_join_order::{for_each_row_of_both, project_both};
use super::kit_lost_rows::has_all_but;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::{find_mark, mark_join};
use sql_semantics::sql::operator::{
    evaluate_each, filter, for_each_row, passes_all, project, union_all,
};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for the rows that do not pass all of `conditions`.
pub open spec fn fails(conditions: Seq<Expression>) -> spec_fn(Row) -> bool {
    |row: Row| !passes_all(conditions, row)
}

/// The rows that are missing.
proof fn find_lost_rows(kept: Rows, all: Rows, is_lost: spec_fn(Row) -> bool) -> (lost: Rows)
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
proof fn rows_without_lost_have_all_but(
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

/// The row that a row of a projection has the values of.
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

/// What a mark join makes of one row.
pub open spec fn mark_of(others: Rows, is_same: Expression) -> spec_fn(Row) -> Rows {
    |row: Row| Multiset::singleton(row.push(find_mark(row, others, is_same)))
}

/// A mark join makes one row of each row.
pub proof fn rows_are_marked_one_by_one(input: Rows, others: Rows, is_same: Expression)
    ensures
        mark_join(input, others, is_same) == for_each_row(input, mark_of(others, is_same)),
    decreases input.len(),
{
    if input.len() > 0 {
        let row = input.choose();
        rows_are_marked_one_by_one(input.remove(row), others, is_same);
        assert(mark_join(input, others, is_same) =~= for_each_row(input, mark_of(others, is_same)));
    }
}

/// The row that a row of a mark join is the marked one of.
pub proof fn find_source_of_marked(input: Rows, others: Rows, is_same: Expression, marked: Row) -> (source:
    Row)
    requires
        mark_join(input, others, is_same).count(marked) > 0,
    ensures
        input.count(source) > 0,
        marked == source.push(find_mark(source, others, is_same)),
{
    rows_are_marked_one_by_one(input, others, is_same);
    find_source_of_created(input, mark_of(others, is_same), marked)
}

/// A filter has all rows but those that fail its conditions, and every row that passes them.
pub proof fn filter_has_all_but(all: Rows, conditions: Seq<Expression>)
    ensures
        has_all_but(filter(all, conditions), all, fails(conditions)),
        forall|row: Row|
            #![trigger all.count(row)]
            all.count(row) > 0 && passes_all(conditions, row) ==> filter(all, conditions).count(row)
                > 0,
{
}

/// Rows that all pass the conditions, and lack only rows that fail them, are the filter.
pub proof fn passing_rows_are_the_filter(kept: Rows, all: Rows, conditions: Seq<Expression>)
    requires
        has_all_but(kept, all, fails(conditions)),
        forall|row: Row| #[trigger] kept.count(row) > 0 ==> passes_all(conditions, row),
    ensures
        kept == filter(all, conditions),
{
    let passing = filter(all, conditions);
    assert forall|row: Row| kept.count(row) == passing.count(row) by {
        if passes_all(conditions, row) {
            if all.count(row) > kept.count(row) {
                assert(fails(conditions)(row));
            }
        } else if kept.count(row) > 0 {
            assert(passes_all(conditions, row));
        }
    }
    assert(kept =~= passing);
}

/// A filter that no lost row passes returns the rows of the plan.
pub proof fn filter_drops_lost_rows(
    kept: Rows,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
    conditions: Seq<Expression>,
)
    requires
        has_all_but(kept, all, is_lost),
        forall|row: Row|
            #![trigger all.count(row)]
            all.count(row) > 0 && is_lost(row) ==> !passes_all(conditions, row),
    ensures
        filter(kept, conditions) == filter(all, conditions),
{
    assert forall|row: Row|
        filter(kept, conditions).count(row) == filter(all, conditions).count(row) by {
        if passes_all(conditions, row) && all.count(row) > kept.count(row) {
            assert(is_lost(row));
        }
    }
    assert(filter(kept, conditions) =~= filter(all, conditions));
}

/// Rows that lack only lost rows lack only rows that count as lost in a wider meaning.
pub proof fn more_rows_count_as_lost(
    kept: Rows,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
    is_also_lost: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        forall|row: Row|
            #![trigger all.count(row)]
            all.count(row) > 0 && is_lost(row) ==> is_also_lost(row),
    ensures
        has_all_but(kept, all, is_also_lost),
{
    assert forall|row: Row| all.count(row) > kept.count(row) implies is_also_lost(row) by {
        assert(is_lost(row));
    }
}

/// Rows that are lost in two steps, each for a reason of its own, are lost for either.
pub proof fn rows_are_lost_for_either(
    kept: Rows,
    between: Rows,
    all: Rows,
    is_lost_first: spec_fn(Row) -> bool,
    is_lost_then: spec_fn(Row) -> bool,
    is_lost: spec_fn(Row) -> bool,
)
    requires
        has_all_but(between, all, is_lost_first),
        has_all_but(kept, between, is_lost_then),
        forall|row: Row|
            #![trigger all.count(row)]
            all.count(row) > 0 && (is_lost_first(row) || is_lost_then(row)) ==> is_lost(row),
    ensures
        has_all_but(kept, all, is_lost),
{
    assert forall|row: Row| all.count(row) > kept.count(row) implies is_lost(row) by {
        if all.count(row) > between.count(row) {
            assert(is_lost_first(row));
        } else {
            assert(between.count(row) > kept.count(row));
            assert(is_lost_then(row));
        }
    }
}

/// The projection of rows with lost rows: all of the plan's, but for the values of the
/// expressions on lost rows.
pub proof fn projected_rows_have_all_but(
    kept: Rows,
    all: Rows,
    expressions: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        forall|row: Row|
            #![trigger all.count(row)]
            all.count(row) > 0 && is_lost(row) ==> is_lost_after(evaluate_each(expressions, row)),
    ensures
        has_all_but(project(kept, expressions), project(all, expressions), is_lost_after),
{
    let lost = find_lost_rows(kept, all, is_lost);
    project_both(kept, lost, expressions);
    let lost_after = project(lost, expressions);
    assert forall|row: Row| lost_after.count(row) > 0 implies is_lost_after(row) by {
        let source = find_source_of_projected(lost, expressions, row);
        assert(all.count(source) > 0 && is_lost(source));
    }
    rows_without_lost_have_all_but(
        project(kept, expressions),
        lost_after,
        project(all, expressions),
        is_lost_after,
    );
}

/// The mark join of rows with lost rows: all of the plan's, but for the marked lost rows.
pub proof fn marked_rows_have_all_but(
    kept: Rows,
    all: Rows,
    others: Rows,
    is_same: Expression,
    is_lost: spec_fn(Row) -> bool,
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        forall|row: Row|
            #![trigger all.count(row)]
            all.count(row) > 0 && is_lost(row) ==> is_lost_after(
                row.push(find_mark(row, others, is_same)),
            ),
    ensures
        has_all_but(
            mark_join(kept, others, is_same),
            mark_join(all, others, is_same),
            is_lost_after,
        ),
{
    let lost = find_lost_rows(kept, all, is_lost);
    let create = mark_of(others, is_same);
    rows_are_marked_one_by_one(kept, others, is_same);
    rows_are_marked_one_by_one(all, others, is_same);
    for_each_row_of_both(kept, lost, create);
    let lost_after = for_each_row(lost, create);
    assert forall|row: Row| lost_after.count(row) > 0 implies is_lost_after(row) by {
        let source = find_source_of_created(lost, create, row);
        assert(all.count(source) > 0 && is_lost(source));
        assert(row == source.push(find_mark(source, others, is_same)));
    }
    rows_without_lost_have_all_but(
        for_each_row(kept, create),
        lost_after,
        for_each_row(all, create),
        is_lost_after,
    );
}

/// A row passes two lists of conditions if it passes each.
pub proof fn both_lists_are_passed(first: Seq<Expression>, second: Seq<Expression>, row: Row)
    ensures
        passes_all(first + second, row) == (passes_all(first, row) && passes_all(second, row)),
{
    let both = first + second;
    if passes_all(first, row) && passes_all(second, row) {
        assert forall|i: int| 0 <= i < both.len() implies #[trigger] evaluate(both[i], row)
            == sql_semantics::sql::value::Value::Boolean(true) by {
            if i < first.len() {
                assert(both[i] == first[i]);
            } else {
                assert(both[i] == second[i - first.len()]);
            }
        }
    }
    if passes_all(both, row) {
        assert forall|i: int| 0 <= i < first.len() implies #[trigger] evaluate(first[i], row)
            == sql_semantics::sql::value::Value::Boolean(true) by {
            assert(both[i] == first[i]);
        }
        assert forall|i: int| 0 <= i < second.len() implies #[trigger] evaluate(second[i], row)
            == sql_semantics::sql::value::Value::Boolean(true) by {
            assert(both[first.len() + i] == second[i]);
        }
    }
}

/// The rows that pass some conditions are those among the rows passing `first`, and those that
/// pass `others` as well as the conditions, if every row passes exactly one of `first` and
/// `others`.
pub proof fn filter_is_in_two_parts(
    all: Rows,
    first: Seq<Expression>,
    others: Seq<Expression>,
    conditions: Seq<Expression>,
)
    requires
        forall|row: Row|
            #![trigger all.count(row)]
            all.count(row) > 0 ==> passes_all(first, row) != passes_all(others, row),
    ensures
        filter(all, conditions) == union_all(
            filter(filter(all, first), conditions),
            filter(all, others + conditions),
        ),
{
    let of_first = filter(filter(all, first), conditions);
    let of_others = filter(all, others + conditions);
    assert forall|row: Row|
        filter(all, conditions).count(row) == of_first.count(row) + of_others.count(row) by {
        both_lists_are_passed(others, conditions, row);
        if all.count(row) > 0 {
            assert(passes_all(first, row) != passes_all(others, row));
        }
    }
    assert(filter(all, conditions) =~= of_first.add(of_others));
}

} // verus!
