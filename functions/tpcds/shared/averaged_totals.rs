//! The plan joins the sums with the states that it averages, and then adds them up. The same
//! comes out if the totals of the states are joined with these states instead.

use super::plan_parts::{
    first_three, is_equal, is_state_of_sum, only_first, state_sum_and_state, sum_and_count,
    sums_to_average,
};
use super::state_totals::{
    merged_parts_are_the_totals, of_state, second, stand_for, stand_for_state, total_and_counts,
    with_sum,
};
use super::worker_sums::state_and_sum;
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::facts::joined_rows::{
    join, join_both_left, join_both_right, join_two_rows, nothing_matches,
};
use sql_semantics::facts::projected_rows::{all_columns_are_the_row, project_both};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::sql::aggregate::{aggregate, evaluate_group_key, has_values, sum};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

pub open spec fn is_state(value: Value) -> bool {
    value is Null || value is Text
}

/// Whether these are states or NULL, each of them once.
pub open spec fn are_states(states: Rows) -> bool {
    forall|state: Row| #[trigger]
        states.count(state) > 0 ==> states.count(state) == 1 && state.len() == 1 && is_state(
            state[0],
        )
}

/// Whether a row has one of the states in a column.
pub open spec fn has_a_state(states: Rows, column: int) -> spec_fn(Row) -> bool {
    |row: Row| row[column] != Value::Null && states.count(seq![row[column]]) > 0
}

/// Whether a column is equal to the state after the row.
pub open spec fn is_state_after(column: int, width: int) -> Seq<Expression> {
    seq![is_equal(column, Expression::Column(width))]
}

proof fn states_match_if_equal(row: Row, state: Row, column: int)
    requires
        0 <= column < row.len(),
        is_state(row[column]),
        state.len() == 1,
        is_state(state[0]),
    ensures
        passes_all(is_state_after(column, row.len() as int), row + state) == (row[column]
            != Value::Null && row[column] == state[0]),
{
    reveal_with_fuel(evaluate, 2);
    let pair = row + state;
    let conditions = is_state_after(column, row.len() as int);
    assert(pair[column] == row[column]);
    assert(pair[row.len() as int] == state[0]);
    let compared = evaluate(conditions[0], pair);
    assert(passes_all(conditions, pair) == (compared == Value::Boolean(true)));
}

/// One row is joined with its state, if that is there.
proof fn one_row_is_joined_with_its_state(
    row: Row,
    states: Rows,
    column: int,
    outputs: Seq<Expression>,
    columns: Seq<Expression>,
)
    requires
        0 <= column < row.len(),
        is_state(row[column]),
        are_states(states),
        evaluate_each(outputs, row + seq![row[column]]) == evaluate_each(columns, row),
    ensures
        project(
            join(Multiset::singleton(row), states, is_state_after(column, row.len() as int)),
            outputs,
        ) == if has_a_state(states, column)(row) {
            Multiset::singleton(evaluate_each(columns, row))
        } else {
            Multiset::empty()
        },
{
    let nothing = Multiset::<Row>::empty();
    let one = Multiset::singleton(row);
    let conditions = is_state_after(column, row.len() as int);
    let state = seq![row[column]];
    if has_a_state(states, column)(row) {
        let others = states.remove(state);
        assert forall|other: Row, another: Row|
            #![trigger one.count(other), others.count(another)]
            one.count(other) > 0 && others.count(another) > 0 implies !passes_all(
            conditions,
            other + another,
        ) by {
            assert(other == row);
            assert(states.count(another) > 0);
            states_match_if_equal(row, another, column);
            if another[0] == row[column] {
                assert(another =~= state);
                assert(states.count(state) == 1);
            }
        }
        nothing_matches(one, others, conditions);
        join_both_right(one, Multiset::singleton(state), others, conditions);
        assert(states =~= Multiset::singleton(state).add(others));
        states_match_if_equal(row, state, column);
        join_two_rows(row, state, conditions);
        let joined = Multiset::singleton(row + state);
        assert(join(one, states, conditions) =~= joined);
        project_adds_a_row(nothing, outputs, row + state);
        assert(nothing.insert(row + state) =~= joined);
        assert(project(nothing, outputs) =~= nothing);
        assert(nothing.insert(evaluate_each(columns, row)) =~= Multiset::singleton(
            evaluate_each(columns, row),
        ));
    } else {
        assert forall|other: Row, another: Row|
            #![trigger one.count(other), states.count(another)]
            one.count(other) > 0 && states.count(another) > 0 implies !passes_all(
            conditions,
            other + another,
        ) by {
            assert(other == row);
            states_match_if_equal(row, another, column);
            if another[0] == row[column] {
                assert(another =~= state);
            }
        }
        nothing_matches(one, states, conditions);
        assert(project(nothing, outputs) =~= nothing);
    }
}

/// A join with states that are there once each returns the rows that have one of them.
pub proof fn rows_are_joined_with_their_states(
    rows: Rows,
    states: Rows,
    (column, width): (int, int),
    outputs: Seq<Expression>,
    columns: Seq<Expression>,
)
    requires
        0 <= column < width,
        are_states(states),
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> row.len() == width && is_state(row[column]) && evaluate_each(
                outputs,
                row + seq![row[column]],
            ) == evaluate_each(columns, row),
    ensures
        project(filter(product(rows, states), is_state_after(column, width)), outputs)
            == project(rows.filter(has_a_state(states, column)), columns),
    decreases rows.len(),
{
    let nothing = Multiset::<Row>::empty();
    let conditions = is_state_after(column, width);
    let has = has_a_state(states, column);
    if rows.len() == 0 {
        assert(rows =~= nothing);
        assert(rows.filter(has) =~= nothing);
        assert(product(rows, states) =~= nothing);
        assert(filter(nothing, conditions) =~= nothing);
        assert(project(nothing, outputs) =~= nothing);
        assert(project(nothing, columns) =~= nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        let one = Multiset::singleton(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies other.len() == width
            && is_state(other[column]) && evaluate_each(outputs, other + seq![other[column]])
            == evaluate_each(columns, other) by {
            assert(rows.count(other) > 0);
        }
        rows_are_joined_with_their_states(rest, states, (column, width), outputs, columns);
        assert(rest.add(one) =~= rows);
        join_both_left(rest, one, states, conditions);
        project_both(join(rest, states, conditions), join(one, states, conditions), outputs);
        one_row_is_joined_with_its_state(row, states, column, outputs, columns);
        let joined = project(rest.filter(has), columns);
        if has(row) {
            assert(rows.filter(has) =~= rest.filter(has).insert(row));
            project_adds_a_row(rest.filter(has), columns, row);
            let read = evaluate_each(columns, row);
            assert(joined.add(Multiset::singleton(read)) =~= joined.insert(read));
        } else {
            assert(rows.filter(has) =~= rest.filter(has));
            assert(joined.add(nothing) =~= joined);
        }
    }
}

/// Rows can be left out by their state before or after the other columns are.
proof fn states_are_kept_before_or_after(sums: Rows, states: Rows)
    ensures
        project(sums, state_and_sum()).filter(has_a_state(states, 0)) == project(
            sums.filter(has_a_state(states, 1)),
            state_and_sum(),
        ),
    decreases sums.len(),
{
    let nothing = Multiset::<Row>::empty();
    let (before, after) = (has_a_state(states, 1), has_a_state(states, 0));
    if sums.len() == 0 {
        assert(sums.filter(before) =~= nothing);
        assert(project(nothing, state_and_sum()) =~= nothing);
        assert(nothing.filter(after) =~= nothing);
    } else {
        let row = sums.choose();
        let rest = sums.remove(row);
        assert(sums =~= rest.insert(row));
        states_are_kept_before_or_after(rest, states);
        project_adds_a_row(rest, state_and_sum(), row);
        let read = evaluate_each(state_and_sum(), row);
        let projected = project(rest, state_and_sum());
        assert(read[0] == row[1]);
        if before(row) {
            assert(sums.filter(before) =~= rest.filter(before).insert(row));
            project_adds_a_row(rest.filter(before), state_and_sum(), row);
            assert(projected.insert(read).filter(after) =~= projected.filter(after).insert(read));
        } else {
            assert(sums.filter(before) =~= rest.filter(before));
            assert(projected.insert(read).filter(after) =~= projected.filter(after));
        }
    }
}

/// Whether a state has the same sums in both.
spec fn have_the_same_sums(first: Rows, other: Rows, key: Row) -> bool {
    let (group, other_group) = (of_state(first, key), of_state(other, key));
    &&& group.len() == other_group.len()
    &&& sum(second(), group) == sum(second(), other_group)
    &&& has_values(second(), group) == has_values(second(), other_group)
    &&& with_sum(group).len() == with_sum(other_group).len()
}

proof fn one_more_value(group: Rows, row: Row)
    ensures
        has_values(second(), group.insert(row)) == (has_values(second(), group) || evaluate(
            second(),
            row,
        ) != Value::Null),
        with_sum(group.insert(row)).len() == with_sum(group).len() + if evaluate(second(), row)
            != Value::Null {
            1int
        } else {
            0int
        },
{
    let all = group.insert(row);
    assert(all.count(row) > 0);
    if has_values(second(), group) {
        let found = choose|found: Row| #[trigger]
            group.count(found) > 0 && evaluate(second(), found) != Value::Null;
        assert(all.count(found) > 0);
    }
    if has_values(second(), all) {
        let found = choose|found: Row| #[trigger]
            all.count(found) > 0 && evaluate(second(), found) != Value::Null;
        assert(found == row || group.count(found) > 0);
    }
    if evaluate(second(), row) != Value::Null {
        assert(with_sum(all) =~= with_sum(group).insert(row));
    } else {
        assert(with_sum(all) =~= with_sum(group));
    }
}

/// The state that the plan has twice in each row does not change its sums.
proof fn a_repeated_state_changes_no_sum(sums: Rows, key: Row)
    ensures
        have_the_same_sums(
            project(sums, state_and_sum()),
            project(sums, sum_columns_and_state()),
            key,
        ),
    decreases sums.len(),
{
    let (few, more) = (state_and_sum(), sum_columns_and_state());
    let nothing = Multiset::<Row>::empty();
    if sums.len() == 0 {
        assert(project(sums, few) =~= nothing);
        assert(project(sums, more) =~= nothing);
    } else {
        let row = sums.choose();
        let rest = sums.remove(row);
        assert(sums =~= rest.insert(row));
        a_repeated_state_changes_no_sum(rest, key);
        project_adds_a_row(rest, few, row);
        project_adds_a_row(rest, more, row);
        let (read, other_read) = (evaluate_each(few, row), evaluate_each(more, row));
        let (first, other) = (project(rest, few), project(rest, more));
        assert(evaluate_group_key(only_first(), read) =~= evaluate_group_key(
            only_first(),
            other_read,
        ));
        assert(evaluate(second(), read) == evaluate(second(), other_read));
        if evaluate_group_key(only_first(), read) == key {
            assert(of_state(first.insert(read), key) =~= of_state(first, key).insert(read));
            assert(of_state(other.insert(other_read), key) =~= of_state(other, key).insert(
                other_read,
            ));
            sum_adds_a_row(second(), of_state(first, key), read);
            sum_adds_a_row(second(), of_state(other, key), other_read);
            one_more_value(of_state(first, key), read);
            one_more_value(of_state(other, key), other_read);
        } else {
            assert(of_state(first.insert(read), key) =~= of_state(first, key));
            assert(of_state(other.insert(other_read), key) =~= of_state(other, key));
        }
    }
}

/// The state, the sum and the state again.
pub open spec fn sum_columns_and_state() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(2), Expression::Column(1)]
}

/// Totals that stand for all sums also do so for those of some states.
proof fn totals_of_states_stand_for_theirs(parts: Rows, sums: Rows, states: Rows)
    requires
        stand_for(parts, sums),
    ensures
        stand_for(parts.filter(has_a_state(states, 0)), sums.filter(has_a_state(states, 0))),
{
    let has = has_a_state(states, 0);
    let (some_parts, some_sums) = (parts.filter(has), sums.filter(has));
    assert forall|key: Row| #[trigger] stand_for_state(some_parts, some_sums, key) by {
        assert(stand_for_state(parts, sums, key));
        assert forall|row: Row| #[trigger]
            evaluate_group_key(only_first(), row) == key implies key[0] == row[0] by {
            assert(evaluate_group_key(only_first(), row)[0] == row[0]);
        }
        if has(key) {
            assert(of_state(some_parts, key) =~= of_state(parts, key));
            assert(of_state(some_sums, key) =~= of_state(sums, key));
        } else {
            let nothing = Multiset::<Row>::empty();
            assert(of_state(some_parts, key) =~= nothing);
            assert(of_state(some_sums, key) =~= nothing);
            assert(with_sum(nothing) =~= nothing);
        }
    }
}

/// The totals of the averaged states add up to what the plan gets from the sums of these states.
pub proof fn totals_of_states_are_those_of_the_sums(parts: Rows, sums: Rows, states: Rows)
    requires
        stand_for(parts, project(sums, state_and_sum())),
        are_states(states),
        forall|part: Row| #[trigger] parts.count(part) > 0 ==> part.len() == 3 && is_state(part[0]),
        forall|row: Row| #[trigger] sums.count(row) > 0 ==> row.len() == 3 && is_state(row[1]),
    ensures
        aggregate(
            project(filter(product(parts, states), is_state_after(0, 3)), first_three()),
            only_first(),
            total_and_counts(),
        ) == aggregate(sums_to_average(sums, states), only_first(), sum_and_count()),
{
    let kept_parts = parts.filter(has_a_state(states, 0));
    let kept_sums = sums.filter(has_a_state(states, 1));
    assert forall|part: Row| #[trigger] parts.count(part) > 0 implies evaluate_each(
        first_three(),
        part + seq![part[0]],
    ) == evaluate_each(first_three(), part) by {
        assert(evaluate_each(first_three(), part + seq![part[0]]) =~= evaluate_each(
            first_three(),
            part,
        ));
    }
    rows_are_joined_with_their_states(parts, states, (0, 3), first_three(), first_three());
    assert forall|part: Row| #[trigger] kept_parts.count(part) > 0 implies evaluate_each(
        first_three(),
        part,
    ) == part by {
        assert(parts.count(part) > 0);
        assert(evaluate_each(first_three(), part) =~= part);
    }
    all_columns_are_the_row(kept_parts, first_three());
    assert forall|row: Row| #[trigger] sums.count(row) > 0 implies evaluate_each(
        state_sum_and_state(),
        row + seq![row[1]],
    ) == evaluate_each(sum_columns_and_state(), row) by {
        assert(evaluate_each(state_sum_and_state(), row + seq![row[1]]) =~= evaluate_each(
            sum_columns_and_state(),
            row,
        ));
    }
    rows_are_joined_with_their_states(
        sums,
        states,
        (1, 3),
        state_sum_and_state(),
        sum_columns_and_state(),
    );
    assert(is_state_after(1, 3) =~= is_state_of_sum());
    let to_average = project(kept_sums, sum_columns_and_state());
    assert(sums_to_average(sums, states) == to_average);
    totals_of_states_stand_for_theirs(parts, project(sums, state_and_sum()), states);
    states_are_kept_before_or_after(sums, states);
    assert forall|key: Row| #[trigger] stand_for_state(kept_parts, to_average, key) by {
        assert(stand_for_state(kept_parts, project(kept_sums, state_and_sum()), key));
        a_repeated_state_changes_no_sum(kept_sums, key);
    }
    merged_parts_are_the_totals(kept_parts, to_average);
}

} // verus!
