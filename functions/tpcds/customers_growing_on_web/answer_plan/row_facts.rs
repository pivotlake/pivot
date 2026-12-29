//! Facts about bags of rows that do not depend on the query: bags that are split up by a key, bags
//! with at most one row, and sums over rows that were projected.

use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, aggregate_each, are_group_keys, have_key,
};
use sql_semantics::facts::joined_rows::{
    join, join_both_right, join_two_rows, product_with_nothing,
};
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, has_values, select_group, sum,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::{pair_with_each, product};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// One row if it `is_there`, and otherwise none.
pub open spec fn one_or_none(is_there: bool, row: Row) -> Rows {
    if is_there {
        Multiset::singleton(row)
    } else {
        Multiset::empty()
    }
}

/// The keys from 0 up to `count`, in ascending order.
pub open spec fn keys_below(count: nat) -> Seq<int> {
    Seq::new(count, |key: int| key)
}

/// For each key, the rows that have it in `column`.
pub open spec fn rows_with_key(rows: Rows, column: int) -> spec_fn(int) -> Rows {
    |key: int| rows.filter(|row: Row| row[column] == Value::Integer(key))
}

/// Whether `row` has one of the first `count` keys in `column`.
pub open spec fn has_key_below(row: Row, column: int, count: nat) -> bool {
    row[column] matches Value::Integer(key) && 0 <= key < count
}

/// The rows of all keys together are the rows that have a key.
pub proof fn rows_of_all_keys(rows: Rows, column: int, count: nat)
    ensures
        rows_of_items(keys_below(count), rows_with_key(rows, column)) == rows.filter(
            |row: Row| has_key_below(row, column, count),
        ),
    decreases count,
{
    let all = rows.filter(|row: Row| has_key_below(row, column, count));
    if count == 0 {
        assert(all =~= Multiset::empty());
    } else {
        let fewer = (count - 1) as nat;
        rows_of_all_keys(rows, column, fewer);
        assert(keys_below(count).drop_last() =~= keys_below(fewer));
        assert(keys_below(count).last() == fewer);
        assert(all =~= rows.filter(|row: Row| has_key_below(row, column, fewer)).add(
            rows_with_key(rows, column)(fewer as int),
        ));
    }
}

/// The rows of two kinds of each item are the rows of the first kind and those of the second.
pub proof fn rows_of_both_kinds<T>(
    items: Seq<T>,
    first_of: spec_fn(T) -> Rows,
    second_of: spec_fn(T) -> Rows,
)
    ensures
        rows_of_items(items, |item: T| first_of(item).add(second_of(item))) == rows_of_items(
            items,
            first_of,
        ).add(rows_of_items(items, second_of)),
    decreases items.len(),
{
    let both_of = |item: T| first_of(item).add(second_of(item));
    if items.len() > 0 {
        rows_of_both_kinds(items.drop_last(), first_of, second_of);
    }
    assert(rows_of_items(items, both_of) =~= rows_of_items(items, first_of).add(
        rows_of_items(items, second_of),
    ));
}

/// Items that all have no rows have none together.
pub proof fn items_without_rows_have_none<T>(items: Seq<T>, rows_of: spec_fn(T) -> Rows)
    requires
        forall|i: int| 0 <= i < items.len() ==> rows_of(#[trigger] items[i]) == Multiset::<Row>::empty(),
    ensures
        rows_of_items(items, rows_of) == Multiset::<Row>::empty(),
    decreases items.len(),
{
    if items.len() > 0 {
        items_without_rows_have_none(items.drop_last(), rows_of);
        assert(rows_of(items[items.len() - 1]) == Multiset::<Row>::empty());
        assert(rows_of_items(items, rows_of) =~= Multiset::<Row>::empty());
    }
}

/// A filter looks at each row on its own.
pub proof fn filter_both(first: Rows, second: Rows, conditions: Seq<Expression>)
    ensures
        filter(first.add(second), conditions) == filter(first, conditions).add(
            filter(second, conditions),
        ),
{
    assert(filter(first.add(second), conditions) =~= filter(first, conditions).add(
        filter(second, conditions),
    ));
}

pub proof fn filter_one_or_none(is_there: bool, row: Row, conditions: Seq<Expression>)
    ensures
        filter(one_or_none(is_there, row), conditions) == one_or_none(
            is_there && passes_all(conditions, row),
            row,
        ),
{
    assert(filter(one_or_none(is_there, row), conditions) =~= one_or_none(
        is_there && passes_all(conditions, row),
        row,
    ));
}

pub proof fn project_one_or_none(is_there: bool, row: Row, expressions: Seq<Expression>)
    ensures
        project(one_or_none(is_there, row), expressions) == one_or_none(
            is_there,
            evaluate_each(expressions, row),
        ),
{
    let nothing = Multiset::<Row>::empty();
    if is_there {
        project_adds_a_row(nothing, expressions, row);
        assert(nothing.insert(row) =~= Multiset::singleton(row));
        assert(project(nothing, expressions) =~= nothing);
        assert(nothing.insert(evaluate_each(expressions, row)) =~= Multiset::singleton(
            evaluate_each(expressions, row),
        ));
    } else {
        assert(project(nothing, expressions) =~= nothing);
    }
}

/// A join of at most one row with at most one row.
pub proof fn join_one_or_none(
    has_left: bool,
    left: Row,
    has_right: bool,
    right: Row,
    conditions: Seq<Expression>,
)
    ensures
        join(one_or_none(has_left, left), one_or_none(has_right, right), conditions)
            == one_or_none(
            has_left && has_right && passes_all(conditions, left + right),
            left + right,
        ),
{
    let nothing = Multiset::<Row>::empty();
    let (left_rows, right_rows) = (one_or_none(has_left, left), one_or_none(has_right, right));
    if has_left && has_right {
        join_two_rows(left, right, conditions);
    } else if !has_right {
        product_with_nothing(left_rows);
        assert(filter(nothing, conditions) =~= nothing);
    } else {
        assert(product(left_rows, right_rows) =~= nothing);
        assert(filter(nothing, conditions) =~= nothing);
    }
}

/// A join with no rows on the left has no rows.
pub proof fn join_nothing_left(right: Rows, conditions: Seq<Expression>)
    ensures
        join(Multiset::empty(), right, conditions) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    assert(product(nothing, right) =~= nothing);
    assert(filter(nothing, conditions) =~= nothing);
}

/// A join with no rows on the right has no rows.
pub proof fn join_nothing_right(left: Rows, conditions: Seq<Expression>)
    ensures
        join(left, Multiset::empty(), conditions) == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    product_with_nothing(left);
    assert(filter(nothing, conditions) =~= nothing);
}

/// Joining one row with rows that all match it, and projecting the pairs, is projecting those rows
/// with the values of the one row written into the expressions.
pub proof fn join_one_with_all(
    row: Row,
    others: Rows,
    conditions: Seq<Expression>,
    expressions: Seq<Expression>,
    other_expressions: Seq<Expression>,
)
    requires
        forall|other: Row| #[trigger]
            others.count(other) > 0 ==> passes_all(conditions, row + other) && evaluate_each(
                expressions,
                row + other,
            ) == evaluate_each(other_expressions, other),
    ensures
        project(join(Multiset::singleton(row), others, conditions), expressions) == project(
            others,
            other_expressions,
        ),
    decreases others.len(),
{
    let one = Multiset::singleton(row);
    let nothing = Multiset::<Row>::empty();
    if others.len() == 0 {
        assert(others =~= nothing);
        join_nothing_right(one, conditions);
        assert(project(nothing, expressions) =~= nothing);
        assert(project(nothing, other_expressions) =~= nothing);
    } else {
        let other = others.choose();
        let rest = others.remove(other);
        let only_other = Multiset::singleton(other);
        assert(others.count(other) > 0);
        assert(others =~= rest.add(only_other));
        assert(others =~= rest.insert(other));
        assert forall|another: Row| #[trigger] rest.count(another) > 0 implies passes_all(
            conditions,
            row + another,
        ) && evaluate_each(expressions, row + another) == evaluate_each(
            other_expressions,
            another,
        ) by {
            assert(others.count(another) > 0);
        }
        join_one_with_all(row, rest, conditions, expressions, other_expressions);
        join_both_right(one, rest, only_other, conditions);
        join_two_rows(row, other, conditions);
        project_both(
            join(one, rest, conditions),
            join(one, only_other, conditions),
            expressions,
        );
        project_one_or_none(true, row + other, expressions);
        project_adds_a_row(rest, other_expressions, other);
        assert(project(others, other_expressions) =~= project(rest, other_expressions).add(
            Multiset::singleton(evaluate_each(other_expressions, other)),
        ));
    }
}

/// A projection has as many rows as its input.
pub proof fn projected_rows_are_as_many(rows: Rows, expressions: Seq<Expression>)
    ensures
        project(rows, expressions).len() == rows.len(),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert(rows =~= rest.insert(row));
        projected_rows_are_as_many(rest, expressions);
        project_adds_a_row(rest, expressions, row);
    }
}

/// One more row has a value if it has one itself, or the others had one.
pub proof fn values_with_a_row(argument: Expression, group: Rows, row: Row)
    ensures
        has_values(argument, group.insert(row)) == (has_values(argument, group) || evaluate(
            argument,
            row,
        ) != Value::Null),
{
    let more = group.insert(row);
    if has_values(argument, group) {
        let other = choose|other: Row| #[trigger]
            group.count(other) > 0 && evaluate(argument, other) != Value::Null;
        assert(more.count(other) > 0);
    }
    if evaluate(argument, row) != Value::Null {
        assert(more.count(row) > 0);
    }
    if has_values(argument, more) {
        let other = choose|other: Row| #[trigger]
            more.count(other) > 0 && evaluate(argument, other) != Value::Null;
        if other != row {
            assert(group.count(other) > 0);
        }
    }
}

/// Rows of two bags have a value if those of one of them do.
pub proof fn values_of_both(argument: Expression, first: Rows, second: Rows)
    ensures
        has_values(argument, first.add(second)) == (has_values(argument, first) || has_values(
            argument,
            second,
        )),
{
    let both = first.add(second);
    if has_values(argument, first) {
        let row = choose|row: Row| #[trigger]
            first.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(both.count(row) > 0);
    }
    if has_values(argument, second) {
        let row = choose|row: Row| #[trigger]
            second.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(both.count(row) > 0);
    }
    if has_values(argument, both) {
        let row = choose|row: Row| #[trigger]
            both.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(first.count(row) > 0 || second.count(row) > 0);
    }
}

/// What is summed up of projected rows can be summed up of the rows themselves, with the
/// expression that gives the same value there.
pub proof fn sum_of_projected_rows(
    rows: Rows,
    expressions: Seq<Expression>,
    argument: Expression,
    source: Expression,
)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> evaluate(argument, evaluate_each(expressions, row))
                == evaluate(source, row),
    ensures
        sum(argument, project(rows, expressions)) == sum(source, rows),
        has_values(argument, project(rows, expressions)) == has_values(source, rows),
    decreases rows.len(),
{
    let nothing = Multiset::<Row>::empty();
    if rows.len() == 0 {
        assert(rows =~= nothing);
        assert(project(rows, expressions) =~= nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert(rows =~= rest.insert(row));
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies evaluate(
            argument,
            evaluate_each(expressions, other),
        ) == evaluate(source, other) by {
            assert(rows.count(other) > 0);
        }
        sum_of_projected_rows(rest, expressions, argument, source);
        project_adds_a_row(rest, expressions, row);
        let projected = evaluate_each(expressions, row);
        sum_adds_a_row(argument, project(rest, expressions), projected);
        sum_adds_a_row(source, rest, row);
        values_with_a_row(argument, project(rest, expressions), projected);
        values_with_a_row(source, rest, row);
    }
}

/// Rows that are all in one group give one row, and no rows give none.
pub proof fn aggregate_one_group(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    key: Row,
)
    requires
        groups.len() > 0,
        have_key(input, groups, key),
    ensures
        aggregate(input, groups, functions) == one_or_none(
            input.len() > 0,
            key + evaluate_aggregates(functions, input),
        ),
{
    if input.len() > 0 {
        let keys = seq![key];
        assert(select_group(input, groups, key) =~= input);
        assert(are_group_keys(keys, input, groups)) by {
            assert forall|row: Row| #[trigger] input.count(row) > 0 implies keys.contains(
                sql_semantics::sql::aggregate::evaluate_group_key(groups, row),
            ) by {
                assert(keys[0] == key);
            }
        }
        a_row_for_each_key_is_the_aggregate(keys, input, groups, functions);
        let output = key + evaluate_aggregates(functions, input);
        assert(aggregate_each(keys, input, groups, functions) =~= seq![output]);
        assert(seq![output].to_multiset() =~= Multiset::singleton(output));
    } else {
        let keys = Seq::<Row>::empty();
        assert(input =~= Multiset::empty());
        assert(are_group_keys(keys, input, groups));
        a_row_for_each_key_is_the_aggregate(keys, input, groups, functions);
        assert(aggregate_each(keys, input, groups, functions) =~= Seq::<Row>::empty());
        assert(Seq::<Row>::empty().to_multiset() =~= Multiset::<Row>::empty());
    }
}

/// A bag in which all rows are the same one, which it has once.
pub proof fn only_row_is_the_bag(rows: Rows, row: Row)
    requires
        rows.count(row) == 1,
        forall|other: Row| #[trigger] rows.count(other) > 0 ==> other == row,
    ensures
        rows == Multiset::singleton(row),
{
    assert(rows =~= Multiset::singleton(row));
}

/// A pair of a row with each of some others is that row followed by one of them.
proof fn find_other_of_pair(row: Row, others: Rows, pair: Row) -> (other: Row)
    requires
        pair_with_each(row, others).count(pair) > 0,
    ensures
        others.count(other) > 0,
        pair == row + other,
    decreases others.len(),
{
    let other = others.choose();
    assert(others.count(other) > 0);
    if pair != row + other {
        let found = find_other_of_pair(row, others.remove(other), pair);
        assert(others.count(found) > 0);
        found
    } else {
        other
    }
}

/// The two rows that a row of a product was made from.
pub proof fn find_rows_of_pair(left: Rows, right: Rows, pair: Row) -> (rows: (Row, Row))
    requires
        product(left, right).count(pair) > 0,
    ensures
        left.count(rows.0) > 0,
        right.count(rows.1) > 0,
        pair == rows.0 + rows.1,
    decreases left.len(),
{
    let row = left.choose();
    assert(left.count(row) > 0);
    if pair_with_each(row, right).count(pair) > 0 {
        (row, find_other_of_pair(row, right, pair))
    } else {
        let rest = left.remove(row);
        let found = find_rows_of_pair(rest, right, pair);
        assert(left.count(found.0) > 0);
        found
    }
}

/// Projecting what was projected is one projection.
pub proof fn project_twice(
    rows: Rows,
    first: Seq<Expression>,
    second: Seq<Expression>,
    both: Seq<Expression>,
)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> evaluate_each(second, evaluate_each(first, row))
                == evaluate_each(both, row),
    ensures
        project(project(rows, first), second) == project(rows, both),
    decreases rows.len(),
{
    let nothing = Multiset::<Row>::empty();
    if rows.len() == 0 {
        assert(rows =~= nothing);
        assert(project(nothing, first) =~= nothing);
        assert(project(nothing, second) =~= nothing);
        assert(project(nothing, both) =~= nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert(rows =~= rest.insert(row));
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies evaluate_each(
            second,
            evaluate_each(first, other),
        ) == evaluate_each(both, other) by {
            assert(rows.count(other) > 0);
        }
        project_twice(rest, first, second, both);
        project_adds_a_row(rest, first, row);
        project_adds_a_row(project(rest, first), second, evaluate_each(first, row));
        project_adds_a_row(rest, both, row);
    }
}

/// A condition on the projected rows, that says of each the same as another one says of the row
/// it was made from, can be checked before the projection.
pub proof fn filter_projected_rows(
    rows: Rows,
    expressions: Seq<Expression>,
    passes: spec_fn(Row) -> bool,
    passes_projected: spec_fn(Row) -> bool,
)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> passes_projected(evaluate_each(expressions, row)) == passes(
                row,
            ),
    ensures
        project(rows.filter(passes), expressions) == project(rows, expressions).filter(
            passes_projected,
        ),
    decreases rows.len(),
{
    let nothing = Multiset::<Row>::empty();
    if rows.len() == 0 {
        assert(rows =~= nothing);
        assert(rows.filter(passes) =~= nothing);
        assert(project(nothing, expressions) =~= nothing);
        assert(nothing.filter(passes_projected) =~= nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        let projected = evaluate_each(expressions, row);
        assert(rows.count(row) > 0);
        assert(rows =~= rest.insert(row));
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies passes_projected(
            evaluate_each(expressions, other),
        ) == passes(other) by {
            assert(rows.count(other) > 0);
        }
        filter_projected_rows(rest, expressions, passes, passes_projected);
        project_adds_a_row(rest, expressions, row);
        let earlier = project(rest, expressions);
        if passes(row) {
            assert(rows.filter(passes) =~= rest.filter(passes).insert(row));
            project_adds_a_row(rest.filter(passes), expressions, row);
            assert(earlier.insert(projected).filter(passes_projected) =~= earlier.filter(
                passes_projected,
            ).insert(projected));
        } else {
            assert(rows.filter(passes) =~= rest.filter(passes));
            assert(earlier.insert(projected).filter(passes_projected) =~= earlier.filter(
                passes_projected,
            ));
        }
    }
}

} // verus!
