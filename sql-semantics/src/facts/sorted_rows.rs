//! Facts about the order of rows, and about the first of them.

#[cfg(verus_only)]
use crate::pipeline::column_type::{has_order, is_null_or_value};
#[cfg(verus_only)]
use crate::pipeline::sort::{bounds_first_rows, can_be_sorted, sort_key};
#[cfg(verus_only)]
use crate::scan::parquet_table::has_types;
use crate::sql::expression::evaluate;
use crate::sql::order::{Answers, SortKey, comes_before, has_value_before, limit, sort, take_rows};
use crate::sql::value::{
    Row, Rows, Value, are_bytes_before, find_place_of_float, find_place_of_single,
};
use dispatch::OrderBy;
use planner::types::Type;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether one of the two is NULL, or they are values of one type that has an order.
pub open spec fn can_be_compared(value: Value, other: Value) -> bool {
    match (value, other) {
        (Value::Null, _) | (_, Value::Null) => true,
        (Value::Integer(_), Value::Integer(_)) => true,
        (Value::Boolean(_), Value::Boolean(_)) => true,
        (Value::Text(_), Value::Text(_)) => true,
        (Value::Timestamp(_), Value::Timestamp(_)) => true,
        (Value::Date(_), Value::Date(_)) => true,
        (Value::Time(_), Value::Time(_)) => true,
        (Value::Binary(_), Value::Binary(_)) => true,
        (Value::Float(_), Value::Float(_)) => true,
        (Value::Real(_), Value::Real(_)) => true,
        (
            Value::Decimal { scale, .. },
            Value::Decimal { scale: other_scale, .. },
        ) => scale == other_scale,
        _ => false,
    }
}

/// Whether `keys` say of any two of `rows` which one comes first, or that either can.
pub open spec fn can_be_ordered(rows: Rows, keys: Seq<SortKey>) -> bool {
    forall|row: Row, other: Row|
        #![trigger rows.count(row), rows.count(other)]
        rows.count(row) > 0 && rows.count(other) > 0 ==> have_comparable_keys(keys, row, other)
}

pub open spec fn have_comparable_keys(keys: Seq<SortKey>, row: Row, other: Row) -> bool {
    forall|i: int|
        0 <= i < keys.len() ==> can_be_compared(
            evaluate((#[trigger] keys[i]).expression, row),
            evaluate(keys[i].expression, other),
        )
}

/// The rows of `rows` that have to come before `row`.
pub open spec fn rows_before(rows: Rows, keys: Seq<SortKey>, row: Row) -> Rows {
    rows.filter(|other: Row| comes_before(keys, other, row))
}

/// Rows with the types of their columns can be put in the order of columns that pivot can sort by.
pub proof fn typed_rows_can_be_ordered(rows: Rows, types: Seq<Type>, columns: Seq<OrderBy>)
    requires
        can_be_sorted(types, columns),
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> has_types(row, types),
    ensures
        can_be_ordered(rows, columns.map_values(|column: OrderBy| sort_key(column))),
{
    let keys = columns.map_values(|column: OrderBy| sort_key(column));
    assert forall|row: Row, other: Row|
        #![trigger rows.count(row), rows.count(other)]
        rows.count(row) > 0 && rows.count(other) > 0 implies have_comparable_keys(
        keys,
        row,
        other,
    ) by {
        assert forall|i: int| 0 <= i < keys.len() implies can_be_compared(
            evaluate((#[trigger] keys[i]).expression, row),
            evaluate(keys[i].expression, other),
        ) by {
            assert(keys[i] == sort_key(columns[i]));
            let column = keys[i].expression->Column_0;
            assert(has_order(types[column]));
            assert(is_null_or_value(row, column, types[column]));
            assert(is_null_or_value(other, column, types[column]));
        }
    }
}

pub proof fn bytes_are_not_before_themselves(bytes: Seq<u8>)
    ensures
        !are_bytes_before(bytes, bytes),
    decreases bytes.len(),
{
    if bytes.len() > 0 {
        bytes_are_not_before_themselves(bytes.drop_first());
    }
}

/// If `first` is not after `second`, and `second` not after `third`, then `first` is not after
/// `third`.
pub proof fn bytes_have_an_order(first: Seq<u8>, second: Seq<u8>, third: Seq<u8>)
    requires
        !are_bytes_before(second, first),
        !are_bytes_before(third, second),
    ensures
        !are_bytes_before(third, first),
    decreases first.len(),
{
    if first.len() > 0 && second.len() > 0 && third.len() > 0 && first[0] == second[0] && second[0]
        == third[0] {
        bytes_have_an_order(first.drop_first(), second.drop_first(), third.drop_first());
    }
}

/// Of two different byte sequences, one is before the other, and only one.
pub proof fn different_bytes_are_in_one_order(bytes: Seq<u8>, other: Seq<u8>)
    requires
        bytes != other,
    ensures
        are_bytes_before(bytes, other) != are_bytes_before(other, bytes),
    decreases bytes.len(),
{
    if bytes.len() > 0 && other.len() > 0 && bytes[0] == other[0] {
        if bytes.drop_first() == other.drop_first() {
            assert(bytes =~= seq![bytes[0]] + bytes.drop_first());
            assert(other =~= seq![other[0]] + other.drop_first());
        }
        different_bytes_are_in_one_order(bytes.drop_first(), other.drop_first());
    } else if bytes.len() == 0 && other.len() == 0 {
        assert(bytes =~= other);
    }
}

/// Of two different values, one is before the other, and only one.
proof fn different_values_are_in_one_order(key: SortKey, value: Value, other: Value)
    requires
        value != other,
        can_be_compared(value, other),
    ensures
        has_value_before(key, value, other) != has_value_before(key, other, value),
{
    if let (Value::Text(bytes), Value::Text(other)) = (value, other) {
        different_bytes_are_in_one_order(bytes, other);
    }
    if let (Value::Binary(bytes), Value::Binary(other)) = (value, other) {
        different_bytes_are_in_one_order(bytes, other);
    }
    if let (Value::Float(number), Value::Float(other)) = (value, other) {
        different_floats_have_different_places(number, other);
    }
    if let (Value::Real(number), Value::Real(other)) = (value, other) {
        different_singles_have_different_places(number, other);
    }
}

proof fn different_floats_have_different_places(number: f64, other: f64)
    requires
        number != other,
    ensures
        find_place_of_float(number) != find_place_of_float(other),
{
}

proof fn different_singles_have_different_places(number: f32, other: f32)
    requires
        number != other,
    ensures
        find_place_of_single(number) != find_place_of_single(other),
{
}

/// If `first` is before `second`, and `second` before `third`, then `first` is before `third`.
proof fn values_have_an_order(key: SortKey, first: Value, second: Value, third: Value)
    requires
        first != second,
        second != third,
        can_be_compared(first, second),
        can_be_compared(second, third),
        can_be_compared(first, third),
        has_value_before(key, first, second),
        has_value_before(key, second, third),
    ensures
        first != third,
        has_value_before(key, first, third),
{
    if let (Value::Text(one), Value::Text(two), Value::Text(three)) = (first, second, third) {
        different_bytes_have_an_order(key.is_descending, one, two, three);
    }
    if let (Value::Binary(one), Value::Binary(two), Value::Binary(three)) = (first, second, third) {
        different_bytes_have_an_order(key.is_descending, one, two, three);
    }
}

/// If `first` is before `second`, and `second` before `third`, then `first` is before `third`. In
/// a descending order it is the other way round.
proof fn different_bytes_have_an_order(
    is_descending: bool,
    first: Seq<u8>,
    second: Seq<u8>,
    third: Seq<u8>,
)
    requires
        first != second,
        second != third,
        are_bytes_before(first, second) != is_descending,
        are_bytes_before(second, third) != is_descending,
    ensures
        first != third,
        are_bytes_before(first, third) != is_descending,
{
    different_bytes_are_in_one_order(first, second);
    different_bytes_are_in_one_order(second, third);
    if first != third {
        different_bytes_are_in_one_order(first, third);
        if is_descending {
            bytes_have_an_order(third, second, first);
        } else {
            bytes_have_an_order(first, second, third);
        }
    }
}

/// Of two rows, at most one has to come before the other.
proof fn only_one_comes_before(keys: Seq<SortKey>, row: Row, other: Row)
    requires
        have_comparable_keys(keys, row, other),
    ensures
        !(comes_before(keys, row, other) && comes_before(keys, other, row)),
    decreases keys.len(),
{
    if keys.len() > 0 {
        let (value, other_value) = (
            evaluate(keys[0].expression, row),
            evaluate(keys[0].expression, other),
        );
        if value == other_value {
            assert forall|i: int| 0 <= i < keys.drop_first().len() implies can_be_compared(
                evaluate((#[trigger] keys.drop_first()[i]).expression, row),
                evaluate(keys.drop_first()[i].expression, other),
            ) by {
                assert(keys.drop_first()[i] == keys[i + 1]);
            }
            only_one_comes_before(keys.drop_first(), row, other);
        } else {
            different_values_are_in_one_order(keys[0], value, other_value);
        }
    }
}

/// If `first` can come before `second`, and `second` before `third`, then `first` can come before
/// `third`.
proof fn rows_have_an_order(keys: Seq<SortKey>, first: Row, second: Row, third: Row)
    requires
        have_comparable_keys(keys, first, second),
        have_comparable_keys(keys, second, third),
        have_comparable_keys(keys, first, third),
        !comes_before(keys, second, first),
        !comes_before(keys, third, second),
    ensures
        !comes_before(keys, third, first),
    decreases keys.len(),
{
    if keys.len() > 0 {
        let key = keys[0];
        let (one, two, three) = (
            evaluate(key.expression, first),
            evaluate(key.expression, second),
            evaluate(key.expression, third),
        );
        assert(can_be_compared(one, two) && can_be_compared(two, three));
        assert(can_be_compared(one, three));
        if one == two && two == three {
            let others = keys.drop_first();
            assert forall|i: int| 0 <= i < others.len() implies {
                &&& can_be_compared(
                    evaluate((#[trigger] others[i]).expression, first),
                    evaluate(others[i].expression, second),
                )
                &&& can_be_compared(
                    evaluate(others[i].expression, second),
                    evaluate(others[i].expression, third),
                )
                &&& can_be_compared(
                    evaluate(others[i].expression, first),
                    evaluate(others[i].expression, third),
                )
            } by {
                assert(others[i] == keys[i + 1]);
            }
            rows_have_an_order(others, first, second, third);
        } else {
            if one != two {
                different_values_are_in_one_order(key, one, two);
            }
            if two != three {
                different_values_are_in_one_order(key, two, three);
            }
            if one != two && two != three {
                values_have_an_order(key, one, two, three);
            }
            assert(one != three && has_value_before(key, one, three));
            different_values_are_in_one_order(key, one, three);
        }
    }
}

/// Whether no row has to come before an earlier one.
pub open spec fn are_in_order(rows: Seq<Row>, keys: Seq<SortKey>) -> bool {
    forall|i: int, j: int|
        0 <= i < j < rows.len() ==> !comes_before(keys, #[trigger] rows[j], #[trigger] rows[i])
}

proof fn fewer_rows_can_be_ordered(some: Rows, all: Rows, keys: Seq<SortKey>)
    requires
        some.subset_of(all),
        can_be_ordered(all, keys),
    ensures
        can_be_ordered(some, keys),
{
    assert forall|row: Row, other: Row|
        #![trigger some.count(row), some.count(other)]
        some.count(row) > 0 && some.count(other) > 0 implies have_comparable_keys(
        keys,
        row,
        other,
    ) by {
        assert(all.count(row) > 0 && all.count(other) > 0);
    }
}

proof fn a_row_can_come_last(rows: Seq<Row>, keys: Seq<SortKey>, row: Row)
    requires
        are_in_order(rows, keys),
        forall|i: int| 0 <= i < rows.len() ==> !comes_before(keys, row, #[trigger] rows[i]),
    ensures
        are_in_order(rows.push(row), keys),
{
}

/// A row that does not have to come before the last one does not have to come before any.
proof fn a_row_after_the_last_is_after_all(rows: Seq<Row>, keys: Seq<SortKey>, row: Row)
    requires
        rows.len() > 0,
        are_in_order(rows, keys),
        can_be_ordered(rows.to_multiset().insert(row), keys),
        !comes_before(keys, row, rows.last()),
    ensures
        forall|i: int| 0 <= i < rows.len() ==> !comes_before(keys, row, #[trigger] rows[i]),
{
    let all = rows.to_multiset().insert(row);
    assert forall|i: int| 0 <= i < rows.len() implies !comes_before(
        keys,
        row,
        #[trigger] rows[i],
    ) by {
        if i < rows.len() - 1 {
            let last = rows[rows.len() - 1];
            assert(rows.contains(rows[i]) && rows.contains(last));
            assert(all.count(rows[i]) > 0 && all.count(last) > 0 && all.count(row) > 0);
            assert(!comes_before(keys, last, rows[i]));
            rows_have_an_order(keys, rows[i], last, row);
        }
    }
}

/// Puts `row` into its place among sorted rows.
proof fn add_in_order(sorted: Seq<Row>, keys: Seq<SortKey>, row: Row) -> (all: Seq<Row>)
    requires
        are_in_order(sorted, keys),
        can_be_ordered(sorted.to_multiset().insert(row), keys),
    ensures
        are_in_order(all, keys),
        all.to_multiset() == sorted.to_multiset().insert(row),
    decreases sorted.len(),
{
    let rows = sorted.to_multiset();
    if sorted.len() == 0 {
        sorted.push(row)
    } else if !comes_before(keys, row, sorted.last()) {
        a_row_after_the_last_is_after_all(sorted, keys, row);
        a_row_can_come_last(sorted, keys, row);
        sorted.push(row)
    } else {
        let (earlier, last) = (sorted.drop_last(), sorted.last());
        assert(earlier.push(last) =~= sorted);
        assert(rows == earlier.to_multiset().insert(last));
        fewer_rows_can_be_ordered(earlier.to_multiset().insert(row), rows.insert(row), keys);
        let start = add_in_order(earlier, keys, row);
        assert(start.push(last).to_multiset() =~= rows.insert(row));
        assert forall|i: int| 0 <= i < start.len() implies !comes_before(
            keys,
            last,
            #[trigger] start[i],
        ) by {
            assert(start.contains(start[i]));
            assert(start.to_multiset().count(start[i]) > 0);
            if start[i] == row {
                assert(rows.insert(row).count(row) > 0 && rows.insert(row).count(last) > 0);
                only_one_comes_before(keys, row, last);
            } else {
                assert(earlier.contains(start[i]));
                let place = earlier.index_of(start[i]);
                assert(sorted[place] == start[i]);
                assert(!comes_before(keys, sorted[sorted.len() - 1], sorted[place]));
            }
        }
        a_row_can_come_last(start, keys, last);
        start.push(last)
    }
}

/// There is a right answer to every `ORDER BY`.
pub proof fn sort_rows(rows: Rows, keys: Seq<SortKey>) -> (sorted: Seq<Row>)
    requires
        can_be_ordered(rows, keys),
    ensures
        are_in_order(sorted, keys),
        sorted.to_multiset() == rows,
    decreases rows.len(),
{
    if rows.len() == 0 {
        assert(rows =~= Multiset::empty());
        assert(Seq::<Row>::empty().to_multiset() =~= Multiset::<Row>::empty());
        Seq::empty()
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(others.insert(row) =~= rows);
        fewer_rows_can_be_ordered(others, rows, keys);
        let sorted = sort_rows(others, keys);
        add_in_order(sorted, keys, row)
    }
}

/// If the rows that pass are all among the first `count` of a list, there are at most that many.
proof fn passing_rows_are_at_the_start(rows: Seq<Row>, passes: spec_fn(Row) -> bool, count: int)
    requires
        0 <= count <= rows.len(),
        forall|i: int| count <= i < rows.len() ==> !passes(#[trigger] rows[i]),
    ensures
        rows.to_multiset().filter(passes).len() <= count,
{
    let (start, rest) = (rows.take(count), rows.skip(count));
    assert(start + rest =~= rows);
    vstd::seq_lib::lemma_multiset_commutative(start, rest);
    let passing = rows.to_multiset().filter(passes);
    assert forall|row: Row| #[trigger] passing.count(row) <= start.to_multiset().count(row) by {
        if passes(row) && rest.to_multiset().count(row) > 0 {
            assert(rest.contains(row));
            assert(rows[count + rest.index_of(row)] == row);
        }
    }
    let others = start.to_multiset().sub(passing);
    assert(passing.add(others) =~= start.to_multiset());
    vstd::seq_lib::to_multiset_len(start);
}

/// Of rows in order, `count` begin the list if that many have to come before `row`.
proof fn rows_before_come_first(sorted: Seq<Row>, keys: Seq<SortKey>, row: Row, count: int)
    requires
        are_in_order(sorted, keys),
        can_be_ordered(sorted.to_multiset().insert(row), keys),
        count >= 0,
        rows_before(sorted.to_multiset(), keys, row).len() >= count,
    ensures
        count <= sorted.len(),
        forall|i: int| 0 <= i < count ==> comes_before(keys, #[trigger] sorted[i], row),
{
    let is_before = |other: Row| comes_before(keys, other, row);
    passing_rows_are_at_the_start(sorted, is_before, sorted.len() as int);
    let all = sorted.to_multiset().insert(row);
    assert forall|i: int| 0 <= i < count implies comes_before(keys, #[trigger] sorted[i], row) by {
        if !comes_before(keys, sorted[i], row) {
            assert forall|j: int| i <= j < sorted.len() implies !is_before(
                #[trigger] sorted[j],
            ) by {
                if j > i {
                    assert(sorted.contains(sorted[i]) && sorted.contains(sorted[j]));
                    assert(all.count(sorted[i]) > 0 && all.count(sorted[j]) > 0);
                    assert(all.count(row) > 0);
                    rows_have_an_order(keys, row, sorted[i], sorted[j]);
                }
            }
            passing_rows_are_at_the_start(sorted, is_before, i);
        }
    }
}

/// Of the rows that are missing in `left`, takes one that no other has to come before. All rows
/// that have to are in `left`.
proof fn find_first_missing_row(all: Rows, left: Rows, keys: Seq<SortKey>) -> (first: Row)
    requires
        can_be_ordered(all, keys),
        left.subset_of(all),
        left != all,
    ensures
        left.count(first) < all.count(first),
        forall|row: Row| #[trigger]
            left.count(row) < all.count(row) ==> !comes_before(keys, row, first),
        rows_before(left, keys, first) == rows_before(all, keys, first),
{
    let missing = all.sub(left);
    assert(forall|row: Row| #[trigger]
        missing.count(row) == all.count(row) - left.count(row));
    fewer_rows_can_be_ordered(missing, all, keys);
    let sorted = sort_rows(missing, keys);
    if sorted.len() == 0 {
        assert forall|row: Row| #[trigger] left.count(row) == all.count(row) by {
            assert(!sorted.contains(row));
            assert(missing.count(row) == 0);
        }
        assert(left =~= all);
    }
    let first = sorted[0];
    assert(sorted.contains(first));
    assert forall|row: Row| #[trigger] left.count(row) < all.count(row) implies !comes_before(
        keys,
        row,
        first,
    ) by {
        assert(missing.count(row) > 0);
        assert(sorted.contains(row));
        if sorted.index_of(row) == 0 {
            assert(have_comparable_keys(keys, row, row));
            only_one_comes_before(keys, row, row);
        }
    }
    the_same_rows_come_before(all, left, keys, first);
    first
}

proof fn the_same_rows_come_before(all: Rows, left: Rows, keys: Seq<SortKey>, first: Row)
    requires
        left.subset_of(all),
        forall|row: Row| #[trigger]
            left.count(row) < all.count(row) ==> !comes_before(keys, row, first),
    ensures
        rows_before(left, keys, first) == rows_before(all, keys, first),
{
    assert forall|row: Row| #[trigger]
        rows_before(left, keys, first).count(row) == rows_before(all, keys, first).count(row) by {
        assert(left.count(row) <= all.count(row));
    }
    assert(rows_before(left, keys, first) =~= rows_before(all, keys, first));
}

/// Rows in order, after other rows in order that none of them has to come before.
proof fn both_parts_are_in_order(start: Seq<Row>, rest: Seq<Row>, keys: Seq<SortKey>)
    requires
        are_in_order(start, keys),
        are_in_order(rest, keys),
        forall|i: int, j: int|
            0 <= i < start.len() && 0 <= j < rest.len() ==> !comes_before(
                keys,
                #[trigger] rest[j],
                #[trigger] start[i],
            ),
    ensures
        are_in_order(start + rest, keys),
{
    let all = start + rest;
    assert forall|i: int, j: int| 0 <= i < j < all.len() implies !comes_before(
        keys,
        #[trigger] all[j],
        #[trigger] all[i],
    ) by {
        if j < start.len() {
            assert(all[i] == start[i] && all[j] == start[j]);
        } else if i >= start.len() {
            assert(all[i] == rest[i - start.len()] && all[j] == rest[j - start.len()]);
        } else {
            assert(all[i] == start[i] && all[j] == rest[j - start.len()]);
        }
    }
}

/// Rows that have to come after `count` others can be left out, if only the first `count` rows
/// matter: the sorted rows that are left begin like sorted rows that have all.
proof fn sort_with_the_same_start(
    all: Rows,
    left: Rows,
    keys: Seq<SortKey>,
    count: int,
    sorted: Seq<Row>,
) -> (all_sorted: Seq<Row>)
    requires
        can_be_ordered(all, keys),
        left.subset_of(all),
        left != all,
        count >= 0,
        forall|row: Row| #[trigger]
            left.count(row) < all.count(row) ==> rows_before(all, keys, row).len() >= count,
        are_in_order(sorted, keys),
        sorted.to_multiset() == left,
    ensures
        are_in_order(all_sorted, keys),
        all_sorted.to_multiset() == all,
        count <= sorted.len(),
        count <= all_sorted.len(),
        all_sorted.take(count) == sorted.take(count),
{
    let first = find_first_missing_row(all, left, keys);
    fewer_rows_can_be_ordered(left.insert(first), all, keys);
    rows_before_come_first(sorted, keys, first, count);
    let (start, rest) = (sorted.take(count), sorted.skip(count));
    assert(start + rest =~= sorted);
    vstd::seq_lib::lemma_multiset_commutative(start, rest);
    let later = all.sub(start.to_multiset());
    assert(start.to_multiset().add(later) =~= all);
    fewer_rows_can_be_ordered(later, all, keys);
    let later_sorted = sort_rows(later, keys);
    vstd::seq_lib::lemma_multiset_commutative(start, later_sorted);
    assert forall|i: int, j: int| 0 <= i < start.len() && 0 <= j < later_sorted.len() implies
        !comes_before(keys, #[trigger] later_sorted[j], #[trigger] start[i]) by {
        let (row, other) = (start[i], later_sorted[j]);
        assert(row == sorted[i]);
        assert(sorted.contains(row) && later_sorted.contains(other));
        if rest.to_multiset().count(other) > 0 {
            assert(rest.contains(other));
            assert(sorted[count + rest.index_of(other)] == other);
        } else {
            assert(left.count(other) < all.count(other));
            assert(all.count(row) > 0 && all.count(first) > 0);
            only_one_comes_before(keys, row, first);
            rows_have_an_order(keys, row, first, other);
        }
    }
    both_parts_are_in_order(start, later_sorted, keys);
    assert((start + later_sorted).take(count) =~= start);
    start + later_sorted
}

/// A `LIMIT` returns a right answer for all rows, if every row that was left out has to come after
/// the first `row_count + skipped` rows.
pub proof fn the_first_rows_are_enough(
    all: Rows,
    left: Rows,
    keys: Seq<SortKey>,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        can_be_ordered(all, keys),
        left.subset_of(all),
        0 <= row_count,
        0 <= skipped,
        forall|row: Row| #[trigger]
            left.count(row) < all.count(row) ==> rows_before(all, keys, row).len() >= row_count
                + skipped,
        limit(sort(left, keys), Value::Integer(row_count), Value::Integer(skipped))(output),
    ensures
        limit(sort(all, keys), Value::Integer(row_count), Value::Integer(skipped))(output),
{
    let sorted = choose|rows: Seq<Row>| #[trigger]
        sort(left, keys)(rows) && output == take_rows(rows, row_count, skipped);
    if left != all {
        let count = row_count + skipped;
        assert(are_in_order(sorted, keys));
        let all_sorted = sort_with_the_same_start(all, left, keys, count, sorted);
        let (taken, all_taken) = (
            take_rows(sorted, row_count, skipped),
            take_rows(all_sorted, row_count, skipped),
        );
        assert(taken.len() == row_count && all_taken.len() == row_count);
        assert forall|i: int| 0 <= i < row_count implies taken[i] == all_taken[i] by {
            assert(taken[i] == sorted.take(count)[skipped + i]);
            assert(all_taken[i] == all_sorted.take(count)[skipped + i]);
        }
        assert(taken =~= all_taken);
        assert(sort(all, keys)(all_sorted));
    }
}

/// A row whose first sort key comes after a value that `count` rows come up to has to come after
/// those rows.
pub proof fn rows_come_before_what_is_after_the_bound(
    all: Rows,
    keys: Seq<SortKey>,
    count: int,
    value: Value,
    row: Row,
)
    requires
        keys.len() > 0,
        can_be_ordered(all, keys),
        bounds_first_rows(all, keys[0], count, value),
        all.count(row) > 0,
        evaluate(keys[0].expression, row) != value,
        has_value_before(keys[0], value, evaluate(keys[0].expression, row)),
    ensures
        rows_before(all, keys, row).len() >= count,
{
    let key = keys[0];
    let comes_up_to = |other: Row|
        {
            let own = evaluate(key.expression, other);
            own == value || has_value_before(key, own, value)
        };
    let with_value = choose|other: Row| #[trigger]
        all.count(other) > 0 && evaluate(key.expression, other) == value;
    let (some, before) = (all.filter(comes_up_to), rows_before(all, keys, row));
    assert forall|other: Row| #[trigger] some.count(other) <= before.count(other) by {
        if some.count(other) > 0 {
            let own = evaluate(key.expression, other);
            assert(have_comparable_keys(keys, other, row));
            assert(have_comparable_keys(keys, other, with_value));
            assert(have_comparable_keys(keys, with_value, row));
            if own != value {
                values_have_an_order(key, own, value, evaluate(key.expression, row));
            }
            assert(comes_before(keys, other, row));
        }
    }
    assert(some.add(before.sub(some)) =~= before);
}

} // verus!
