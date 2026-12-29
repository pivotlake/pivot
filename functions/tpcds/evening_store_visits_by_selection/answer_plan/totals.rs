//! What the rows of a bag count for together, when each row counts for some number, and how
//! projections, filters and joins on keys change that.

use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::{pair_with_each, product};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What each row counts for.
pub type Weight = spec_fn(Row) -> nat;

/// The weights of all rows added up. A row that is there twice counts twice.
pub open spec fn total(rows: Rows, weight: Weight) -> nat
    decreases rows.len(),
{
    if rows.len() == 0 {
        0
    } else {
        let row = rows.choose();
        weight(row) + total(rows.remove(row), weight)
    }
}

/// One more row adds its weight, whichever row the definition of `total` starts with.
pub proof fn total_adds_a_row(rows: Rows, weight: Weight, row: Row)
    ensures
        total(rows.insert(row), weight) == total(rows, weight) + weight(row),
    decreases rows.len(),
{
    let all = rows.insert(row);
    let first = all.choose();
    assert(all.count(row) > 0);
    assert(all.len() > 0);
    if first == row {
        assert(all.remove(row) =~= rows);
    } else {
        let others = rows.remove(first);
        assert(all.count(first) > 0);
        assert(all.remove(first) =~= others.insert(row));
        assert(others.insert(first) =~= rows);
        total_adds_a_row(others, weight, row);
        total_adds_a_row(others, weight, first);
    }
}

pub proof fn totals_add_up(first: Rows, second: Rows, weight: Weight)
    ensures
        total(first.add(second), weight) == total(first, weight) + total(second, weight),
    decreases second.len(),
{
    if second.len() == 0 {
        assert(first.add(second) =~= first);
    } else {
        let row = second.choose();
        let others = second.remove(row);
        totals_add_up(first, others, weight);
        total_adds_a_row(first.add(others), weight, row);
        assert(first.add(others).insert(row) =~= first.add(second));
    }
}

/// The total of the first rows of a list, with one more of them.
pub proof fn total_takes_the_next_row(rows: Seq<Row>, i: int, weight: Weight)
    requires
        0 <= i < rows.len(),
    ensures
        total(rows.take(i + 1).to_multiset(), weight) == total(rows.take(i).to_multiset(), weight)
            + weight(rows[i]),
{
    assert(rows.take(i + 1) =~= rows.take(i).push(rows[i]));
    total_adds_a_row(rows.take(i).to_multiset(), weight, rows[i]);
}

/// Weights that are the same on every row of the bag give the same total.
pub proof fn same_weights_have_the_same_total(rows: Rows, first: Weight, second: Weight)
    requires
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> first(row) == second(row),
    ensures
        total(rows, first) == total(rows, second),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies first(other) == second(
            other,
        ) by {
            assert(rows.count(other) > 0);
        }
        same_weights_have_the_same_total(others, first, second);
    }
}

/// If every row counts for one, the total is the number of rows.
pub proof fn total_of_ones_is_the_row_count(rows: Rows, weight: Weight)
    requires
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> weight(row) == 1,
    ensures
        total(rows, weight) == rows.len(),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies weight(other) == 1 by {
            assert(rows.count(other) > 0);
        }
        total_of_ones_is_the_row_count(others, weight);
    }
}

/// If `scaled` is `factor` times `weight` on every row, then so is its total.
pub proof fn total_of_scaled_weights(rows: Rows, factor: nat, weight: Weight, scaled: Weight)
    requires
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> scaled(row) == factor * weight(row),
    ensures
        total(rows, scaled) == factor * total(rows, weight),
    decreases rows.len(),
{
    if rows.len() == 0 {
        assert(factor * 0 == 0) by (nonlinear_arith);
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies scaled(other) == factor
            * weight(other) by {
            assert(rows.count(other) > 0);
        }
        total_of_scaled_weights(others, factor, weight, scaled);
        let (one, rest) = (weight(row), total(others, weight));
        assert(factor * (one + rest) == factor * one + factor * rest) by (nonlinear_arith);
    }
}

/// If `both` is the sum of two weights on every row, then so is its total.
pub proof fn total_of_added_weights(rows: Rows, first: Weight, second: Weight, both: Weight)
    requires
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> both(row) == first(row) + second(row),
    ensures
        total(rows, both) == total(rows, first) + total(rows, second),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies both(other) == first(
            other,
        ) + second(other) by {
            assert(rows.count(other) > 0);
        }
        total_of_added_weights(others, first, second, both);
    }
}

/// A projected row counts for what `source_weight` says of the row it was made from.
pub proof fn total_of_projected_rows(
    rows: Rows,
    expressions: Seq<Expression>,
    weight: Weight,
    source_weight: Weight,
)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> source_weight(row) == weight(evaluate_each(expressions, row)),
    ensures
        total(project(rows, expressions), weight) == total(rows, source_weight),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies source_weight(other)
            == weight(evaluate_each(expressions, other)) by {
            assert(rows.count(other) > 0);
        }
        total_of_projected_rows(others, expressions, weight, source_weight);
        total_adds_a_row(project(others, expressions), weight, evaluate_each(expressions, row));
    }
}

/// A row that a filter drops counts for nothing.
pub proof fn total_of_passing_rows(
    rows: Rows,
    conditions: Seq<Expression>,
    weight: Weight,
    source_weight: Weight,
)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> source_weight(row) == if passes_all(conditions, row) {
                weight(row)
            } else {
                0
            },
    ensures
        total(filter(rows, conditions), weight) == total(rows, source_weight),
    decreases rows.len(),
{
    if rows.len() == 0 {
        assert(filter(rows, conditions) =~= Multiset::empty());
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies source_weight(other)
            == if passes_all(conditions, other) {
            weight(other)
        } else {
            0
        } by {
            assert(rows.count(other) > 0);
        }
        total_of_passing_rows(others, conditions, weight, source_weight);
        if passes_all(conditions, row) {
            assert(filter(rows, conditions) =~= filter(others, conditions).insert(row));
            total_adds_a_row(filter(others, conditions), weight, row);
        } else {
            assert(filter(rows, conditions) =~= filter(others, conditions));
        }
    }
}

/// Leaving out rows that count for nothing does not change the total.
pub proof fn total_of_rows_that_count(rows: Rows, counts: spec_fn(Row) -> bool, weight: Weight)
    requires
        forall|row: Row| #[trigger] rows.count(row) > 0 && !counts(row) ==> weight(row) == 0,
    ensures
        total(rows.filter(counts), weight) == total(rows, weight),
    decreases rows.len(),
{
    if rows.len() == 0 {
        assert(rows.filter(counts) =~= rows);
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 && !counts(
            other,
        ) implies weight(other) == 0 by {
            assert(rows.count(other) > 0);
        }
        total_of_rows_that_count(others, counts, weight);
        if counts(row) {
            assert(rows.filter(counts) =~= others.filter(counts).insert(row));
            total_adds_a_row(others.filter(counts), weight, row);
        } else {
            assert(rows.filter(counts) =~= others.filter(counts));
        }
    }
}

/// The pairs of one row with each of `others` count for what `other_weight` says of the other row.
pub proof fn total_of_pairs(row: Row, others: Rows, weight: Weight, other_weight: Weight)
    requires
        forall|other: Row| #[trigger]
            others.count(other) > 0 ==> other_weight(other) == weight(row + other),
    ensures
        total(pair_with_each(row, others), weight) == total(others, other_weight),
    decreases others.len(),
{
    if others.len() > 0 {
        let other = others.choose();
        let rest = others.remove(other);
        assert(others.count(other) > 0);
        assert forall|another: Row| #[trigger] rest.count(another) > 0 implies other_weight(another)
            == weight(row + another) by {
            assert(others.count(another) > 0);
        }
        total_of_pairs(row, rest, weight, other_weight);
        total_adds_a_row(pair_with_each(row, rest), weight, row + other);
    }
}

/// All pairs count for what `left_weight` says of their left rows, if that is what the pairs of
/// each left row count for.
pub proof fn total_of_product(left: Rows, right: Rows, weight: Weight, left_weight: Weight)
    requires
        forall|row: Row| #[trigger]
            left.count(row) > 0 ==> left_weight(row) == total(pair_with_each(row, right), weight),
    ensures
        total(product(left, right), weight) == total(left, left_weight),
    decreases left.len(),
{
    if left.len() > 0 {
        let row = left.choose();
        let others = left.remove(row);
        assert(left.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies left_weight(other)
            == total(pair_with_each(other, right), weight) by {
            assert(left.count(other) > 0);
        }
        total_of_product(others, right, weight, left_weight);
        totals_add_up(product(others, right), pair_with_each(row, right), weight);
    }
}

/// Whether `ON value = key` joins two rows with these values.
pub open spec fn is_key(value: Value, key: Value) -> bool {
    compare(value, CompareType::Equal, key) == Value::Boolean(true)
}

/// It does not matter which side of `=` a value is on.
pub proof fn keys_match_both_ways(value: Value, key: Value)
    ensures
        is_key(value, key) == is_key(key, value),
{
}

/// One for a row whose first column is the key `value`, and zero for the others.
pub open spec fn counts_key(value: Value) -> Weight {
    |key: Row|
        if is_key(value, key[0]) {
            1nat
        } else {
            0nat
        }
}

/// How many of `keys` a row with `value` is joined with, when the key is their first column.
pub open spec fn count_key(keys: Rows, value: Value) -> nat {
    total(keys, counts_key(value))
}

/// `ON left = right`, where these are the columns of the joined rows.
pub open spec fn key_condition(left: int, right: int) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(left)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(right)),
        },
    ]
}

/// Whether `ON left = right` joins a pair of rows is whether these two values of it match.
proof fn key_condition_compares_two_columns(pair: Row, left: int, right: int)
    ensures
        passes_all(key_condition(left, right), pair) == is_key(pair[left], pair[right]),
{
    let conditions = key_condition(left, right);
    assert(conditions.len() == 1);
    assert(evaluate(Expression::Column(left), pair) == pair[left]);
    assert(evaluate(Expression::Column(right), pair) == pair[right]);
    assert(evaluate(conditions[0], pair) == compare(pair[left], CompareType::Equal, pair[right]));
    if is_key(pair[left], pair[right]) {
        assert forall|i: int| 0 <= i < conditions.len() implies #[trigger] evaluate(
            conditions[i],
            pair,
        ) == Value::Boolean(true) by {
            assert(i == 0);
        }
    }
}

/// A join of rows with the keys they look up: `FROM rows JOIN keys ON rows.column = keys.key`,
/// where the rows have `width` columns. If a joined row counts for what `row_weight` says of its
/// row, whichever key it has, then each row counts for that, times the number of its keys.
pub proof fn total_of_rows_with_keys(
    rows: Rows,
    keys: Rows,
    column: int,
    width: int,
    weight: Weight,
    row_weight: Weight,
    result: Weight,
)
    requires
        0 <= column < width,
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> row.len() == width,
        forall|key: Row| #[trigger] keys.count(key) > 0 ==> key.len() > 0,
        forall|row: Row, key: Row|
            #![trigger rows.count(row), keys.count(key)]
            rows.count(row) > 0 && keys.count(key) > 0 ==> weight(row + key) == row_weight(row),
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> result(row) == row_weight(row) * count_key(keys, row[column]),
    ensures
        total(filter(product(rows, keys), key_condition(column, width)), weight) == total(
            rows,
            result,
        ),
{
    let conditions = key_condition(column, width);
    let passing = |pair: Row|
        if passes_all(conditions, pair) {
            weight(pair)
        } else {
            0nat
        };
    total_of_passing_rows(product(rows, keys), conditions, weight, passing);
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies result(row) == total(
        pair_with_each(row, keys),
        passing,
    ) by {
        let of_key = |key: Row| passing(row + key);
        total_of_pairs(row, keys, passing, of_key);
        let counts = counts_key(row[column]);
        assert forall|key: Row| #[trigger] keys.count(key) > 0 implies of_key(key) == row_weight(row)
            * counts(key) by {
            let pair = row + key;
            key_condition_compares_two_columns(pair, column, width);
            assert(pair[column] == row[column]);
            assert(pair[width] == key[0]);
            assert(weight(pair) == row_weight(row));
            let factor = row_weight(row);
            assert(factor * 1 == factor && factor * 0 == 0) by (nonlinear_arith);
        }
        total_of_scaled_weights(keys, row_weight(row), counts, of_key);
    }
    total_of_product(rows, keys, passing, result);
}

/// The pairs of keys with rows that match, added up over the rows.
proof fn total_of_keys_paired_with_rows(
    keys: Rows,
    rows: Rows,
    column: int,
    passing: Weight,
    row_weight: Weight,
    result: Weight,
)
    requires
        forall|key: Row, row: Row|
            #![trigger keys.count(key), rows.count(row)]
            keys.count(key) > 0 && rows.count(row) > 0 ==> passing(key + row) == if is_key(
                key[0],
                row[column],
            ) {
                row_weight(row)
            } else {
                0
            },
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> result(row) == row_weight(row) * count_key(keys, row[column]),
    ensures
        total(product(keys, rows), passing) == total(rows, result),
    decreases keys.len(),
{
    if keys.len() == 0 {
        assert forall|row: Row| #[trigger] rows.count(row) > 0 implies result(row) == 0 * row_weight(
            row,
        ) by {
            assert(count_key(keys, row[column]) == 0);
            let factor = row_weight(row);
            assert(factor * 0 == 0 && 0 * factor == 0) by (nonlinear_arith);
        }
        total_of_scaled_weights(rows, 0, row_weight, result);
        assert(0 * total(rows, row_weight) == 0) by (nonlinear_arith);
    } else {
        let key = keys.choose();
        let others = keys.remove(key);
        assert(keys.count(key) > 0);
        let of_others = |row: Row| row_weight(row) * count_key(others, row[column]);
        assert forall|other: Row, row: Row|
            #![trigger others.count(other), rows.count(row)]
            others.count(other) > 0 && rows.count(row) > 0 implies passing(other + row) == if is_key(
            other[0],
            row[column],
        ) {
            row_weight(row)
        } else {
            0
        } by {
            assert(keys.count(other) > 0);
        }
        total_of_keys_paired_with_rows(others, rows, column, passing, row_weight, of_others);
        let of_key = |row: Row| passing(key + row);
        total_of_pairs(key, rows, passing, of_key);
        assert forall|row: Row| #[trigger] rows.count(row) > 0 implies result(row) == of_others(row)
            + of_key(row) by {
            let value = row[column];
            keys_match_both_ways(value, key[0]);
            let one = counts_key(value)(key);
            let rest = count_key(others, value);
            assert(count_key(keys, value) == one + rest);
            let factor = row_weight(row);
            assert(factor * (one + rest) == factor * one + factor * rest) by (nonlinear_arith);
            assert(factor * 1 == factor && factor * 0 == 0) by (nonlinear_arith);
        }
        total_of_added_weights(rows, of_others, of_key, result);
        totals_add_up(product(others, rows), pair_with_each(key, rows), passing);
    }
}

/// The same join with the keys on the left: `FROM keys JOIN rows ON keys.key = rows.column`,
/// where the key is the only column of its row.
pub proof fn total_of_keys_with_rows(
    keys: Rows,
    rows: Rows,
    column: int,
    weight: Weight,
    row_weight: Weight,
    result: Weight,
)
    requires
        0 <= column,
        forall|key: Row| #[trigger] keys.count(key) > 0 ==> key.len() == 1,
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> column < row.len(),
        forall|key: Row, row: Row|
            #![trigger keys.count(key), rows.count(row)]
            keys.count(key) > 0 && rows.count(row) > 0 ==> weight(key + row) == row_weight(row),
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> result(row) == row_weight(row) * count_key(keys, row[column]),
    ensures
        total(filter(product(keys, rows), key_condition(0, 1 + column)), weight) == total(
            rows,
            result,
        ),
{
    let conditions = key_condition(0, 1 + column);
    let passing = |pair: Row|
        if passes_all(conditions, pair) {
            weight(pair)
        } else {
            0nat
        };
    total_of_passing_rows(product(keys, rows), conditions, weight, passing);
    assert forall|key: Row, row: Row|
        #![trigger keys.count(key), rows.count(row)]
        keys.count(key) > 0 && rows.count(row) > 0 implies passing(key + row) == if is_key(
        key[0],
        row[column],
    ) {
        row_weight(row)
    } else {
        0
    } by {
        let pair = key + row;
        key_condition_compares_two_columns(pair, 0, 1 + column);
        assert(pair[0] == key[0]);
        assert(pair[1 + column] == row[column]);
    }
    total_of_keys_paired_with_rows(keys, rows, column, passing, row_weight, result);
}

/// The first column is all that the count of a key looks at.
pub proof fn projected_keys_have_the_same_counts(rows: Rows, value: Value)
    ensures
        count_key(project(rows, seq![Expression::Column(0)]), value) == count_key(rows, value),
{
    let only_key = seq![Expression::Column(0)];
    let counts = counts_key(value);
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies counts(row) == counts(
        evaluate_each(only_key, row),
    ) by {
        assert(evaluate_each(only_key, row)[0] == row[0]);
    }
    total_of_projected_rows(rows, only_key, counts, counts);
}

} // verus!
