//! Facts that must hold if the definitions are right, proved for every input.

use crate::expression::{CompareType, Expression, compare, evaluate};
use crate::operator::{
    count_rows_in_group, evaluate_group_key, filter, group_by_count, passes_all,
};
use crate::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::multiset::Multiset::dom_ensures,
    vstd::set::group_set_lemmas,
    vstd::set::Set::lemma_map_contains,
};

/// `WHERE column = constant` and `WHERE column <> constant` both drop a row
/// whose column is NULL.
proof fn a_comparison_with_null_drops_the_row(
    input: Rows,
    row: Row,
    column: int,
    compare_type: CompareType,
    constant: Value,
)
    requires
        0 <= column < row.len(),
        row[column] == Value::Null,
    ensures
        filter(
            input,
            seq![
                Expression::Compare {
                    left: Box::new(Expression::Column(column)),
                    compare_type,
                    right: Box::new(Expression::Constant(constant)),
                },
            ],
        ).count(row) == 0,
{
    let left = Box::new(Expression::Column(column));
    let right = Box::new(Expression::Constant(constant));
    let conditions = seq![Expression::Compare { left, compare_type, right }];
    assert(evaluate(*left, row) == Value::Null);
    assert(evaluate(conditions[0], row) == Value::Null);
}

/// A row that passes is kept as many times as the input holds it.
proof fn a_filter_keeps_duplicates(input: Rows, conditions: Seq<Expression>, row: Row)
    requires
        passes_all(conditions, row),
    ensures
        filter(input, conditions).count(row) == input.count(row),
{
}

/// Every input row is counted: its group is in the output, once, with the
/// number of input rows that share its key.
proof fn every_row_is_counted_in_its_group(input: Rows, groups: Seq<Expression>, row: Row)
    requires
        groups.len() > 0,
        input.contains(row),
    ensures
        ({
            let key = evaluate_group_key(groups, row);
            let count = count_rows_in_group(input, groups, key);
            count >= 1 && group_by_count(input, groups).count(key.push(Value::Integer(count))) == 1
        }),
{
    let key = evaluate_group_key(groups, row);
    let rows_in_group = input.filter(|row: Row| evaluate_group_key(groups, row) == key);
    assert(rows_in_group.count(row) >= 1);
    let keys = input.dom().map(|row: Row| evaluate_group_key(groups, row));
    assert(input.dom().contains(row));
    assert(keys.contains(key));
}

/// No group is in the output twice, not even with two different counts.
proof fn a_group_is_returned_once(input: Rows, groups: Seq<Expression>, first: Row, second: Row)
    requires
        groups.len() > 0,
        group_by_count(input, groups).contains(first),
        group_by_count(input, groups).contains(second),
        first.drop_last() == second.drop_last(),
    ensures
        first == second,
{
    let keys = input.dom().map(|row: Row| evaluate_group_key(groups, row));
    let output_row = |key: Row| key.push(Value::Integer(count_rows_in_group(input, groups, key)));
    assert(keys.map(output_row).contains(first));
    assert(keys.map(output_row).contains(second));
    let first_key = choose|key: Row| keys.contains(key) && first == output_row(key);
    let second_key = choose|key: Row| keys.contains(key) && second == output_row(key);
    assert(first.drop_last() == first_key);
    assert(second.drop_last() == second_key);
}

/// Rows whose group key is NULL are counted together.
proof fn null_keys_are_one_group(input: Rows, column: int, first: Row, second: Row)
    requires
        0 <= column < first.len(),
        0 <= column < second.len(),
        first[column] == Value::Null,
        second[column] == Value::Null,
    ensures
        evaluate_group_key(seq![Expression::Column(column)], first) == evaluate_group_key(
            seq![Expression::Column(column)],
            second,
        ),
{
}

/// With no input rows, `count(*)` alone returns one row with 0, and with a
/// `GROUP BY` returns no row.
proof fn count_of_no_rows(groups: Seq<Expression>)
    ensures
        group_by_count(Multiset::empty(), Seq::empty()) == Multiset::singleton(
            seq![Value::Integer(0)],
        ),
        groups.len() > 0 ==> group_by_count(Multiset::empty(), groups) == Multiset::<Row>::empty(),
{
    if groups.len() > 0 {
        assert(group_by_count(Multiset::empty(), groups) =~= Multiset::<Row>::empty());
    }
}

} // verus!
