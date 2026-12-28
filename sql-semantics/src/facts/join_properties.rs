//! Facts that must hold if the definitions of joins are right.

use crate::facts::joined_rows::product_with_nothing;
use crate::facts::properties::for_each_row_adds_a_row;
use crate::sql::expression::{CompareType, Expression, evaluate};
use crate::sql::join::{
    anti_join, can_be, find_mark, has_match, left_join, mark_join, product, semi_join,
};
use crate::sql::operator::{filter, for_each_row};
use crate::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Every row either has a match or has none, and is returned as often as the input has it.
proof fn semi_and_anti_join_split_the_input(
    input: Rows,
    others: Rows,
    conditions: Seq<Expression>,
)
    ensures
        semi_join(input, others, conditions).add(anti_join(input, others, conditions)) == input,
{
    assert(semi_join(input, others, conditions).add(anti_join(input, others, conditions))
        =~= input);
}

/// Without rows to join, every row is returned once with NULLs.
proof fn left_join_keeps_rows_without_a_match(row: Row, conditions: Seq<Expression>)
    ensures
        left_join(Multiset::singleton(row), Multiset::empty(), conditions, 2)
            == Multiset::singleton(row + seq![Value::Null, Value::Null]),
{
    let (input, nothing) = (Multiset::singleton(row), Multiset::<Row>::empty());
    let nulls = Seq::new(2, |i: int| Value::Null);
    let add_nulls = |row: Row| Multiset::singleton(row + nulls);
    assert(nulls =~= seq![Value::Null, Value::Null]);
    product_with_nothing(input);
    assert(filter(nothing, conditions) =~= nothing);
    assert(!has_match(row, nothing, conditions));
    assert(anti_join(input, nothing, conditions) =~= nothing.insert(row));
    for_each_row_adds_a_row(nothing, add_nulls, row);
    assert(left_join(input, nothing, conditions, 2) =~= Multiset::singleton(row + nulls));
}

/// `value IN (..)`: a NULL among the others makes a missing value unknown, and a match is one
/// even if there is a NULL too. Nothing is in an empty list, not even NULL.
proof fn a_mark_is_null_where_a_null_could_be_the_same(value: int, other: int)
    requires
        value != other,
    ensures
        ({
            let is_same = Expression::Compare {
                left: Box::new(Expression::Column(0)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(1)),
            };
            let row = seq![Value::Integer(value)];
            let others = Multiset::singleton(seq![Value::Integer(other)]);
            let with_null = others.insert(seq![Value::Null]);
            &&& find_mark(row, others, is_same) == Value::Boolean(false)
            &&& find_mark(row, with_null, is_same) == Value::Null
            &&& find_mark(row, with_null.insert(row), is_same) == Value::Boolean(true)
            &&& find_mark(seq![Value::Null], others, is_same) == Value::Null
            &&& find_mark(seq![Value::Null], Multiset::empty(), is_same) == Value::Boolean(false)
        }),
{
    let is_same = Expression::Compare {
        left: Box::new(Expression::Column(0)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Column(1)),
    };
    let (row, null) = (seq![Value::Integer(value)], seq![Value::Null]);
    let other_row = seq![Value::Integer(other)];
    let others = Multiset::singleton(other_row);
    let with_null = others.insert(null);
    reveal_with_fuel(evaluate, 3);
    assert(evaluate(is_same, row + other_row) == Value::Boolean(false));
    assert(evaluate(is_same, row + null) == Value::Null);
    assert(evaluate(is_same, row + row) == Value::Boolean(true));
    assert(evaluate(is_same, null + other_row) == Value::Null);
    assert(with_null.count(null) > 0);
    assert(can_be(Value::Null, row, with_null, is_same));
    assert(with_null.insert(row).count(row) > 0);
    assert(can_be(Value::Boolean(true), row, with_null.insert(row), is_same));
    assert(others.count(other_row) > 0);
    assert(can_be(Value::Null, null, others, is_same));
}

} // verus!
