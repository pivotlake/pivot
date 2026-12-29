//! The conditions that the plan is made of, and what they are on a row.

use sql_semantics::sql::expression::{
    CompareType, Expression, and, are_conditions, compare, evaluate, evaluate_operands, or,
};
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate, wrap_around};
use sql_semantics::sql::operator::passes_all;
use sql_semantics::sql::value::{Row, Value};
use vstd::prelude::*;

verus! {

/// `left = right`
pub open spec fn equals(left: Expression, right: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(left),
        compare_type: CompareType::Equal,
        right: Box::new(right),
    }
}

/// `left > right`
pub open spec fn exceeds(left: Expression, right: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(left),
        compare_type: CompareType::Greater,
        right: Box::new(right),
    }
}

/// `first_year + step`, calculated as the plan does.
pub open spec fn next_year(first_year: Value, step: Value) -> Expression {
    Expression::Arithmetic {
        left: Box::new(Expression::Constant(first_year)),
        operator: ArithmeticOperator::Add,
        right: Box::new(Expression::Constant(step)),
        result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    }
}

/// The year after `first_year`, as the plan calculates it.
pub open spec fn year_after(first_year: Value, step: Value) -> Value {
    calculate(
        first_year,
        ArithmeticOperator::Add,
        step,
        NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    )
}

/// The year after `year`, which starts over at the smallest integer.
pub open spec fn following_year(year: i32) -> i32 {
    if year == i32::MAX {
        i32::MIN
    } else {
        (year + 1) as i32
    }
}

/// One year after a year is another year.
pub proof fn year_after_is_the_following(year: i32)
    ensures
        year_after(Value::Integer(year as int), Value::Integer(1)) == Value::Integer(
            following_year(year) as int,
        ),
        following_year(year) != year,
{
    let exact = year as int + 1;
    let (smallest, largest) = (i32::MIN as int, i32::MAX as int);
    assert(largest - smallest + 1 == 0x1_0000_0000);
    if year == i32::MAX {
        assert((exact - smallest) % 0x1_0000_0000 == 0);
    } else {
        assert((exact - smallest) % 0x1_0000_0000 == exact - smallest);
    }
    assert(wrap_around(exact, smallest, largest) == following_year(year) as int);
}

pub open spec fn is_true(value: Value) -> bool {
    value == Value::Boolean(true)
}

/// Whether a value is true, false or NULL.
pub open spec fn is_condition(value: Value) -> bool {
    value is Boolean || value == Value::Null
}

/// Whether the two can be compared: one is NULL, or both are integers, texts, or decimals
/// with the same scale.
pub open spec fn are_alike(left: Value, right: Value) -> bool {
    ||| left == Value::Null
    ||| right == Value::Null
    ||| left is Integer && right is Integer
    ||| left is Text && right is Text
    ||| left matches Value::Decimal { scale, .. } && right matches Value::Decimal {
        scale: other,
        ..
    } && scale == other
}

pub proof fn comparison_is_a_condition(left: Value, compare_type: CompareType, right: Value)
    requires
        are_alike(left, right),
    ensures
        is_condition(compare(left, compare_type, right)),
{
}

/// What comparing a column with a constant gives.
pub proof fn column_is_compared_with_constant(
    column: int,
    compare_type: CompareType,
    value: Value,
    row: Row,
)
    ensures
        evaluate(
            Expression::Compare {
                left: Box::new(Expression::Column(column)),
                compare_type,
                right: Box::new(Expression::Constant(value)),
            },
            row,
        ) == compare(row[column], compare_type, value),
{
    reveal_with_fuel(evaluate, 2);
}

/// What comparing two columns gives.
pub proof fn columns_are_compared(column: int, other: int, row: Row)
    ensures
        evaluate(equals(Expression::Column(column), Expression::Column(other)), row) == compare(
            row[column],
            CompareType::Equal,
            row[other],
        ),
{
    reveal_with_fuel(evaluate, 2);
}

/// What comparing a column with the year after the first one gives.
pub proof fn column_is_compared_with_next_year(column: int, first_year: Value, step: Value, row: Row)
    ensures
        evaluate(equals(Expression::Column(column), next_year(first_year, step)), row) == compare(
            row[column],
            CompareType::Equal,
            year_after(first_year, step),
        ),
{
    reveal_with_fuel(evaluate, 3);
}

/// What the conditions of an `AND` or an `OR` are on a row.
pub proof fn operands_are_evaluated(operands: Seq<Expression>, row: Row)
    ensures
        evaluate_operands(operands, row).len() == operands.len(),
        forall|i: int|
            0 <= i < operands.len() ==> #[trigger] evaluate_operands(operands, row)[i] == evaluate(
                operands[i],
                row,
            ),
        evaluate(Expression::And(operands), row) == and(evaluate_operands(operands, row)),
        evaluate(Expression::Or(operands), row) == or(evaluate_operands(operands, row)),
{
    reveal_with_fuel(evaluate, 2);
    reveal_with_fuel(evaluate_operands, 2);
}

/// An `AND` of conditions is true if all of them are, and otherwise false or NULL.
pub proof fn and_of_conditions(values: Seq<Value>)
    requires
        are_conditions(values),
    ensures
        is_condition(and(values)),
        is_true(and(values)) == (forall|i: int| 0 <= i < values.len() ==> is_true(#[trigger] values[i])),
{
    if is_true(and(values)) {
        assert forall|i: int| 0 <= i < values.len() implies is_true(#[trigger] values[i]) by {
            assert(values.contains(values[i]));
        }
    }
    if forall|i: int| 0 <= i < values.len() ==> is_true(#[trigger] values[i]) {
        if values.contains(Value::Boolean(false)) {
            let i = values.index_of(Value::Boolean(false));
            assert(is_true(values[i]));
        }
        if values.contains(Value::Null) {
            let i = values.index_of(Value::Null);
            assert(is_true(values[i]));
        }
    }
}

/// An `OR` of conditions is true if one of them is.
pub proof fn or_with_a_true_condition(values: Seq<Value>, i: int)
    requires
        are_conditions(values),
        0 <= i < values.len(),
        is_true(values[i]),
    ensures
        is_true(or(values)),
{
    assert(values.contains(values[i]));
}

/// An `OR` of conditions is true only if one of them is.
pub proof fn or_of_conditions(values: Seq<Value>)
    requires
        are_conditions(values),
    ensures
        is_condition(or(values)),
        is_true(or(values)) == (exists|i: int| 0 <= i < values.len() && is_true(#[trigger] values[i])),
{
    if is_true(or(values)) {
        let i = values.index_of(Value::Boolean(true));
        assert(is_true(values[i]));
    }
    if exists|i: int| 0 <= i < values.len() && is_true(#[trigger] values[i]) {
        let i = choose|i: int| 0 <= i < values.len() && is_true(#[trigger] values[i]);
        assert(values.contains(values[i]));
    }
}

/// Whether `value` is above `floor`, as the plan compares them.
pub open spec fn exceeds_value(value: Value, floor: Value) -> bool {
    compare(value, CompareType::Greater, floor) == Value::Boolean(true)
}

/// A list of conditions passes if each one is true.
pub proof fn passes_each(conditions: Seq<Expression>, row: Row)
    ensures
        passes_all(conditions, row) == (forall|i: int|
            0 <= i < conditions.len() ==> is_true(#[trigger] evaluate(conditions[i], row))),
{
}

} // verus!
