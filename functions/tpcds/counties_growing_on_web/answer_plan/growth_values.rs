//! What the expressions of the growth of a sum are on a row: the quotient of two sums, the growth
//! from one quarter to a later one, and the comparison of the growth of the two kinds of sale.

use super::conditions::{
    column_is_compared_with_constant, exceeds, is_true, operands_are_evaluated,
};
use super::county_tail::{growth, growth_of, grows_more, quotient, quotient_of, scaled_total};
use sql_semantics::sql::expression::{
    CompareType, Expression, choose_case, compare, evaluate, evaluate_operands,
};
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, cast};
use sql_semantics::sql::operator::passes_all;
use sql_semantics::sql::value::{Row, Value};
use vstd::prelude::*;

verus! {

/// A column as a float is the cast of its value.
pub proof fn column_is_cast(row: Row, column: int)
    ensures
        evaluate(
            Expression::Cast {
                input: Box::new(Expression::Column(column)),
                target: NumberType::Double,
            },
            row,
        ) == cast(row[column], NumberType::Double),
{
    reveal_with_fuel(evaluate, 2);
}

/// A column times `factor`, as a float, is the cast of the scaled value.
pub proof fn scaled_column_is_cast(row: Row, column: int, factor: Value)
    ensures
        evaluate(
            Expression::Cast {
                input: Box::new(
                    Expression::Arithmetic {
                        left: Box::new(Expression::Column(column)),
                        operator: ArithmeticOperator::Multiply,
                        right: Box::new(Expression::Constant(factor)),
                        result: NumberType::Decimal { precision: 38, scale: 6 },
                    },
                ),
                target: NumberType::Double,
            },
            row,
        ) == cast(scaled_total(row[column], factor), NumberType::Double),
{
    reveal_with_fuel(evaluate, 3);
}

/// The quotient of two columns is the quotient of their values.
pub proof fn quotient_is(row: Row, later_column: int, factor: Value, first_column: int)
    ensures
        evaluate(quotient(later_column, factor, first_column), row) == quotient_of(
            row[later_column],
            factor,
            row[first_column],
        ),
{
    scaled_column_is_cast(row, later_column, factor);
    column_is_cast(row, first_column);
}

/// A `CASE` with one condition gives its result if the condition is true, and otherwise the
/// other value.
pub proof fn one_case_is_chosen(condition: Value, result: Value, otherwise: Value)
    ensures
        choose_case(seq![condition], seq![result], otherwise) == if condition == Value::Boolean(
            true,
        ) {
            result
        } else {
            otherwise
        },
{
    reveal_with_fuel(choose_case, 2);
    assert(seq![condition].drop_first().len() == 0);
    assert(seq![condition][0] == condition);
    assert(seq![result][0] == result);
}

/// The growth between two columns is the growth between their values.
pub proof fn growth_is(row: Row, first_column: int, later_column: int, floor: Value, factor: Value)
    ensures
        evaluate(growth(first_column, later_column, floor, factor), row) == growth_of(
            row[later_column],
            row[first_column],
            floor,
            factor,
        ),
{
    let condition = exceeds(Expression::Column(first_column), Expression::Constant(floor));
    let result = quotient(later_column, factor, first_column);
    let otherwise = Expression::Constant(Value::Null);
    let conditions = evaluate_operands(seq![condition], row);
    let results = evaluate_operands(seq![result], row);
    operands_are_evaluated(seq![condition], row);
    operands_are_evaluated(seq![result], row);
    column_is_compared_with_constant(first_column, CompareType::Greater, floor, row);
    quotient_is(row, later_column, factor, first_column);
    assert(seq![condition][0] == condition);
    assert(seq![result][0] == result);
    assert(conditions =~= seq![compare(row[first_column], CompareType::Greater, floor)]);
    assert(results =~= seq![evaluate(result, row)]);
    assert(evaluate(otherwise, row) == Value::Null);
    one_case_is_chosen(conditions[0], results[0], Value::Null);
    assert(growth(first_column, later_column, floor, factor) == Expression::Case {
        conditions: seq![condition],
        results: seq![result],
        otherwise: Box::new(otherwise),
    });
    assert(evaluate(growth(first_column, later_column, floor, factor), row) == choose_case(
        conditions,
        results,
        evaluate(otherwise, row),
    ));
}

/// Comparing the growth of the two kinds of sale on a row compares the growth of the values in
/// their columns.
pub proof fn grows_more_is(
    row: Row,
    web_first: int,
    web_later: int,
    web_floor: Value,
    web_factor: Value,
    store_first: int,
    store_later: int,
    store_floor: Value,
    store_factor: Value,
)
    ensures
        evaluate(
            grows_more(
                web_first,
                web_later,
                web_floor,
                web_factor,
                store_first,
                store_later,
                store_floor,
                store_factor,
            ),
            row,
        ) == compare(
            growth_of(row[web_later], row[web_first], web_floor, web_factor),
            CompareType::Greater,
            growth_of(row[store_later], row[store_first], store_floor, store_factor),
        ),
{
    growth_is(row, web_first, web_later, web_floor, web_factor);
    growth_is(row, store_first, store_later, store_floor, store_factor);
}

/// A row passes a list of one condition if that condition is true on it.
pub proof fn passes_one_condition(condition: Expression, row: Row)
    ensures
        passes_all(seq![condition], row) == is_true(evaluate(condition, row)),
{
    assert(seq![condition][0] == condition);
}

} // verus!
