//! The expressions of a plan, in a form that can be evaluated on the rows of a batch. Each of
//! them stands for an `Expression` of the definition, which is its view. The functions that
//! create them say what that view is, so that a plan can be written down again piece by piece.
//!
//! The kit has columns, constants, comparisons, `NOT`, `IS NULL`, arithmetic, casts and
//! rounding. `kit_scalar` says for which values it calculates them.

use super::kit_scalar::{
    ExecNumberType, calculate_values, cast_value, compare_values, negate_condition, round_value,
};
use super::kit_value::{ExecValue, ReadColumn, hold_rows};
use dispatch::UnaryError;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::value::Row;
use vstd::prelude::*;

verus! {

pub enum ExecExpression {
    Column(usize),
    Constant(ExecValue),
    Compare { left: Box<ExecExpression>, compare_type: CompareType, right: Box<ExecExpression> },
    Not(Box<ExecExpression>),
    IsNull(Box<ExecExpression>),
    Arithmetic {
        left: Box<ExecExpression>,
        operator: ArithmeticOperator,
        right: Box<ExecExpression>,
        result: ExecNumberType,
    },
    Cast { input: Box<ExecExpression>, target: ExecNumberType },
    Round { input: Box<ExecExpression>, places: i32, result: ExecNumberType },
}

impl View for ExecExpression {
    type V = Expression;

    /// The expression of a plan that this one stands for.
    open spec fn view(&self) -> Expression
        decreases self,
    {
        match self {
            ExecExpression::Column(column) => Expression::Column(*column as int),
            ExecExpression::Constant(value) => Expression::Constant(value@),
            ExecExpression::Compare { left, compare_type, right } => Expression::Compare {
                left: Box::new((**left).view()),
                compare_type: *compare_type,
                right: Box::new((**right).view()),
            },
            ExecExpression::Not(condition) => Expression::Not(Box::new((**condition).view())),
            ExecExpression::IsNull(input) => Expression::IsNull(Box::new((**input).view())),
            ExecExpression::Arithmetic { left, operator, right, result } => Expression::Arithmetic {
                left: Box::new((**left).view()),
                operator: *operator,
                right: Box::new((**right).view()),
                result: result@,
            },
            ExecExpression::Cast { input, target } => Expression::Cast {
                input: Box::new((**input).view()),
                target: target@,
            },
            ExecExpression::Round { input, places, result } => Expression::Round {
                input: Box::new((**input).view()),
                places: *places as int,
                result: result@,
            },
        }
    }
}

/// The expressions of a plan that `expressions` stand for.
pub open spec fn expression_views(expressions: Seq<ExecExpression>) -> Seq<Expression> {
    expressions.map_values(|expression: ExecExpression| expression@)
}

/// The value of a column of the row.
pub fn column(index: usize) -> (expression: ExecExpression)
    ensures
        expression@ == Expression::Column(index as int),
{
    ExecExpression::Column(index)
}

pub fn constant(value: ExecValue) -> (expression: ExecExpression)
    ensures
        expression@ == Expression::Constant(value@),
{
    ExecExpression::Constant(value)
}

pub fn compare(left: ExecExpression, compare_type: CompareType, right: ExecExpression) -> (expression:
    ExecExpression)
    ensures
        expression@ == (Expression::Compare {
            left: Box::new(left@),
            compare_type,
            right: Box::new(right@),
        }),
{
    ExecExpression::Compare { left: Box::new(left), compare_type, right: Box::new(right) }
}

pub fn not(condition: ExecExpression) -> (expression: ExecExpression)
    ensures
        expression@ == Expression::Not(Box::new(condition@)),
{
    ExecExpression::Not(Box::new(condition))
}

pub fn is_null(input: ExecExpression) -> (expression: ExecExpression)
    ensures
        expression@ == Expression::IsNull(Box::new(input@)),
{
    ExecExpression::IsNull(Box::new(input))
}

pub fn arithmetic(
    left: ExecExpression,
    operator: ArithmeticOperator,
    right: ExecExpression,
    result: ExecNumberType,
) -> (expression: ExecExpression)
    ensures
        expression@ == (Expression::Arithmetic {
            left: Box::new(left@),
            operator,
            right: Box::new(right@),
            result: result@,
        }),
{
    ExecExpression::Arithmetic { left: Box::new(left), operator, right: Box::new(right), result }
}

pub fn cast(input: ExecExpression, target: ExecNumberType) -> (expression: ExecExpression)
    ensures
        expression@ == (Expression::Cast { input: Box::new(input@), target: target@ }),
{
    ExecExpression::Cast { input: Box::new(input), target }
}

pub fn round(input: ExecExpression, places: i32, result: ExecNumberType) -> (expression:
    ExecExpression)
    ensures
        expression@ == (Expression::Round {
            input: Box::new(input@),
            places: places as int,
            result: result@,
        }),
{
    ExecExpression::Round { input: Box::new(input), places, result }
}

impl ExecExpression {
    /// The value of the expression on row `row` of the batch whose columns are `columns`. Fails
    /// where the query fails, and where the kit cannot calculate the value.
    pub fn evaluate<'a>(
        &self,
        columns: &'a Vec<ReadColumn<'a>>,
        row: u32,
        Ghost(rows): Ghost<Seq<Row>>,
    ) -> (result: Result<ExecValue, UnaryError>)
        requires
            hold_rows(columns@, rows),
            row < rows.len(),
        ensures
            result matches Ok(value) ==> value@ == evaluate(self@, rows[row as int]),
        decreases self,
    {
        match self {
            ExecExpression::Column(column) => {
                if *column >= columns.len() {
                    return Err(create_error("a row does not have the column of an expression"));
                }
                assert(columns@[*column as int].holds(rows, *column as int));
                columns[*column].read(row)
            },
            ExecExpression::Constant(value) => Ok(*value),
            ExecExpression::Compare { left, compare_type, right } => {
                let left = left.evaluate(columns, row, Ghost(rows))?;
                let right = right.evaluate(columns, row, Ghost(rows))?;
                compare_values(left, *compare_type, right)
            },
            ExecExpression::Not(condition) => {
                let condition = condition.evaluate(columns, row, Ghost(rows))?;
                negate_condition(condition)
            },
            ExecExpression::IsNull(input) => {
                let input = input.evaluate(columns, row, Ghost(rows))?;
                Ok(ExecValue::Boolean(input.is_null()))
            },
            ExecExpression::Arithmetic { left, operator, right, result } => {
                let left = left.evaluate(columns, row, Ghost(rows))?;
                let right = right.evaluate(columns, row, Ghost(rows))?;
                calculate_values(left, operator, right, *result)
            },
            ExecExpression::Cast { input, target } => {
                let input = input.evaluate(columns, row, Ghost(rows))?;
                cast_value(input, *target)
            },
            ExecExpression::Round { input, places, result } => {
                let input = input.evaluate(columns, row, Ghost(rows))?;
                round_value(input, *places, *result)
            },
        }
    }
}

} // verus!
