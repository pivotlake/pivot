//! The expressions of a plan, in a form that can be evaluated on the rows of a batch. Each of
//! them stands for an `Expression` of the definition, which is its view. The functions that
//! create them say what that view is, so that a plan can be written down again piece by piece.
//!
//! The kit has columns, constants, comparisons, `AND`, `OR`, `NOT`, `IS NULL`, `CASE`,
//! `COALESCE`, the check that fails a query, arithmetic, casts and rounding. `kit_scalar` says
//! for which values it calculates them. A plan has no `IN` and no `BETWEEN`: it has an `OR` of
//! comparisons and an `AND` of two.

use super::kit_scalar::{
    ExecNumberType, calculate_values, cast_value, compare_values, negate_condition, round_value,
};
use super::kit_value::{ExecValue, ReadColumn, hold_rows, open_column};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use planner::types::Type;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::expression::{
    CompareType, Expression, are_conditions, choose_case, evaluate, evaluate_operands, find_value,
};
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::value::{Row, Value};
use vstd::prelude::*;

verus! {

pub enum ExecExpression {
    Column(usize),
    /// A constant that is no text.
    Constant(ExecValue<'static>),
    /// A constant text, as its bytes.
    Text(Vec<u8>),
    And(Vec<ExecExpression>),
    Or(Vec<ExecExpression>),
    Case { conditions: Vec<ExecExpression>, results: Vec<ExecExpression>, otherwise: Box<ExecExpression> },
    Coalesce(Vec<ExecExpression>),
    FailIf { check: Box<ExecExpression>, value: Box<ExecExpression> },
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

/// The expression of a plan that `expression` stands for.
pub open spec fn view_of(expression: ExecExpression) -> Expression
    decreases expression, 0nat,
{
    match expression {
        ExecExpression::Column(column) => Expression::Column(column as int),
        ExecExpression::Constant(value) => Expression::Constant(value@),
        ExecExpression::Text(bytes) => Expression::Constant(Value::Text(bytes@)),
        ExecExpression::And(conditions) => Expression::And(views_from(conditions, 0)),
        ExecExpression::Or(conditions) => Expression::Or(views_from(conditions, 0)),
        ExecExpression::Case { conditions, results, otherwise } => Expression::Case {
            conditions: views_from(conditions, 0),
            results: views_from(results, 0),
            otherwise: Box::new(view_of(*otherwise)),
        },
        ExecExpression::Coalesce(values) => Expression::Coalesce(views_from(values, 0)),
        ExecExpression::FailIf { check, value } => Expression::FailIf {
            check: Box::new(view_of(*check)),
            value: Box::new(view_of(*value)),
        },
        ExecExpression::Compare { left, compare_type, right } => Expression::Compare {
            left: Box::new(view_of(*left)),
            compare_type,
            right: Box::new(view_of(*right)),
        },
        ExecExpression::Not(condition) => Expression::Not(Box::new(view_of(*condition))),
        ExecExpression::IsNull(input) => Expression::IsNull(Box::new(view_of(*input))),
        ExecExpression::Arithmetic { left, operator, right, result } => Expression::Arithmetic {
            left: Box::new(view_of(*left)),
            operator,
            right: Box::new(view_of(*right)),
            result: result@,
        },
        ExecExpression::Cast { input, target } => Expression::Cast {
            input: Box::new(view_of(*input)),
            target: target@,
        },
        ExecExpression::Round { input, places, result } => Expression::Round {
            input: Box::new(view_of(*input)),
            places: places as int,
            result: result@,
        },
    }
}

/// The expressions of a plan that `operands` stand for, from the one at `start` on.
pub open spec fn views_from(operands: Vec<ExecExpression>, start: int) -> Seq<Expression>
    decreases operands, operands@.len() - start,
{
    if 0 <= start < operands@.len() {
        seq![view_of(operands@[start])] + views_from(operands, start + 1)
    } else {
        Seq::empty()
    }
}

impl View for ExecExpression {
    type V = Expression;

    /// The expression of a plan that this one stands for.
    open spec fn view(&self) -> Expression {
        view_of(*self)
    }
}

/// The expressions of a plan that `expressions` stand for.
pub open spec fn expression_views(expressions: Seq<ExecExpression>) -> Seq<Expression> {
    expressions.map_values(|expression: ExecExpression| expression@)
}

/// The views of a list of operands are the views of each.
pub proof fn views_are_of_each(operands: Vec<ExecExpression>, start: int)
    requires
        0 <= start <= operands@.len(),
    ensures
        views_from(operands, start) == expression_views(operands@).skip(start),
        start == 0 ==> views_from(operands, start) == expression_views(operands@),
    decreases operands@.len() - start,
{
    let all = expression_views(operands@);
    if start < operands@.len() {
        views_are_of_each(operands, start + 1);
        assert(seq![operands@[start]@] + all.skip(start + 1) =~= all.skip(start));
    } else {
        assert(all.skip(start) =~= Seq::empty());
    }
    assert(all.skip(0) =~= all);
}

/// The value of a column of the row.
pub fn column(index: usize) -> (expression: ExecExpression)
    ensures
        expression@ == Expression::Column(index as int),
{
    ExecExpression::Column(index)
}

pub fn constant(value: ExecValue<'static>) -> (expression: ExecExpression)
    ensures
        expression@ == Expression::Constant(value@),
{
    ExecExpression::Constant(value)
}

/// A constant text with these bytes.
pub fn text(bytes: Vec<u8>) -> (expression: ExecExpression)
    ensures
        expression@ == Expression::Constant(Value::Text(bytes@)),
{
    ExecExpression::Text(bytes)
}

/// A copy of the bytes of a text, for an expression to keep.
fn copy_bytes(bytes: &[u8]) -> (copy: Vec<u8>)
    ensures
        copy@ == bytes@,
{
    let mut copy: Vec<u8> = Vec::with_capacity(bytes.len());
    for i in 0..bytes.len()
        invariant
            copy.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] copy[j] == bytes[j],
    {
        copy.push(bytes[i]);
    }
    assert(copy@ =~= bytes@);
    copy
}

/// A constant of the query, like an argument of the function: the value that the batch
/// `constants` has in `column`, whose type is `column_type`. Fails for a type that the kit does
/// not read.
pub fn read_constant(constants: &RecordBatch, column: usize, column_type: &Type) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == *column_type,
    ensures
        result matches Ok(expression) ==> expression@ == Expression::Constant(
            constants.rows()[0][column as int],
        ),
{
    let values = open_column(constants, column, column_type)?;
    let value = values.read(0)?;
    assert(values.value_at(0) == constants.rows()[0][column as int]);
    Ok(
        match value {
            ExecValue::Null => constant(ExecValue::Null),
            ExecValue::Boolean(value) => constant(ExecValue::Boolean(value)),
            ExecValue::Integer(value) => constant(ExecValue::Integer(value)),
            ExecValue::Date(days) => constant(ExecValue::Date(days)),
            ExecValue::Decimal { digits, scale } => constant(ExecValue::Decimal { digits, scale }),
            ExecValue::Float(value) => constant(ExecValue::Float(value)),
            ExecValue::Text(bytes) => text(copy_bytes(bytes)),
        },
    )
}

/// Whether all of `conditions` are true.
pub fn and(conditions: Vec<ExecExpression>) -> (expression: ExecExpression)
    ensures
        expression@ == Expression::And(expression_views(conditions@)),
{
    proof {
        views_are_of_each(conditions, 0);
    }
    ExecExpression::And(conditions)
}

/// Whether one of `conditions` is true.
pub fn or(conditions: Vec<ExecExpression>) -> (expression: ExecExpression)
    ensures
        expression@ == Expression::Or(expression_views(conditions@)),
{
    proof {
        views_are_of_each(conditions, 0);
    }
    ExecExpression::Or(conditions)
}

/// The first of `results` whose condition is true, or else `otherwise`.
pub fn case(
    conditions: Vec<ExecExpression>,
    results: Vec<ExecExpression>,
    otherwise: ExecExpression,
) -> (expression: ExecExpression)
    ensures
        expression@ == (Expression::Case {
            conditions: expression_views(conditions@),
            results: expression_views(results@),
            otherwise: Box::new(otherwise@),
        }),
{
    proof {
        views_are_of_each(conditions, 0);
        views_are_of_each(results, 0);
    }
    ExecExpression::Case { conditions, results, otherwise: Box::new(otherwise) }
}

/// The first of `values` that is not NULL.
pub fn coalesce(values: Vec<ExecExpression>) -> (expression: ExecExpression)
    ensures
        expression@ == Expression::Coalesce(expression_views(values@)),
{
    proof {
        views_are_of_each(values, 0);
    }
    ExecExpression::Coalesce(values)
}

/// `value`, but the query fails if `check` is true.
pub fn fail_if(check: ExecExpression, value: ExecExpression) -> (expression: ExecExpression)
    ensures
        expression@ == (Expression::FailIf { check: Box::new(check@), value: Box::new(value@) }),
{
    ExecExpression::FailIf { check: Box::new(check), value: Box::new(value) }
}

/// A `CASE` whose first conditions are not true is the rest of it.
proof fn later_case_is_chosen(
    conditions: Seq<Value>,
    results: Seq<Value>,
    otherwise: Value,
    skipped: int,
)
    requires
        0 <= skipped <= conditions.len(),
        results.len() == conditions.len(),
        forall|i: int| 0 <= i < skipped ==> conditions[i] != Value::Boolean(true),
    ensures
        choose_case(conditions, results, otherwise) == choose_case(
            conditions.skip(skipped),
            results.skip(skipped),
            otherwise,
        ),
    decreases skipped,
{
    if skipped == 0 {
        assert(conditions.skip(0) =~= conditions);
        assert(results.skip(0) =~= results);
    } else {
        later_case_is_chosen(conditions, results, otherwise, skipped - 1);
        let (rest, rest_of_results) = (conditions.skip(skipped - 1), results.skip(skipped - 1));
        assert(rest[0] == conditions[skipped - 1]);
        assert(rest.drop_first() =~= conditions.skip(skipped));
        assert(rest_of_results.drop_first() =~= results.skip(skipped));
    }
}

/// A `COALESCE` whose first values are NULL is the rest of it.
proof fn later_value_is_found(values: Seq<Value>, skipped: int)
    requires
        0 <= skipped <= values.len(),
        forall|i: int| 0 <= i < skipped ==> values[i] == Value::Null,
    ensures
        find_value(values) == find_value(values.skip(skipped)),
    decreases skipped,
{
    if skipped == 0 {
        assert(values.skip(0) =~= values);
    } else {
        later_value_is_found(values, skipped - 1);
        let rest = values.skip(skipped - 1);
        assert(rest[0] == values[skipped - 1]);
        assert(rest.drop_first() =~= values.skip(skipped));
    }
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
        &'a self,
        columns: &'a Vec<ReadColumn<'a>>,
        row: u32,
        Ghost(rows): Ghost<Seq<Row>>,
    ) -> (result: Result<ExecValue<'a>, UnaryError>)
        requires
            hold_rows(columns@, rows),
            row < rows.len(),
        ensures
            result matches Ok(value) ==> value@ == evaluate(self@, rows[row as int]),
        decreases self, 1nat,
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
            ExecExpression::Text(bytes) => Ok(ExecValue::Text(bytes.as_slice())),
            ExecExpression::And(conditions) => {
                proof {
                    views_are_of_each(*conditions, 0);
                }
                evaluate_and(conditions, columns, row, Ghost(rows))
            },
            ExecExpression::Or(conditions) => {
                proof {
                    views_are_of_each(*conditions, 0);
                }
                evaluate_or(conditions, columns, row, Ghost(rows))
            },
            ExecExpression::Case { conditions, results, otherwise } => {
                proof {
                    views_are_of_each(*conditions, 0);
                    views_are_of_each(*results, 0);
                }
                match self.evaluate_case(columns, row, Ghost(rows))? {
                    Some(value) => Ok(value),
                    None => otherwise.evaluate(columns, row, Ghost(rows)),
                }
            },
            ExecExpression::Coalesce(operands) => {
                proof {
                    views_are_of_each(*operands, 0);
                }
                evaluate_coalesce(operands, columns, row, Ghost(rows))
            },
            ExecExpression::FailIf { check, value } => {
                let check = check.evaluate(columns, row, Ghost(rows))?;
                if check.is_true() {
                    return Err(create_error("a check of the query failed"));
                }
                value.evaluate(columns, row, Ghost(rows))
            },
            ExecExpression::Compare { left, compare_type, right } => {
                let left = left.evaluate_operand(columns, row, Ghost(rows))?;
                let right = right.evaluate_operand(columns, row, Ghost(rows))?;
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
                let left = left.evaluate_operand(columns, row, Ghost(rows))?;
                let right = right.evaluate_operand(columns, row, Ghost(rows))?;
                calculate_values(left, operator, right, *result)
            },
            ExecExpression::Cast { input, target } => {
                let input = input.evaluate_operand(columns, row, Ghost(rows))?;
                cast_value(input, *target)
            },
            ExecExpression::Round { input, places, result } => {
                let input = input.evaluate(columns, row, Ghost(rows))?;
                round_value(input, *places, *result)
            },
        }
    }

    /// The value of an operand of a comparison or a cast: what `evaluate` returns, but a column
    /// or a constant is read here, without another call.
    #[inline]
    fn evaluate_operand<'a>(
        &'a self,
        columns: &'a Vec<ReadColumn<'a>>,
        row: u32,
        Ghost(rows): Ghost<Seq<Row>>,
    ) -> (result: Result<ExecValue<'a>, UnaryError>)
        requires
            hold_rows(columns@, rows),
            row < rows.len(),
        ensures
            result matches Ok(value) ==> value@ == evaluate(self@, rows[row as int]),
        decreases self, 2nat,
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
            ExecExpression::Text(bytes) => Ok(ExecValue::Text(bytes.as_slice())),
            _ => self.evaluate(columns, row, Ghost(rows)),
        }
    }

    /// For a `CASE`: the first of its results whose condition is true on a row, or `None` if no
    /// condition is. Then it has the value of what comes after `ELSE`.
    fn evaluate_case<'a>(
        &'a self,
        columns: &'a Vec<ReadColumn<'a>>,
        row: u32,
        Ghost(rows): Ghost<Seq<Row>>,
    ) -> (result: Result<Option<ExecValue<'a>>, UnaryError>)
        requires
            self is Case,
            hold_rows(columns@, rows),
            row < rows.len(),
        ensures
            result matches Ok(chosen) ==> forall|otherwise: Value| #[trigger]
                choose_case(
                    evaluate_operands(
                        expression_views(self->Case_conditions@),
                        rows[row as int],
                    ),
                    evaluate_operands(expression_views(self->Case_results@), rows[row as int]),
                    otherwise,
                ) == match chosen {
                    Some(value) => value@,
                    None => otherwise,
                },
        decreases self, 0nat,
    {
        let (conditions, results) = match self {
            ExecExpression::Case { conditions, results, .. } => (conditions, results),
            _ => {
                return Err(create_error("this is no CASE"));
            },
        };
        if results.len() != conditions.len() {
            return Err(create_error("a CASE has not one result for each condition"));
        }
        let ghost case_values = evaluate_operands(
            expression_views(conditions@),
            rows[row as int],
        );
        let ghost result_values = evaluate_operands(expression_views(results@), rows[row as int]);
        for i in 0..conditions.len()
            invariant
                hold_rows(columns@, rows),
                row < rows.len(),
                self matches ExecExpression::Case { conditions: own, results: own_results, .. }
                    && own == conditions && own_results == results,
                results.len() == conditions.len(),
                case_values == evaluate_operands(expression_views(conditions@), rows[row as int]),
                result_values == evaluate_operands(expression_views(results@), rows[row as int]),
                forall|j: int| 0 <= j < i ==> case_values[j] != Value::Boolean(true),
        {
            let condition = conditions[i].evaluate(columns, row, Ghost(rows))?;
            assert(condition@ == case_values[i as int]);
            if condition.is_true() {
                let result = results[i].evaluate(columns, row, Ghost(rows))?;
                proof {
                    assert(result@ == result_values[i as int]);
                    assert forall|otherwise: Value| #[trigger]
                        choose_case(case_values, result_values, otherwise) == result@ by {
                        later_case_is_chosen(case_values, result_values, otherwise, i as int);
                        assert(case_values.skip(i as int)[0] == case_values[i as int]);
                        assert(result_values.skip(i as int)[0] == result_values[i as int]);
                    }
                }
                return Ok(Some(result));
            }
        }
        proof {
            assert forall|otherwise: Value| #[trigger]
                choose_case(case_values, result_values, otherwise) == otherwise by {
                later_case_is_chosen(
                    case_values,
                    result_values,
                    otherwise,
                    conditions.len() as int,
                );
            }
        }
        Ok(None)
    }
}

/// Whether all of `conditions` are true on a row: `AND`.
fn evaluate_and<'a>(
    conditions: &'a Vec<ExecExpression>,
    columns: &'a Vec<ReadColumn<'a>>,
    row: u32,
    Ghost(rows): Ghost<Seq<Row>>,
) -> (result: Result<ExecValue<'a>, UnaryError>)
    requires
        hold_rows(columns@, rows),
        row < rows.len(),
    ensures
        result matches Ok(value) ==> value@ == sql_semantics::sql::expression::and(
            evaluate_operands(expression_views(conditions@), rows[row as int]),
        ),
    decreases conditions,
{
    let ghost values = evaluate_operands(expression_views(conditions@), rows[row as int]);
    let ghost mut false_at: Option<int> = None;
    let ghost mut null_at: Option<int> = None;
    let mut is_false = false;
    let mut is_null = false;
    for i in 0..conditions.len()
        invariant
            hold_rows(columns@, rows),
            row < rows.len(),
            values == evaluate_operands(expression_views(conditions@), rows[row as int]),
            forall|j: int| 0 <= j < i ==> (#[trigger] values[j]) is Boolean || values[j] == Value::Null,
            is_false == (false_at is Some),
            false_at matches Some(j) ==> 0 <= j < i && values[j] == Value::Boolean(false),
            false_at is None ==> forall|j: int|
                0 <= j < i ==> #[trigger] values[j] != Value::Boolean(false),
            is_null == (null_at is Some),
            null_at matches Some(j) ==> 0 <= j < i && values[j] == Value::Null,
            null_at is None ==> forall|j: int| 0 <= j < i ==> #[trigger] values[j] != Value::Null,
    {
        let value = conditions[i].evaluate(columns, row, Ghost(rows))?;
        assert(value@ == values[i as int]);
        match value {
            ExecValue::Null => {
                is_null = true;
                proof {
                    null_at = Some(i as int);
                }
            },
            ExecValue::Boolean(holds) => {
                if !holds {
                    is_false = true;
                    proof {
                        false_at = Some(i as int);
                    }
                }
            },
            _ => {
                return Err(create_error("a condition is not a boolean"));
            },
        }
    }
    proof {
        assert(are_conditions(values));
        if let Some(j) = false_at {
            assert(values[j] == Value::Boolean(false));
        }
        if let Some(j) = null_at {
            assert(values[j] == Value::Null);
        }
    }
    if is_false {
        Ok(ExecValue::Boolean(false))
    } else if is_null {
        Ok(ExecValue::Null)
    } else {
        Ok(ExecValue::Boolean(true))
    }
}

/// Whether one of `conditions` is true on a row: `OR`.
fn evaluate_or<'a>(
    conditions: &'a Vec<ExecExpression>,
    columns: &'a Vec<ReadColumn<'a>>,
    row: u32,
    Ghost(rows): Ghost<Seq<Row>>,
) -> (result: Result<ExecValue<'a>, UnaryError>)
    requires
        hold_rows(columns@, rows),
        row < rows.len(),
    ensures
        result matches Ok(value) ==> value@ == sql_semantics::sql::expression::or(
            evaluate_operands(expression_views(conditions@), rows[row as int]),
        ),
    decreases conditions,
{
    let ghost values = evaluate_operands(expression_views(conditions@), rows[row as int]);
    let ghost mut true_at: Option<int> = None;
    let ghost mut null_at: Option<int> = None;
    let mut is_true = false;
    let mut is_null = false;
    for i in 0..conditions.len()
        invariant
            hold_rows(columns@, rows),
            row < rows.len(),
            values == evaluate_operands(expression_views(conditions@), rows[row as int]),
            forall|j: int| 0 <= j < i ==> (#[trigger] values[j]) is Boolean || values[j] == Value::Null,
            is_true == (true_at is Some),
            true_at matches Some(j) ==> 0 <= j < i && values[j] == Value::Boolean(true),
            true_at is None ==> forall|j: int|
                0 <= j < i ==> #[trigger] values[j] != Value::Boolean(true),
            is_null == (null_at is Some),
            null_at matches Some(j) ==> 0 <= j < i && values[j] == Value::Null,
            null_at is None ==> forall|j: int| 0 <= j < i ==> #[trigger] values[j] != Value::Null,
    {
        let value = conditions[i].evaluate(columns, row, Ghost(rows))?;
        assert(value@ == values[i as int]);
        match value {
            ExecValue::Null => {
                is_null = true;
                proof {
                    null_at = Some(i as int);
                }
            },
            ExecValue::Boolean(holds) => {
                if holds {
                    is_true = true;
                    proof {
                        true_at = Some(i as int);
                    }
                }
            },
            _ => {
                return Err(create_error("a condition is not a boolean"));
            },
        }
    }
    proof {
        assert(are_conditions(values));
        if let Some(j) = true_at {
            assert(values[j] == Value::Boolean(true));
        }
        if let Some(j) = null_at {
            assert(values[j] == Value::Null);
        }
    }
    if is_true {
        Ok(ExecValue::Boolean(true))
    } else if is_null {
        Ok(ExecValue::Null)
    } else {
        Ok(ExecValue::Boolean(false))
    }
}

/// The first of `operands` that is not NULL on a row: `COALESCE`.
fn evaluate_coalesce<'a>(
    operands: &'a Vec<ExecExpression>,
    columns: &'a Vec<ReadColumn<'a>>,
    row: u32,
    Ghost(rows): Ghost<Seq<Row>>,
) -> (result: Result<ExecValue<'a>, UnaryError>)
    requires
        hold_rows(columns@, rows),
        row < rows.len(),
    ensures
        result matches Ok(value) ==> value@ == find_value(
            evaluate_operands(expression_views(operands@), rows[row as int]),
        ),
    decreases operands,
{
    let ghost values = evaluate_operands(expression_views(operands@), rows[row as int]);
    for i in 0..operands.len()
        invariant
            hold_rows(columns@, rows),
            row < rows.len(),
            values == evaluate_operands(expression_views(operands@), rows[row as int]),
            forall|j: int| 0 <= j < i ==> values[j] == Value::Null,
    {
        let value = operands[i].evaluate(columns, row, Ghost(rows))?;
        assert(value@ == values[i as int]);
        if !value.is_null() {
            proof {
                later_value_is_found(values, i as int);
                assert(values.skip(i as int)[0] == values[i as int]);
            }
            return Ok(value);
        }
    }
    proof {
        later_value_is_found(values, operands.len() as int);
    }
    Ok(ExecValue::Null)
}

} // verus!
