//! [`Logarithm`] — SQL `log2(value)`.

use super::{Expression, Function};
use crate::compile::{self, ExprEvalFn, ExprFn, ExprResult};
use crate::types::Type;
use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{ArrayRef, Float64Array, RecordBatch, Scalar};
use std::fmt::{self, Display};
use std::sync::Arc;

/// The message a query fails with when it takes the logarithm of zero.
const LOGARITHM_OF_ZERO: &str = "cannot take logarithm of zero";

/// The message a query fails with when it takes the logarithm of a value
/// below zero.
const LOGARITHM_OF_A_NEGATIVE_NUMBER: &str = "cannot take logarithm of a negative number";

/// The base a [`Logarithm`] is taken in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogarithmBase {
    /// `log2(value)`.
    Two,
}

impl LogarithmBase {
    fn function_name(self) -> &'static str {
        match self {
            LogarithmBase::Two => "log2",
        }
    }

    /// Take the logarithm of `value`, which only a value above zero has.
    #[inline(always)]
    fn take_logarithm(self, value: f64) -> Result<f64, &'static str> {
        if value < 0.0 {
            return Err(LOGARITHM_OF_A_NEGATIVE_NUMBER);
        }
        if value == 0.0 {
            return Err(LOGARITHM_OF_ZERO);
        }
        Ok(match self {
            LogarithmBase::Two => value.log2(),
        })
    }
}

/// SQL `log2(value)` over a DOUBLE, which is what DuckDB casts every other
/// numeric argument to. The result is a DOUBLE, and the query fails on a
/// value that is zero or below it.
#[derive(Debug, Clone)]
pub struct Logarithm {
    pub base: LogarithmBase,
    pub input: Box<Expression>,
}

impl Display for Logarithm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.base.function_name(), self.input)
    }
}

impl Logarithm {
    pub fn compile(&self) -> Result<ExprFn, compile::Error> {
        let Type::Float64 = self.input.result_type()? else {
            return Err(compile::Error::UnsupportedExpression(Expression::Function(
                Function::Logarithm(self.clone()),
            )));
        };
        let base = self.base;
        let input_builder = self.input.compile()?;
        Ok(Box::new(move || {
            let mut input_expr = input_builder();
            Box::new(move |batch: &RecordBatch| {
                let input = input_expr(batch);
                let (values, is_scalar) = input.as_datum().get();
                let logarithms: Float64Array = values
                    .as_primitive::<Float64Type>()
                    .try_unary(|value| base.take_logarithm(value))
                    // The failure is data-dependent and a compiled expression
                    // has no error channel, so it panics and the dataflow
                    // fails the query with the message.
                    .unwrap_or_else(|message| panic!("{message}"));
                let logarithms = Arc::new(logarithms) as ArrayRef;
                // A constant input stays a constant, so whatever reads the
                // result still broadcasts it across the batch.
                if is_scalar {
                    ExprResult::Scalar(Scalar::new(logarithms))
                } else {
                    ExprResult::Array(logarithms)
                }
            }) as ExprEvalFn
        }))
    }
}

#[cfg(test)]
mod tests {
    use crate::test_support::*;
    use crate::types::Type;
    use arrow_array::{ArrayRef, Decimal64Array, Float32Array, Float64Array, Int32Array};
    use rstest::rstest;
    use std::sync::Arc;

    /// Register `numbers` with an `x` column of `column_type` holding `column`.
    fn add_numbers(testing_planner: &TestingPlanner, column_type: Type, column: ArrayRef) {
        testing_planner.add_table("numbers", &[("x", column_type, column)]);
    }

    #[rstest]
    fn takes_the_base_two_logarithm_of_a_double_column(mut testing_planner: TestingPlanner) {
        let column = Float64Array::from(vec![Some(8.0), Some(10.0), None, Some(0.5)]);
        add_numbers(&testing_planner, Type::Float64, Arc::new(column));

        let batches = run_batches(&mut testing_planner, "SELECT log2(x) FROM numbers");

        let expected = Float64Array::from(vec![Some(3.0), Some(10f64.log2()), None, Some(-1.0)]);
        assert_eq!(batches[0].column(0), &(Arc::new(expected) as ArrayRef));
    }

    #[rstest]
    fn takes_the_logarithm_of_an_integer_column(mut testing_planner: TestingPlanner) {
        let column = Int32Array::from(vec![Some(1024), None]);
        add_numbers(&testing_planner, Type::Int32, Arc::new(column));

        let batches = run_batches(&mut testing_planner, "SELECT log2(x) FROM numbers");

        let expected = Float64Array::from(vec![Some(10.0), None]);
        assert_eq!(batches[0].column(0), &(Arc::new(expected) as ArrayRef));
    }

    #[rstest]
    fn takes_the_logarithm_of_a_real_column(mut testing_planner: TestingPlanner) {
        add_numbers(
            &testing_planner,
            Type::Float32,
            Arc::new(Float32Array::from(vec![0.25f32])),
        );

        let batches = run_batches(&mut testing_planner, "SELECT log2(x) FROM numbers");

        let expected = Float64Array::from(vec![-2.0]);
        assert_eq!(batches[0].column(0), &(Arc::new(expected) as ArrayRef));
    }

    #[rstest]
    fn takes_the_logarithm_of_a_decimal_column(mut testing_planner: TestingPlanner) {
        let column = Decimal64Array::from(vec![1600i64])
            .with_precision_and_scale(15, 2)
            .unwrap();
        let column_type = Type::Decimal {
            precision: 15,
            scale: 2,
        };
        add_numbers(&testing_planner, column_type, Arc::new(column));

        let batches = run_batches(&mut testing_planner, "SELECT log2(x) FROM numbers");

        let expected = Float64Array::from(vec![4.0]);
        assert_eq!(batches[0].column(0), &(Arc::new(expected) as ArrayRef));
    }

    #[rstest]
    #[case::zero(0.0, "cannot take logarithm of zero")]
    #[case::negative(-4.0, "cannot take logarithm of a negative number")]
    fn fails_the_query_on_a_value_without_a_logarithm(
        mut testing_planner: TestingPlanner,
        #[case] value: f64,
        #[case] expected_message: &str,
    ) {
        add_numbers(
            &testing_planner,
            Type::Float64,
            Arc::new(Float64Array::from(vec![value])),
        );

        let error = run_expecting_error(&mut testing_planner, "SELECT log2(x) FROM numbers");

        assert!(error.contains(expected_message), "{error}");
    }

    #[rstest]
    fn takes_the_logarithm_of_a_column_like_a_constant(mut testing_planner: TestingPlanner) {
        add_numbers(
            &testing_planner,
            Type::Float64,
            Arc::new(Float64Array::from(vec![10.0])),
        );

        let batches = run_batches(
            &mut testing_planner,
            "SELECT log2(x), log2(CAST(10 AS DOUBLE)) FROM numbers",
        );

        assert_eq!(batches[0].column(0), batches[0].column(1));
    }
}
