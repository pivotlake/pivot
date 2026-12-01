//! [`Negate`] — unary minus (`-value`).

use super::Expression;
use crate::compile::{self, ExprEvalFn, ExprFn, ExprResult};
use crate::types::Type;
use arrow::compute::kernels::numeric::neg_wrapping;
use arrow_array::{RecordBatch, Scalar};
use std::fmt::{self, Display};

/// Unary minus (`-value`) over a signed integer, a float or a decimal. DuckDB
/// lowers it as a `BOUND_FUNCTION` named `-` with a single argument, and binds
/// the result to the argument's own type.
///
/// A negated literal never arrives here: DuckDB folds `-5` into a constant.
#[derive(Debug, Clone)]
pub struct Negate {
    pub input: Box<Expression>,
    pub return_type: Type,
}

impl Display for Negate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "(-{})", self.input)
    }
}

impl Negate {
    pub fn compile(&self) -> Result<ExprFn, compile::Error> {
        let input_builder = self.input.compile()?;
        Ok(Box::new(move || {
            let mut input_expr = input_builder();
            Box::new(move |batch: &RecordBatch| {
                let input = input_expr(batch);
                let (values, is_scalar) = input.as_datum().get();
                // The wrapping kernel matches binary arithmetic. The smallest
                // TINYINT to BIGINT value has no positive counterpart and
                // negates to itself; the smallest HUGEINT fails the query, as
                // subtracting it from zero does.
                let negated = neg_wrapping(values)
                    .unwrap_or_else(|error| panic!("negation kernel failed: {error}"));
                // A constant input stays a constant, so whatever reads the
                // result still broadcasts it across the batch.
                if is_scalar {
                    ExprResult::Scalar(Scalar::new(negated))
                } else {
                    ExprResult::Array(negated)
                }
            }) as ExprEvalFn
        }))
    }
}

#[cfg(test)]
mod tests {
    use crate::test_support::*;
    use crate::types::Type;
    use arrow_array::{
        ArrayRef, Decimal64Array, Decimal128Array, Float32Array, Float64Array, Int8Array,
        Int16Array, Int32Array, Int64Array, UInt32Array,
    };
    use rstest::rstest;
    use std::sync::Arc;

    /// Register `numbers` with an `x` column of `column_type` holding `column`.
    fn add_numbers(testing_planner: &TestingPlanner, column_type: Type, column: ArrayRef) {
        testing_planner.add_table("numbers", &[("x", column_type, column)]);
    }

    #[rstest]
    #[case::tinyint(
        Type::Int8,
        Arc::new(Int8Array::from(vec![Some(5), None, Some(-7)])),
        Arc::new(Int8Array::from(vec![Some(-5), None, Some(7)]))
    )]
    #[case::smallint(
        Type::Int16,
        Arc::new(Int16Array::from(vec![Some(5), None, Some(-7)])),
        Arc::new(Int16Array::from(vec![Some(-5), None, Some(7)]))
    )]
    #[case::integer(
        Type::Int32,
        Arc::new(Int32Array::from(vec![Some(5), None, Some(-7)])),
        Arc::new(Int32Array::from(vec![Some(-5), None, Some(7)]))
    )]
    #[case::bigint(
        Type::Int64,
        Arc::new(Int64Array::from(vec![Some(5), None, Some(-7)])),
        Arc::new(Int64Array::from(vec![Some(-5), None, Some(7)]))
    )]
    #[case::real(
        Type::Float32,
        Arc::new(Float32Array::from(vec![Some(2.5), None, Some(-0.5)])),
        Arc::new(Float32Array::from(vec![Some(-2.5), None, Some(0.5)]))
    )]
    #[case::double(
        Type::Float64,
        Arc::new(Float64Array::from(vec![Some(2.5), None, Some(-0.5)])),
        Arc::new(Float64Array::from(vec![Some(-2.5), None, Some(0.5)]))
    )]
    fn negates_a_column_keeping_its_type_and_nulls(
        mut testing_planner: TestingPlanner,
        #[case] column_type: Type,
        #[case] column: ArrayRef,
        #[case] expected: ArrayRef,
    ) {
        add_numbers(&testing_planner, column_type, column);

        let batches = run_batches(&mut testing_planner, "SELECT -x FROM numbers");

        assert_eq!(batches[0].column(0), &expected);
    }

    #[rstest]
    fn negates_a_decimal_column_keeping_its_precision_and_scale(
        mut testing_planner: TestingPlanner,
    ) {
        let column = Decimal64Array::from(vec![Some(1250i64), None, Some(-1)])
            .with_precision_and_scale(15, 2)
            .unwrap();
        let column_type = Type::Decimal {
            precision: 15,
            scale: 2,
        };
        add_numbers(&testing_planner, column_type, Arc::new(column));

        let batches = run_batches(&mut testing_planner, "SELECT -x FROM numbers");

        let expected = Decimal64Array::from(vec![Some(-1250i64), None, Some(1)])
            .with_precision_and_scale(15, 2)
            .unwrap();
        assert_eq!(batches[0].column(0), &(Arc::new(expected) as ArrayRef));
    }

    #[rstest]
    fn negates_a_wide_decimal_column(mut testing_planner: TestingPlanner) {
        let column = Decimal128Array::from(vec![12_345i128])
            .with_precision_and_scale(30, 3)
            .unwrap();
        let column_type = Type::Decimal {
            precision: 30,
            scale: 3,
        };
        add_numbers(&testing_planner, column_type, Arc::new(column));

        let batches = run_batches(&mut testing_planner, "SELECT -x FROM numbers");

        let expected = Decimal128Array::from(vec![-12_345i128])
            .with_precision_and_scale(30, 3)
            .unwrap();
        assert_eq!(batches[0].column(0), &(Arc::new(expected) as ArrayRef));
    }

    #[rstest]
    fn negates_the_hugeint_sum_of_an_integer_column(mut testing_planner: TestingPlanner) {
        let column = Int64Array::from(vec![i64::MAX, i64::MAX, 2]);
        add_numbers(&testing_planner, Type::Int64, Arc::new(column));

        let batches = run_batches(&mut testing_planner, "SELECT -sum(x) FROM numbers");

        let expected = Decimal128Array::from(vec![-(2 * i64::MAX as i128 + 2)])
            .with_precision_and_scale(38, 0)
            .unwrap();
        assert_eq!(batches[0].column(0), &(Arc::new(expected) as ArrayRef));
    }

    #[rstest]
    fn negates_inside_and_around_an_aggregate_like_subtracting_from_zero(
        mut testing_planner: TestingPlanner,
    ) {
        let column = Float64Array::from(vec![1.0, 2.0, 5.0]);
        add_numbers(&testing_planner, Type::Float64, Arc::new(column));

        let rows = run(
            &mut testing_planner,
            "SELECT round(-sum((x / 8) * log2(x / 8)) / log2(count(*)), 2) AS negated,
                    round((0 - sum((x / 8) * log2(x / 8))) / log2(count(*)), 2) AS subtracted,
                    sum(-x) AS sum_of_negated
             FROM numbers",
        );

        assert_eq!(rows[0]["negated"], 0.82);
        assert_eq!(rows[0]["negated"], rows[0]["subtracted"]);
        assert_eq!(rows[0]["sum_of_negated"], -8.0);
    }

    #[rstest]
    fn filters_groups_and_orders_by_a_negated_column(mut testing_planner: TestingPlanner) {
        let column = Int32Array::from(vec![1, 2, 2, 3, 4]);
        add_numbers(&testing_planner, Type::Int32, Arc::new(column));

        let rows = run(
            &mut testing_planner,
            "SELECT -x AS negated, count(*) AS row_count
             FROM numbers
             WHERE -x > -4
             GROUP BY -x
             ORDER BY -x",
        );

        let groups: Vec<(i64, i64)> = rows
            .iter()
            .map(|row| {
                (
                    row["negated"].as_i64().unwrap(),
                    row["row_count"].as_i64().unwrap(),
                )
            })
            .collect();
        assert_eq!(groups, vec![(-3, 1), (-2, 2), (-1, 1)]);
    }

    #[rstest]
    fn negating_twice_yields_the_original_value(mut testing_planner: TestingPlanner) {
        let column = Int32Array::from(vec![Some(5), None, Some(-7)]);
        add_numbers(&testing_planner, Type::Int32, Arc::new(column.clone()));

        let batches = run_batches(&mut testing_planner, "SELECT -(-x) FROM numbers");

        assert_eq!(batches[0].column(0), &(Arc::new(column) as ArrayRef));
    }

    #[rstest]
    fn negated_literals_stay_constants(mut testing_planner: TestingPlanner) {
        let rows = run(
            &mut testing_planner,
            "SELECT -5 AS whole, -2.5 AS fraction, -(-5) AS twice, a + -1 AS shifted
             FROM example_table
             WHERE a = 1",
        );

        assert_eq!(rows[0]["whole"], -5);
        assert_eq!(rows[0]["fraction"], -2.5);
        assert_eq!(rows[0]["twice"], 5);
        assert_eq!(rows[0]["shifted"], 0);
    }

    #[rstest]
    fn a_negated_interval_constant_still_shifts_a_timestamp(mut testing_planner: TestingPlanner) {
        let column = Int64Array::from(vec![86_400_000_000i64]);
        testing_planner.add_table("events", &[("ts", Type::Timestamp, Arc::new(column))]);

        let rows = run(
            &mut testing_planner,
            "SELECT ts + (-INTERVAL '1 hour') AS earlier FROM events",
        );

        assert_eq!(rows[0]["earlier"], "1970-01-01T23:00:00");
    }

    #[rstest]
    fn negating_the_smallest_hugeint_fails_the_query(mut testing_planner: TestingPlanner) {
        let column = Decimal128Array::from(vec![i128::MIN])
            .with_precision_and_scale(38, 0)
            .unwrap();
        add_numbers(&testing_planner, Type::Int128, Arc::new(column));

        let error = run_expecting_error(&mut testing_planner, "SELECT -x FROM numbers");

        assert!(error.contains("Arithmetic overflow"), "{error}");
    }

    #[rstest]
    fn negating_the_smallest_integer_wraps_like_subtracting_it_from_zero(
        mut testing_planner: TestingPlanner,
    ) {
        let column = Int32Array::from(vec![i32::MIN]);
        add_numbers(&testing_planner, Type::Int32, Arc::new(column));

        let batches = run_batches(&mut testing_planner, "SELECT -x, 0 - x FROM numbers");

        let expected = Arc::new(Int32Array::from(vec![i32::MIN])) as ArrayRef;
        assert_eq!(batches[0].column(0), &expected);
        assert_eq!(batches[0].column(1), &expected);
    }

    #[rstest]
    fn negating_a_float_flips_the_sign_of_zero_and_keeps_nan(mut testing_planner: TestingPlanner) {
        let column = Float64Array::from(vec![0.0, f64::NAN, f64::INFINITY]);
        add_numbers(&testing_planner, Type::Float64, Arc::new(column));

        let batches = run_batches(&mut testing_planner, "SELECT -x FROM numbers");

        let negated = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(negated.value(0) == 0.0 && negated.value(0).is_sign_negative());
        assert!(negated.value(1).is_nan());
        assert_eq!(negated.value(2), f64::NEG_INFINITY);
    }

    #[rstest]
    fn rejects_negating_an_unsigned_column(mut testing_planner: TestingPlanner) {
        let column = UInt32Array::from(vec![5u32]);
        add_numbers(&testing_planner, Type::UInt32, Arc::new(column));

        let error = testing_planner
            .plan("SELECT -x FROM numbers")
            .unwrap_err()
            .to_string();

        assert!(
            error.contains("Unsupported scalar function: - over UInt32"),
            "{error}"
        );
    }

    #[rstest]
    fn rejects_negating_an_interval(mut testing_planner: TestingPlanner) {
        let column = Int64Array::from(vec![0i64, 1_000_000]);
        testing_planner.add_table("events", &[("ts", Type::Timestamp, Arc::new(column))]);

        let error = testing_planner
            .plan("SELECT -(max(ts) - min(ts)) FROM events")
            .unwrap_err()
            .to_string();

        assert!(
            error.contains("Unsupported scalar function: - over Interval"),
            "{error}"
        );
    }
}
