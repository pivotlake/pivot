use std::sync::Arc;

use arrow_array::{ArrayRef, Decimal128Array, Int32Array, UInt64Array};
use rstest::rstest;
use serde_json::json;

use crate::common::*;
use planner::types::Type;

fn int_col(values: Vec<i32>) -> ArrayRef {
    Arc::new(Int32Array::from(values))
}

fn ubigint_col(values: Vec<u64>) -> ArrayRef {
    Arc::new(UInt64Array::from(values))
}

fn decimal_col(values: Vec<i128>, precision: u8) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(precision, 0)
            .unwrap(),
    )
}

#[rstest]
fn filter_outside_column_bounds_plans_no_scan(mut testing_planner: TestingPlanner) {
    testing_planner.add_table_reporting_bounds("near", &[("a", Type::Int32, int_col(vec![1, 2]))]);
    let sql = "SELECT a FROM near WHERE a > 100";

    let plan = run(&mut testing_planner, &format!("EXPLAIN {sql}"));
    let rows = run(&mut testing_planner, sql);

    assert_eq!(plan, vec![json!({"QUERY PLAN": "EmptyResult"})]);
    assert!(rows.is_empty());
}

#[rstest]
fn count_over_filter_outside_column_bounds_is_zero(mut testing_planner: TestingPlanner) {
    testing_planner.add_table_reporting_bounds("near", &[("a", Type::Int32, int_col(vec![1, 2]))]);

    let rows = run(
        &mut testing_planner,
        "SELECT count(*) AS matching FROM near WHERE a > 100",
    );

    assert_eq!(rows, vec![json!({"matching": 0})]);
}

#[rstest]
fn left_join_on_disjoint_bounds_keeps_every_left_row(mut testing_planner: TestingPlanner) {
    testing_planner.add_table_reporting_bounds("near", &[("a", Type::Int32, int_col(vec![1, 2]))]);
    testing_planner
        .add_table_reporting_bounds("far", &[("x", Type::Int32, int_col(vec![1000, 1001]))]);

    let rows = run(
        &mut testing_planner,
        "SELECT a, x FROM near LEFT JOIN far ON a = x ORDER BY a",
    );

    assert_eq!(rows, vec![json!({"a": 1}), json!({"a": 2})]);
}

#[rstest]
#[case::ubigint(Type::UInt64, ubigint_col(vec![1 << 63, u64::MAX]), "18446744073709551615")]
#[case::wide_decimal(
    Type::Decimal { precision: 30, scale: 0 },
    decimal_col(vec![10i128.pow(20), 10i128.pow(25)], 30),
    "10000000000000000000000000"
)]
#[case::hugeint(
    Type::Int128,
    decimal_col(vec![10i128.pow(20), 10i128.pow(30)], 38),
    "1000000000000000000000000000000"
)]
fn filter_outside_bounds_beyond_bigint_plans_no_scan(
    mut testing_planner: TestingPlanner,
    #[case] column_type: Type,
    #[case] values: ArrayRef,
    #[case] largest_value: &str,
) {
    testing_planner.add_table_reporting_bounds("wide", &[("v", column_type, values)]);

    let below_plan = run(
        &mut testing_planner,
        "EXPLAIN SELECT v FROM wide WHERE v < 100",
    );
    let count_at_largest = run(
        &mut testing_planner,
        &format!("SELECT count(*) AS matching FROM wide WHERE v >= {largest_value}"),
    );

    assert_eq!(below_plan, vec![json!({"QUERY PLAN": "EmptyResult"})]);
    assert_eq!(count_at_largest, vec![json!({"matching": 1})]);
}
