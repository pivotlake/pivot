use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array};
use rstest::rstest;
use serde_json::json;

use crate::common::*;
use planner::types::Type;

fn int_col(values: Vec<i32>) -> ArrayRef {
    Arc::new(Int32Array::from(values))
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
