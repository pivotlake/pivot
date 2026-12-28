//! The `SELECT` of a function, which has a parameter for each argument.

use super::common::*;
use rstest::rstest;

#[rstest]
#[case(
    "SELECT a FROM example_table WHERE a = ? AND b = ?",
    "has 2 parameters"
)]
#[case("SELECT a FROM example_table", "has 0 parameters")]
#[case("SELECT a FROM example_table WHERE a = $a", "and not as $a")]
#[case("SELECT a FROM example_table WHERE a = $2", "parameter 2 has no type")]
#[case("DELETE FROM example_table WHERE a = ?", "only a SELECT")]
#[case(
    "SELECT a FROM example_table WHERE a = ? AND CAST(now() AS DATE) > '2020-01-01'",
    "cannot call now()"
)]
fn refuses_a_function_whose_sql_does_not_fit(
    mut testing_planner: TestingPlanner,
    #[case] sql: &str,
    #[case] reason: &str,
) {
    let error = testing_planner
        .plan_function(sql, &["INTEGER"])
        .unwrap_err();

    assert!(error.to_string().contains(reason), "{error}");
}
