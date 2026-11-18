//! An aggregate's output column carries its declared type, independent of the
//! accumulator's storage width: a `COUNT` co-located with a string extreme sits
//! in a wide (`i128`) cell yet stays `Int64`, and a narrow integer `SUM` widens
//! to `Decimal128`. DuckDB-inserted casts above these columns (a `HAVING`, an
//! arithmetic) then line up by type instead of crashing.

#[allow(dead_code)]
#[path = "common/mod.rs"]
mod common;

use std::sync::Arc;

use arrow_array::{Date32Array, Int32Array, Int64Array, TimestampMicrosecondArray};
use arrow_schema::{DataType, TimeUnit};
use common::*;
use rstest::rstest;

#[rstest]
fn grouped_count_beside_string_min_is_int64(mut testing_planner: TestingPlanner) {
    let results = testing_planner
        .plan("SELECT COUNT(*) AS n, MIN(name) AS mn FROM example_table GROUP BY a")
        .unwrap()
        .compile(
            testing_planner.dispatcher(),
            testing_planner.transaction().as_ref(),
        )
        .unwrap()
        .collect()
        .unwrap();

    let count = results[0]
        .schema()
        .fields()
        .iter()
        .find(|f| f.name() == "n")
        .unwrap()
        .data_type()
        .clone();
    assert_eq!(count, DataType::Int64);
}

#[rstest]
fn grouped_count_having_on_count_does_not_crash(mut testing_planner: TestingPlanner) {
    let results = testing_planner

        .plan("SELECT MIN(name) AS mn, COUNT(*) AS n FROM example_table GROUP BY a HAVING COUNT(*) > 0")
        .unwrap()
        .compile(testing_planner.dispatcher(), testing_planner.transaction().as_ref())
        .unwrap()
        .collect()
        .unwrap();

    let rows = batches_to_json(&results);
    assert_eq!(rows.len(), 5);
}

#[rstest]
fn global_sum_of_narrow_int_is_decimal128(mut testing_planner: TestingPlanner) {
    let results = testing_planner
        .plan("SELECT SUM(a) AS s FROM example_table")
        .unwrap()
        .compile(
            testing_planner.dispatcher(),
            testing_planner.transaction().as_ref(),
        )
        .unwrap()
        .collect()
        .unwrap();

    let sum = results[0].schema().field(0).data_type().clone();
    assert_eq!(sum, DataType::Decimal128(38, 0));
}

#[rstest]
fn min_of_int_cast_to_text_compares_lexicographically(mut testing_planner: TestingPlanner) {
    testing_planner.add_table(
        "nums",
        &[(
            "x",
            planner::types::Type::Int32,
            Arc::new(Int32Array::from(vec![2, 10])),
        )],
    );

    let results = testing_planner
        .plan("SELECT MIN(CAST(x AS VARCHAR)) AS mn FROM nums")
        .unwrap()
        .compile(
            testing_planner.dispatcher(),
            testing_planner.transaction().as_ref(),
        )
        .unwrap()
        .collect()
        .unwrap();

    // The cast makes MIN compare text, not integers: '10' < '2'. Folding the
    // raw int column instead would return 2 (and crash reading it as text).
    let rows = batches_to_json(&results);
    assert_eq!(rows[0]["mn"].as_str().unwrap(), "10");
}

#[rstest]
#[case(
    "SELECT SUM(customer_id) AS total, MIN(day) AS picked FROM daily_sales",
    DataType::Date32
)]
#[case(
    "SELECT SUM(customer_id) AS total, FIRST(day) AS picked FROM daily_sales",
    DataType::Date32
)]
#[case(
    "SELECT SUM(customer_id) AS total, MAX(day) AS picked FROM daily_sales GROUP BY customer_id",
    DataType::Date32
)]
#[case(
    "SELECT COUNT(DISTINCT customer_id) AS total, MIN(day) AS picked FROM daily_sales GROUP BY customer_id",
    DataType::Date32
)]
#[case(
    "SELECT SUM(customer_id) AS total, MAX(sold_at) AS picked FROM daily_sales",
    DataType::Timestamp(TimeUnit::Microsecond, None)
)]
#[case(
    "SELECT COUNT(*) AS total, MIN(sold_at) AS picked FROM daily_sales GROUP BY customer_id",
    DataType::Timestamp(TimeUnit::Microsecond, None)
)]
#[case(
    "SELECT COUNT(DISTINCT customer_id) AS total, MAX(sold_at) AS picked FROM daily_sales GROUP BY customer_id",
    DataType::Timestamp(TimeUnit::Microsecond, None)
)]
fn date_or_timestamp_aggregate_beside_another_aggregate_keeps_its_type(
    mut testing_planner: TestingPlanner,
    #[case] query: &str,
    #[case] picked_type: DataType,
) {
    testing_planner.add_table(
        "daily_sales",
        &[
            (
                "customer_id",
                planner::types::Type::Int64,
                Arc::new(Int64Array::from(vec![1, 1, 2])),
            ),
            (
                "day",
                planner::types::Type::Date,
                Arc::new(Date32Array::from(vec![19002, 19000, 19001])),
            ),
            (
                "sold_at",
                planner::types::Type::Timestamp,
                Arc::new(TimestampMicrosecondArray::from(vec![30, 10, 20])),
            ),
        ],
    );

    let results = testing_planner
        .plan(query)
        .unwrap()
        .compile(
            testing_planner.dispatcher(),
            testing_planner.transaction().as_ref(),
        )
        .unwrap()
        .collect()
        .unwrap();

    let schema = results[0].schema();
    let picked = schema.field_with_name("picked").unwrap();
    assert_eq!(picked.data_type(), &picked_type);
}
