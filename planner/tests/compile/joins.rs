//! End-to-end inner hash equi-join tests: SQL through DuckDB planning, the
//! pivot plan walk, and dispatch execution.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, StringViewArray};

use crate::common::*;
use planner::types::Type;
use rstest::rstest;

fn int64_col(values: Vec<i64>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}

fn str_col(values: Vec<&'static str>) -> ArrayRef {
    Arc::new(StringViewArray::from(values))
}

fn add_orders_and_items(planner: &TestingPlanner) {
    planner.add_table(
        "orders",
        &[
            ("o_key", Type::Int64, int64_col(vec![1, 2, 3])),
            (
                "o_status",
                Type::Utf8,
                str_col(vec!["open", "closed", "open"]),
            ),
        ],
    );
    planner.add_table(
        "items",
        &[
            ("i_order", Type::Int64, int64_col(vec![1, 1, 2, 9])),
            ("i_qty", Type::Int64, int64_col(vec![10, 20, 30, 40])),
        ],
    );
}

#[rstest]
fn inner_join_emits_matching_pairs(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT i_qty, o_status FROM items JOIN orders ON i_order = o_key",
    );
    rows.sort_by_key(|r| r["i_qty"].as_i64().unwrap());

    assert_eq!(
        rows,
        serde_json::json!([
            {"i_qty": 10, "o_status": "open"},
            {"i_qty": 20, "o_status": "open"},
            {"i_qty": 30, "o_status": "closed"},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

#[rstest]
fn join_key_is_selectable_from_both_sides(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT o_key, i_order FROM items JOIN orders ON i_order = o_key",
    );
    rows.sort_by_key(|r| r["o_key"].as_i64().unwrap());

    assert_eq!(
        rows,
        serde_json::json!([
            {"o_key": 1, "i_order": 1},
            {"o_key": 1, "i_order": 1},
            {"o_key": 2, "i_order": 2},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

#[rstest]
fn join_with_filter_on_one_side(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT i_qty FROM items JOIN orders ON i_order = o_key WHERE o_status = 'open'",
    );
    rows.sort_by_key(|r| r["i_qty"].as_i64().unwrap());

    assert_eq!(
        rows,
        serde_json::json!([{"i_qty": 10}, {"i_qty": 20}])
            .as_array()
            .unwrap()
            .clone()
    );
}

#[rstest]
fn join_then_aggregate(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT COUNT(*) AS matches, SUM(i_qty) AS total \
         FROM items JOIN orders ON i_order = o_key",
    );

    assert_eq!(rows, vec![serde_json::json!({"matches": 3, "total": 60})]);
}

#[rstest]
fn join_output_without_key_columns(mut testing_planner: TestingPlanner) {
    // Neither side's key appears in the SELECT list, so DuckDB's
    // column-lifetime pass trims it via the join's projection maps.
    add_orders_and_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT o_status FROM items JOIN orders ON i_order = o_key WHERE i_qty > 15",
    );
    rows.sort_by_key(|r| r["o_status"].as_str().unwrap().to_string());

    assert_eq!(
        rows,
        serde_json::json!([{"o_status": "closed"}, {"o_status": "open"}])
            .as_array()
            .unwrap()
            .clone()
    );
}

#[rstest]
fn join_sides_flip_with_table_sizes(mut testing_planner: TestingPlanner) {
    // The bigger side written second: whichever side DuckDB picks as build,
    // the join's result is the same.
    testing_planner.add_table("small", &[("s_key", Type::Int64, int64_col(vec![5, 6]))]);
    testing_planner.add_table(
        "big",
        &[(
            "b_key",
            Type::Int64,
            int64_col((0..1000).collect::<Vec<i64>>()),
        )],
    );

    let rows = run(
        &mut testing_planner,
        "SELECT COUNT(*) AS n FROM big JOIN small ON b_key = s_key",
    );

    assert_eq!(rows, vec![serde_json::json!({"n": 2})]);
}

/// The q21 shape at realistic relative cardinalities: an EXISTS and a NOT
/// EXISTS over the probed table itself, each carrying a `<>` beside its
/// correlation key, arrive as two nested flipped delim joins (a build-side
/// semi under a build-side anti) whose subquery joins run the `<>` as a
/// residual, aggregated and top-100'd above. Verified against DuckDB on the
/// same data.
#[test]
fn a_double_exists_with_a_not_equal_runs_as_nested_flipped_delim_joins() {
    // Two chained delim tees keep more CTE buffers live at once than the
    // default test ring holds.
    let mut testing_planner = testing_planner_with_ring_slots(128);
    testing_planner.add_table(
        "nation",
        &[
            ("n_nationkey", Type::Int64, int64_col((0..25).collect())),
            (
                "n_name",
                Type::Utf8,
                str_col(
                    (0..25)
                        .map(|i| if i == 5 { "CANADA" } else { "OTHER" })
                        .collect(),
                ),
            ),
        ],
    );
    testing_planner.add_table(
        "supplier",
        &[
            ("s_suppkey", Type::Int64, int64_col((0..100).collect())),
            (
                "s_nationkey",
                Type::Int64,
                int64_col((0..100).map(|i| i % 25).collect()),
            ),
        ],
    );
    testing_planner.add_table(
        "orders",
        &[
            ("o_orderkey", Type::Int64, int64_col((0..5000).collect())),
            (
                "o_orderstatus",
                Type::Utf8,
                str_col(
                    (0..5000)
                        .map(|i| if i % 2 == 0 { "F" } else { "O" })
                        .collect(),
                ),
            ),
        ],
    );
    testing_planner.add_table(
        "lineitem",
        &[
            (
                "l_orderkey",
                Type::Int64,
                int64_col((0..20000).map(|i| i % 5000).collect()),
            ),
            (
                "l_suppkey",
                Type::Int64,
                int64_col((0..20000).map(|i| i % 97).collect()),
            ),
            (
                "l_receiptdate",
                Type::Int64,
                int64_col((0..20000).map(|i| i * 13 % 31).collect()),
            ),
            (
                "l_commitdate",
                Type::Int64,
                int64_col((0..20000).map(|i| i * 17 % 31).collect()),
            ),
        ],
    );

    let rows = run(
        &mut testing_planner,
        "SELECT s_suppkey, count(*) AS numwait \
         FROM supplier, lineitem l1, orders, nation \
         WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey \
           AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate \
           AND EXISTS (SELECT * FROM lineitem l2 WHERE l2.l_orderkey = l1.l_orderkey \
                       AND l2.l_suppkey <> l1.l_suppkey) \
           AND NOT EXISTS (SELECT * FROM lineitem l3 WHERE l3.l_orderkey = l1.l_orderkey \
                           AND l3.l_suppkey <> l1.l_suppkey \
                           AND l3.l_receiptdate > l3.l_commitdate) \
           AND s_nationkey = n_nationkey AND n_name = 'CANADA' \
         GROUP BY s_suppkey ORDER BY numwait DESC, s_suppkey LIMIT 100",
    );

    assert_eq!(
        rows,
        serde_json::json!([
            {"s_suppkey": 55, "numwait": 6},
            {"s_suppkey": 5, "numwait": 5},
            {"s_suppkey": 30, "numwait": 5},
            {"s_suppkey": 80, "numwait": 4},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

// A non-equality comparison beside the key equality arrives as a second
// comparison-form join condition (not an expression) and rides the join as a
// residual over the key-matched pairs.
#[rstest]
fn join_with_an_inequality_beside_the_key_condition(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT i_qty, o_status FROM items JOIN orders ON i_order = o_key \
         AND i_qty < o_key * 15",
    );

    // Order 1's 10-quantity item sits below its threshold of 15; its
    // 20-quantity item and order 2's 30-quantity item (threshold 30) do not.
    assert_eq!(
        rows,
        serde_json::json!([{"i_qty": 10, "o_status": "open"}])
            .as_array()
            .unwrap()
            .clone()
    );
}

// Computed keys on both sides guarantee that whichever input DuckDB chooses
// to probe has an internal key appended to it. The comparison-form residual's
// build operand must skip that column in the combined layout.
#[rstest]
fn computed_join_key_with_a_comparison_residual(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT i_qty, o_status FROM items JOIN orders \
         ON i_order * 2 = o_key + o_key AND i_qty < o_key * 15",
    );

    // Order 1's quantity-10 item is below its threshold of 15; quantity 20 and
    // order 2's quantity 30 do not pass their thresholds.
    assert_eq!(
        rows,
        serde_json::json!([{"i_qty": 10, "o_status": "open"}])
            .as_array()
            .unwrap()
            .clone()
    );
}

// An ON predicate referencing both sides that is not a bare comparison rides
// the join as its residual, evaluated on key-matched pairs; only the pairs it
// accepts are matches.
#[rstest]
fn join_with_or_condition_across_both_sides(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT i_qty, o_status FROM items JOIN orders ON i_order = o_key \
         AND ((i_qty < 15 AND o_status = 'open') OR (i_qty > 25 AND o_status = 'closed'))",
    );
    rows.sort_by_key(|r| r["i_qty"].as_i64().unwrap());

    assert_eq!(
        rows,
        serde_json::json!([
            {"i_qty": 10, "o_status": "open"},
            {"i_qty": 30, "o_status": "closed"},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

// The same both-computed key shape with an expression-form residual, which is
// already bound against the original combined input. Appending the probe key
// moves its build-side refs right without changing its probe-side refs.
#[rstest]
fn computed_join_key_with_an_expression_residual(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT i_qty, o_status FROM items JOIN orders \
         ON i_order * 2 = o_key + o_key \
         AND ((i_qty < 15 AND o_status = 'open') \
              OR (i_qty > 25 AND o_status = 'closed'))",
    );
    rows.sort_by_key(|r| r["i_qty"].as_i64().unwrap());

    assert_eq!(
        rows,
        serde_json::json!([
            {"i_qty": 10, "o_status": "open"},
            {"i_qty": 30, "o_status": "closed"},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

// Columns referenced only by the residual are trimmed from the join's
// declared output; the residual reads them off the inputs at match time, so
// the trim costs it nothing.
#[rstest]
fn join_or_condition_columns_can_be_absent_from_the_select(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT o_status FROM items JOIN orders ON i_order = o_key \
         AND (i_qty = 10 OR o_status = 'closed')",
    );
    rows.sort_by_key(|r| r["o_status"].as_str().unwrap().to_string());

    assert_eq!(
        rows,
        serde_json::json!([{"o_status": "closed"}, {"o_status": "open"}])
            .as_array()
            .unwrap()
            .clone()
    );
}

// On an outer join the residual takes part in the match decision: a preserved
// row all of whose key matches fail the predicate is emitted null-filled, not
// dropped (which is what a filter above the join would wrongly do). The item
// table is padded so the small preserved side lands on the build side.
#[rstest]
fn left_join_residual_rejecting_every_pair_emits_the_row_null_filled(
    mut testing_planner: TestingPlanner,
) {
    add_orders_and_items(&testing_planner);
    let mut i_order = vec![1, 1, 2];
    let mut i_qty = vec![10, 20, 30];
    i_order.extend(std::iter::repeat_n(9, 1000));
    i_qty.extend(0..1000);
    testing_planner.add_table(
        "many_items",
        &[
            ("i_order", Type::Int64, int64_col(i_order)),
            ("i_qty", Type::Int64, int64_col(i_qty)),
        ],
    );

    let mut rows = run(
        &mut testing_planner,
        "SELECT o_key, i_qty FROM orders LEFT JOIN many_items ON o_key = i_order \
         AND (i_qty = 30 OR o_status = 'closed')",
    );
    rows.sort_by_key(|r| (r["o_key"].as_i64().unwrap(), r["i_qty"].as_i64()));

    // Order 1's two items both fail the predicate, so it comes out unmatched
    // like order 3, which had no items at all.
    assert_eq!(
        rows,
        serde_json::json!([
            {"o_key": 1},
            {"o_key": 2, "i_qty": 30},
            {"o_key": 3},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

// A semi join's residual weighs every candidate pair: the first key match may
// fail the predicate while a later one passes, and however many pairs pass,
// the probe row comes out once.
#[rstest]
fn semi_join_residual_scans_past_a_failing_pair_and_emits_once(
    mut testing_planner: TestingPlanner,
) {
    add_orders_and_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT o_key FROM orders SEMI JOIN items ON o_key = i_order \
         AND (i_qty >= 15 OR o_status = 'closed')",
    );
    rows.sort_by_key(|r| r["o_key"].as_i64().unwrap());

    // Order 1's first item (quantity 10) fails the predicate and its second
    // (quantity 20) passes; order 2 passes through its status; order 3 has no
    // items.
    assert_eq!(
        rows,
        serde_json::json!([{"o_key": 1}, {"o_key": 2}])
            .as_array()
            .unwrap()
            .clone()
    );
}

#[rstest]
fn non_equality_on_condition_runs_as_a_range_join(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let mut qtys: Vec<i64> = run(
        &mut testing_planner,
        "SELECT i_qty FROM items JOIN orders ON i_order < o_key",
    )
    .iter()
    .map(|r| r["i_qty"].as_i64().unwrap())
    .collect();
    qtys.sort();

    // Each item pairs with every order whose key is above its i_order:
    // i_order 1 with orders 2 and 3, i_order 2 with order 3, i_order 9 with none.
    assert_eq!(qtys, vec![10, 10, 20, 20, 30]);
}

#[rstest]
fn join_with_case_in_list_and_date_arithmetic(mut testing_planner: TestingPlanner) {
    // The shape of TPC-H q12: IN list, column-to-column date compares, a
    // constant-folded date + interval bound, and SUM(CASE ...) per group.
    testing_planner.add_table(
        "orders2",
        &[
            ("o_orderkey", Type::Int64, int64_col(vec![1, 2, 3])),
            (
                "o_orderpriority",
                Type::Utf8,
                str_col(vec!["1-URGENT", "3-MEDIUM", "2-HIGH"]),
            ),
        ],
    );
    testing_planner.add_table(
        "lineitem2",
        &[
            ("l_orderkey", Type::Int64, int64_col(vec![1, 2, 3, 3])),
            (
                "l_shipmode",
                Type::Utf8,
                str_col(vec!["MAIL", "SHIP", "MAIL", "AIR"]),
            ),
            (
                "l_shipdate",
                Type::Date,
                Arc::new(arrow_array::Date32Array::from(vec![8700; 4])),
            ),
            (
                "l_commitdate",
                Type::Date,
                Arc::new(arrow_array::Date32Array::from(vec![8760; 4])),
            ),
            (
                "l_receiptdate",
                Type::Date,
                Arc::new(arrow_array::Date32Array::from(vec![8790; 4])),
            ),
        ],
    );

    let rows = run(
        &mut testing_planner,
        "select l_shipmode, \
            sum(case when o_orderpriority = '1-URGENT' or o_orderpriority = '2-HIGH' \
                then 1 else 0 end) as high_line_count, \
            sum(case when o_orderpriority <> '1-URGENT' and o_orderpriority <> '2-HIGH' \
                then 1 else 0 end) as low_line_count \
         from orders2, lineitem2 \
         where o_orderkey = l_orderkey \
           and l_shipmode in ('MAIL', 'SHIP') \
           and l_commitdate < l_receiptdate \
           and l_shipdate < l_commitdate \
           and l_receiptdate >= date '1993-11-01' \
           and l_receiptdate < date '1993-11-01' + interval '1' year \
         group by l_shipmode \
         order by l_shipmode",
    );

    assert_eq!(
        rows,
        serde_json::json!([
            {"l_shipmode": "MAIL", "high_line_count": 2, "low_line_count": 0},
            {"l_shipmode": "SHIP", "high_line_count": 0, "low_line_count": 1},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

#[rstest]
fn inner_join_count_star(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT count(*) AS n FROM items JOIN orders ON i_order = o_key",
    );

    assert_eq!(
        rows,
        serde_json::json!([{"n": 3}]).as_array().unwrap().clone()
    );
}

#[rstest]
fn left_join_keeps_a_row_that_matched_nothing(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT o_key, i_qty FROM orders LEFT JOIN items ON o_key = i_order",
    );
    rows.sort_by_key(|r| (r["o_key"].as_i64().unwrap(), r["i_qty"].as_i64()));

    // Order 3 has no item, and comes out with a NULL quantity rather than not
    // at all.
    assert_eq!(
        rows,
        serde_json::json!([
            {"o_key": 1, "i_qty": 10},
            {"o_key": 1, "i_qty": 20},
            {"o_key": 2, "i_qty": 30},
            {"o_key": 3},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

#[rstest]
fn counting_a_column_over_a_left_join_skips_the_rows_it_filled_in(
    mut testing_planner: TestingPlanner,
) {
    add_orders_and_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT o_key, count(i_qty) AS items FROM orders LEFT JOIN items ON o_key = i_order \
         GROUP BY o_key",
    );
    rows.sort_by_key(|r| r["o_key"].as_i64().unwrap());

    // Counting a column counts its values, and the row the join filled in for
    // order 3 holds none, so that order counts zero items rather than one.
    assert_eq!(
        rows,
        serde_json::json!([
            {"o_key": 1, "items": 2},
            {"o_key": 2, "items": 1},
            {"o_key": 3, "items": 0},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

#[rstest]
fn aggregating_a_column_over_a_left_join_skips_the_rows_it_filled_in(
    mut testing_planner: TestingPlanner,
) {
    add_orders_and_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT o_key, min(i_qty) AS smallest, sum(i_qty) AS total FROM orders \
         LEFT JOIN items ON o_key = i_order GROUP BY o_key",
    );
    rows.sort_by_key(|r| r["o_key"].as_i64().unwrap());

    // An order with no items has nothing to take an extreme or a total of, so
    // both come back NULL rather than reading the filled-in row's value.
    assert_eq!(
        rows,
        serde_json::json!([
            {"o_key": 1, "smallest": 10, "total": 30},
            {"o_key": 2, "smallest": 30, "total": 30},
            {"o_key": 3},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

/// The q18 shape: a probe side wide and long enough that DuckDB builds the hash
/// table from the subquery's keys, which is what makes the semi join a
/// probe-side one. Were the sizes the other way round it would flip the
/// children and ask for a build-side semi join instead.
fn add_wide_orders_and_repeated_keys(planner: &TestingPlanner) {
    planner.add_table(
        "wide_orders",
        &[
            ("w_key", Type::Int64, int64_col((0..1000).collect())),
            (
                "w_total",
                Type::Int64,
                int64_col((0..1000).map(|key| key * 10).collect()),
            ),
        ],
    );
    planner.add_table(
        "big_items",
        &[("g_order", Type::Int64, int64_col(vec![5, 5, 5, 6]))],
    );
}

#[rstest]
fn semi_join_keeps_a_probe_row_that_matches_at_all(mut testing_planner: TestingPlanner) {
    add_wide_orders_and_repeated_keys(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT w_key FROM wide_orders WHERE w_key IN (SELECT g_order FROM big_items)",
    );
    rows.sort_by_key(|r| r["w_key"].as_i64().unwrap());

    // Order 5 is named by three items and still comes out once; every order no
    // item names does not come out at all.
    assert_eq!(
        rows,
        serde_json::json!([{"w_key": 5}, {"w_key": 6}])
            .as_array()
            .unwrap()
            .clone()
    );
}

#[rstest]
fn a_semi_join_emits_the_probe_columns_asked_for(mut testing_planner: TestingPlanner) {
    add_wide_orders_and_repeated_keys(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT w_total FROM wide_orders WHERE w_key IN (SELECT g_order FROM big_items)",
    );
    rows.sort_by_key(|r| r["w_total"].as_i64().unwrap());

    // The key the join filters on is not in the output at all, only the column
    // asked for.
    assert_eq!(
        rows,
        serde_json::json!([{"w_total": 50}, {"w_total": 60}])
            .as_array()
            .unwrap()
            .clone()
    );
}

#[rstest]
fn aggregating_over_a_semi_join_counts_each_probe_row_once(mut testing_planner: TestingPlanner) {
    add_wide_orders_and_repeated_keys(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT COUNT(*) AS orders, SUM(w_total) AS total FROM wide_orders \
         WHERE w_key IN (SELECT g_order FROM big_items)",
    );

    // Two orders match, though one of them is named by three items.
    assert_eq!(rows, vec![serde_json::json!({"orders": 2, "total": 110})]);
}

#[rstest]
fn anti_join_keeps_the_probe_rows_nothing_matched(mut testing_planner: TestingPlanner) {
    add_wide_orders_and_repeated_keys(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT w_key FROM wide_orders ANTI JOIN big_items ON w_key = g_order WHERE w_key < 8",
    );
    rows.sort_by_key(|r| r["w_key"].as_i64().unwrap());

    // Order 5 is named by three items and drops out just once; 6 by one; the
    // other keys below eight match nothing and survive.
    assert_eq!(
        rows,
        serde_json::json!([
            {"w_key": 0}, {"w_key": 1}, {"w_key": 2},
            {"w_key": 3}, {"w_key": 4}, {"w_key": 7},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

// DuckDB rewrites an IN list of five or more constants into a mark join
// against an in-memory chunk of them, scanned as an inline VALUES source;
// the filter above reads the marker column.
#[rstest]
fn a_long_in_list_runs_as_a_mark_join_against_its_constants(mut testing_planner: TestingPlanner) {
    add_wide_orders_and_repeated_keys(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT w_key FROM wide_orders WHERE w_key IN (5, 6, 7, 8, 2000, 3000)",
    );
    rows.sort_by_key(|r| r["w_key"].as_i64().unwrap());

    // 2000 and 3000 name no order; the other four each match exactly one.
    assert_eq!(
        rows,
        serde_json::json!([{"w_key": 5}, {"w_key": 6}, {"w_key": 7}, {"w_key": 8}])
            .as_array()
            .unwrap()
            .clone()
    );
}

#[rstest]
fn a_long_not_in_list_keeps_the_rows_marked_false(mut testing_planner: TestingPlanner) {
    add_wide_orders_and_repeated_keys(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT COUNT(*) AS n FROM wide_orders WHERE w_key NOT IN (5, 6, 7, 8, 2000, 3000)",
    );

    // Four of the six constants name an order; NOT IN keeps the other 996.
    assert_eq!(rows, vec![serde_json::json!({"n": 996})]);
}

// A NULL in the list makes every miss three-valued: NOT TRUE drops the
// matches and NOT NULL drops the misses, so nothing survives.
#[rstest]
fn a_not_in_list_containing_null_keeps_nothing(mut testing_planner: TestingPlanner) {
    add_wide_orders_and_repeated_keys(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT COUNT(*) AS n FROM wide_orders WHERE w_key NOT IN (5, 6, NULL, 7, 8)",
    );

    assert_eq!(rows, vec![serde_json::json!({"n": 0})]);
}

// The same NULL leaves IN's matches TRUE: the marker only turns NULL on the
// misses, which the filter drops either way.
#[rstest]
fn an_in_list_containing_null_still_keeps_its_matches(mut testing_planner: TestingPlanner) {
    add_wide_orders_and_repeated_keys(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT COUNT(*) AS n FROM wide_orders WHERE w_key IN (5, 6, NULL, 7, 8)",
    );

    assert_eq!(rows, vec![serde_json::json!({"n": 4})]);
}

// An uncorrelated NOT IN subquery stays a mark join (unlike EXISTS shapes it
// never relaxes: a null in the subquery would make misses unknown).
#[rstest]
fn a_not_in_subquery_runs_as_a_mark_join(mut testing_planner: TestingPlanner) {
    add_wide_orders_and_repeated_keys(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT COUNT(*) AS n FROM wide_orders \
         WHERE w_key NOT IN (SELECT g_order FROM big_items)",
    );

    // The subquery names orders 5 and 6 (5 three times over) and holds no
    // NULL, so the other 998 keep a definitive FALSE marker.
    assert_eq!(rows, vec![serde_json::json!({"n": 998})]);
}

#[rstest]
fn aggregating_over_an_anti_join_counts_each_unmatched_probe_row(
    mut testing_planner: TestingPlanner,
) {
    add_wide_orders_and_repeated_keys(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT COUNT(*) AS n FROM wide_orders ANTI JOIN big_items ON w_key = g_order",
    );

    // Of the thousand orders only 5 and 6 are matched.
    assert_eq!(rows, vec![serde_json::json!({"n": 998})]);
}

// An anti join's residual weighs every candidate pair: the probe row is kept
// only when no pair survives, which its first key match alone cannot decide.
#[rstest]
fn anti_join_residual_keeps_a_row_whose_every_pair_fails(mut testing_planner: TestingPlanner) {
    add_orders_and_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT o_key FROM orders ANTI JOIN items ON o_key = i_order \
         AND (i_qty >= 25 OR o_status = 'closed')",
    );
    rows.sort_by_key(|r| r["o_key"].as_i64().unwrap());

    // Order 1's items (quantities 10 and 20) all fail the predicate, so the
    // order counts as unmatched and stays; order 2 passes through its status
    // and drops; order 3 has no items at all.
    assert_eq!(
        rows,
        serde_json::json!([{"o_key": 1}, {"o_key": 3}])
            .as_array()
            .unwrap()
            .clone()
    );
}

// A NULL probe key matches nothing, and matching nothing is exactly what an
// anti join emits.
#[rstest]
fn anti_join_emits_null_keyed_probe_rows(mut testing_planner: TestingPlanner) {
    testing_planner.add_table(
        "maybe_keys",
        &[
            (
                "m_key",
                Type::Int64,
                Arc::new(Int64Array::from(vec![Some(5), None, Some(700)])) as ArrayRef,
            ),
            ("m_tag", Type::Utf8, str_col(vec!["hit", "none", "miss"])),
        ],
    );
    testing_planner.add_table("hits", &[("h_key", Type::Int64, int64_col(vec![5, 6]))]);

    let mut rows = run(
        &mut testing_planner,
        "SELECT m_tag FROM maybe_keys ANTI JOIN hits ON m_key = h_key",
    );
    rows.sort_by_key(|r| r["m_tag"].as_str().unwrap().to_string());

    assert_eq!(
        rows,
        serde_json::json!([{"m_tag": "miss"}, {"m_tag": "none"}])
            .as_array()
            .unwrap()
            .clone()
    );
}

/// An anti join preserving the smaller relation flips in DuckDB's plan: the
/// hash table builds from the preserved side and the join arrives here as
/// RIGHT_ANTI, running build-side and emitting the build rows nobody matched.
#[rstest]
fn an_anti_join_preserving_the_smaller_side_runs_build_side(mut testing_planner: TestingPlanner) {
    testing_planner.add_table(
        "few_skus",
        &[
            ("f_key", Type::Int64, int64_col(vec![5, 6, 5000])),
            ("f_name", Type::Utf8, str_col(vec!["five", "six", "ghost"])),
        ],
    );
    testing_planner.add_table(
        "big",
        &[(
            "b_key",
            Type::Int64,
            int64_col((0..1000).collect::<Vec<i64>>()),
        )],
    );

    let rows = run(
        &mut testing_planner,
        "SELECT f_name FROM few_skus ANTI JOIN big ON f_key = b_key",
    );

    // The selected column is not the key, so the join's build output is
    // trimmed through the projection map.
    assert_eq!(rows, vec![serde_json::json!({"f_name": "ghost"})]);
}

/// The mirror of the q18 shape: a preserved side far smaller than the
/// subquery side, which DuckDB flips into a RIGHT_SEMI, so the preserved rows
/// come out of the hash table itself.
fn add_small_orders_and_wide_items(planner: &TestingPlanner) {
    planner.add_table(
        "small_orders",
        &[
            ("o_key", Type::Int64, int64_col(vec![1, 2, 3])),
            (
                "o_status",
                Type::Utf8,
                str_col(vec!["open", "closed", "open"]),
            ),
        ],
    );
    let mut i_order = vec![1, 1, 2];
    let mut i_qty = vec![10, 20, 30];
    i_order.extend(std::iter::repeat_n(9, 1000));
    i_qty.extend(0..1000);
    planner.add_table(
        "wide_items",
        &[
            ("i_order", Type::Int64, int64_col(i_order)),
            ("i_qty", Type::Int64, int64_col(i_qty)),
        ],
    );
}

#[rstest]
fn a_semi_join_preserving_the_smaller_side_keeps_each_matched_build_row_once(
    mut testing_planner: TestingPlanner,
) {
    add_small_orders_and_wide_items(&testing_planner);

    let mut rows = run(
        &mut testing_planner,
        "SELECT o_key FROM small_orders WHERE o_key IN (SELECT i_order FROM wide_items)",
    );
    rows.sort_by_key(|r| r["o_key"].as_i64().unwrap());

    // Order 1 is named by two items and still comes out once; order 3 is
    // named by none and not at all.
    assert_eq!(
        rows,
        serde_json::json!([{"o_key": 1}, {"o_key": 2}])
            .as_array()
            .unwrap()
            .clone()
    );
}

// A build-side semi join's residual weighs every candidate pair: a build row
// is kept only when some pair survives, which marking on the first key match
// alone could not decide.
#[rstest]
fn a_build_semi_join_residual_drops_a_row_whose_every_pair_fails(
    mut testing_planner: TestingPlanner,
) {
    add_small_orders_and_wide_items(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT o_key FROM small_orders SEMI JOIN wide_items ON o_key = i_order \
         AND (i_qty >= 25 OR o_status = 'closed')",
    );

    // Order 1's items (quantities 10 and 20) all fail the predicate, so it is
    // not emitted; order 2 passes through its status; order 3 has no items.
    assert_eq!(
        rows,
        serde_json::json!([{"o_key": 2}])
            .as_array()
            .unwrap()
            .clone()
    );
}

#[rstest]
fn a_join_on_two_equality_conditions_matches_pairwise(mut testing_planner: TestingPlanner) {
    testing_planner.add_table(
        "assignments",
        &[
            ("a_person", Type::Int64, int64_col(vec![1, 1, 2])),
            ("a_day", Type::Int64, int64_col(vec![5, 6, 5])),
            ("a_task", Type::Utf8, str_col(vec!["a", "b", "c"])),
        ],
    );
    testing_planner.add_table(
        "shifts",
        &[
            ("s_person", Type::Int64, int64_col(vec![1, 1, 2])),
            ("s_day", Type::Int64, int64_col(vec![5, 6, 6])),
            ("s_room", Type::Utf8, str_col(vec!["r1", "r2", "r3"])),
        ],
    );

    let mut rows = run(
        &mut testing_planner,
        "SELECT a_task, s_room FROM assignments \
         JOIN shifts ON a_person = s_person AND a_day = s_day",
    );
    rows.sort_by_key(|r| r["a_task"].as_str().unwrap().to_string());

    assert_eq!(
        rows,
        serde_json::json!([
            {"a_task": "a", "s_room": "r1"},
            {"a_task": "b", "s_room": "r2"},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

#[rstest]
fn a_join_on_a_string_key_matches_exact_text(mut testing_planner: TestingPlanner) {
    testing_planner.add_table(
        "people",
        &[
            ("p_city", Type::Utf8, str_col(vec!["lyon", "oslo", "kyiv"])),
            ("p_name", Type::Utf8, str_col(vec!["ana", "bo", "cy"])),
        ],
    );
    testing_planner.add_table(
        "cities",
        &[
            ("c_name", Type::Utf8, str_col(vec!["oslo", "lyon"])),
            ("c_pop", Type::Int64, int64_col(vec![700, 500])),
        ],
    );

    let mut rows = run(
        &mut testing_planner,
        "SELECT p_name, c_pop FROM people JOIN cities ON p_city = c_name",
    );
    rows.sort_by_key(|r| r["p_name"].as_str().unwrap().to_string());

    assert_eq!(
        rows,
        serde_json::json!([
            {"p_name": "ana", "c_pop": 500},
            {"p_name": "bo", "c_pop": 700},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

#[rstest]
fn a_join_on_an_int_and_a_string_condition_matches_pairwise(mut testing_planner: TestingPlanner) {
    testing_planner.add_table(
        "readings",
        &[
            ("r_sensor", Type::Int64, int64_col(vec![1, 1, 2])),
            ("r_unit", Type::Utf8, str_col(vec!["c", "f", "c"])),
            ("r_value", Type::Int64, int64_col(vec![20, 68, 21])),
        ],
    );
    testing_planner.add_table(
        "limits",
        &[
            ("l_sensor", Type::Int64, int64_col(vec![1, 2])),
            ("l_unit", Type::Utf8, str_col(vec!["f", "c"])),
            ("l_max", Type::Int64, int64_col(vec![100, 30])),
        ],
    );

    let mut rows = run(
        &mut testing_planner,
        "SELECT r_value, l_max FROM readings \
         JOIN limits ON r_sensor = l_sensor AND r_unit = l_unit",
    );
    rows.sort_by_key(|r| r["r_value"].as_i64().unwrap());

    assert_eq!(
        rows,
        serde_json::json!([
            {"r_value": 21, "l_max": 30},
            {"r_value": 68, "l_max": 100},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

/// A join whose only condition is `<` runs as a range join: each probe row
/// matches the contiguous run of build keys above it.
#[rstest]
fn a_less_than_join_matches_every_greater_key(mut testing_planner: TestingPlanner) {
    testing_planner.add_table(
        "thresholds",
        &[("t_limit", Type::Int64, int64_col(vec![15, 35]))],
    );
    testing_planner.add_table(
        "readings",
        &[("r_value", Type::Int64, int64_col(vec![10, 20, 30, 40]))],
    );

    let mut rows = run(
        &mut testing_planner,
        "SELECT t_limit, r_value FROM thresholds, readings WHERE t_limit < r_value",
    );
    rows.sort_by_key(|r| {
        (
            r["t_limit"].as_i64().unwrap(),
            r["r_value"].as_i64().unwrap(),
        )
    });

    assert_eq!(
        rows,
        serde_json::json!([
            {"t_limit": 15, "r_value": 20},
            {"t_limit": 15, "r_value": 30},
            {"t_limit": 15, "r_value": 40},
            {"t_limit": 35, "r_value": 40},
        ])
        .as_array()
        .unwrap()
        .clone()
    );
}

/// A HAVING compared against a scalar subquery: the grouped side joins the
/// one-row subquery result on `>`, through the range join, with the cast the
/// planner wraps around the aggregate materialized as a key column.
#[rstest]
fn a_having_above_a_scalar_subquery_filters_groups(mut testing_planner: TestingPlanner) {
    testing_planner.add_table(
        "sales",
        &[
            ("seller", Type::Int64, int64_col(vec![1, 1, 2, 3])),
            ("amount", Type::Int64, int64_col(vec![50, 30, 60, 10])),
        ],
    );

    let mut rows = run(
        &mut testing_planner,
        "SELECT seller, sum(amount) AS total FROM sales GROUP BY seller \
         HAVING sum(amount) > (SELECT sum(amount) * 0.4 FROM sales)",
    );
    rows.sort_by_key(|r| r["seller"].as_i64().unwrap());

    // Totals are 80, 60, 10 against a threshold of 150 * 0.4 = 60.
    assert_eq!(
        rows,
        serde_json::json!([{"seller": 1, "total": 80}])
            .as_array()
            .unwrap()
            .clone()
    );
}

fn add_status_orders_and_wide_items(planner: &TestingPlanner) {
    planner.add_table(
        "status_orders",
        &[
            ("o_key", Type::Int64, int64_col(vec![1, 2, 3])),
            (
                "o_status",
                Type::Utf8,
                str_col(vec!["open", "closed", "open"]),
            ),
        ],
    );
    let mut keys = vec![1, 2];
    let mut quantities = vec![11, 12];
    keys.extend(std::iter::repeat_n(7, 18));
    quantities.extend(100..118);
    planner.add_table(
        "wide_items",
        &[
            ("i_order", Type::Int64, int64_col(keys)),
            ("i_qty", Type::Int64, int64_col(quantities)),
        ],
    );
}

/// A LEFT JOIN preserving the larger relation stays LEFT in DuckDB's plan
/// (flipping would build the hash table from the bigger side), so it runs as
/// a probe-side outer join. 18 of the 20 items reference no order and pad
/// with a NULL order key, which count(o_key) skips.
#[rstest]
fn left_join_pads_the_probe_rows_nothing_matched(mut testing_planner: TestingPlanner) {
    add_status_orders_and_wide_items(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT count(*) AS total, count(o_key) AS matched \
         FROM wide_items LEFT JOIN status_orders ON i_order = o_key",
    );

    assert_eq!(
        rows,
        serde_json::json!([{"total": 20, "matched": 2}])
            .as_array()
            .unwrap()
            .clone()
    );
}

/// The join's OR condition references both sides, so it rides the join as a
/// residual. Item 11's only key match is order 1 (open, quantity not above
/// 11), which the residual rejects, and a probe row whose every pair is
/// rejected pads rather than disappears.
#[rstest]
fn left_join_pads_a_probe_row_whose_every_pair_the_residual_rejects(
    mut testing_planner: TestingPlanner,
) {
    add_status_orders_and_wide_items(&testing_planner);

    let rows = run(
        &mut testing_planner,
        "SELECT count(*) AS total, count(o_key) AS matched \
         FROM wide_items LEFT JOIN status_orders \
           ON i_order = o_key AND (o_status = 'closed' OR i_qty > 11)",
    );

    assert_eq!(
        rows,
        serde_json::json!([{"total": 20, "matched": 1}])
            .as_array()
            .unwrap()
            .clone()
    );
}

/// A NULL probe key can never match, but a LEFT JOIN still owes the row an
/// output; it pads instead of being dropped with the null-key filter.
#[rstest]
fn left_join_pads_null_keyed_probe_rows(mut testing_planner: TestingPlanner) {
    add_status_orders_and_wide_items(&testing_planner);
    let mut keys: Vec<Option<i64>> = vec![Some(1), None];
    keys.extend(std::iter::repeat_n(Some(7), 18));
    testing_planner.add_table(
        "nullable_items",
        &[
            ("n_order", Type::Int64, Arc::new(Int64Array::from(keys))),
            ("n_qty", Type::Int64, int64_col((0..20).collect())),
        ],
    );

    let rows = run(
        &mut testing_planner,
        "SELECT count(*) AS total, count(o_key) AS matched \
         FROM nullable_items LEFT JOIN status_orders ON n_order = o_key",
    );

    assert_eq!(
        rows,
        serde_json::json!([{"total": 20, "matched": 1}])
            .as_array()
            .unwrap()
            .clone()
    );
}

/// The second join has two conditions, and only its later one compares a
/// column of `stops`. The values of `routes.r_city` must not narrow the scan
/// of `stops.s_fare`, whose values lie far from every city key.
#[rstest]
fn a_join_filter_narrows_the_scan_column_its_own_condition_compares(
    mut testing_planner: TestingPlanner,
) {
    let stop_count = 1000;
    testing_planner.add_table(
        "cities",
        &[("c_key", Type::Int64, int64_col(vec![1, 2, 3]))],
    );
    testing_planner.add_table(
        "stops",
        &[
            ("s_city", Type::Int64, int64_col((1..=stop_count).collect())),
            (
                "s_fare",
                Type::Int64,
                int64_col((1..=stop_count).map(|city| city * 100).collect()),
            ),
        ],
    );
    testing_planner.add_table(
        "routes",
        &[
            ("r_city", Type::Int64, int64_col(vec![1, 2, 3])),
            ("r_fare", Type::Int64, int64_col(vec![100, 200, 999])),
        ],
    );

    let mut rows = run(
        &mut testing_planner,
        "SELECT s_fare FROM cities \
         JOIN stops ON c_key = s_city \
         JOIN routes ON c_key = r_city AND s_fare = r_fare",
    );
    rows.sort_by_key(|r| r["s_fare"].as_i64().unwrap());

    assert_eq!(
        rows,
        serde_json::json!([{"s_fare": 100}, {"s_fare": 200}])
            .as_array()
            .unwrap()
            .clone()
    );
}

/// The probe key is a 32-bit column compared as 64-bit, so the build side's
/// keys include values no 32-bit column holds.
#[rstest]
fn a_join_on_a_widened_key_matches_the_keys_the_narrow_column_holds(
    mut testing_planner: TestingPlanner,
) {
    let readings: ArrayRef = Arc::new(arrow_array::Int32Array::from_iter_values(0..1000));
    testing_planner.add_table("readings", &[("r_sensor", Type::Int32, readings)]);
    testing_planner.add_table(
        "sensors",
        &[("s_key", Type::Int64, int64_col(vec![5, 7, 5_000_000_000]))],
    );

    let mut rows = run(
        &mut testing_planner,
        "SELECT r_sensor FROM readings JOIN sensors ON r_sensor = s_key",
    );
    rows.sort_by_key(|r| r["r_sensor"].as_i64().unwrap());

    assert_eq!(
        rows,
        serde_json::json!([{"r_sensor": 5}, {"r_sensor": 7}])
            .as_array()
            .unwrap()
            .clone()
    );
}

/// The outer SUM is the SUM the IN subquery already computed per order.
#[rstest]
fn a_sum_repeating_the_sum_of_the_subquery_that_filters_it(mut testing_planner: TestingPlanner) {
    testing_planner.add_table(
        "buyers",
        &[("b_key", Type::Int64, int64_col((0..50).collect()))],
    );
    testing_planner.add_table(
        "placed_orders",
        &[
            ("o_key", Type::Int64, int64_col((0..1000).collect())),
            (
                "o_buyer",
                Type::Int64,
                int64_col((0..1000).map(|order| order % 50).collect()),
            ),
        ],
    );
    testing_planner.add_table(
        "order_lines",
        &[
            (
                "l_order",
                Type::Int64,
                int64_col((0..10_000).map(|line| line % 1000).collect()),
            ),
            ("l_quantity", Type::Int64, int64_col((0..10_000).collect())),
        ],
    );

    let rows = run(
        &mut testing_planner,
        "SELECT b_key, o_key, sum(l_quantity) AS total FROM buyers, placed_orders, order_lines \
         WHERE o_key IN (SELECT l_order FROM order_lines GROUP BY l_order HAVING sum(l_quantity) > 54980) \
         AND b_key = o_buyer AND o_key = l_order \
         GROUP BY b_key, o_key ORDER BY total DESC, o_key LIMIT 100",
    );

    assert_eq!(
        rows,
        serde_json::json!([{"b_key": 49, "o_key": 999, "total": 54990}])
            .as_array()
            .unwrap()
            .clone()
    );
}
