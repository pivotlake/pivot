//! Runs a proved chain in place of the plan that pivot made for a query.

mod common;
mod planning;

use common::{create_rows, sort_rows};
use dispatch::Dispatch;
use parquet_engine::load_scanned_row_groups;
use planning::{plan, run_both_ways};
use sql_semantics::examples::answer_plan::{PROVED_PLAN, PROVED_SCAN};
use sql_semantics::proved_plan::Error;

#[test]
fn returns_the_rows_of_the_plan_for_any_constant() {
    let rows = create_rows(500_000);
    for (proved_plan, constant) in [
        (&PROVED_PLAN, 7),
        (&PROVED_PLAN, 4_321),
        (&PROVED_SCAN, 7),
        (&PROVED_SCAN, 4_321),
    ] {
        let sql = format!("SELECT * FROM test_table WHERE hundreds = {constant}");

        let (expected, answer) = run_both_ways(proved_plan, &[("test_table", &rows)], &sql);

        let expected = sort_rows(&expected);
        assert!(expected.num_rows() > 0);
        assert_eq!(sort_rows(&answer.unwrap()), expected);
    }
}

#[test]
fn does_not_run_in_place_of_another_plan() {
    let (_, answer) = run_both_ways(
        &PROVED_PLAN,
        &[("test_table", &create_rows(500_000))],
        "SELECT * FROM test_table WHERE hundreds <> 7",
    );

    assert!(matches!(answer, Err(Error::OtherOutput)));
}

#[test]
fn does_not_run_in_place_of_a_plan_without_a_definition() {
    let (_, answer) = run_both_ways(
        &PROVED_PLAN,
        &[("test_table", &create_rows(500_000))],
        "SELECT * FROM generate_series(1, 3)",
    );

    assert!(matches!(answer, Err(Error::UndefinedOutput(_))));
}

#[test]
fn a_plan_says_which_row_groups_of_each_table_it_reads() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let sql = "SELECT * FROM test_table WHERE hundreds = 4321";
    let (_directories, _, plan) = plan(&dispatch, &[("test_table", &create_rows(500_000))], sql);

    let tables = plan.define_output().unwrap().tables;

    let row_groups = load_scanned_row_groups(tables[0].as_ref())
        .unwrap()
        .unwrap();
    assert_eq!(tables.len(), 1);
    assert_eq!(row_groups.row_groups().len(), 1);
    dispatch.exit();
}
