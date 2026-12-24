//! Runs the proved chain for a query over a Parquet file, compiled without its proofs.

mod common;

use common::{ROWS_PER_ROW_GROUP, create_rows, sort_rows, write_table};
use dispatch::{Dispatch, Projection, RecordBatchOperatorSpec};
use parquet_engine::table_input;
use sql_semantics::batch::Batch;
use sql_semantics::examples::filter_query::answer_query;
use sql_semantics::examples::integer_equals::IntegerEquals;
use sql_semantics::parquet_scan::{ParquetScan, UnsupportedScan};
use std::sync::Arc;

/// Checks the rows whose `column` is `constant` against a scan of the whole table, which
/// are filtered here.
fn check_query(row_count: usize, column: usize, constant: i64) {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directory, table) = write_table(&dispatch, &create_rows(row_count));
    let query = IntegerEquals {
        column,
        constant,
        column_count: 3,
    };

    let scan = ParquetScan::new(dispatch.dispatcher(), table.clone()).unwrap();
    let answer = RecordBatchOperatorSpec::from_spec(answer_query(query, &scan).into_spec())
        .collect()
        .unwrap();
    let all = table_input(dispatch.dispatcher(), &table, Projection::all(3), false)
        .collect()
        .unwrap();
    dispatch.exit();

    let all = sort_rows(&all);
    let passes = |row: &u32| all.read::<i64>(column, *row) == Some(constant);
    let expected = all.select_rows(&(0..all.count_rows()).filter(passes).collect::<Vec<_>>());
    assert!(expected.num_rows() > 0);
    assert_eq!(sort_rows(&answer), expected);
}

#[test]
fn returns_the_rows_that_pass_in_any_row_group() {
    check_query(3 * ROWS_PER_ROW_GROUP + 1_234, 1, 2_345);
}

#[test]
fn filters_by_the_first_column() {
    check_query(ROWS_PER_ROW_GROUP + 1, 0, ROWS_PER_ROW_GROUP as i64);
}

#[test]
fn returns_nothing_if_no_row_passes() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directory, table) = write_table(&dispatch, &create_rows(1_000));
    let query = IntegerEquals {
        column: 1,
        constant: -1,
        column_count: 3,
    };

    let scan = ParquetScan::new(dispatch.dispatcher(), table).unwrap();
    let answer = RecordBatchOperatorSpec::from_spec(answer_query(query, &scan).into_spec())
        .collect()
        .unwrap();
    dispatch.exit();

    assert!(answer.iter().all(|batch| batch.num_rows() == 0));
}

#[test]
fn a_table_with_deleted_rows_is_refused() {
    let dispatch = Dispatch::spin_up(1, 64, None);
    let (_directory, table) = write_table(&dispatch, &create_rows(10));
    let mut table = Arc::unwrap_or_clone(table);
    let row_group = Arc::make_mut(&mut table.row_groups_mut()[0]);
    row_group.deleted_rows = Some(Arc::new([row_group.file_row_offset].into_iter().collect()));

    let scan = ParquetScan::new(dispatch.dispatcher(), Arc::new(table));

    assert_eq!(scan.err(), Some(UnsupportedScan::DeletedRows));
    dispatch.exit();
}
