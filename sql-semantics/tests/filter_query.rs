//! Runs the proved chain for a query over a Parquet file, compiled without its proofs.

mod common;

use arrow_select::filter::filter_record_batch;
use common::{ROWS_PER_ROW_GROUP, create_rows, sort_rows, write_table};
use dispatch::{Dispatch, Projection, RecordBatchOperatorSpec};
use parquet_engine::table_input;
use sql_semantics::examples::filter_query::answer_query;
use sql_semantics::examples::integer_equals::IntegerEquals;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::scan::parquet_scan::{ParquetScan, UnsupportedScan};
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// Checks the rows whose `column` is `constant` against a scan of the whole table, which
/// are filtered here. The query runs once the columns `in_memory` were read.
fn check_query(row_count: usize, column: usize, constant: i64, in_memory: &[usize]) {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directory, table) = write_table(&dispatch, &create_rows(row_count));
    let query = IntegerEquals {
        column,
        constant,
        column_count: 3,
    };
    if !in_memory.is_empty() {
        let columns = Projection::columns(in_memory.to_vec());
        let warm_up = table_input(dispatch.dispatcher(), &table, columns, false);
        warm_up.collect().unwrap();
        let mut row_groups = table.row_groups().iter();
        assert!(
            row_groups
                .any(|row_group| { row_group.live_decompressed_pages.load(Ordering::Relaxed) > 0 })
        );
    }

    let scan = ParquetScan::new(dispatch.dispatcher(), table.clone()).unwrap();
    let answer = RecordBatchOperatorSpec::from_spec(answer_query(query, &scan).into_spec())
        .collect()
        .unwrap();
    let all = table_input(dispatch.dispatcher(), &table, Projection::all(3), false)
        .collect()
        .unwrap();
    dispatch.exit();

    let all = sort_rows(&all);
    let all_values = all.read_column::<i64>(column);
    let passes = (0..all.count_rows()).map(|row| Some(all_values.read(row) == Some(constant)));
    let expected = filter_record_batch(&all, &passes.collect()).unwrap();
    assert!(expected.num_rows() > 0);
    assert_eq!(sort_rows(&answer), expected);
}

#[test]
fn returns_the_rows_that_pass_in_any_row_group() {
    check_query(3 * ROWS_PER_ROW_GROUP + 1_234, 1, 2_345, &[]);
}

#[test]
fn filters_by_the_first_column() {
    check_query(ROWS_PER_ROW_GROUP + 1, 0, ROWS_PER_ROW_GROUP as i64, &[]);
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

#[test]
fn returns_the_rows_when_columns_are_in_memory() {
    check_query(500_000, 1, 4_321, &[0, 1, 2]);
}

#[test]
fn returns_the_rows_when_only_a_column_it_reads_later_is_in_memory() {
    check_query(500_000, 1, 4_321, &[2]);
}
