//! Runs the proved chain for a query over a Parquet file, compiled without its proofs.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use arrow_ord::sort::sort_to_indices;
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use dispatch::{Dispatch, Projection, RecordBatchOperatorSpec};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use parquet_engine::{ParquetTable, table_input};
use sql_semantics::batch::Batch;
use sql_semantics::examples::filter_query::answer_query;
use sql_semantics::examples::integer_equals::IntegerEquals;
use sql_semantics::parquet_scan::{ParquetScan, UnsupportedScan};
use std::fs::File;
use std::sync::Arc;
use tempfile::TempDir;

const ROWS_PER_ROW_GROUP: usize = 200_000;

/// Writes `batch` with several pages and decode ranges in each row group.
fn write_table(dispatch: &Dispatch, batch: &RecordBatch) -> (TempDir, Arc<ParquetTable>) {
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_ROW_GROUP))
        .set_data_page_row_count_limit(7_000)
        .set_write_batch_size(1_000)
        .build();
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("data.parquet");
    let file = File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties)).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    let table = ParquetTable::from_files(dispatch.dispatcher(), &[path], &[]).unwrap();
    (directory, Arc::new(table))
}

/// Rows that count up in the first column. The second holds NULL, or the hundreds of the
/// row, so that no row group but the first has a value below 2000.
fn create_rows(row_count: usize) -> RecordBatch {
    let rows = 0..row_count as i64;
    let hundreds = rows.clone().map(|row| (row % 3 != 0).then_some(row / 100));
    let text = rows.clone().map(|row| format!("text of row {row}"));
    RecordBatch::try_from_iter([
        (
            "row",
            Arc::new(Int64Array::from_iter_values(rows)) as ArrayRef,
        ),
        ("hundreds", Arc::new(Int64Array::from_iter(hundreds))),
        ("text", Arc::new(StringViewArray::from_iter_values(text))),
    ])
    .unwrap()
}

/// The rows of all `batches`, in the order of their first column.
fn sort_rows(batches: &[RecordBatch]) -> RecordBatch {
    let rows = concat_batches(&batches[0].schema(), batches).unwrap();
    let order = sort_to_indices(rows.column(0), None, None).unwrap();
    take_record_batch(&rows, &order).unwrap()
}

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
