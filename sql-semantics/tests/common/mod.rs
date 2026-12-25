//! A table that the tests write to a Parquet file.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use arrow_ord::sort::sort_to_indices;
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use dispatch::Dispatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use parquet_engine::ParquetTable;
use std::fs::File;
use std::sync::Arc;
use tempfile::TempDir;

pub const ROWS_PER_ROW_GROUP: usize = 200_000;

/// Writes `batch` with several pages and decode ranges in each row group.
pub fn write_table(dispatch: &Dispatch, batch: &RecordBatch) -> (TempDir, Arc<ParquetTable>) {
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_ROW_GROUP))
        .set_data_page_row_count_limit(7_000)
        .set_write_batch_size(1_000)
        .set_compression(Compression::SNAPPY)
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
#[allow(
    dead_code,
    reason = "each test file is compiled on its own, and not all use it"
)]
pub fn create_rows(row_count: usize) -> RecordBatch {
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
pub fn sort_rows(batches: &[RecordBatch]) -> RecordBatch {
    let rows = concat_batches(&batches[0].schema(), batches).unwrap();
    let order = sort_to_indices(rows.column(0), None, None).unwrap();
    take_record_batch(&rows, &order).unwrap()
}
