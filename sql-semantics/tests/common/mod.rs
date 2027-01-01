//! A table that the tests write to a Parquet file.

#[allow(dead_code, reason = "not every test file uses it")]
pub mod decoded_tables;
#[allow(dead_code, reason = "not every test file uses it")]
pub mod documents;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray};
use arrow_ord::sort::sort_to_indices;
use arrow_schema::Schema;
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use dispatch::{Dispatch, values_input};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{WriterProperties, WriterPropertiesBuilder};
use parquet_engine::ParquetTable;
use parquet_engine::writing::{
    Partitioning, ROW_GROUP_ROWS, encode_record_batches_spec, unshred_batches_spec,
};
use std::fs::File;
use std::sync::Arc;
use tempfile::TempDir;

pub const ROWS_PER_ROW_GROUP: usize = 200_000;

/// Writes `batch` with several pages and decode ranges in each row group.
#[allow(dead_code, reason = "not every test file uses it")]
pub fn write_table(dispatch: &Dispatch, batch: &RecordBatch) -> (TempDir, Arc<ParquetTable>) {
    write_table_with(dispatch, batch, |properties| properties)
}

/// The same, with other properties of the file.
pub fn write_table_with(
    dispatch: &Dispatch,
    batch: &RecordBatch,
    change: impl Fn(WriterPropertiesBuilder) -> WriterPropertiesBuilder,
) -> (TempDir, Arc<ParquetTable>) {
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_ROW_GROUP))
        .set_data_page_row_count_limit(7_000)
        .set_write_batch_size(1_000)
        .set_compression(Compression::SNAPPY);
    let properties = change(properties).build();
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("data.parquet");
    let file = File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties)).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    let table = ParquetTable::from_files(dispatch.dispatcher(), &[path], &[]).unwrap();
    (directory, Arc::new(table))
}

/// The same with the writer that pivot itself writes tables with.
#[allow(dead_code, reason = "not every test file uses it")]
pub fn write_table_with_pivot(
    dispatch: &Dispatch,
    batch: &RecordBatch,
) -> (TempDir, Arc<ParquetTable>) {
    let batches = values_input(dispatch.dispatcher(), vec![batch.clone()]).record_batches();
    let files = encode_record_batches_spec(
        unshred_batches_spec(batches),
        batch.schema(),
        Partitioning::by_columns(&[]),
        Arc::from([]),
        ROW_GROUP_ROWS,
        usize::MAX,
    );
    let files =
        files.map_each(|file| Ok(file.bytes.runs().flatten().copied().collect::<Vec<u8>>()));
    let directory = TempDir::new().unwrap();
    let paths = files.collect().unwrap().into_iter().enumerate();
    let paths = paths.map(|(i, bytes)| {
        let path = directory.path().join(format!("{i}.parquet"));
        std::fs::write(&path, bytes).unwrap();
        path
    });
    let paths = Vec::from_iter(paths);
    let table = ParquetTable::from_files(dispatch.dispatcher(), &paths, &[]).unwrap();
    (directory, Arc::new(table))
}

/// Rows that count up in the first column. The second holds NULL, or the hundreds of the
/// row, so that no row group but the first has a value below 2000.
#[allow(dead_code, reason = "not every test file uses it")]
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

pub fn join_batches(batches: &[RecordBatch]) -> RecordBatch {
    // A column can be declared to have no NULLs in one batch, and still have some in others.
    let fields = batches[0].schema_ref().fields().iter().enumerate();
    let fields = fields.map(|(i, field)| {
        let has_nulls = batches.iter().any(|batch| batch.column(i).null_count() > 0);
        let is_nullable = field.is_nullable() || has_nulls;
        field.as_ref().clone().with_nullable(is_nullable)
    });
    let schema = Schema::new(Vec::from_iter(fields));
    concat_batches(&Arc::new(schema), batches).unwrap()
}

/// The rows of all `batches`, in the order of their first column.
#[allow(dead_code, reason = "not every test file uses it")]
pub fn sort_rows(batches: &[RecordBatch]) -> RecordBatch {
    let rows = join_batches(batches);
    let order = sort_to_indices(rows.column(0), None, None).unwrap();
    take_record_batch(&rows, &order).unwrap()
}

/// Log rows with one second between each. Every eleventh has no service, and every
/// thirteenth no time.
#[allow(dead_code, reason = "not every test file uses it")]
pub fn create_log_rows(row_count: usize) -> RecordBatch {
    let rows = 0..row_count as i64;
    let times = rows
        .clone()
        .map(|row| (row % 13 != 0).then_some(row * 1_000_000));
    let services = rows.clone().map(|row| {
        (row % 11 != 0).then(|| match row % 4 {
            0 => format!("instance {}", row % 5_000),
            other => format!("service {other}"),
        })
    });
    let messages = rows.map(|row| format!("message {row}"));
    RecordBatch::try_from_iter([
        (
            "message",
            Arc::new(StringViewArray::from_iter_values(messages)) as ArrayRef,
        ),
        ("service", Arc::new(StringViewArray::from_iter(services))),
        (
            "time",
            Arc::new(TimestampMicrosecondArray::from_iter(times)),
        ),
    ])
    .unwrap()
}
