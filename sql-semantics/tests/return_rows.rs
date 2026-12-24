//! Runs the proved setup of a scan on several workers, over a Parquet file.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use arrow_ord::sort::sort_to_indices;
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use dispatch::{Dispatch, MapFactory, Projection, WorkerIdOutput, copy_out, return_to_worker_mpsc};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use parquet_engine::{ParquetTable, table_input};
use sql_semantics::batch::Batch;
use sql_semantics::chain::{Chain, ReturnsToWorker};
use sql_semantics::examples::return_rows::{Reader, turn_pages_into_rows};
use sql_semantics::parquet_scan::{
    UnsupportedScan, create_decoders, create_range_cutters, read_pages,
};
use sql_semantics::step::WithInfo;
use std::collections::HashMap;
use std::fs::File;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

const WORKERS: usize = 4;
/// Fewer than workers, so that some workers can only decode what others read.
const ROW_GROUPS: usize = 2;
const ROWS_PER_ROW_GROUP: usize = 200_000;

/// Writes a file whose first column counts its rows, with several pages and decode
/// ranges in each row group.
fn write_table(dispatch: &Dispatch) -> (TempDir, ParquetTable) {
    let rows = 0..(ROW_GROUPS * ROWS_PER_ROW_GROUP) as i64;
    let nullable = rows.clone().map(|row| (row % 3 != 0).then_some(row % 100));
    let text = rows.clone().map(|row| format!("text of row {row}"));
    let batch = RecordBatch::try_from_iter([
        (
            "row",
            Arc::new(Int64Array::from_iter_values(rows)) as ArrayRef,
        ),
        ("nullable", Arc::new(Int64Array::from_iter(nullable))),
        ("text", Arc::new(StringViewArray::from_iter_values(text))),
    ])
    .unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_ROW_GROUP))
        .set_data_page_row_count_limit(7_000)
        .set_write_batch_size(1_000)
        .build();
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("data.parquet");
    let file = File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let table = ParquetTable::from_files(dispatch.dispatcher(), &[path], &[]).unwrap();
    (directory, table)
}

/// The rows of all `batches`, in the order of their first column.
fn sort_rows(batches: &[RecordBatch]) -> RecordBatch {
    let rows = concat_batches(&batches[0].schema(), batches).unwrap();
    let order = sort_to_indices(rows.column(0), None, None).unwrap();
    take_record_batch(&rows, &order).unwrap()
}

struct ToReader(WithInfo<Reader, RecordBatch>);

impl WorkerIdOutput for ToReader {
    fn worker_id(&self) -> usize {
        self.0.worker_id()
    }
}

#[test]
fn every_row_of_a_table_reaches_the_worker_that_read_it() {
    let dispatch = Dispatch::spin_up(WORKERS, 256, None);
    let (_directory, table) = write_table(&dispatch);
    let table = Arc::new(table);
    let columns = Projection::columns([0, 1, 2]);
    let readers = Arc::new(Mutex::new(HashMap::new()));
    let seen_readers = readers.clone();

    let pages = read_pages(dispatch.dispatcher(), &table, columns.clone()).unwrap();
    let pages = pages.into_spec().map_each(move |page| {
        let row_group = page.query_row_group_metadata.row_group_index;
        seen_readers
            .lock()
            .unwrap()
            .insert(row_group, page.worker_id);
        Ok(page)
    });
    let received = turn_pages_into_rows(
        Chain::from_spec(pages),
        create_range_cutters(WORKERS),
        create_decoders(WORKERS),
    )
    .into_spec()
    .map_each(|batch| Ok(ToReader(batch)))
    .chain(
        return_to_worker_mpsc(WORKERS).into_iter().collect(),
        (0..WORKERS)
            .map(|worker| MapFactory(move |ToReader(batch)| Ok((copy_out(&batch.item)?, worker))))
            .collect(),
    )
    .collect()
    .unwrap();
    let scanned = table_input(dispatch.dispatcher(), &table, columns, false)
        .collect()
        .unwrap();
    dispatch.exit();

    let readers = readers.lock().unwrap();
    for (batch, worker) in &received {
        let row_group = batch.read_integer(0, 0).unwrap() as usize / ROWS_PER_ROW_GROUP;
        assert_eq!(readers[&row_group], *worker);
    }
    let batches: Vec<_> = received.into_iter().map(|(batch, _)| batch).collect();
    let rows = sort_rows(&batches);
    assert_eq!(rows.num_rows(), ROW_GROUPS * ROWS_PER_ROW_GROUP);
    assert_eq!(rows, sort_rows(&scanned));
}

#[test]
fn a_table_with_deleted_rows_is_refused() {
    let dispatch = Dispatch::spin_up(1, 64, None);
    let (_directory, mut table) = write_table(&dispatch);
    let row_group = Arc::make_mut(&mut table.row_groups_mut()[1]);
    row_group.deleted_rows = Some(Arc::new([row_group.file_row_offset].into_iter().collect()));

    let pages = read_pages(
        dispatch.dispatcher(),
        &Arc::new(table),
        Projection::columns([0]),
    );

    assert_eq!(pages.err(), Some(UnsupportedScan::DeletedRows));
    dispatch.exit();
}
