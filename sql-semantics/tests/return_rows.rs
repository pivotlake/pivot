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
use sql_semantics::chain::ReturnsToWorker;
use sql_semantics::examples::return_rows::{Reader, turn_pages_into_rows};
use sql_semantics::parquet_scan::{
    UnsupportedScan, create_decoders, create_range_cutters, read_pages,
};
use sql_semantics::request_injector::{RequestInjector, RowsLeft};
use sql_semantics::step::WithInfo;
use sql_semantics::table_reads::{ReadRequest, RowSelection};
use std::collections::HashSet;
use std::fs::File;
use std::sync::Arc;
use tempfile::TempDir;

const WORKERS: usize = 4;
/// Fewer than workers, so that some workers can only decode what others read.
const ROW_GROUPS: usize = 2;
const ROWS_PER_ROW_GROUP: usize = 200_000;

/// Writes a file whose first column counts its rows, with several pages and decode
/// ranges in each row group.
fn write_table(dispatch: &Dispatch) -> (TempDir, Arc<ParquetTable>) {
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
    (directory, Arc::new(table))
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

/// Runs the scan `injector` has the requests of. Each batch goes to `handle_batch` on
/// the worker it was returned to, and what that returns comes out.
fn run_scan<T: Send + 'static>(
    dispatch: &Dispatch,
    injector: &RequestInjector,
    rows_left: &RowsLeft,
    handle_batch: impl Fn(RecordBatch, usize) -> T + Clone + Send + 'static,
) -> Vec<T> {
    let handlers = (0..WORKERS).map(|worker| {
        let (rows_left, handle_batch) = (rows_left.clone(), handle_batch.clone());
        MapFactory(move |ToReader(batch)| {
            let row_count = batch.item.num_rows();
            let handled = handle_batch(copy_out(&batch.item)?, worker);
            rows_left.mark_handled(row_count);
            Ok(handled)
        })
    });
    turn_pages_into_rows(
        read_pages(dispatch.dispatcher(), injector),
        create_range_cutters(WORKERS),
        create_decoders(WORKERS),
    )
    .into_spec()
    .map_each(|batch| Ok(ToReader(batch)))
    .chain(
        return_to_worker_mpsc(WORKERS).into_iter().collect(),
        handlers.collect(),
    )
    .collect()
    .unwrap()
}

#[test]
fn every_row_of_a_table_reaches_the_worker_that_read_it() {
    let dispatch = Dispatch::spin_up(WORKERS, 256, None);
    let (_directory, table) = write_table(&dispatch);
    let rows_left = RowsLeft::default();
    let injector = RequestInjector::new(table.clone(), WORKERS, &rows_left).unwrap();
    (0..ROW_GROUPS).for_each(|row_group| {
        injector.send_first(ReadRequest {
            row_group,
            columns: vec![0, 1, 2],
            selection: RowSelection::All,
        });
    });

    let received = run_scan(&dispatch, &injector, &rows_left, |batch, worker| {
        (batch, worker)
    });
    let columns = Projection::columns([0, 1, 2]);
    let scanned = table_input(dispatch.dispatcher(), &table, columns, false)
        .collect()
        .unwrap();
    dispatch.exit();

    let batches: Vec<_> = received.iter().map(|(batch, _)| batch.clone()).collect();
    assert_eq!(sort_rows(&batches), sort_rows(&scanned));
    let row_groups_and_workers: HashSet<_> = received
        .iter()
        .map(|(batch, worker)| {
            let row = batch.read::<i64>(0, 0).unwrap() as usize;
            (row / ROWS_PER_ROW_GROUP, *worker)
        })
        .collect();
    assert_eq!(row_groups_and_workers.len(), ROW_GROUPS);
}

/// Row 7 of each row group asks for its own text.
#[test]
fn a_request_sent_while_the_scan_runs_is_read_by_the_worker_that_sent_it() {
    let dispatch = Dispatch::spin_up(WORKERS, 256, None);
    let (_directory, table) = write_table(&dispatch);
    let rows_left = RowsLeft::default();
    let injector = RequestInjector::new(table, WORKERS, &rows_left).unwrap();
    let read_row_7 = |row_group, column| ReadRequest {
        row_group,
        columns: vec![column],
        selection: RowSelection::Positions(vec![7]),
    };
    (0..ROW_GROUPS).for_each(|row_group| injector.send_first(read_row_7(row_group, 0)));

    let own_injector = injector.clone();
    let mut received = run_scan(&dispatch, &injector, &rows_left, move |batch, worker| {
        if batch.schema().field(0).name() == "text" {
            let text = batch.read::<&[u8]>(0, 0).unwrap();
            return (String::from_utf8(text.to_vec()).unwrap(), worker);
        }
        let row = batch.read::<i64>(0, 0).unwrap();
        own_injector.send(worker, read_row_7(row as usize / ROWS_PER_ROW_GROUP, 2));
        (format!("text of row {row}"), worker)
    });
    dispatch.exit();

    received.sort();
    let texts: Vec<_> = received.iter().map(|(text, _)| text.as_str()).collect();
    let (first, second) = ("text of row 200007", "text of row 7");
    assert_eq!(texts, [first, first, second, second]);
    assert_eq!(received[0], received[1]);
    assert_eq!(received[2], received[3]);
}

#[test]
fn a_table_with_deleted_rows_is_refused() {
    let dispatch = Dispatch::spin_up(1, 64, None);
    let (_directory, table) = write_table(&dispatch);
    let mut table = Arc::unwrap_or_clone(table);
    let row_group = Arc::make_mut(&mut table.row_groups_mut()[1]);
    row_group.deleted_rows = Some(Arc::new([row_group.file_row_offset].into_iter().collect()));

    let injector = RequestInjector::new(Arc::new(table), 1, &RowsLeft::default());

    assert_eq!(injector.err(), Some(UnsupportedScan::DeletedRows));
    dispatch.exit();
}
