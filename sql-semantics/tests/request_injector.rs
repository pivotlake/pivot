//! Scans a Parquet file for requests that are all there before the scan starts.

mod common;

use arrow_array::RecordBatch;
use common::{ROWS_PER_ROW_GROUP, create_rows, sort_rows, write_table};
use dispatch::{Dispatch, copy_out};
use parquet_engine::ParquetTable;
use sql_semantics::examples::return_rows::turn_pages_into_rows;
use sql_semantics::scan::parquet_scan::ParquetScan;
use sql_semantics::scan::scan_operators::Table;
use sql_semantics::scan::table_reads::{ReadRequest, RowSelection};
use std::ops::Range;
use std::sync::Arc;
use vstd::prelude::Ghost;

/// Runs a scan for the `first` requests, and for those `sent` by one worker before it
/// closes. Returns each batch with the columns its request asked for.
fn scan(
    dispatch: &Dispatch,
    table: &Arc<ParquetTable>,
    first: Vec<ReadRequest>,
    sent: Vec<ReadRequest>,
) -> Vec<(Vec<usize>, RecordBatch)> {
    let scan = ParquetScan::new(dispatch.dispatcher(), table.clone()).unwrap();
    let (injector, mut senders) = scan.create_injector(first, Ghost::assume_new());
    for request in sent {
        senders[0].send(request);
    }
    for sender in &mut senders {
        sender.close();
    }
    let batches = turn_pages_into_rows(
        scan.read_pages(injector),
        scan.create_range_cutters(),
        scan.create_decoders(),
        Ghost::assume_new(),
        Ghost::assume_new(),
    );
    let batches = batches.into_spec().map_each(|located| {
        let columns = located.location.request.columns().to_vec();
        Ok((columns, copy_out(&located.batch)?))
    });
    batches.collect().unwrap()
}

fn request_row_groups(row_groups: Range<usize>) -> Vec<ReadRequest> {
    let requests = row_groups.map(|row_group| ReadRequest {
        row_group,
        columns: vec![0, 1, 2],
        selection: RowSelection::All,
    });
    requests.collect()
}

#[test]
fn reads_the_initial_requests_after_closing() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let rows = create_rows(3 * ROWS_PER_ROW_GROUP);
    let (_directory, table) = write_table(&dispatch, &rows);

    let batches = scan(&dispatch, &table, request_row_groups(0..3), vec![]);
    dispatch.exit();

    let batches: Vec<_> = batches.into_iter().map(|(_, batch)| batch).collect();
    assert_eq!(sort_rows(&batches), rows);
}

#[test]
fn reads_what_a_worker_sent_before_closing() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let rows = create_rows(12 * ROWS_PER_ROW_GROUP);
    let (_directory, table) = write_table(&dispatch, &rows);

    let batches = scan(&dispatch, &table, vec![], request_row_groups(0..12));
    dispatch.exit();

    let batches: Vec<_> = batches.into_iter().map(|(_, batch)| batch).collect();
    assert_eq!(sort_rows(&batches), rows);
}

#[test]
fn a_batch_has_its_request_when_two_begin_with_the_same_column() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let rows = create_rows(20_000);
    let (_directory, table) = write_table(&dispatch, &rows);
    let requests = [vec![0, 1], vec![0, 2]].map(|columns| ReadRequest {
        row_group: 0,
        columns,
        selection: RowSelection::All,
    });

    let batches = scan(&dispatch, &table, requests.into(), vec![]);
    dispatch.exit();

    for columns in [vec![0, 1], vec![0, 2]] {
        let of_request = batches
            .iter()
            .filter(|(asked_for, _)| *asked_for == columns);
        let of_request: Vec<_> = of_request.map(|(_, batch)| batch.clone()).collect();
        assert_eq!(sort_rows(&of_request), rows.project(&columns).unwrap());
    }
}
