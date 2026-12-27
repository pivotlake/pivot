//! Scans a Parquet file for requests that are all there before the scan starts.

mod common;

use arrow_array::RecordBatch;
use common::{ROWS_PER_ROW_GROUP, create_rows, sort_rows, write_table};
use dispatch::{Dispatch, Projection, copy_out};
use parquet_engine::{
    ParquetTable, PushedPredicate, QueryRowGroupMetadata, RowSelection, equality_predicates,
};
use sql_semantics::examples::return_rows::turn_pages_into_rows;
use sql_semantics::scan::predicate::create_predicate;
use sql_semantics::scan::request_injector::RequestInjector;
use sql_semantics::sql::compare_type::CompareType;
use std::ops::Range;
use std::sync::Arc;
use vstd::prelude::Ghost;

/// Runs a scan for the `first` requests, and for those `sent` by one worker before it
/// closes. Returns each batch with the columns its request asked for. A row group is left out
/// if none of its rows passes `conditions`.
fn scan(
    dispatch: &Dispatch,
    table: &Arc<ParquetTable>,
    first: Vec<QueryRowGroupMetadata>,
    sent: Vec<QueryRowGroupMetadata>,
    conditions: &[PushedPredicate],
) -> Vec<(Vec<usize>, RecordBatch)> {
    let dispatcher = dispatch.dispatcher();
    let (injector, mut senders) =
        RequestInjector::create(dispatcher, table, first, Ghost::assume_new());
    for request in sent {
        senders[0].send(request);
    }
    for sender in &mut senders {
        sender.close();
    }
    let batches = turn_pages_into_rows(
        injector.read_pages(dispatcher),
        Ghost::assume_new(),
        Arc::new(equality_predicates(conditions)),
    );
    let batches = batches.map_each(|located| {
        let columns = &located.location.request.projection().column_indices;
        Ok((columns.clone(), copy_out(&located.batch)?))
    });
    batches.collect().unwrap()
}

/// Requests `columns` of all rows of each row group.
fn request_row_groups(
    table: &ParquetTable,
    row_groups: Range<usize>,
    columns: Vec<usize>,
) -> Vec<QueryRowGroupMetadata> {
    let columns = Arc::new(Projection::columns(columns));
    row_groups
        .map(|row_group| {
            QueryRowGroupMetadata::new(table, row_group, RowSelection::All, columns.clone())
        })
        .collect()
}

#[test]
fn reads_the_initial_requests_after_closing() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let rows = create_rows(3 * ROWS_PER_ROW_GROUP);
    let (_directory, table) = write_table(&dispatch, &rows);
    let requests = request_row_groups(&table, 0..3, vec![0, 1, 2]);

    let batches = scan(&dispatch, &table, requests, vec![], &[]);
    dispatch.exit();

    let batches: Vec<_> = batches.into_iter().map(|(_, batch)| batch).collect();
    assert_eq!(sort_rows(&batches), rows);
}

#[test]
fn reads_what_a_worker_sent_before_closing() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let rows = create_rows(12 * ROWS_PER_ROW_GROUP);
    let (_directory, table) = write_table(&dispatch, &rows);
    let requests = request_row_groups(&table, 0..12, vec![0, 1, 2]);

    let batches = scan(&dispatch, &table, vec![], requests, &[]);
    dispatch.exit();

    let batches: Vec<_> = batches.into_iter().map(|(_, batch)| batch).collect();
    assert_eq!(sort_rows(&batches), rows);
}

#[test]
fn a_batch_has_its_request_when_two_begin_with_the_same_column() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let rows = create_rows(20_000);
    let (_directory, table) = write_table(&dispatch, &rows);
    let requests =
        [vec![0, 1], vec![0, 2]].map(|columns| request_row_groups(&table, 0..1, columns));

    let batches = scan(&dispatch, &table, requests.concat(), vec![], &[]);
    dispatch.exit();

    for columns in [vec![0, 1], vec![0, 2]] {
        let of_request = batches
            .iter()
            .filter(|(asked_for, _)| *asked_for == columns);
        let of_request: Vec<_> = of_request.map(|(_, batch)| batch.clone()).collect();
        assert_eq!(sort_rows(&of_request), rows.project(&columns).unwrap());
    }
}

#[test]
fn leaves_out_row_groups_whose_dictionary_does_not_have_the_value() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let rows = create_rows(3 * ROWS_PER_ROW_GROUP);
    let (_directory, table) = write_table(&dispatch, &rows);
    let (first, sent) = (0..2, 2..3);
    let [first, sent] = [first, sent].map(|groups| request_row_groups(&table, groups, vec![0, 1]));
    // The second column has it in the last row group only.
    let equal = create_predicate(&table, 1, CompareType::Equal, 4_321_i64).unwrap();

    let batches = scan(&dispatch, &table, first, sent, &[equal]);
    dispatch.exit();

    let batches: Vec<_> = batches.into_iter().map(|(_, batch)| batch).collect();
    let last = rows.slice(2 * ROWS_PER_ROW_GROUP, ROWS_PER_ROW_GROUP);
    assert_eq!(sort_rows(&batches), last.project(&[0, 1]).unwrap());
}
