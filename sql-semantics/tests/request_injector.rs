//! Scans a Parquet file for requests that are all there before the scan starts.

mod common;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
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

/// A batch that came back, with what it says about its request.
struct Answer {
    columns: Vec<usize>,
    /// Which of the requested rows its first one is.
    first_row: u32,
    batch: RecordBatch,
}

/// Runs a scan for the `first` requests, and for those `sent` by one worker before it
/// closes. A row group is left out if none of its rows passes `conditions`.
fn scan(
    dispatch: &Dispatch,
    table: &Arc<ParquetTable>,
    first: Vec<QueryRowGroupMetadata>,
    sent: Vec<QueryRowGroupMetadata>,
    conditions: &[PushedPredicate],
) -> Vec<Answer> {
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
    let answers = batches.map_each(|located| {
        let columns = &located.location.request.projection().column_indices;
        Ok(Answer {
            columns: columns.clone(),
            first_row: located.location.first_row,
            batch: copy_out(&located.batch)?,
        })
    });
    answers.collect().unwrap()
}

fn sort_answers(answers: &[Answer]) -> RecordBatch {
    let batches = answers.iter().map(|answer| answer.batch.clone());
    sort_rows(&Vec::from_iter(batches))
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

    let answers = scan(&dispatch, &table, requests, vec![], &[]);
    dispatch.exit();

    assert_eq!(sort_answers(&answers), rows);
}

#[test]
fn reads_what_a_worker_sent_before_closing() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let rows = create_rows(12 * ROWS_PER_ROW_GROUP);
    let (_directory, table) = write_table(&dispatch, &rows);
    let requests = request_row_groups(&table, 0..12, vec![0, 1, 2]);

    let answers = scan(&dispatch, &table, vec![], requests, &[]);
    dispatch.exit();

    assert_eq!(sort_answers(&answers), rows);
}

#[test]
fn a_batch_has_its_request_when_two_begin_with_the_same_column() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let rows = create_rows(20_000);
    let (_directory, table) = write_table(&dispatch, &rows);
    let requests =
        [vec![0, 1], vec![0, 2]].map(|columns| request_row_groups(&table, 0..1, columns));

    let answers = scan(&dispatch, &table, requests.concat(), vec![], &[]);
    dispatch.exit();

    for columns in [vec![0, 1], vec![0, 2]] {
        let of_request = answers.iter().filter(|answer| answer.columns == columns);
        let of_request: Vec<_> = of_request.map(|answer| answer.batch.clone()).collect();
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

    let answers = scan(&dispatch, &table, first, sent, &[equal]);
    dispatch.exit();

    let last = rows.slice(2 * ROWS_PER_ROW_GROUP, ROWS_PER_ROW_GROUP);
    assert_eq!(sort_answers(&answers), last.project(&[0, 1]).unwrap());
}

/// An operator tells by their count which of the requested rows arrived, so none can be missing.
#[test]
fn returns_every_row_of_a_row_group_that_has_the_value() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let numbers = Int64Array::from_iter_values(0..1_000);
    let texts = StringViewArray::from_iter_values((0..1_000).map(|row| ["even", "odd"][row % 2]));
    let columns: [(_, ArrayRef); 2] = [("row", Arc::new(numbers)), ("text", Arc::new(texts))];
    let rows = RecordBatch::try_from_iter(columns).unwrap();
    let (_directory, table) = write_table(&dispatch, &rows);
    let requests = request_row_groups(&table, 0..1, vec![0, 1]);
    let equal = create_predicate(&table, 1, CompareType::Equal, b"odd".as_slice()).unwrap();

    let answers = scan(&dispatch, &table, requests, vec![], &[equal]);
    dispatch.exit();

    assert_eq!(sort_answers(&answers), rows);
}

#[test]
fn a_batch_says_which_of_the_requested_rows_it_has() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directory, table) = write_table(&dispatch, &create_rows(100_000));
    let every_third = (10_000..90_000).step_by(3).collect();
    let selections = [
        RowSelection::Range(10_000..90_000),
        RowSelection::Indices(every_third),
    ];

    for (selection, step) in selections.into_iter().zip([1, 3]) {
        let columns = Arc::new(Projection::columns(vec![0]));
        let request = QueryRowGroupMetadata::new(&table, 0, selection, columns);
        let answers = scan(&dispatch, &table, vec![request], vec![], &[]);

        for Answer {
            first_row, batch, ..
        } in answers
        {
            let numbers = batch.column(0).as_primitive::<Int64Type>();
            assert_eq!(numbers.value(0), 10_000 + i64::from(first_row) * step);
        }
    }
    dispatch.exit();
}
