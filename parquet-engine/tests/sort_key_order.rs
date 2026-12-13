//! The order a compaction gives its output rows, decided from the input
//! files' sort keys, and the requests it makes for the other columns.

use std::fs::File;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt32Type};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, RunArray, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dispatch::io::FileRange;
use dispatch::{DataFlowDispatcher, Dispatch};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::WriterProperties;
use parquet_engine::ParquetTable;
use parquet_engine::writing::compacting::{
    ColumnPagesRequest, SortKeyOrderError, order_sort_keys_spec,
};
use tempfile::TempDir;

/// A pool of four workers shared by this file's tests, so that merges run
/// on more than one worker.
fn test_dispatcher() -> &'static DataFlowDispatcher {
    static DISPATCH: OnceLock<Dispatch> = OnceLock::new();
    DISPATCH
        .get_or_init(|| Dispatch::spin_up(4, 64, None))
        .dispatcher()
}

/// A row group with the columns `key` and `second_key`. Each entry of
/// `keys` is one row.
fn row_group(keys: &[(Option<i64>, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, true),
        Field::new("second_key", DataType::Int64, false),
    ]));
    let first_keys: ArrayRef = Arc::new(Int64Array::from_iter(keys.iter().map(|key| key.0)));
    let second_keys: ArrayRef =
        Arc::new(Int64Array::from_iter_values(keys.iter().map(|key| key.1)));
    RecordBatch::try_new(schema, vec![first_keys, second_keys]).unwrap()
}

/// A row group with one row per entry of `keys`. `second_key` is 0 in
/// every row.
fn row_group_of_keys(keys: impl IntoIterator<Item = i64>) -> RecordBatch {
    let keys: Vec<(Option<i64>, i64)> = keys.into_iter().map(|key| (Some(key), 0)).collect();
    row_group(&keys)
}

/// Write each entry of `files` as one Parquet file with those row groups,
/// as `properties` says, and open all the files as one table.
fn write_table_with(
    files: &[Vec<RecordBatch>],
    properties: WriterProperties,
) -> (TempDir, Arc<ParquetTable>) {
    let directory = TempDir::new().unwrap();
    let mut paths = Vec::new();
    for (file, row_groups) in files.iter().enumerate() {
        let path = directory.path().join(format!("input-{file}.parquet"));
        let schema = row_groups[0].schema();
        let properties = Some(properties.clone());
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), schema, properties).unwrap();
        for row_group in row_groups {
            writer.write(row_group).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
        paths.push(path);
    }
    let table = ParquetTable::from_files(test_dispatcher(), &paths, &[]).unwrap();
    (directory, Arc::new(table))
}

/// Write each entry of `files` as one Parquet file with those row groups,
/// and open all the files as one table.
fn write_table(files: &[Vec<RecordBatch>]) -> (TempDir, Arc<ParquetTable>) {
    write_table_with(files, WriterProperties::default())
}

/// The merged rows, as the tests read them.
#[derive(Debug, Default)]
struct OrderedRows {
    /// Each sort column's values, in output order.
    sort_columns: Vec<Vec<Option<i64>>>,
    /// Which input row each output row is: the input row group and the
    /// position in it.
    input_rows: Vec<(u32, u32)>,
}

/// Merge the files of `table` by `sort_column_names`. Returns the rows in
/// output order.
///
/// The rows are read on a worker, because their memory has to be freed
/// there. The batches reach the test in any order, so they are put in
/// order by their place in the output.
///
/// The output row groups are large enough that every row is in the first
/// 16. So a column outside the sort key is asked for once, and the merge
/// never waits for a column to be written out.
fn order_rows(table: &Arc<ParquetTable>, sort_column_names: &[&str]) -> OrderedRows {
    let sort_column_names: Vec<String> = sort_column_names
        .iter()
        .map(|name| name.to_string())
        .collect();
    let sort_column_count = sort_column_names.len();
    let specs =
        order_sort_keys_spec(test_dispatcher(), table, &sort_column_names, 1_000_000).unwrap();
    let batches = specs.merged_rows.map_each(move |merged| {
        let rows = &merged.rows;
        let sort_columns: Vec<Vec<Option<i64>>> = (0..sort_column_count)
            .map(|column| {
                let values = rows.column(column).as_primitive::<Int64Type>();
                values.iter().collect()
            })
            .collect();
        // The row group column holds one value per run of equal row groups.
        let row_group_runs = rows.column(sort_column_count).as_any();
        let row_group_runs = row_group_runs
            .downcast_ref::<RunArray<Int32Type>>()
            .unwrap();
        let row_group_values = row_group_runs.values().as_primitive::<UInt32Type>();
        let all_rows: Vec<u32> = (0..rows.num_rows() as u32).collect();
        let value_of_row = row_group_runs.get_physical_indices(&all_rows).unwrap();
        let positions = rows.column(sort_column_count + 1);
        let positions = positions.as_primitive::<UInt32Type>().values();
        let input_rows: Vec<(u32, u32)> = value_of_row
            .into_iter()
            .zip(positions)
            .map(|(value, &position)| (row_group_values.value(value), position))
            .collect();
        Ok((merged.first_row, sort_columns, input_rows))
    });
    let mut batches = batches.collect().unwrap();
    batches.sort_by_key(|(first_row, _, _)| *first_row);

    let mut ordered = OrderedRows {
        sort_columns: vec![Vec::new(); sort_column_count],
        input_rows: Vec::new(),
    };
    for (_, sort_columns, input_rows) in batches {
        for (ordered_column, column) in ordered.sort_columns.iter_mut().zip(sort_columns) {
            ordered_column.extend(column);
        }
        ordered.input_rows.extend(input_rows);
    }
    ordered
}

/// The input rows of runs, each given as its input row group, the position
/// of its first row there, and its number of rows.
fn rows_of_runs(runs: &[(u32, u32, u32)]) -> Vec<(u32, u32)> {
    let rows = runs.iter().flat_map(|&(row_group, first_row, rows)| {
        (first_row..first_row + rows).map(move |position| (row_group, position))
    });
    rows.collect()
}

/// Merge the files of `table` by `key`, for output row groups of
/// `output_row_group_rows` rows, and return the requests made for the
/// other columns, ordered by row group and then by rows.
///
/// No column is recorded as written out, so this suits tables for which
/// few columns are asked for.
fn list_requests(
    table: &Arc<ParquetTable>,
    output_row_group_rows: usize,
) -> Vec<ColumnPagesRequest> {
    let sort_column_names = ["key".to_string()];
    let specs = order_sort_keys_spec(
        test_dispatcher(),
        table,
        &sort_column_names,
        output_row_group_rows,
    )
    .unwrap();
    let merged_rows = specs.merged_rows.map_each(|_| Ok(())).execute();
    let requests = specs.column_pages_requests.execute();
    let mut requests: Vec<ColumnPagesRequest> = requests.map(Result::unwrap).collect();
    merged_rows.collect().unwrap();
    requests.sort_by_key(|request| (request.row_group, request.rows.start));
    requests
}

/// The input row group and rows of each of `requests`.
fn list_requested_rows(requests: &[ColumnPagesRequest]) -> Vec<(usize, Range<u32>)> {
    let rows = requests
        .iter()
        .map(|request| (request.row_group, request.rows.clone()));
    rows.collect()
}

#[test]
fn rows_of_overlapping_files_come_out_in_key_order_with_the_input_rows_they_are() {
    let (_directory, table) = write_table(&[
        vec![row_group_of_keys([1, 4, 6, 9])],
        vec![row_group_of_keys([2, 3, 7])],
    ]);

    let rows = order_rows(&table, &["key"]);

    assert_eq!(rows.sort_columns[0], [1, 2, 3, 4, 6, 7, 9].map(Some));
    assert_eq!(
        rows.input_rows,
        rows_of_runs(&[(0, 0, 1), (1, 0, 2), (0, 1, 2), (1, 2, 1), (0, 3, 1)])
    );
}

#[test]
fn a_file_that_overlaps_only_a_later_row_group_of_another_is_merged_with_that_one() {
    let (_directory, table) = write_table(&[
        vec![row_group_of_keys(1..=10), row_group_of_keys(11..=20)],
        vec![row_group_of_keys(15..=18)],
    ]);

    let rows = order_rows(&table, &["key"]);

    let mut keys_in_order: Vec<i64> = (1..=20).chain(15..=18).collect();
    keys_in_order.sort();
    assert_eq!(
        rows.sort_columns[0],
        keys_in_order.into_iter().map(Some).collect::<Vec<_>>()
    );
    let rows_of_second_file: Vec<_> = rows
        .input_rows
        .iter()
        .filter(|(row_group, _)| *row_group == 2)
        .copied()
        .collect();
    assert_eq!(rows_of_second_file, rows_of_runs(&[(2, 0, 4)]));
}

#[test]
fn files_that_do_not_overlap_come_out_one_after_another() {
    let (_directory, table) = write_table(&[
        vec![row_group_of_keys([7, 8]), row_group_of_keys([9])],
        vec![row_group_of_keys([1, 2]), row_group_of_keys([3])],
    ]);

    let rows = order_rows(&table, &["key"]);

    assert_eq!(rows.sort_columns[0], [1, 2, 3, 7, 8, 9].map(Some));
    assert_eq!(
        rows.input_rows,
        rows_of_runs(&[(2, 0, 2), (3, 0, 1), (0, 0, 2), (1, 0, 1)])
    );
}

#[test]
fn rows_without_a_key_come_first_whatever_their_file_holds_after_them() {
    let (_directory, table) = write_table(&[
        vec![row_group(&[(None, 0), (Some(5), 0)])],
        vec![row_group(&[(Some(1), 0), (Some(2), 0)])],
    ]);

    let rows = order_rows(&table, &["key"]);

    assert_eq!(rows.sort_columns[0], [None, Some(1), Some(2), Some(5)]);
}

#[test]
fn rows_with_the_same_first_key_are_ordered_by_the_second() {
    let (_directory, table) = write_table(&[
        vec![row_group(&[(Some(1), 2), (Some(1), 5), (Some(2), 1)])],
        vec![row_group(&[(Some(1), 3), (Some(1), 4), (Some(2), 0)])],
    ]);

    let rows = order_rows(&table, &["key", "second_key"]);

    assert_eq!(rows.sort_columns[0], [1, 1, 1, 1, 2, 2].map(Some));
    assert_eq!(rows.sort_columns[1], [2, 3, 4, 5, 0, 1].map(Some));
}

#[test]
fn many_rows_of_many_files_come_out_in_key_order() {
    let file_count = 7;
    let rows_per_file = 30_000;
    let files: Vec<Vec<RecordBatch>> = (0..file_count)
        .map(|file| {
            let keys: Vec<i64> = (0..rows_per_file)
                .map(|row| row * file_count + file)
                .collect();
            let row_groups = keys.chunks(7_000);
            row_groups
                .map(|keys| row_group_of_keys(keys.iter().copied()))
                .collect()
        })
        .collect();
    let (_directory, table) = write_table(&files);

    let rows = order_rows(&table, &["key"]);

    let all_keys_in_order: Vec<Option<i64>> = (0..rows_per_file * file_count).map(Some).collect();
    assert_eq!(rows.sort_columns[0], all_keys_in_order);
}

#[test]
fn a_column_outside_the_sort_key_is_asked_for_by_the_rows_of_each_input_row_group() {
    let (_directory, table) = write_table(&[
        vec![row_group_of_keys([1, 4, 6, 9])],
        vec![row_group_of_keys([2, 3, 7])],
    ]);

    let requests = list_requests(&table, 100);

    assert_eq!(list_requested_rows(&requests), [(0, 0..4), (1, 0..3)]);
    assert!(requests.iter().all(|request| request.column == 1));
}

/// The output row groups are written 16 at a time. With one row per output
/// row group, the rows are asked for 16 at a time: 8 of each file.
#[test]
fn a_column_is_asked_for_again_for_each_16_output_row_groups() {
    let (_directory, table) = write_table(&[
        vec![row_group_of_keys((0..20).map(|row| row * 2))],
        vec![row_group_of_keys((0..20).map(|row| row * 2 + 1))],
    ]);

    let requests = list_requests(&table, 1);

    assert_eq!(
        list_requested_rows(&requests),
        [
            (0, 0..8),
            (0, 8..16),
            (0, 16..20),
            (1, 0..8),
            (1, 8..16),
            (1, 16..20)
        ]
    );
}

/// Five columns are asked for before any is written out. With one row per
/// output row group and one column outside the sort key, that is the first
/// 80 output rows: 40 of each file.
#[test]
fn the_sixth_column_is_asked_for_once_a_column_has_been_written_out() {
    let (_directory, table) = write_table(&[
        vec![row_group_of_keys((0..56).map(|row| row * 2))],
        vec![row_group_of_keys((0..56).map(|row| row * 2 + 1))],
    ]);
    let sort_column_names = ["key".to_string()];
    let specs = order_sort_keys_spec(test_dispatcher(), &table, &sort_column_names, 1).unwrap();
    let merged_rows = specs.merged_rows.map_each(|_| Ok(())).execute();
    let mut requests = specs.column_pages_requests.execute().map(Result::unwrap);

    let mut first_requests: Vec<ColumnPagesRequest> = requests.by_ref().take(10).collect();
    specs.flushed_columns.add_flushed_column();
    specs.flushed_columns.add_flushed_column();
    let mut later_requests: Vec<ColumnPagesRequest> = requests.collect();
    merged_rows.collect().unwrap();

    first_requests.sort_by_key(|request| (request.rows.start, request.row_group));
    later_requests.sort_by_key(|request| (request.rows.start, request.row_group));
    assert_eq!(first_requests.len(), 10);
    assert_eq!(first_requests[9].rows, 32..40);
    assert_eq!(
        list_requested_rows(&later_requests),
        [(0, 40..48), (1, 40..48), (0, 48..56), (1, 48..56)]
    );
}

/// A column of long texts has several pages in a row group. The test finds
/// the pages that hold the rows asked for in the file's own offset index.
#[test]
fn a_request_names_the_whole_pages_that_hold_its_rows() {
    let row_count = 40_000;
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("text", DataType::Utf8, false),
    ]));
    let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(0..row_count));
    let texts: Vec<String> = (0..row_count).map(|row| format!("{row:0>100}")).collect();
    let texts: ArrayRef = Arc::new(StringArray::from(texts));
    let rows = RecordBatch::try_new(schema, vec![keys, texts]).unwrap();
    let (directory, table) = write_table(&[vec![rows]]);

    let requests = list_requests(&table, 1_000);

    let file = File::open(directory.path().join("input-0.parquet")).unwrap();
    let options = ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Required);
    let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options).unwrap();
    let pages = reader.metadata().offset_index().unwrap()[0][1].page_locations();
    assert_eq!(
        list_requested_rows(&requests),
        [(0, 0..16_000), (0, 16_000..32_000), (0, 32_000..40_000)]
    );
    assert!(pages.len() > 3);
    for request in requests {
        let pages_of_rows: Vec<_> = pages
            .iter()
            .enumerate()
            .filter(|(page, location)| {
                let next_page_first_row = pages.get(page + 1).map(|next| next.first_row_index);
                location.first_row_index < request.rows.end as i64
                    && next_page_first_row.is_none_or(|row| row > request.rows.start as i64)
            })
            .map(|(_, location)| location)
            .collect();
        let first_page = pages_of_rows[0];
        let last_page = pages_of_rows[pages_of_rows.len() - 1];
        let pages_end = last_page.offset + last_page.compressed_page_size as i64;
        let leaf_pages = request.leaves[0].as_ref().unwrap();
        assert_eq!(leaf_pages.first_row as i64, first_page.first_row_index);
        assert_eq!(
            leaf_pages.data_pages,
            FileRange::new(
                first_page.offset as usize,
                (pages_end - first_page.offset) as usize
            )
        );
    }
}

#[test]
fn a_table_with_deleted_rows_is_refused() {
    let (_directory, mut table) = write_table(&[vec![row_group_of_keys([1, 2, 3])]]);
    let table_to_change = Arc::get_mut(&mut table).unwrap();
    let row_group_to_change = Arc::get_mut(&mut table_to_change.row_groups_mut()[0]).unwrap();
    row_group_to_change.deleted_rows = Some(Arc::new([1].into_iter().collect()));

    let outcome = order_sort_keys_spec(test_dispatcher(), &table, &["key".to_string()], 100);

    assert!(matches!(outcome, Err(SortKeyOrderError::DeletedRows)));
}

#[test]
fn a_table_with_a_file_that_has_no_offset_index_is_refused() {
    let properties = WriterProperties::builder()
        .set_offset_index_disabled(true)
        .build();
    let (_directory, table) = write_table_with(&[vec![row_group_of_keys([1, 2, 3])]], properties);

    let outcome = order_sort_keys_spec(test_dispatcher(), &table, &["key".to_string()], 100);

    assert!(matches!(
        outcome,
        Err(SortKeyOrderError::MissingOffsetIndex)
    ));
}
