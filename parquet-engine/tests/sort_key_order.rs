//! The order a compaction gives its output rows, decided from the input
//! files' sort keys. Each output row group has its sort columns in output
//! order, and runs that say which input rows its rows are.

use std::fs::File;
use std::sync::{Arc, OnceLock};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use dispatch::{DataFlowDispatcher, Dispatch};
use parquet::arrow::ArrowWriter;
use parquet_engine::ParquetTable;
use parquet_engine::writing::compacting::{InputRun, SortKeyOrderError, order_sort_keys_spec};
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
/// and open all the files as one table.
fn write_table(files: &[Vec<RecordBatch>]) -> (TempDir, Arc<ParquetTable>) {
    let directory = TempDir::new().unwrap();
    let mut paths = Vec::new();
    for (file, row_groups) in files.iter().enumerate() {
        let path = directory.path().join(format!("input-{file}.parquet"));
        let schema = row_groups[0].schema();
        let mut writer = ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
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

/// One output row group, as the tests read it.
#[derive(Debug)]
struct OrderedRowGroup {
    row_group: usize,
    /// The row group's sort columns, in sort order.
    sort_columns: Vec<Vec<Option<i64>>>,
    runs: Vec<InputRun>,
}

/// Merge the files of `table` by `sort_column_names` into output row
/// groups of `row_group_rows` rows. Returns them in output order.
///
/// The keys are read on a worker, because their memory has to be freed
/// there.
fn order_rows(
    table: &Arc<ParquetTable>,
    sort_column_names: &[&str],
    row_group_rows: usize,
) -> Vec<OrderedRowGroup> {
    let sort_column_names: Vec<String> = sort_column_names
        .iter()
        .map(|name| name.to_string())
        .collect();
    let sort_column_count = sort_column_names.len();
    let row_groups =
        order_sort_keys_spec(test_dispatcher(), table, &sort_column_names, row_group_rows)
            .unwrap()
            .map_each(move |row_group| {
                let sort_columns = (0..sort_column_count).map(|column| {
                    let batches = row_group.sort_keys.iter();
                    let values = batches.flat_map(|batch| {
                        let values = batch.column(column).as_primitive::<Int64Type>();
                        values.iter().collect::<Vec<Option<i64>>>()
                    });
                    values.collect()
                });
                Ok(OrderedRowGroup {
                    row_group: row_group.row_group,
                    sort_columns: sort_columns.collect(),
                    runs: row_group.runs.clone(),
                })
            });
    let mut row_groups = row_groups.collect().unwrap();
    row_groups.sort_by_key(|row_group| row_group.row_group);
    row_groups
}

/// The first sort column of every row of `row_groups`, in output order.
fn list_keys(row_groups: &[OrderedRowGroup]) -> Vec<Option<i64>> {
    let keys = row_groups
        .iter()
        .flat_map(|row_group| &row_group.sort_columns[0]);
    keys.copied().collect()
}

/// Runs, each given as its input row group, the position of its first row
/// there, and its number of rows.
fn runs(runs: &[(u32, u32, u32)]) -> Vec<InputRun> {
    let runs = runs.iter().map(|&(row_group, first_row, rows)| InputRun {
        row_group,
        first_row,
        rows,
    });
    runs.collect()
}

#[test]
fn rows_of_overlapping_files_come_out_in_key_order_with_the_input_rows_they_are() {
    let (_directory, table) = write_table(&[
        vec![row_group_of_keys([1, 4, 6, 9])],
        vec![row_group_of_keys([2, 3, 7])],
    ]);

    let row_groups = order_rows(&table, &["key"], 100);

    assert_eq!(list_keys(&row_groups), [1, 2, 3, 4, 6, 7, 9].map(Some));
    assert_eq!(
        row_groups[0].runs,
        runs(&[(0, 0, 1), (1, 0, 2), (0, 1, 2), (1, 2, 1), (0, 3, 1)])
    );
}

#[test]
fn the_merged_rows_are_cut_into_output_row_groups_of_the_rows_asked_for() {
    let (_directory, table) = write_table(&[
        vec![row_group_of_keys([1, 4, 6, 9])],
        vec![row_group_of_keys([2, 3, 7])],
    ]);

    let row_groups = order_rows(&table, &["key"], 3);

    let keys_per_row_group: Vec<_> = row_groups
        .iter()
        .map(|row_group| row_group.sort_columns[0].clone())
        .collect();
    assert_eq!(
        keys_per_row_group,
        [
            [1, 2, 3].map(Some).to_vec(),
            [4, 6, 7].map(Some).to_vec(),
            vec![Some(9)]
        ]
    );
    assert_eq!(row_groups[2].runs, runs(&[(0, 3, 1)]));
}

#[test]
fn a_file_that_overlaps_only_a_later_row_group_of_another_is_merged_with_that_one() {
    let (_directory, table) = write_table(&[
        vec![row_group_of_keys(1..=10), row_group_of_keys(11..=20)],
        vec![row_group_of_keys(15..=18)],
    ]);

    let row_groups = order_rows(&table, &["key"], 100);

    let mut keys_in_order: Vec<i64> = (1..=20).chain(15..=18).collect();
    keys_in_order.sort();
    assert_eq!(
        list_keys(&row_groups),
        keys_in_order.into_iter().map(Some).collect::<Vec<_>>()
    );
    let runs_of_second_file: Vec<_> = row_groups[0]
        .runs
        .iter()
        .filter(|run| run.row_group == 2)
        .copied()
        .collect();
    assert_eq!(
        runs_of_second_file,
        runs(&[(2, 0, 1), (2, 1, 1), (2, 2, 1), (2, 3, 1)])
    );
}

#[test]
fn files_that_do_not_overlap_come_out_one_after_another() {
    let (_directory, table) = write_table(&[
        vec![row_group_of_keys([7, 8]), row_group_of_keys([9])],
        vec![row_group_of_keys([1, 2]), row_group_of_keys([3])],
    ]);

    let row_groups = order_rows(&table, &["key"], 100);

    assert_eq!(list_keys(&row_groups), [1, 2, 3, 7, 8, 9].map(Some));
    assert_eq!(
        row_groups[0].runs,
        runs(&[(2, 0, 2), (3, 0, 1), (0, 0, 2), (1, 0, 1)])
    );
}

#[test]
fn rows_without_a_key_come_first_whatever_their_file_holds_after_them() {
    let (_directory, table) = write_table(&[
        vec![row_group(&[(None, 0), (Some(5), 0)])],
        vec![row_group(&[(Some(1), 0), (Some(2), 0)])],
    ]);

    let row_groups = order_rows(&table, &["key"], 100);

    assert_eq!(list_keys(&row_groups), [None, Some(1), Some(2), Some(5)]);
}

#[test]
fn rows_with_the_same_first_key_are_ordered_by_the_second() {
    let (_directory, table) = write_table(&[
        vec![row_group(&[(Some(1), 2), (Some(1), 5), (Some(2), 1)])],
        vec![row_group(&[(Some(1), 3), (Some(1), 4), (Some(2), 0)])],
    ]);

    let row_groups = order_rows(&table, &["key", "second_key"], 100);

    assert_eq!(row_groups[0].sort_columns[0], [1, 1, 1, 1, 2, 2].map(Some));
    assert_eq!(row_groups[0].sort_columns[1], [2, 3, 4, 5, 0, 1].map(Some));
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

    let row_groups = order_rows(&table, &["key"], 50_000);

    let all_keys_in_order: Vec<Option<i64>> = (0..rows_per_file * file_count).map(Some).collect();
    assert_eq!(list_keys(&row_groups), all_keys_in_order);
    let rows_per_row_group: Vec<usize> = row_groups
        .iter()
        .map(|row_group| row_group.sort_columns[0].len())
        .collect();
    assert_eq!(rows_per_row_group, [50_000, 50_000, 50_000, 50_000, 10_000]);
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
