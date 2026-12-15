//! Rows a table format's row-level deletes removed from a file: marked on
//! the row groups read from its footer, read by the scan when planning left
//! them unread, and left out of what a scan returns.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use dispatch::{DataFlowDispatcher, Dispatch, Projection};
use object_storage::{DataFile, FileRef, FileSlice, ObjectPath};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet_engine::{
    DeletedPositionsBlob, DeletedPositionsFile, DeletedRowDelivery, FileDeletes, FileRowGroups,
    ParquetTable, RowGroupFilter, ScanOrder, TableColumns, UnreadDeletes, table_input,
    table_input_with_filter, table_input_with_filter_and_eq_predicates,
};
use planner::catalog::Column;
use planner::types::Type;
use roaring::RoaringTreemap;
use tempfile::TempDir;

/// A one-worker dispatch pool shared by this file's tests, for the footer
/// reads and the scans they drive.
fn test_dispatcher() -> &'static DataFlowDispatcher {
    static DISPATCH: OnceLock<Dispatch> = OnceLock::new();
    DISPATCH
        .get_or_init(|| Dispatch::spin_up(1, 32, None))
        .dispatcher()
}

/// A four-worker dispatch pool, for the scans whose workers hand a file's
/// row groups to each other.
fn four_worker_dispatcher() -> &'static DataFlowDispatcher {
    static DISPATCH: OnceLock<Dispatch> = OnceLock::new();
    DISPATCH
        .get_or_init(|| Dispatch::spin_up(4, 128, None))
        .dispatcher()
}

/// Write `batches` to `path` as one Parquet file, a row group per batch. Its
/// pages are compressed, as the decompressed cache holds none that were
/// stored as they are.
fn write_parquet_file(path: &Path, batches: &[RecordBatch]) {
    let properties = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_compression(Compression::SNAPPY)
        .build();
    let mut writer = ArrowWriter::try_new(
        File::create(path).unwrap(),
        batches[0].schema(),
        Some(properties),
    )
    .unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
}

/// Write `batches` as one Parquet file, a row group per batch, and read its
/// footer.
fn write_parquet(batches: &[RecordBatch]) -> (TempDir, ParquetTable) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.parquet");
    write_parquet_file(&path, batches);
    let table = ParquetTable::from_files(test_dispatcher(), &[path], &[]).unwrap();
    (dir, table)
}

/// A batch of one `v` column holding `values`.
fn batch_of(values: Vec<i64>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values)) as ArrayRef]).unwrap()
}

/// The footer of a file of row groups holding `rows` rows each.
fn load_file_of_row_groups(rows: &[i64]) -> (TempDir, FileRowGroups) {
    let batches: Vec<RecordBatch> = rows
        .iter()
        .map(|row_count| batch_of(vec![0; *row_count as usize]))
        .collect();
    let (dir, table) = write_parquet(&batches);
    let file = FileRowGroups {
        file: FileRef {
            path: ObjectPath::new("data.parquet"),
            size: 0,
        },
        row_groups: table.row_groups().to_vec(),
    };
    (dir, file)
}

/// Write the data file `name` under `dir`, a row group per entry of
/// `row_groups` holding its values in `v`, and read its footer.
fn write_data_file(dir: &TempDir, name: &str, row_groups: &[Vec<i64>]) -> FileRowGroups {
    let path = dir.path().join(name);
    let batches: Vec<RecordBatch> = row_groups.iter().cloned().map(batch_of).collect();
    write_parquet_file(&path, &batches);
    let table = ParquetTable::from_files(test_dispatcher(), &[&path], &[]).unwrap();
    FileRowGroups {
        file: FileRef {
            path: ObjectPath::new(path.to_string_lossy().into_owned()),
            size: std::fs::metadata(&path).unwrap().len(),
        },
        row_groups: table.row_groups().to_vec(),
    }
}

/// The object at `path`, of `size` bytes, as a blob of deleted positions
/// stored as little-endian 64-bit integers.
fn blob_of_positions_at(path: PathBuf, size: u64) -> DeletedPositionsBlob {
    DeletedPositionsBlob {
        slice: FileSlice {
            file: DataFile::local(path, size),
            range: dispatch::io::FileRange::new(0, size as usize),
        },
        decode: Arc::new(|bytes, deleted| {
            let (positions, _) = bytes.as_chunks::<8>();
            let positions: Vec<i64> = positions
                .iter()
                .map(|position| i64::from_le_bytes(*position))
                .collect();
            Ok(deleted.add_positions(&positions)?)
        }),
    }
}

/// Write `positions` as the object `name` under `dir`, and hand back the
/// blob that reads them.
fn write_blob_of_positions(dir: &TempDir, name: &str, positions: &[u64]) -> DeletedPositionsBlob {
    let path = dir.path().join(name);
    let bytes: Vec<u8> = positions
        .iter()
        .flat_map(|position| position.to_le_bytes())
        .collect();
    std::fs::write(&path, &bytes).unwrap();
    blob_of_positions_at(path, bytes.len() as u64)
}

/// A blob of deleted positions whose object is not in the store: a scan
/// that reads it fails.
fn missing_blob_of_positions(dir: &TempDir) -> DeletedPositionsBlob {
    blob_of_positions_at(dir.path().join("missing.bin"), 8)
}

/// The object at `path`, of `size` bytes, as deleted positions stored as a
/// Parquet file of a `file_path` and a `pos` column: the position of every
/// row counts, whichever data file the row names.
fn parquet_file_of_positions_at(path: PathBuf, size: u64) -> DeletedPositionsFile {
    DeletedPositionsFile {
        file: DataFile::local(path, size),
        columns: TableColumns::by_name(vec![
            Column {
                name: "file_path".to_string(),
                col_type: Type::Utf8,
            },
            Column {
                name: "pos".to_string(),
                col_type: Type::Int64,
            },
        ]),
        collect: Arc::new(|batch, deleted| {
            let positions = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            Ok(deleted.add_positions(positions.values())?)
        }),
    }
}

/// Write the Parquet file `name` under `dir`, a row group per entry of
/// `row_groups` with a row per position of it naming the data file
/// `data_file`, and hand back the file as a scan reads it.
fn write_parquet_file_of_positions(
    dir: &TempDir,
    name: &str,
    data_file: &str,
    row_groups: &[&[i64]],
) -> DeletedPositionsFile {
    let path = dir.path().join(name);
    let schema = Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
    ]));
    let batches: Vec<RecordBatch> = row_groups
        .iter()
        .map(|positions| {
            let paths: ArrayRef = Arc::new(StringArray::from(vec![data_file; positions.len()]));
            let positions: ArrayRef = Arc::new(Int64Array::from(positions.to_vec()));
            RecordBatch::try_new(schema.clone(), vec![paths, positions]).unwrap()
        })
        .collect();
    write_parquet_file(&path, &batches);
    let size = std::fs::metadata(&path).unwrap().len();
    parquet_file_of_positions_at(path, size)
}

/// The table of `files`, each with the deletes paired with it marked on its
/// row groups.
fn table_of(files: Vec<(FileRowGroups, Option<FileDeletes>)>) -> Arc<ParquetTable> {
    let row_groups = files
        .into_iter()
        .flat_map(|(mut file, deletes)| {
            if let Some(deletes) = deletes {
                file.mark_deletes(deletes);
            }
            file.row_groups
        })
        .collect();
    Arc::new(ParquetTable::new(row_groups))
}

/// The deletes of a file whose deleted positions are all in `blob`, which a
/// scan is left to read.
fn deletes_in_a_blob(blob: DeletedPositionsBlob) -> Option<FileDeletes> {
    Some(FileDeletes::new(
        None,
        Some(UnreadDeletes::Blob(blob)),
        None,
    ))
}

/// The deletes of a file whose deleted positions are all in `files`, Parquet
/// files a scan is left to read.
fn deletes_in_parquet_files(files: Vec<DeletedPositionsFile>) -> Option<FileDeletes> {
    let unread = UnreadDeletes::ParquetFiles(files);
    Some(FileDeletes::new(None, Some(unread), None))
}

/// The row positions a scan asked for them appended to `batches`, ascending.
fn sorted_row_positions(batches: &[RecordBatch]) -> Vec<u32> {
    let mut positions: Vec<u32> = batches
        .iter()
        .flat_map(|batch| {
            let row_positions = batch.column(batch.num_columns() - 1);
            let row_positions = row_positions.as_any().downcast_ref::<UInt32Array>();
            row_positions.unwrap().values().to_vec()
        })
        .collect();
    positions.sort_unstable();
    positions
}

/// The values of the `v` column of `batches`, ascending.
fn sorted_values(batches: &[RecordBatch]) -> Vec<i64> {
    let mut values: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch.column(0).as_any().downcast_ref::<Int64Array>();
            column.unwrap().values().to_vec()
        })
        .collect();
    values.sort_unstable();
    values
}

/// A table of one row group whose `doc` variant column holds `documents`
/// unshredded, with the rows `deleted` marked deleted.
fn write_documents_with_deleted(
    documents: &[&str],
    deleted: &[u32],
) -> (TempDir, Arc<ParquetTable>) {
    let json: ArrayRef = Arc::new(StringArray::from(documents.to_vec()));
    let variant = parquet_variant_compute::json_to_variant(&json).unwrap();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![variant.field("doc")])),
        vec![Arc::new(variant.into_inner()) as ArrayRef],
    )
    .unwrap();
    let (dir, mut table) = write_parquet(&[batch]);
    let row_group = Arc::get_mut(&mut table.row_groups_mut()[0]).unwrap();
    let positions: RoaringTreemap = deleted
        .iter()
        .map(|row| row_group.file_row_offset + *row as u64)
        .collect();
    row_group.deletes = Some(Arc::new(FileDeletes::from_positions(positions)));
    (dir, Arc::new(table))
}

#[test]
fn deleted_rows_marked_on_shared_row_groups_stay_off_the_ones_shared() {
    let container = 1 << 16;
    let (_dir, shared) = load_file_of_row_groups(&[container, container]);
    let mut marked = FileRowGroups {
        file: shared.file.clone(),
        row_groups: shared.row_groups.clone(),
    };

    marked.mark_deletes(FileDeletes::from_positions([1].into_iter().collect()));

    assert!(marked.row_groups[0].deletes.is_some());
    assert!(marked.row_groups[1].deletes.is_none());
    assert!(shared.row_groups[0].deletes.is_none());
    assert!(Arc::ptr_eq(&marked.row_groups[1], &shared.row_groups[1]));
}

#[test]
fn an_extracted_sub_variant_is_read_for_the_rows_left_live() {
    let (_dir, table) = write_documents_with_deleted(
        &[r#"{"a":{"x":1}}"#, r#"{"a":{"x":2}}"#, r#"{"b":3}"#],
        &[1],
    );
    let projection = dispatch::Projection::columns_with_extracts(
        vec![0, 0],
        vec![
            Some(dispatch::VariantExtract {
                path: vec!["a".to_string()],
                as_type: None,
            }),
            Some(dispatch::VariantExtract {
                path: vec!["a".to_string(), "x".to_string()],
                as_type: Some(DataType::Int64),
            }),
        ],
    );

    let batches = parquet_engine::table_input(test_dispatcher(), &table, projection, false)
        .collect()
        .unwrap();

    let batch = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
    assert!(matches!(batch.column(0).data_type(), DataType::Struct(_)));
    assert!(batch.column(0).is_valid(0));
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap(),
        &Int64Array::from(vec![Some(1), None])
    );
}

#[test]
fn a_scan_reads_the_deleted_positions_planning_left_unread() {
    let dir = TempDir::new().unwrap();
    let files = (0..8)
        .map(|file| {
            let name = format!("data-{file}.parquet");
            let first = file * 100;
            let data = write_data_file(&dir, &name, &[vec![first, first + 1], vec![first + 2]]);
            let blob = write_blob_of_positions(&dir, &format!("deleted-{file}.bin"), &[1, 2]);
            (data, deletes_in_a_blob(blob))
        })
        .collect();
    let table = table_of(files);

    let batches = table_input(four_worker_dispatcher(), &table, Projection::all(1), false)
        .collect()
        .unwrap();

    let live: Vec<i64> = (0..8).map(|file| file * 100).collect();
    assert_eq!(sorted_values(&batches), live);
}

#[test]
fn a_file_loses_the_rows_read_at_planning_and_those_its_blob_names() {
    let dir = TempDir::new().unwrap();
    let data = write_data_file(&dir, "data.parquet", &[vec![10, 11, 12, 13, 14]]);
    let blob = write_blob_of_positions(&dir, "deleted.bin", &[0, 2]);
    let read_at_planning: RoaringTreemap = [3].into_iter().collect();
    let unread = UnreadDeletes::Blob(blob);
    let deletes = FileDeletes::new(Some(read_at_planning), Some(unread), None);
    let table = table_of(vec![(data, Some(deletes))]);

    let batches = table_input(test_dispatcher(), &table, Projection::all(1), false)
        .collect()
        .unwrap();

    assert_eq!(sorted_values(&batches), vec![11, 14]);
}

#[test]
fn a_file_loses_the_rows_each_of_its_parquet_files_of_positions_names() {
    let dir = TempDir::new().unwrap();
    let data = write_data_file(&dir, "data.parquet", &[vec![10, 11, 12, 13, 14]]);
    let first = write_parquet_file_of_positions(&dir, "first.parquet", "data.parquet", &[&[0]]);
    let second =
        write_parquet_file_of_positions(&dir, "second.parquet", "data.parquet", &[&[2, 4]]);
    let read_at_planning: RoaringTreemap = [3].into_iter().collect();
    let unread = UnreadDeletes::ParquetFiles(vec![first, second]);
    let deletes = FileDeletes::new(Some(read_at_planning), Some(unread), None);
    let table = table_of(vec![(data, Some(deletes))]);

    let batches = table_input(test_dispatcher(), &table, Projection::all(1), false)
        .collect()
        .unwrap();

    assert_eq!(sorted_values(&batches), vec![11]);
}

#[test]
fn a_parquet_file_of_positions_with_no_row_deletes_nothing() {
    let dir = TempDir::new().unwrap();
    let data = write_data_file(&dir, "data.parquet", &[vec![10, 11]]);
    let no_positions =
        write_parquet_file_of_positions(&dir, "deleted.parquet", "data.parquet", &[&[]]);
    let table = table_of(vec![(data, deletes_in_parquet_files(vec![no_positions]))]);

    let batches = table_input(test_dispatcher(), &table, Projection::all(1), false)
        .collect()
        .unwrap();

    assert_eq!(sorted_values(&batches), vec![10, 11]);
}

/// A table of twelve files of two rows each, `file * 10` and `file * 10 + 1`:
/// the first four with the second row deleted in a blob, the next four with
/// the first row deleted in a Parquet file of positions, the last four with
/// nothing deleted.
fn write_files_with_positions_stored_both_ways(dir: &TempDir) -> Arc<ParquetTable> {
    let files = (0..12)
        .map(|file| {
            let name = format!("data-{file}.parquet");
            let data = write_data_file(dir, &name, &[vec![file * 10, file * 10 + 1]]);
            let deletes = match file {
                0..4 => {
                    let blob = write_blob_of_positions(dir, &format!("deleted-{file}.bin"), &[1]);
                    deletes_in_a_blob(blob)
                }
                4..8 => {
                    let positions = format!("deleted-{file}.parquet");
                    let positions =
                        write_parquet_file_of_positions(dir, &positions, &name, &[&[0]]);
                    deletes_in_parquet_files(vec![positions])
                }
                _ => None,
            };
            (data, deletes)
        })
        .collect();
    table_of(files)
}

/// The values a scan of the table of
/// [`write_files_with_positions_stored_both_ways`] returns.
fn list_values_left_by_positions_stored_both_ways() -> Vec<i64> {
    let mut values: Vec<i64> = (0..12)
        .flat_map(|file| match file {
            0..4 => vec![file * 10],
            4..8 => vec![file * 10 + 1],
            _ => vec![file * 10, file * 10 + 1],
        })
        .collect();
    values.sort_unstable();
    values
}

#[test]
fn a_scan_of_files_with_positions_stored_both_ways_returns_the_rows_left_live() {
    let dir = TempDir::new().unwrap();
    let table = write_files_with_positions_stored_both_ways(&dir);

    let batches = table_input(four_worker_dispatcher(), &table, Projection::all(1), false)
        .collect()
        .unwrap();

    assert_eq!(
        sorted_values(&batches),
        list_values_left_by_positions_stored_both_ways()
    );
}

#[test]
fn a_scan_reads_the_deleted_positions_again_once_the_row_groups_are_in_memory() {
    let dir = TempDir::new().unwrap();
    let table = write_files_with_positions_stored_both_ways(&dir);
    table_input(four_worker_dispatcher(), &table, Projection::all(1), false)
        .collect()
        .unwrap();

    let batches = table_input(four_worker_dispatcher(), &table, Projection::all(1), false)
        .collect()
        .unwrap();

    assert_eq!(
        sorted_values(&batches),
        list_values_left_by_positions_stored_both_ways()
    );
}

#[test]
fn a_scan_of_no_column_counts_the_rows_left_by_positions_stored_both_ways() {
    let dir = TempDir::new().unwrap();
    let table = write_files_with_positions_stored_both_ways(&dir);

    let batches = table_input(
        four_worker_dispatcher(),
        &table,
        Projection::columns([]),
        false,
    )
    .collect()
    .unwrap();

    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, list_values_left_by_positions_stored_both_ways().len());
}

#[test]
fn a_file_loses_the_rows_every_row_group_of_a_parquet_file_of_positions_names() {
    let dir = TempDir::new().unwrap();
    let data = write_data_file(&dir, "data.parquet", &[vec![10, 11, 12], vec![13, 14]]);
    let position_file = write_parquet_file_of_positions(
        &dir,
        "deleted.parquet",
        "data.parquet",
        &[&[0], &[2, 4], &[3]],
    );
    let table = table_of(vec![(data, deletes_in_parquet_files(vec![position_file]))]);

    let batches = table_input(four_worker_dispatcher(), &table, Projection::all(1), false)
        .collect()
        .unwrap();

    assert_eq!(sorted_values(&batches), vec![11]);
}

#[test]
fn the_deleted_positions_of_a_file_whose_row_groups_are_all_pruned_are_never_read() {
    let dir = TempDir::new().unwrap();
    let kept = write_data_file(&dir, "kept.parquet", &[vec![1, 2]]);
    let pruned = write_data_file(&dir, "pruned.parquet", &[vec![3], vec![4]]);
    let missing = missing_blob_of_positions(&dir);
    let table = table_of(vec![(kept, None), (pruned, deletes_in_a_blob(missing))]);
    let prune_files_with_deletes: RowGroupFilter =
        Arc::new(|row_group| row_group.deletes.is_none());

    let batches = table_input_with_filter(
        test_dispatcher(),
        &table,
        Projection::all(1),
        false,
        Some(prune_files_with_deletes),
    )
    .collect()
    .unwrap();

    assert_eq!(sorted_values(&batches), vec![1, 2]);
}

#[test]
fn a_scan_fails_on_deleted_positions_it_cannot_read() {
    let dir = TempDir::new().unwrap();
    let data = write_data_file(&dir, "data.parquet", &[vec![1, 2]]);
    let missing = missing_blob_of_positions(&dir);
    let table = table_of(vec![(data, deletes_in_a_blob(missing))]);

    let error = table_input(test_dispatcher(), &table, Projection::all(1), false)
        .collect()
        .unwrap_err();

    assert!(error.to_string().contains("missing.bin"), "{error}");
}

#[test]
fn a_scan_in_a_keys_order_reads_the_deleted_positions_of_the_files_it_claims() {
    let dir = TempDir::new().unwrap();
    let files = (0..8)
        .map(|file| {
            let name = format!("data-{file}.parquet");
            let first = file * 100;
            let data = write_data_file(&dir, &name, &[vec![first, first + 1], vec![first + 2]]);
            let blob = write_blob_of_positions(&dir, &format!("deleted-{file}.bin"), &[0]);
            (data, deletes_in_a_blob(blob))
        })
        .collect();
    let table = table_of(files);
    let keep_values_below_300: RowGroupFilter = Arc::new(|row_group| {
        let bounds = row_group.column_statistics(0).unwrap();
        let min = bounds.min().unwrap().into_inner();
        min.as_any().downcast_ref::<Int64Array>().unwrap().value(0) < 300
    });

    let batches = table_input_with_filter_and_eq_predicates(
        four_worker_dispatcher(),
        &table,
        Projection::all(1),
        false,
        Some(keep_values_below_300),
        Some(ScanOrder {
            column_idx: 0,
            descending: false,
        }),
        Arc::default(),
        DeletedRowDelivery::Dropped,
    )
    .collect()
    .unwrap();

    assert_eq!(sorted_values(&batches), vec![1, 2, 101, 102, 201, 202]);
}

#[test]
fn a_scan_in_a_keys_order_decodes_the_parquet_files_of_positions_of_the_files_it_claims() {
    let dir = TempDir::new().unwrap();
    let files = (0..8)
        .map(|file| {
            let name = format!("data-{file}.parquet");
            let first = file * 100;
            let data = write_data_file(&dir, &name, &[vec![first, first + 1], vec![first + 2]]);
            let position_file = write_parquet_file_of_positions(
                &dir,
                &format!("deleted-{file}.parquet"),
                &name,
                &[&[0], &[2]],
            );
            (data, deletes_in_parquet_files(vec![position_file]))
        })
        .collect();
    let table = table_of(files);
    let keep_values_below_300: RowGroupFilter = Arc::new(|row_group| {
        let bounds = row_group.column_statistics(0).unwrap();
        let min = bounds.min().unwrap().into_inner();
        min.as_any().downcast_ref::<Int64Array>().unwrap().value(0) < 300
    });

    let batches = table_input_with_filter_and_eq_predicates(
        four_worker_dispatcher(),
        &table,
        Projection::all(1),
        false,
        Some(keep_values_below_300),
        Some(ScanOrder {
            column_idx: 0,
            descending: false,
        }),
        Arc::default(),
        DeletedRowDelivery::Dropped,
    )
    .collect()
    .unwrap();

    assert_eq!(sorted_values(&batches), vec![1, 101, 201]);
}

#[test]
fn a_scan_fails_on_a_parquet_file_of_positions_it_cannot_decode() {
    let dir = TempDir::new().unwrap();
    let data = write_data_file(&dir, "data.parquet", &[vec![1, 2]]);
    let path = dir.path().join("garbled.parquet");
    std::fs::write(&path, b"no parquet file").unwrap();
    let garbled = parquet_file_of_positions_at(path, 15);
    let table = table_of(vec![(data, deletes_in_parquet_files(vec![garbled]))]);

    let error = table_input(test_dispatcher(), &table, Projection::all(1), false)
        .collect()
        .unwrap_err();

    assert!(error.to_string().contains("garbled.parquet"), "{error}");
}

#[test]
fn a_scan_of_no_column_counts_the_rows_a_parquet_file_of_positions_leaves() {
    let dir = TempDir::new().unwrap();
    let data = write_data_file(&dir, "data.parquet", &[vec![1, 2, 3], vec![4, 5]]);
    let position_file =
        write_parquet_file_of_positions(&dir, "deleted.parquet", "data.parquet", &[&[0, 2], &[3]]);
    let table = table_of(vec![(data, deletes_in_parquet_files(vec![position_file]))]);

    let batches = table_input(
        four_worker_dispatcher(),
        &table,
        Projection::columns([]),
        false,
    )
    .collect()
    .unwrap();

    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 2);
}

#[test]
fn a_scan_of_no_column_asked_for_row_positions_decodes_a_parquet_file_of_positions() {
    let dir = TempDir::new().unwrap();
    let data = write_data_file(&dir, "data.parquet", &[vec![1, 2, 3], vec![4, 5]]);
    let position_file =
        write_parquet_file_of_positions(&dir, "deleted.parquet", "data.parquet", &[&[0, 2], &[3]]);
    let table = table_of(vec![(data, deletes_in_parquet_files(vec![position_file]))]);

    let batches = table_input(test_dispatcher(), &table, Projection::columns([]), true)
        .collect()
        .unwrap();

    assert_eq!(sorted_row_positions(&batches), vec![1, 1]);
}

#[test]
fn a_scan_of_no_column_counts_a_files_live_rows_without_reading_its_deleted_positions() {
    let dir = TempDir::new().unwrap();
    let data = write_data_file(&dir, "data.parquet", &[vec![1, 2, 3], vec![4, 5]]);
    let missing = missing_blob_of_positions(&dir);
    let counted_deletes = FileDeletes::new(None, Some(UnreadDeletes::Blob(missing)), Some(4));
    let table = table_of(vec![(data, Some(counted_deletes))]);

    let batches = table_input(test_dispatcher(), &table, Projection::columns([]), false)
        .collect()
        .unwrap();

    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 1);
}

#[test]
fn a_scan_of_no_column_asked_for_row_positions_reads_the_deleted_positions() {
    let dir = TempDir::new().unwrap();
    let data = write_data_file(&dir, "data.parquet", &[vec![1, 2, 3], vec![4, 5]]);
    let blob = write_blob_of_positions(&dir, "deleted.bin", &[0, 2, 3]);
    let counted_deletes = FileDeletes::new(None, Some(UnreadDeletes::Blob(blob)), Some(3));
    let table = table_of(vec![(data, Some(counted_deletes))]);

    let batches = table_input(test_dispatcher(), &table, Projection::columns([]), true)
        .collect()
        .unwrap();

    assert_eq!(sorted_row_positions(&batches), vec![1, 1]);
}
