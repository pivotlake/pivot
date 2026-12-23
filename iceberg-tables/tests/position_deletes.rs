//! What a scan reads of a table carrying Parquet position-delete files: the
//! rows a delete file names are left out of the data file it names, a delete
//! file whose manifest entry rules out every file the scan reads is not read
//! at all, and one whose entry says it names a single data file is read by
//! the scan of that file, not when the scan is selected. A data file with a
//! deletion vector loses the rows the vector names and no other. Rows are
//! counted from the manifests only where every delete file is a deletion
//! vector. The tests show what is read with a delete file the store does not
//! hold.

mod support;

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt32Type};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use dispatch::Projection;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, ManifestWriterBuilder,
    Struct,
};
use iceberg_tables::Table;
use object_storage::ObjectPath;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet_engine::{ScanSelection, table_input};
use planner::expression::Expression;
use roaring::RoaringTreemap;
use support::{
    Fixture, append, choose_next_snapshot_id, commit_manifests, create_table, entry, selected,
    test_pool, v_equals,
};

/// The field ids the spec reserves for a position-delete file's columns.
const FILE_PATH_FIELD_ID: i32 = 2147483546;
const POSITION_FIELD_ID: i32 = 2147483545;

/// The URI the fixture's table names the file `name` by.
fn build_uri(fixture: &Fixture, name: &str) -> String {
    fixture
        .location
        .build_uri_for_path(&ObjectPath::new(name))
        .unwrap()
}

/// The URI a Java writer names the fixture's file `name` by: a local URI
/// with no authority, where the fixture's table writes an empty one.
fn build_java_uri(fixture: &Fixture, name: &str) -> String {
    build_uri(fixture, name).replacen("file:///", "file:/", 1)
}

/// A table of the data files `a.parquet`, ten rows `v = 1`, and
/// `b.parquet`, ten rows `v = 2`, committed the way a Java writer commits
/// them: its manifest names each by [`build_java_uri`].
async fn create_table_of_two_files_named_as_java_names_them() -> (Fixture, Arc<Table>) {
    let (fixture, created) = create_table(&[]).await;
    let metadata = created.metadata();
    let location = &fixture.location;
    let output = location
        .build_file_io()
        .new_output(location.build_metadata_uri("java-m0.avro"))
        .unwrap();
    let mut writer = ManifestWriterBuilder::new(
        output,
        Some(choose_next_snapshot_id(&created)),
        metadata.current_schema().clone(),
        metadata.default_partition_spec().as_ref().clone(),
    )
    .build_v3_data();
    for (name, value) in [("a", 1), ("b", 2)] {
        let written = fixture.write_data_file(entry(name, 10, value, value), value);
        let file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(build_java_uri(&fixture, written.file.path.as_str()))
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(written.file.size)
            .record_count(10)
            .partition(Struct::empty())
            .partition_spec_id(metadata.default_partition_spec_id())
            .build()
            .unwrap();
        writer
            .add_file(file, metadata.last_sequence_number() + 1)
            .unwrap();
    }
    let manifest = writer.write_manifest_file().await.unwrap();
    let table = commit_manifests(&fixture, &created, vec![manifest]).await;
    (fixture, table)
}

/// A table of the data files `a.parquet`, ten rows `v = 1`, and
/// `b.parquet`, ten rows `v = 2`.
async fn create_table_of_two_files() -> (Fixture, Arc<Table>) {
    let (fixture, created) = create_table(&[]).await;
    let entries = vec![
        fixture.write_data_file(entry("a", 10, 1, 1), 1),
        fixture.write_data_file(entry("b", 10, 2, 2), 2),
    ];
    let table = append(&created, entries).await;
    (fixture, table)
}

/// The manifest entry of the position-delete file `name`, which the store
/// does not hold: whatever reads the file fails.
fn build_absent_position_deletes(fixture: &Fixture, name: &str) -> DataFileBuilder {
    let mut builder = DataFileBuilder::default();
    builder
        .content(DataContentType::PositionDeletes)
        .file_path(build_uri(fixture, name))
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(100)
        .record_count(1);
    builder
}

/// Write the position-delete file `name`, deleting each of `positions` from
/// the data file `data_file`, and hand back its manifest entry.
fn write_position_deletes(
    fixture: &Fixture,
    name: &str,
    data_file: &str,
    positions: &[i64],
) -> DataFileBuilder {
    write_position_deletes_naming(fixture, name, &build_uri(fixture, data_file), positions)
}

/// Write the position-delete file `name`, each row naming the data file at
/// `data_file_uri` and one of `positions`, and hand back its manifest entry.
fn write_position_deletes_naming(
    fixture: &Fixture,
    name: &str,
    data_file_uri: &str,
    positions: &[i64],
) -> DataFileBuilder {
    let field = |name: &str, data_type: DataType, field_id: i32| {
        Field::new(name, data_type, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            field_id.to_string(),
        )]))
    };
    let schema = Arc::new(ArrowSchema::new(vec![
        field("file_path", DataType::Utf8, FILE_PATH_FIELD_ID),
        field("pos", DataType::Int64, POSITION_FIELD_ID),
    ]));
    let paths: ArrayRef = Arc::new(StringArray::from(vec![data_file_uri; positions.len()]));
    let positions: ArrayRef = Arc::new(Int64Array::from(positions.to_vec()));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![paths, positions]).unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let location = &fixture.location;
    let key = location.resolve_table_path(&ObjectPath::new(name));
    location.store().put(&key, &bytes).unwrap();
    let mut builder = build_absent_position_deletes(fixture, name);
    builder
        .file_size_in_bytes(bytes.len() as u64)
        .record_count(batch.num_rows() as u64);
    builder
}

/// Write the Puffin file `name` as one blob, the deletion vector of the
/// rows at `positions` of the data file `data_file`, and hand back its
/// manifest entry.
fn write_deletion_vector(
    fixture: &Fixture,
    name: &str,
    data_file: &str,
    positions: &[u64],
) -> DataFile {
    write_deletion_vector_of(fixture, name, &build_uri(fixture, data_file), positions)
}

/// Write the Puffin file `name` as one blob, the deletion vector of the
/// rows at `positions` of the data file its entry names by `data_file_uri`,
/// and hand back that entry.
fn write_deletion_vector_of(
    fixture: &Fixture,
    name: &str,
    data_file_uri: &str,
    positions: &[u64],
) -> DataFile {
    let positions: RoaringTreemap = positions.iter().copied().collect();
    let mut vector = vec![0xD1, 0xD3, 0x39, 0x64];
    positions.serialize_into(&mut vector).unwrap();
    let mut blob = (vector.len() as u32).to_be_bytes().to_vec();
    blob.extend(&vector);
    blob.extend(crc32fast::hash(&vector).to_be_bytes());
    let location = &fixture.location;
    let key = location.resolve_table_path(&ObjectPath::new(name));
    location.store().put(&key, &blob).unwrap();
    DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(build_uri(fixture, name))
        .file_format(DataFileFormat::Puffin)
        .file_size_in_bytes(blob.len() as u64)
        .record_count(positions.len())
        .referenced_data_file(Some(data_file_uri.to_string()))
        .content_offset(Some(0))
        .content_size_in_bytes(Some(blob.len() as i64))
        .build()
        .unwrap()
}

/// The manifest entry of a deletion vector of `deleted_rows` rows of the
/// data file `data_file`, in the Puffin file `name`, which the store does not
/// hold: whatever reads the vector fails.
fn build_absent_deletion_vector(
    fixture: &Fixture,
    name: &str,
    data_file: &str,
    deleted_rows: u64,
) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(build_uri(fixture, name))
        .file_format(DataFileFormat::Puffin)
        .file_size_in_bytes(100)
        .record_count(deleted_rows)
        .referenced_data_file(Some(build_uri(fixture, data_file)))
        .content_offset(Some(0))
        .content_size_in_bytes(Some(100))
        .build()
        .unwrap()
}

/// Record on the entry `builder` that every row of its file names a data
/// file between `lowest` and `highest`.
fn bound_file_paths(
    fixture: &Fixture,
    builder: &mut DataFileBuilder,
    lowest: &str,
    highest: &str,
) -> DataFile {
    let bound =
        |name: &str| HashMap::from([(FILE_PATH_FIELD_ID, Datum::string(build_uri(fixture, name)))]);
    builder
        .lower_bounds(bound(lowest))
        .upper_bounds(bound(highest))
        .build()
        .unwrap()
}

/// Record on the entry `builder` that every row of its file names
/// `data_file`.
fn reference_data_file(
    fixture: &Fixture,
    builder: &mut DataFileBuilder,
    data_file: &str,
) -> DataFile {
    builder
        .referenced_data_file(Some(build_uri(fixture, data_file)))
        .build()
        .unwrap()
}

/// Commit, on top of `table`, a snapshot that adds the delete file
/// `delete_file`, the way a writer other than Pivot deletes rows.
async fn commit_delete_file(fixture: &Fixture, table: &Table, delete_file: DataFile) -> Arc<Table> {
    commit_delete_files(fixture, table, vec![delete_file]).await
}

/// Commit, on top of `table`, a snapshot that adds `delete_files`.
async fn commit_delete_files(
    fixture: &Fixture,
    table: &Table,
    delete_files: Vec<DataFile>,
) -> Arc<Table> {
    let metadata = table.metadata();
    let location = &fixture.location;
    let file_io = location.build_file_io();
    let output = file_io
        .new_output(location.build_metadata_uri("position-deletes-m0.avro"))
        .unwrap();
    let mut writer = ManifestWriterBuilder::new(
        output,
        Some(choose_next_snapshot_id(table)),
        metadata.current_schema().clone(),
        metadata.default_partition_spec().as_ref().clone(),
    )
    .build_v3_deletes();
    for delete_file in delete_files {
        writer
            .add_file(delete_file, metadata.last_sequence_number() + 1)
            .unwrap();
    }
    let delete_manifest = writer.write_manifest_file().await.unwrap();
    let carried = table.manifest_list().data_manifests().cloned();
    commit_manifests(fixture, table, carried.chain([delete_manifest]).collect()).await
}

/// The rows a scan of `selection`, the files `names` in order, leaves out
/// of each file, by the file's name and the rows' positions in it, sorted by
/// name; the scan's error when it fails. Each file is one row group.
fn scan_deleted_rows(
    names: Vec<String>,
    selection: &ScanSelection,
) -> Result<Vec<(String, Vec<u32>)>, String> {
    let row_positions = table_input(
        &test_pool(),
        &selection.row_groups,
        Projection::columns([]),
        true,
    )
    .collect()
    .map_err(|error| error.to_string())?;
    let mut live: Vec<Vec<u32>> = vec![Vec::new(); names.len()];
    for batch in &row_positions {
        let row_group = batch.column(0).as_run::<Int32Type>().values();
        let row_group = row_group.as_primitive::<UInt32Type>().value(0);
        let positions = batch.column(1).as_primitive::<UInt32Type>();
        live[row_group as usize].extend(positions.values());
    }
    let row_groups = selection.row_groups.row_groups().iter();
    let mut deleted: Vec<(String, Vec<u32>)> = names
        .into_iter()
        .zip(row_groups)
        .zip(live)
        .map(|((name, row_group), live)| {
            let rows = (0..row_group.num_rows as u32).filter(|row| !live.contains(row));
            (name, rows.collect())
        })
        .collect();
    deleted.sort_unstable();
    Ok(deleted)
}

/// The rows a scan of `table` over `filters` leaves out of each file it
/// reads (see [`scan_deleted_rows`]).
fn list_deleted_rows(table: &Table, filters: &[Expression]) -> Vec<(String, Vec<u32>)> {
    let selection = table.select_scan(filters).unwrap();
    scan_deleted_rows(selected(table, filters), &selection).unwrap()
}

/// How many rows a scan of `table` that reads no column emits.
fn count_live_rows(table: &Table) -> usize {
    let selection = table.select_scan(&[]).unwrap();
    let batches = table_input(
        &test_pool(),
        &selection.row_groups,
        Projection::columns([]),
        false,
    )
    .collect()
    .unwrap();
    batches.iter().map(|batch| batch.num_rows()).sum()
}

#[tokio::test]
async fn a_deletion_vector_deletes_from_a_data_file_named_as_java_names_it() {
    let (fixture, table) = create_table_of_two_files_named_as_java_names_them().await;
    let data_file = build_java_uri(&fixture, "a.parquet");
    let deletion_vector = write_deletion_vector_of(&fixture, "vectors.puffin", &data_file, &[0, 3]);

    let table = commit_delete_file(&fixture, &table, deletion_vector).await;

    assert_eq!(
        list_deleted_rows(&table, &[]),
        [
            ("a.parquet".to_string(), vec![0, 3]),
            ("b.parquet".to_string(), vec![])
        ]
    );
    assert_eq!(count_live_rows(&table), 18);
}

#[tokio::test]
async fn position_delete_files_delete_from_data_files_named_as_java_names_them() {
    let (fixture, table) = create_table_of_two_files_named_as_java_names_them().await;
    let [a, b] = ["a.parquet", "b.parquet"].map(|name| build_java_uri(&fixture, name));
    let of_one_file = write_position_deletes_naming(&fixture, "of-one-file.parquet", &a, &[0, 3])
        .referenced_data_file(Some(a.clone()))
        .build()
        .unwrap();
    let bound = |uri: &str| HashMap::from([(FILE_PATH_FIELD_ID, Datum::string(uri))]);
    let of_several_files =
        write_position_deletes_naming(&fixture, "of-several-files.parquet", &b, &[9])
            .lower_bounds(bound(&a))
            .upper_bounds(bound(&b))
            .build()
            .unwrap();

    let delete_files = vec![of_one_file, of_several_files];
    let table = commit_delete_files(&fixture, &table, delete_files).await;

    assert_eq!(
        list_deleted_rows(&table, &[]),
        [
            ("a.parquet".to_string(), vec![0, 3]),
            ("b.parquet".to_string(), vec![9])
        ]
    );
    assert_eq!(count_live_rows(&table), 17);
}

#[tokio::test]
async fn a_position_delete_file_deletes_its_rows_from_the_data_file_its_entry_references() {
    let (fixture, table) = create_table_of_two_files().await;
    let mut entry = write_position_deletes(&fixture, "deletes.parquet", "a.parquet", &[0, 3]);
    let delete_file = reference_data_file(&fixture, &mut entry, "a.parquet");

    let table = commit_delete_file(&fixture, &table, delete_file).await;

    assert_eq!(
        list_deleted_rows(&table, &[]),
        [
            ("a.parquet".to_string(), vec![0, 3]),
            ("b.parquet".to_string(), vec![])
        ]
    );
}

#[tokio::test]
async fn a_position_delete_file_deletes_its_rows_from_the_one_data_file_its_path_bounds_name() {
    let (fixture, table) = create_table_of_two_files().await;
    let mut entry = write_position_deletes(&fixture, "deletes.parquet", "b.parquet", &[2]);
    let delete_file = bound_file_paths(&fixture, &mut entry, "b.parquet", "b.parquet");

    let table = commit_delete_file(&fixture, &table, delete_file).await;

    assert_eq!(
        list_deleted_rows(&table, &[]),
        [
            ("a.parquet".to_string(), vec![]),
            ("b.parquet".to_string(), vec![2])
        ]
    );
}

#[tokio::test]
async fn a_position_delete_file_deletes_its_rows_from_a_data_file_within_its_path_bounds() {
    let (fixture, table) = create_table_of_two_files().await;
    let mut entry = write_position_deletes(&fixture, "deletes.parquet", "b.parquet", &[9]);
    let delete_file = bound_file_paths(&fixture, &mut entry, "a.parquet", "b.parquet");

    let table = commit_delete_file(&fixture, &table, delete_file).await;

    assert_eq!(
        list_deleted_rows(&table, &[]),
        [
            ("a.parquet".to_string(), vec![]),
            ("b.parquet".to_string(), vec![9])
        ]
    );
}

#[tokio::test]
async fn a_position_delete_file_naming_one_data_file_is_read_by_the_scan_of_that_file() {
    let (fixture, table) = create_table_of_two_files().await;
    let mut entry = build_absent_position_deletes(&fixture, "deletes.parquet");
    let delete_file = reference_data_file(&fixture, &mut entry, "a.parquet");
    let table = commit_delete_file(&fixture, &table, delete_file).await;

    let selection_of_every_file = table.select_scan(&[]).unwrap();
    let scan_of_every_file = scan_deleted_rows(selected(&table, &[]), &selection_of_every_file);

    let error = scan_of_every_file.unwrap_err();
    assert!(error.contains("deletes.parquet"), "{error}");
}

#[tokio::test]
async fn rows_are_counted_by_reading_the_one_position_delete_file_of_a_data_file() {
    let (fixture, table) = create_table_of_two_files().await;
    let mut entry = write_position_deletes(&fixture, "deletes.parquet", "a.parquet", &[3]);
    let delete_file = reference_data_file(&fixture, &mut entry, "a.parquet");
    let table = commit_delete_file(&fixture, &table, delete_file).await;

    let counted_from_metadata = table.count_live_rows();
    let counted_by_a_scan = count_live_rows(&table);

    assert_eq!((counted_from_metadata, counted_by_a_scan), (None, 19));
}

#[tokio::test]
async fn a_position_a_delete_file_names_twice_is_deleted_once() {
    let (fixture, table) = create_table_of_two_files().await;
    let mut entry = write_position_deletes(&fixture, "deletes.parquet", "a.parquet", &[3, 3]);
    let delete_file = reference_data_file(&fixture, &mut entry, "a.parquet");
    let table = commit_delete_file(&fixture, &table, delete_file).await;

    let deleted = list_deleted_rows(&table, &[]);
    let counted_by_a_scan = count_live_rows(&table);

    assert_eq!(
        deleted,
        [
            ("a.parquet".to_string(), vec![3]),
            ("b.parquet".to_string(), vec![])
        ]
    );
    assert_eq!(counted_by_a_scan, 19);
}

#[tokio::test]
async fn rows_are_counted_from_the_entries_of_deletion_vectors_with_none_read() {
    let (fixture, table) = create_table_of_two_files().await;
    let deletion_vector = build_absent_deletion_vector(&fixture, "vectors.puffin", "a.parquet", 2);
    let table = commit_delete_file(&fixture, &table, deletion_vector).await;

    let counted_from_metadata = table.count_live_rows();
    let counted_by_a_scan = count_live_rows(&table);

    assert_eq!((counted_from_metadata, counted_by_a_scan), (Some(18), 18));
}

#[tokio::test]
async fn rows_are_counted_by_reading_two_position_delete_files_of_one_data_file() {
    let (fixture, table) = create_table_of_two_files().await;
    let mut first = write_position_deletes(&fixture, "first.parquet", "a.parquet", &[0, 3]);
    let mut second = write_position_deletes(&fixture, "second.parquet", "a.parquet", &[3, 5]);
    let delete_files = vec![
        reference_data_file(&fixture, &mut first, "a.parquet"),
        reference_data_file(&fixture, &mut second, "a.parquet"),
    ];
    let table = commit_delete_files(&fixture, &table, delete_files).await;

    let counted_from_metadata = table.count_live_rows();
    let counted_by_a_scan = count_live_rows(&table);

    assert_eq!((counted_from_metadata, counted_by_a_scan), (None, 17));
}

#[tokio::test]
async fn rows_are_counted_by_reading_a_position_delete_file_that_may_name_two_data_files() {
    let (fixture, table) = create_table_of_two_files().await;
    let mut entry = write_position_deletes(&fixture, "deletes.parquet", "b.parquet", &[9]);
    let delete_file = bound_file_paths(&fixture, &mut entry, "a.parquet", "b.parquet");
    let table = commit_delete_file(&fixture, &table, delete_file).await;

    let counted_from_metadata = table.count_live_rows();
    let counted_by_a_scan = count_live_rows(&table);

    assert_eq!((counted_from_metadata, counted_by_a_scan), (None, 19));
}

#[tokio::test]
async fn a_scan_counting_rows_reads_position_delete_files_and_no_deletion_vector() {
    let (fixture, table) = create_table_of_two_files().await;
    let deletion_vector = build_absent_deletion_vector(&fixture, "vectors.puffin", "a.parquet", 1);
    let mut first = write_position_deletes(&fixture, "first.parquet", "b.parquet", &[0, 3]);
    let mut second = write_position_deletes(&fixture, "second.parquet", "b.parquet", &[3, 5]);
    let delete_files = vec![
        deletion_vector,
        reference_data_file(&fixture, &mut first, "b.parquet"),
        reference_data_file(&fixture, &mut second, "b.parquet"),
    ];
    let table = commit_delete_files(&fixture, &table, delete_files).await;

    let counted_from_metadata = table.count_live_rows();
    let counted_by_a_scan = count_live_rows(&table);

    assert_eq!((counted_from_metadata, counted_by_a_scan), (None, 16));
}

#[tokio::test]
async fn a_position_delete_file_of_a_data_file_the_table_does_not_hold_deletes_no_row() {
    let (fixture, table) = create_table_of_two_files().await;
    let mut entry = build_absent_position_deletes(&fixture, "deletes.parquet");
    let delete_file = reference_data_file(&fixture, &mut entry, "rewritten.parquet");

    let table = commit_delete_file(&fixture, &table, delete_file).await;

    assert_eq!(count_live_rows(&table), 20);
}

#[tokio::test]
async fn a_position_delete_file_older_than_its_data_file_deletes_no_row() {
    let (fixture, table) = create_table_of_two_files().await;
    let mut deletes = build_absent_position_deletes(&fixture, "deletes.parquet");
    let delete_file = reference_data_file(&fixture, &mut deletes, "c.parquet");
    let table = commit_delete_file(&fixture, &table, delete_file).await;

    let table = append(
        &table,
        vec![fixture.write_data_file(entry("c", 10, 3, 3), 3)],
    )
    .await;

    assert_eq!(count_live_rows(&table), 30);
}

#[tokio::test]
async fn a_position_delete_file_referencing_a_data_file_the_scan_does_not_read_is_not_read() {
    let (fixture, table) = create_table_of_two_files().await;
    let mut entry = build_absent_position_deletes(&fixture, "deletes.parquet");
    let delete_file = reference_data_file(&fixture, &mut entry, "a.parquet");
    let table = commit_delete_file(&fixture, &table, delete_file).await;

    let deleted = list_deleted_rows(&table, &v_equals(2));

    assert_eq!(deleted, [("b.parquet".to_string(), vec![])]);
}

#[tokio::test]
async fn a_position_delete_file_whose_path_bounds_exclude_the_scanned_files_is_not_read() {
    let (fixture, table) = create_table_of_two_files().await;
    let mut entry = build_absent_position_deletes(&fixture, "deletes.parquet");
    let delete_file = bound_file_paths(&fixture, &mut entry, "a.parquet", "aa.parquet");
    let table = commit_delete_file(&fixture, &table, delete_file).await;

    let deleted = list_deleted_rows(&table, &v_equals(2));
    let selection_of_every_file = table.select_scan(&[]);

    assert_eq!(deleted, [("b.parquet".to_string(), vec![])]);
    assert!(selection_of_every_file.is_err());
}

#[tokio::test]
async fn a_data_file_with_a_deletion_vector_loses_the_rows_the_vector_names_and_no_other() {
    let (fixture, table) = create_table_of_two_files().await;
    let deletion_vector = write_deletion_vector(&fixture, "vectors.puffin", "a.parquet", &[0, 3]);
    let mut of_one_file = build_absent_position_deletes(&fixture, "of-one-file.parquet");
    let of_one_file = reference_data_file(&fixture, &mut of_one_file, "a.parquet");
    let mut of_several_files = build_absent_position_deletes(&fixture, "of-several-files.parquet");
    let of_several_files =
        bound_file_paths(&fixture, &mut of_several_files, "a.parquet", "aa.parquet");

    let delete_files = vec![deletion_vector, of_one_file, of_several_files];
    let table = commit_delete_files(&fixture, &table, delete_files).await;

    assert_eq!(
        list_deleted_rows(&table, &[]),
        [
            ("a.parquet".to_string(), vec![0, 3]),
            ("b.parquet".to_string(), vec![])
        ]
    );
}
