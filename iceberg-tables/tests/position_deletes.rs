//! What a scan reads of a table carrying Parquet position-delete files: the
//! rows a delete file names are marked deleted on the data file it names,
//! and a delete file whose manifest entry rules out every file the scan
//! reads is not read at all, which a test shows with a delete file the store
//! does not hold.

mod support;

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, ManifestWriterBuilder,
};
use iceberg_tables::{Table, block_on};
use object_storage::ObjectPath;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use planner::expression::Expression;
use support::{
    Fixture, append, choose_next_snapshot_id, commit_manifests, create_table, entry, selected,
    v_equals,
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

/// A table of the data files `a.parquet`, ten rows `v = 1`, and
/// `b.parquet`, ten rows `v = 2`.
fn create_table_of_two_files() -> (Fixture, Table) {
    let (fixture, created) = create_table(&[]);
    let entries = vec![
        fixture.write_data_file(entry("a", 10, 1, 1), 1),
        fixture.write_data_file(entry("b", 10, 2, 2), 2),
    ];
    let table = append(&created, entries);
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
    let uri = build_uri(fixture, data_file);
    let paths: ArrayRef = Arc::new(StringArray::from(vec![uri.as_str(); positions.len()]));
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
fn commit_delete_file(fixture: &Fixture, table: &Table, delete_file: DataFile) -> Table {
    let metadata = table.metadata();
    let location = &fixture.location;
    let file_io = location.build_file_io();
    let delete_manifest = block_on(async {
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
        writer
            .add_file(delete_file, metadata.last_sequence_number() + 1)
            .unwrap();
        writer.write_manifest_file().await.unwrap()
    });
    let carried = table.manifest_list().data_manifests().cloned();
    commit_manifests(fixture, table, carried.chain([delete_manifest]).collect())
}

/// The rows a scan of `table` over `filters` leaves out of each file it
/// reads, by the file's name and the rows' positions in it, sorted by name.
fn list_deleted_rows(table: &Table, filters: &[Expression]) -> Vec<(String, Vec<u32>)> {
    let names = selected(table, filters);
    let selection = table.select_scan(filters).unwrap();
    let row_groups = selection.row_groups.row_groups().iter();
    let mut deleted: Vec<(String, Vec<u32>)> = names
        .into_iter()
        .zip(row_groups)
        .map(|(name, row_group)| {
            let rows = row_group.deleted_rows_in(0..row_group.num_rows as u32);
            (name, rows.collect())
        })
        .collect();
    deleted.sort_unstable();
    deleted
}

#[test]
fn a_position_delete_file_deletes_its_rows_from_the_data_file_its_entry_references() {
    let (fixture, table) = create_table_of_two_files();
    let mut entry = write_position_deletes(&fixture, "deletes.parquet", "a.parquet", &[0, 3]);
    let delete_file = reference_data_file(&fixture, &mut entry, "a.parquet");

    let table = commit_delete_file(&fixture, &table, delete_file);

    assert_eq!(
        list_deleted_rows(&table, &[]),
        [
            ("a.parquet".to_string(), vec![0, 3]),
            ("b.parquet".to_string(), vec![])
        ]
    );
}

#[test]
fn a_position_delete_file_deletes_its_rows_from_a_data_file_within_its_path_bounds() {
    let (fixture, table) = create_table_of_two_files();
    let mut entry = write_position_deletes(&fixture, "deletes.parquet", "b.parquet", &[9]);
    let delete_file = bound_file_paths(&fixture, &mut entry, "a.parquet", "b.parquet");

    let table = commit_delete_file(&fixture, &table, delete_file);

    assert_eq!(
        list_deleted_rows(&table, &[]),
        [
            ("a.parquet".to_string(), vec![]),
            ("b.parquet".to_string(), vec![9])
        ]
    );
}

#[test]
fn a_position_delete_file_referencing_a_data_file_the_scan_does_not_read_is_not_read() {
    let (fixture, table) = create_table_of_two_files();
    let mut entry = build_absent_position_deletes(&fixture, "deletes.parquet");
    let delete_file = reference_data_file(&fixture, &mut entry, "a.parquet");
    let table = commit_delete_file(&fixture, &table, delete_file);

    let deleted = list_deleted_rows(&table, &v_equals(2));
    let scan_of_every_file = table.select_scan(&[]);

    assert_eq!(deleted, [("b.parquet".to_string(), vec![])]);
    assert!(scan_of_every_file.is_err());
}

#[test]
fn a_position_delete_file_whose_path_bounds_exclude_the_scanned_files_is_not_read() {
    let (fixture, table) = create_table_of_two_files();
    let mut entry = build_absent_position_deletes(&fixture, "deletes.parquet");
    let delete_file = bound_file_paths(&fixture, &mut entry, "a.parquet", "a.parquet");
    let table = commit_delete_file(&fixture, &table, delete_file);

    let deleted = list_deleted_rows(&table, &v_equals(2));
    let scan_of_every_file = table.select_scan(&[]);

    assert_eq!(deleted, [("b.parquet".to_string(), vec![])]);
    assert!(scan_of_every_file.is_err());
}
