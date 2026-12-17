//! The rows a deletion vector deletes are left out of a scan, however the
//! vector spells the address of the data file it deletes them from.

mod support;

use std::sync::Arc;

use iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, ManifestFile, ManifestWriterBuilder,
};
use iceberg_tables::Table;
use object_storage::ObjectPath;
use support::{
    Fixture, append, choose_next_snapshot_id, commit_manifests, create_partitioned_table, load,
    load_as_engine_of_another_spelling,
};

/// The blob of a deletion vector that deletes the first row of its file.
const FIRST_ROW_DELETED: [u8; 42] = [
    0, 0, 0, 0x22, 0xd1, 0xd3, 0x39, 0x64, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x3a, 0x30, 0, 0, 1,
    0, 0, 0, 0, 0, 0, 0, 0x10, 0, 0, 0, 0, 0, 0xf7, 0xa6, 0xb4, 0xb5,
];

/// The delete manifest of the next snapshot of `table`: a deletion vector of
/// the first row of the data file at `data_file_uri`, in a file of its own,
/// in the partition of the one data file the table has.
async fn write_first_row_deletion(
    fixture: &Fixture,
    table: &Table,
    data_file_uri: String,
) -> ManifestFile {
    let location = &fixture.location;
    let puffin = ObjectPath::new("vector.puffin");
    let puffin_key = location.resolve_table_path(&puffin);
    location
        .store()
        .put(&puffin_key, &FIRST_ROW_DELETED)
        .unwrap();
    let partition = table.partitions().unwrap().remove(0);
    let vector = DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(location.build_uri_for_path(&puffin).unwrap())
        .file_format(DataFileFormat::Puffin)
        .partition(partition.tuple().clone())
        .partition_spec_id(partition.spec_id())
        .file_size_in_bytes(FIRST_ROW_DELETED.len() as u64)
        .record_count(1)
        .referenced_data_file(Some(data_file_uri))
        .content_offset(Some(0))
        .content_size_in_bytes(Some(FIRST_ROW_DELETED.len() as i64))
        .build()
        .unwrap();
    let metadata = table.metadata();
    let output = location
        .build_file_io()
        .new_output(location.build_metadata_uri("deletes-m0.avro"))
        .unwrap();
    let mut writer = ManifestWriterBuilder::new(
        output,
        Some(choose_next_snapshot_id(table)),
        metadata.current_schema().clone(),
        metadata.default_partition_spec().as_ref().clone(),
    )
    .build_v3_deletes();
    writer
        .add_file(vector, metadata.last_sequence_number() + 1)
        .unwrap();
    writer.write_manifest_file().await.unwrap()
}

/// How many of the ten rows of a file a scan reads, the file recorded by the
/// engine `load_engine` loads the table as, after its first row is deleted by
/// a vector that names the file by an address under `vector_root`.
async fn count_rows_after_deletion(
    load_engine: fn(&Fixture) -> Arc<Table>,
    vector_root: &str,
) -> i64 {
    let (fixture, _created) = create_partitioned_table().await;
    let written = fixture.write_file("a", 1);
    append(&load_engine(&fixture), vec![written]).await;
    let table = load(&fixture);
    let data_file_uri = fixture
        .location
        .build_uri_for_path(&ObjectPath::new("a.parquet"))
        .unwrap()
        .replace("file:///", vector_root);
    let deletes = write_first_row_deletion(&fixture, &table, data_file_uri).await;
    let carried = table.manifest_list().data_manifests().cloned();

    let deleted = commit_manifests(&fixture, &table, carried.chain([deletes]).collect()).await;

    deleted.select_scan(&[]).unwrap().row_groups.total_rows()
}

#[tokio::test]
async fn a_vector_deletes_from_its_file_under_every_spelling_of_the_address() {
    let as_the_table = count_rows_after_deletion(load, "file:///").await;
    let only_the_vector = count_rows_after_deletion(load, "file:/").await;
    let file_and_vector =
        count_rows_after_deletion(load_as_engine_of_another_spelling, "file:/").await;

    assert_eq!([as_the_table, only_the_vector, file_and_vector], [9, 9, 9]);
}
