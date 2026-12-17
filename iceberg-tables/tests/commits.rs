//! Committing to a table: an append or a replace lands as the next version,
//! of several writers from one version exactly one wins, what was committed
//! is read back whole, in order, and a commit reads of the store the
//! manifest list it wrote and, of the version it was built on, the manifest
//! list and the manifests it merges or looks for a replaced file in.

mod support;

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::Runtime;
use iceberg::io::FileIO;
use iceberg::spec::{
    FormatVersion, Manifest, ManifestStatus, Operation, SortOrder, TableMetadataBuilder,
    UnboundPartitionSpec,
};
use iceberg::table::Table as SpecTable;
use iceberg::{NamespaceIdent, TableIdent};
use iceberg_tables::commit::RemovedFile;
use iceberg_tables::test_support::Faults;
use iceberg_tables::types::schema::build_schema;
use iceberg_tables::{Error, MetadataFile, Table};
use object_storage::ObjectPath;
use parquet_engine::{PartitionValues, scalar_equal};
use planner::catalog::Column;
use planner::types::Type;
use support::{
    append, avro_objects, columns, commit_replace, count_manifests, create_table, describe, entry,
    find_partition_holding, int_scalar, live_entry, load, load_as_engine_of_another_spelling,
    load_over_faulty_store, lower_manifest_merge_threshold, partition_entry, paths, repartition,
    version,
};

/// What a version's manifests record of one live file, with what a
/// manifest leaves implicit inherited from its manifest-list entry.
struct RecordedFile {
    sequence_number: i64,
    first_row_id: Option<i64>,
    manifest_path: String,
}

/// What the data manifests `table` lists record of its live file
/// `path`, read from the store.
fn read_recorded_file(table: &Table, path: &str) -> RecordedFile {
    let location = table.location();
    for listed in table.manifest_list().data_manifests() {
        let manifest_file = location.find_path_for_uri(&listed.manifest_path).unwrap();
        let bytes = location
            .store()
            .get(&location.resolve_table_path(&manifest_file))
            .unwrap()
            .unwrap();
        let manifest = Manifest::parse_avro(&bytes).unwrap();
        let mut next_row_id = listed.first_row_id.map(|first| first as i64);
        for entry in manifest.entries().iter().filter(|entry| entry.is_alive()) {
            let data = entry.data_file();
            let first_row_id = data.first_row_id().or(next_row_id);
            if data.first_row_id().is_none() {
                next_row_id = next_row_id.map(|next| next + data.record_count() as i64);
            }
            if !data.file_path().ends_with(&format!("/{path}")) {
                continue;
            }
            let sequence_number = entry.sequence_number().unwrap_or_else(|| {
                assert_eq!(entry.status(), ManifestStatus::Added);
                listed.sequence_number
            });
            return RecordedFile {
                sequence_number,
                first_row_id,
                manifest_path: listed.manifest_path.clone(),
            };
        }
    }
    panic!("{path} is live");
}

#[tokio::test]
async fn a_new_table_is_its_stores_first_version_with_no_snapshot() {
    let (fixture, table) = create_table(&[]).await;

    let loaded = load(&fixture);

    assert_eq!(version(&fixture, &table), 1);
    assert_eq!(fixture.metadata_store.count_versions(), 1);
    assert_eq!(version(&fixture, &loaded), 1);
    assert_eq!(loaded.metadata().format_version(), FormatVersion::V3);
    assert_eq!(loaded.uuid(), table.uuid());
    assert!(loaded.metadata().current_snapshot().is_none());
    assert!(loaded.entries().unwrap().is_empty());
    assert_eq!(loaded.columns(), columns().as_slice());
}

#[tokio::test]
async fn appends_commit_at_successive_versions_with_contiguous_row_ids() {
    let (fixture, created) = create_table(&[]).await;

    let after_a = append(&created, vec![entry("a", 100, 1, 100)]).await;
    let after_b = append(&after_a, vec![entry("b", 50, 101, 150)]).await;
    let loaded = load(&fixture);

    assert_eq!(
        (version(&fixture, &after_a), version(&fixture, &after_b)),
        (2, 3)
    );
    assert_eq!(paths(&loaded), ["a.parquet", "b.parquet"]);
    let (a, b) = (
        read_recorded_file(&loaded, "a.parquet"),
        read_recorded_file(&loaded, "b.parquet"),
    );
    assert_eq!((a.sequence_number, b.sequence_number), (1, 2));
    assert_eq!((a.first_row_id, b.first_row_id), (Some(0), Some(100)));
    assert_eq!(loaded.metadata().next_row_id(), 150);
    assert_eq!(loaded.metadata().snapshots().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_second_writer_from_one_base_loses_and_leaves_no_objects() {
    let (fixture, created) = create_table(&[]).await;
    let after_a = append(&created, vec![entry("a", 1, 1, 1)]).await;
    let objects_before = avro_objects(&fixture.location);

    let lost = created
        .commit(Vec::new(), vec![entry("b", 1, 2, 2)])
        .await
        .unwrap();

    assert!(lost.is_none());
    assert_eq!(fixture.metadata_store.count_versions(), 2);
    assert_eq!(avro_objects(&fixture.location), objects_before);
    assert_eq!(paths(&after_a), ["a.parquet"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_committed_version_is_loaded_with_one_read_of_the_store() {
    let (fixture, _created) = create_table(&[]).await;
    let faults = Arc::new(Faults::default());
    let table = load_over_faulty_store(&fixture, &faults);
    faults.take_requests();

    let committed = table
        .commit(Vec::new(), vec![entry("a", 1, 1, 1)])
        .await
        .unwrap();
    let requests = faults.take_requests();

    let committed = committed.expect("the commit succeeded");
    assert_eq!(version(&fixture, &committed), 2);
    // The manifest list of the snapshot the commit added.
    assert_eq!((requests.object_reads, requests.listings), (1, 0));
    assert_eq!(paths(&committed), ["a.parquet"]);
    assert_eq!(avro_objects(&fixture.location), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_whose_manifest_list_cannot_be_read_back_stands_with_its_objects() {
    use std::sync::atomic::Ordering;
    let (fixture, _created) = create_table(&[]).await;
    let faults = Arc::new(Faults::default());
    let table = load_over_faulty_store(&fixture, &faults);
    faults.fail_gets.store(true, Ordering::SeqCst);

    let unloaded = table
        .commit(Vec::new(), vec![entry("a", 1, 1, 1)])
        .await
        .err();

    let error = unloaded.expect("the committed version could not be loaded");
    assert!(matches!(error, Error::CommittedTableUnloaded { .. }));
    assert!(error.may_have_committed());
    assert_eq!(fixture.metadata_store.count_versions(), 2);
    assert_eq!(avro_objects(&fixture.location), 2);
    assert_eq!(paths(&load(&fixture)), ["a.parquet"]);
}

#[tokio::test]
async fn a_removal_retires_the_file_and_carries_the_rest_with_their_numbers() {
    let (fixture, created) = create_table(&[]).await;
    let table = append(
        &created,
        vec![entry("a", 10, 1, 10), entry("b", 10, 11, 20)],
    )
    .await;
    let table = append(&table, vec![entry("c", 10, 21, 30)]).await;
    let b_before = read_recorded_file(&table, "b.parquet");

    let replaced = commit_replace(&table, &["a.parquet"], vec![entry("d", 10, 1, 10)])
        .await
        .unwrap()
        .unwrap();
    let loaded = load(&fixture);

    assert_eq!(paths(&replaced), ["b.parquet", "c.parquet", "d.parquet"]);
    assert_eq!(paths(&loaded), paths(&replaced));
    let b = read_recorded_file(&loaded, "b.parquet");
    assert_eq!(b.sequence_number, b_before.sequence_number);
    assert_eq!(b.first_row_id, b_before.first_row_id);
    assert_ne!(b.manifest_path, b_before.manifest_path);
    let snapshot = loaded.metadata().current_snapshot().unwrap();
    assert_eq!(snapshot.summary().operation, Operation::Replace);
    assert_eq!(
        snapshot.summary().additional_properties["deleted-data-files"],
        "1"
    );
    assert_eq!(count_manifests(&loaded), 3);
}

#[tokio::test]
async fn refresh_refuses_a_table_created_again_before_reading_any_of_it() {
    let (fixture, created) = create_table(&[]).await;
    append(&created, vec![entry("a", 1, 1, 1)]).await;
    let faults = Arc::new(Faults::default());
    let held = load_over_faulty_store(&fixture, &faults);
    fixture
        .metadata_store
        .publish_changed(|builder| builder.assign_uuid(uuid::Uuid::new_v4()));
    faults.take_requests();

    let refreshed = held.refresh().await;
    let requests = faults.take_requests();

    assert!(matches!(refreshed, Err(Error::TableRecreated { .. })));
    assert_eq!(requests.object_reads, 0);
}

#[tokio::test]
async fn refresh_sees_a_version_committed_from_another_copy() {
    let (fixture, created) = create_table(&[]).await;
    let reader = load(&fixture);
    let writer = append(&created, vec![entry("a", 1, 1, 1)]).await;

    let refreshed = Arc::new(reader.refresh().await.unwrap().unwrap());
    let unchanged = refreshed.refresh().await.unwrap();

    assert_eq!(refreshed.metadata_location(), writer.metadata_location());
    assert_eq!(paths(&refreshed), ["a.parquet"]);
    assert!(unchanged.is_none());
}

#[tokio::test]
async fn a_partitioned_table_records_each_files_tuple() {
    let (fixture, created) = create_table(&["v".to_string()]).await;
    let mut partitioned = entry("a", 3, 7, 7);
    partitioned.partition = Some(PartitionValues::from([("v".to_string(), int_scalar(7))]));

    append(&created, vec![partitioned]).await;
    let loaded = load(&fixture);

    assert_eq!(describe(&created).partition_by, ["v"]);
    let tuple = live_entry(&loaded, "a.parquet").partition.unwrap();
    assert_eq!(scalar_equal(&tuple["v"], &int_scalar(7)), Some(true));
}

#[tokio::test]
async fn a_replace_of_a_file_written_under_an_earlier_partition_spec_is_refused() {
    let (fixture, created) = create_table(&["v".to_string()]).await;
    append(&created, vec![partition_entry("by-value", 7, 0)]).await;
    let unpartitioned = repartition(&fixture, &[]);
    let merged = vec![entry("merged", 10, 7, 7)];

    let refused = commit_replace(&unpartitioned, &["by-value.parquet"], merged)
        .await
        .err();

    assert!(matches!(
        refused,
        Some(Error::ReplacedFileOfAnotherPartitionSpec { spec_id, default_spec_id, .. })
            if spec_id == created.metadata().default_partition_spec_id()
                && default_spec_id == unpartitioned.metadata().default_partition_spec_id()
    ));
    assert_eq!(paths(&load(&fixture)), ["by-value.parquet"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replace_of_a_file_its_partition_does_not_hold_is_refused() {
    let (fixture, created) = create_table(&[]).await;
    let table = append(&created, vec![entry("a", 1, 1, 1)]).await;
    let partition = find_partition_holding(&table, "a.parquet");
    let removed = ["a.parquet", "gone.parquet"]
        .into_iter()
        .map(|path| RemovedFile {
            partition: Arc::clone(&partition),
            path: ObjectPath::new(path),
        })
        .collect();

    let refused = table.commit(removed, vec![entry("b", 1, 1, 1)]).await.err();

    assert!(matches!(
        refused,
        Some(Error::RemovedFileNotLive { file, .. }) if file == "gone.parquet"
    ));
    assert_eq!(paths(&load(&fixture)), ["a.parquet"]);
}

#[tokio::test]
async fn a_replace_removes_files_of_two_partitions_and_adds_each_ones_replacement() {
    let (fixture, created) = create_table(&["v".to_string()]).await;
    let written = vec![
        partition_entry("one", 1, 0),
        partition_entry("two", 2, 0),
        partition_entry("kept", 2, 0),
    ];
    let table = append(&created, written).await;
    let partition_of_one = find_partition_holding(&table, "one.parquet");
    let partition_of_two = find_partition_holding(&table, "two.parquet");
    let merged = vec![
        partition_entry("one-merged", 1, 0),
        partition_entry("two-merged", 2, 0),
    ];

    commit_replace(&table, &["two.parquet", "one.parquet"], merged)
        .await
        .unwrap()
        .expect("no other writer");
    let loaded = load(&fixture);

    let live = ["kept.parquet", "one-merged.parquet", "two-merged.parquet"];
    assert_eq!(paths(&loaded), live);
    let partitions = live.map(|path| find_partition_holding(&loaded, path));
    let expected_partitions = [&partition_of_two, &partition_of_one, &partition_of_two];
    assert!(partitions.iter().eq(expected_partitions));
    assert_eq!(loaded.count_stored_rows().unwrap(), 30);
}

#[tokio::test]
async fn files_two_engines_recorded_under_two_spellings_are_removed_together() {
    let (fixture, created) = create_table(&[]).await;
    append(&created, vec![entry("a", 1, 1, 1)]).await;
    let other_engine = load_as_engine_of_another_spelling(&fixture);
    append(&other_engine, vec![entry("b", 1, 2, 2)]).await;
    let table = load(&fixture);

    commit_replace(
        &table,
        &["a.parquet", "b.parquet"],
        vec![entry("merged", 2, 1, 2)],
    )
    .await
    .unwrap()
    .expect("no other writer");

    assert_eq!(paths(&load(&fixture)), ["merged.parquet"]);
}

#[tokio::test]
async fn files_of_two_spellings_in_one_manifest_are_each_removed() {
    let (fixture, _created) = create_table(&[]).await;
    let table = lower_manifest_merge_threshold(&fixture);
    append(&table, vec![entry("a", 1, 1, 1), entry("kept", 1, 3, 3)]).await;
    let other_engine = load_as_engine_of_another_spelling(&fixture);
    append(&other_engine, vec![entry("b", 1, 2, 2)]).await;
    let table = load(&fixture);

    commit_replace(
        &table,
        &["a.parquet", "b.parquet"],
        vec![entry("merged", 2, 1, 2)],
    )
    .await
    .unwrap()
    .expect("no other writer");

    assert_eq!(table.manifest_list().data_manifests().count(), 1);
    assert_eq!(paths(&load(&fixture)), ["kept.parquet", "merged.parquet"]);
}

#[tokio::test]
async fn a_file_read_under_one_spelling_is_removed_by_an_engine_of_another() {
    let (fixture, created) = create_table(&[]).await;
    let table = append(&created, vec![entry("a", 1, 1, 1)]).await;
    let live_before = paths(&table);
    let other_engine = load_as_engine_of_another_spelling(&fixture);

    commit_replace(&other_engine, &["a.parquet"], vec![entry("b", 1, 1, 1)])
        .await
        .unwrap()
        .expect("no other writer");

    assert_eq!(live_before, ["a.parquet"]);
    assert_eq!(paths(&load(&fixture)), ["b.parquet"]);
}

#[tokio::test]
async fn a_version_built_on_an_earlier_one_reads_only_the_manifests_that_joined() {
    let (fixture, created) = create_table(&[]).await;
    let first = append(&created, vec![entry("a", 10, 1, 10)]).await;
    paths(&first);
    let first_manifest = first.manifest_list().data_manifests().next().unwrap();
    let first_manifest = first_manifest.manifest_path.clone();
    let second = append(&first, vec![entry("b", 10, 11, 20)]).await;
    let location = &fixture.location;
    let manifest_key =
        location.resolve_table_path(&location.find_path_for_uri(&first_manifest).unwrap());
    location.store().delete(&manifest_key).unwrap();

    let files = paths(&second);

    assert_eq!(files, ["a.parquet", "b.parquet"]);
}

#[tokio::test]
async fn a_scan_reports_a_column_nullable_only_while_a_live_file_records_a_null_in_it() {
    let (fixture, created) = create_table(&[]).await;
    let write = |name: &str, low: i64| fixture.write_data_file(entry(name, 10, low, low + 9), low);
    let mut holed = write("holed", 11);
    Arc::get_mut(holed.stats.as_mut().unwrap())
        .unwrap()
        .null_counts
        .insert("v".to_string(), 3);

    let dense = append(&created, vec![write("dense", 1)]).await;
    let with_holes = append(&dense, vec![holed]).await;
    let rewritten = commit_replace(&with_holes, &["holed.parquet"], vec![write("filled", 11)])
        .await
        .unwrap()
        .unwrap();

    let scan_nullability = |table: &Table| table.select_scan(&[]).unwrap().nullability;
    assert_eq!(scan_nullability(&created), [true]);
    assert_eq!(scan_nullability(&dense), [false]);
    assert_eq!(scan_nullability(&with_holes), [true]);
    assert_eq!(scan_nullability(&rewritten), [false]);
}

#[tokio::test]
async fn commits_merging_manifests_read_the_carried_ones_from_the_store() {
    let (fixture, _created) = create_table(&[]).await;
    let faults = Arc::new(Faults::default());
    let mut table = load_over_faulty_store(&fixture, &faults);
    let appends = 100;
    faults.take_requests();

    for number in 0..appends {
        let low = number * 10;
        table = append(
            &table,
            vec![entry(&format!("f{number:03}"), 10, low, low + 9)],
        )
        .await;
    }
    let requests = faults.take_requests();

    assert_eq!(count_manifests(&table), 1);
    assert_eq!(paths(&table).len(), appends as usize);
    // Each commit reads the manifest list it wrote and, but for the first,
    // the one it is built on; the one that merged every manifest into one
    // reads them all, the 99 it carried and the one it wrote for its own
    // file.
    assert_eq!(requests.object_reads, 3 * appends as usize - 1);
    assert_eq!(requests.listings, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rewrite_reads_only_the_data_manifests_that_hold_the_files_it_replaces() {
    let (fixture, _created) = create_table(&[]).await;
    let faults = Arc::new(Faults::default());
    let mut table = load_over_faulty_store(&fixture, &faults);
    let manifests = 20;
    for number in 0..manifests {
        table = append(
            &table,
            vec![entry(&format!("f{number:02}"), 10, number, number)],
        )
        .await;
    }
    let partition = find_partition_holding(&table, "f00.parquet");
    let replaced = RemovedFile {
        partition,
        path: ObjectPath::new("f00.parquet"),
    };
    faults.take_requests();

    let rewritten = table
        .commit(vec![replaced], vec![entry("merged", 10, 0, 0)])
        .await;
    let requests = faults.take_requests();

    assert_eq!(count_manifests(&table), manifests as usize);
    assert!(rewritten.unwrap().is_some());
    // The one manifest that holds the file replaced, for its entry, and the
    // manifest list the rewrite wrote. The manifest list it is built on is
    // the one the table holds, and is not read again.
    assert_eq!(requests.object_reads, 2);
    assert_eq!(requests.listings, 0);
}

#[tokio::test]
async fn many_appends_leave_few_manifests_and_every_file() {
    let (fixture, created) = create_table(&[]).await;
    let mut table = created;
    let appends = 100;

    for number in 0..appends {
        let low = number * 10;
        table = append(
            &table,
            vec![entry(&format!("f{number:03}"), 10, low, low + 9)],
        )
        .await;
    }
    let loaded = load(&fixture);

    assert_eq!(paths(&loaded).len(), appends as usize);
    assert_eq!(paths(&loaded), paths(&table));
    assert!(count_manifests(&loaded) < 10);
}

#[tokio::test]
async fn a_table_without_a_metadata_location_is_refused_under_its_identifier() {
    let id_column = Column {
        name: "id".to_string(),
        col_type: Type::Int64,
    };
    let metadata = TableMetadataBuilder::new(
        build_schema(&[id_column]).unwrap(),
        UnboundPartitionSpec::builder().build(),
        SortOrder::unsorted_order(),
        "file:///t".to_string(),
        FormatVersion::V3,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let staged = SpecTable::builder()
        .metadata(metadata)
        .identifier(TableIdent::new(
            NamespaceIdent::new("db".to_string()),
            "t".to_string(),
        ))
        .file_io(FileIO::new_with_memory())
        .runtime(Runtime::try_current().unwrap())
        .build()
        .unwrap();

    let refused = MetadataFile::try_from(&staged);

    assert!(matches!(
        refused,
        Err(Error::TableMetadataMissing { table }) if table == "db.t"
    ));
}
