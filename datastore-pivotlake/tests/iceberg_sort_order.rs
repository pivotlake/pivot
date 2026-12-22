//! The sort order a managed table's manifests record for its data files: the
//! table's own for a file whose rows a writer put in that order, the unsorted
//! order for a file written in none, and nothing for a file adopted as it lay;
//! and what `SORTED BY` takes as a table's sort columns.

mod iceberg_support;

use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use iceberg_support::{Database, names_in, write_int_parquet};
use iceberg_tables::iceberg::spec::{
    FormatVersion, Manifest, ManifestList, ManifestStatus, TableMetadata,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

/// The current metadata of the table at `table_path`.
fn read_current_metadata(table_path: &Path) -> TableMetadata {
    let metadata_dir = table_path.join("metadata");
    let latest = names_in(&metadata_dir)
        .into_iter()
        .filter(|name| name.ends_with(".metadata.json"))
        .max()
        .unwrap();
    serde_json::from_slice(&std::fs::read(metadata_dir.join(latest)).unwrap()).unwrap()
}

/// The file path and the sort order id of every live entry of the current
/// snapshot's manifests.
fn read_live_sort_order_ids(table_path: &Path) -> Vec<(String, Option<i32>)> {
    let metadata_dir = table_path.join("metadata");
    let metadata = read_current_metadata(table_path);
    let list_name = metadata
        .current_snapshot()
        .unwrap()
        .manifest_list()
        .rsplit('/')
        .next()
        .unwrap()
        .to_string();
    let list = ManifestList::parse_with_version(
        &std::fs::read(metadata_dir.join(list_name)).unwrap(),
        FormatVersion::V3,
    )
    .unwrap();
    let mut live = Vec::new();
    for manifest in list.entries() {
        let name = manifest.manifest_path.rsplit('/').next().unwrap();
        let parsed =
            Manifest::parse_avro(&std::fs::read(metadata_dir.join(name)).unwrap()).unwrap();
        for entry in parsed.entries() {
            if entry.status() != ManifestStatus::Deleted {
                live.push((
                    entry.file_path().to_string(),
                    entry.data_file().sort_order_id(),
                ));
            }
        }
    }
    live
}

/// The values of the one `BIGINT` column of the Parquet file a manifest names
/// by `file_uri`, in the order the file holds its rows.
fn read_values_in_file_order(file_uri: &str) -> Vec<Option<i64>> {
    let path = file_uri.strip_prefix("file://").unwrap_or(file_uri);
    ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .flat_map(|batch| {
            batch
                .unwrap()
                .column(0)
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn an_inserted_file_of_a_sorted_table_records_the_tables_sort_order() {
    let mut db = Database::new();
    db.execute("CREATE TABLE t (value BIGINT) SORTED BY (value)");

    db.execute("INSERT INTO t VALUES (3), (NULL), (1), (2)");

    let table_path = db.table_path("t");
    let live = read_live_sort_order_ids(&table_path);
    let sort_order_id = read_current_metadata(&table_path).default_sort_order_id();
    assert_eq!(sort_order_id, 1);
    assert_eq!(live.len(), 1, "{live:?}");
    assert_eq!(live[0].1, Some(1));
    assert_eq!(
        read_values_in_file_order(&live[0].0),
        [None, Some(1), Some(2), Some(3)]
    );
}

#[test]
fn a_sorted_by_key_that_is_not_a_column_is_refused_naming_the_key() {
    let mut db = Database::new();

    let error = db
        .try_execute("CREATE TABLE t (n BIGINT) SORTED BY (n + 1)")
        .unwrap_err();

    assert!(
        error.contains("SORTED BY key `(n + 1)` is not a column"),
        "{error}"
    );
}

#[test]
fn a_sorted_by_column_the_table_does_not_declare_is_refused_naming_the_column() {
    let mut db = Database::new();

    let error = db
        .try_execute("CREATE TABLE t (n BIGINT) SORTED BY (missing)")
        .unwrap_err();

    assert!(
        error.contains("SORTED BY column `missing` is not a declared column of the table"),
        "{error}"
    );
}

#[test]
fn a_direction_or_a_null_ordering_in_sorted_by_is_refused() {
    let mut db = Database::new();

    let descending = db
        .try_execute("CREATE TABLE t (n BIGINT) SORTED BY (n DESC)")
        .unwrap_err();
    let nulls_last = db
        .try_execute("CREATE TABLE t (n BIGINT) SORTED BY (n NULLS LAST)")
        .unwrap_err();

    assert!(descending.contains("syntax error"), "{descending}");
    assert!(nulls_last.contains("syntax error"), "{nulls_last}");
}

#[test]
fn a_compacted_file_of_a_sorted_table_records_the_tables_sort_order() {
    let mut db = Database::new();
    db.execute("CREATE TABLE t (value BIGINT) SORTED BY (value)");
    db.execute("INSERT INTO t VALUES (5), (1)");
    db.execute("INSERT INTO t VALUES (4), (NULL), (2)");

    db.compact("t", true);

    let live = read_live_sort_order_ids(&db.table_path("t"));
    assert_eq!(live.len(), 1, "{live:?}");
    assert_eq!(live[0].1, Some(1));
    assert_eq!(
        read_values_in_file_order(&live[0].0),
        [None, Some(1), Some(2), Some(4), Some(5)]
    );
}

#[test]
fn a_file_of_an_unsorted_table_records_the_unsorted_order() {
    let mut db = Database::new();
    db.execute("CREATE TABLE t (value BIGINT)");

    db.execute("INSERT INTO t VALUES (3), (1), (2)");

    let live = read_live_sort_order_ids(&db.table_path("t"));
    assert_eq!(live.len(), 1, "{live:?}");
    assert_eq!(live[0].1, Some(0));
}

#[test]
fn an_adopted_file_records_no_sort_order() {
    let mut db = Database::new();
    let adopted = db.path().join("events");
    std::fs::create_dir_all(&adopted).unwrap();
    write_int_parquet(&adopted.join("a.parquet"), &[3, 1, 2]);

    db.execute(
        "CREATE TABLE events (value BIGINT) \
         SORTED BY (value) WITH (with_pre_existing_parquets = 'events')",
    );

    let live = read_live_sort_order_ids(&db.table_path("events"));
    assert_eq!(live.len(), 1, "{live:?}");
    assert_eq!(live[0].1, None);
}

fn adopt_with_sort_key(groups: &[&[i64]]) -> Database {
    let mut db = Database::new();
    let adopted = db.path().join("events");
    std::fs::create_dir_all(&adopted).unwrap();
    let file = std::fs::File::create(adopted.join("a.parquet")).unwrap();
    let schema = iceberg_support::int_batch(groups[0]).schema();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema, None).unwrap();
    for group in groups {
        writer.write(&iceberg_support::int_batch(group)).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    db.execute(
        "CREATE TABLE events (value BIGINT) \
         SORTED BY (value) WITH (with_pre_existing_parquets = 'events')",
    );
    db.execute("INSERT INTO events VALUES (5), (2)");
    db
}

#[test]
fn compaction_verifies_adopted_files_and_records_the_merged_order() {
    let mut db = adopt_with_sort_key(&[&[1, 3], &[3, 4]]);

    db.compact("events", true);

    let live = read_live_sort_order_ids(&db.table_path("events"));
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].1, Some(1));
    assert_eq!(
        read_values_in_file_order(&live[0].0),
        [1, 2, 3, 3, 4, 5].map(Some)
    );
}

#[test]
fn compaction_skips_unordered_adopted_rows_without_replacing_files() {
    let mut db = adopt_with_sort_key(&[&[3, 1, 2]]);
    let before = read_live_sort_order_ids(&db.table_path("events"));

    db.compact("events", true);

    assert_eq!(read_live_sort_order_ids(&db.table_path("events")), before);
}

#[test]
fn compaction_merges_other_files_when_keys_decrease_between_adopted_groups() {
    let mut db = adopt_with_sort_key(&[&[1, 4], &[3, 5]]);
    db.execute("INSERT INTO events VALUES (6), (1)");

    db.compact("events", true);

    let live = read_live_sort_order_ids(&db.table_path("events"));
    assert_eq!(live.len(), 2);
    let sorted = live.iter().find(|(_, order)| *order == Some(1)).unwrap();
    assert_eq!(read_values_in_file_order(&sorted.0), [1, 2, 5, 6].map(Some));
    assert!(
        live.iter()
            .any(|(path, order)| path.ends_with("a.parquet") && order.is_none())
    );
}
