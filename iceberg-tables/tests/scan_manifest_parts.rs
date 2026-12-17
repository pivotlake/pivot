//! What a scan reads of a table's data manifests, and what it finds held of
//! them: a manifest is parsed once for every part of it, by partition and by
//! column, and a scan after it, of whichever version lists the manifest,
//! selects its files through those parts.

mod support;

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, Scalar};
use iceberg::spec::Transform;
use iceberg_tables::Table;
use iceberg_tables::files::data_files::AddedDataFile;
use object_storage::{FileRef, ObjectPath};
use parquet_engine::{FileStats, PushedPredicate};
use planner::expression::{Compare, CompareType, Expression, Ref};
use planner::types::Type;
use support::{
    Fixture, append, column, create_partitioned_table, create_table_of, int_scalar, load,
    repartition, selected, v_equals,
};

/// The filter `w = value`, on the second column of a table of `v` and `w`.
fn w_equals(value: i64) -> Vec<Expression> {
    vec![Expression::Compare(Compare {
        left: Box::new(Expression::Ref(Ref {
            column_idx: 1,
            return_type: Type::Int64,
            name: None,
        })),
        right: Box::new(Expression::Constant(int_scalar(value))),
        compare_type: CompareType::Equal,
        return_type: Type::Boolean,
    })]
}

/// An entry for `name`, a file of ten rows holding `v` in every row of the
/// column `v` and `w` in every row of the column `w`.
fn entry_of_v_and_w(name: &str, v: i64, w: i64) -> AddedDataFile {
    let bound = |value: i64| -> ArrayRef { Arc::new(Int64Array::from(vec![value])) };
    let bounds = HashMap::from([("v".to_string(), bound(v)), ("w".to_string(), bound(w))]);
    AddedDataFile {
        file: FileRef {
            path: ObjectPath::new(format!("{name}.parquet")),
            size: 10,
        },
        partition: None,
        stats: Some(Arc::new(FileStats {
            num_records: Some(10),
            min_values: bounds.clone(),
            max_values: bounds,
            null_counts: HashMap::from([("v".to_string(), 0), ("w".to_string(), 0)]),
            nan_counts: HashMap::new(),
        })),
        sort_order_id: None,
    }
}

/// Write `name`, a Parquet file whose column `v` holds 1 and a NaN its bounds
/// leave out and its footer does not count, into the table's directory, and
/// hand back its entry, which counts `nan_count` NaNs.
fn write_file_with_a_nan(fixture: &Fixture, name: &str, nan_count: Option<i64>) -> AddedDataFile {
    let one: ArrayRef = Arc::new(Float64Array::from(vec![1.0]));
    let bounds = HashMap::from([("v".to_string(), one)]);
    let entry = AddedDataFile {
        file: FileRef {
            path: ObjectPath::new(format!("{name}.parquet")),
            size: 0,
        },
        partition: None,
        stats: Some(Arc::new(FileStats {
            num_records: Some(2),
            min_values: bounds.clone(),
            max_values: bounds,
            null_counts: HashMap::from([("v".to_string(), 0)]),
            nan_counts: nan_count
                .map(|nans| ("v".to_string(), nans))
                .into_iter()
                .collect(),
        })),
        sort_order_id: None,
    };
    fixture.write_rows(entry, Arc::new(Float64Array::from(vec![1.0, f64::NAN])))
}

/// How many files a scan of `table` for `v > 100` opens, and the location of
/// the file of each row group its statistics leave to read.
fn scan_above_hundred(table: &Table) -> (usize, Vec<String>) {
    let hundred: ArrayRef = Arc::new(Float64Array::from(vec![100.0]));
    let above_hundred = Expression::Compare(Compare {
        left: Box::new(Expression::Ref(Ref {
            column_idx: 0,
            return_type: Type::Float64,
            name: None,
        })),
        right: Box::new(Expression::Constant(Scalar::new(hundred))),
        compare_type: CompareType::Greater,
        return_type: Type::Boolean,
    });
    let predicates = PushedPredicate::from_filter(&above_hundred);
    let scan = table.select_scan(&[above_hundred]).unwrap();
    let kept = scan.row_groups.prune_row_groups(&predicates);
    let locations = kept.row_groups().iter();
    let locations = locations.map(|row_group| row_group.open_file.location());
    (scan.files_selected, locations.collect())
}

#[tokio::test]
async fn a_file_whose_nans_nobody_counted_is_opened_and_its_row_groups_are_skipped() {
    let (fixture, created) = create_table_of(&[column("v", Type::Float64)], &[], &[]).await;
    append(
        &created,
        vec![write_file_with_a_nan(&fixture, "uncounted", None)],
    )
    .await;

    let (files_opened, row_groups_kept) = scan_above_hundred(&load(&fixture));

    assert_eq!(files_opened, 1);
    assert_eq!(row_groups_kept, Vec::<String>::new());
}

#[tokio::test]
async fn a_counted_nan_keeps_the_row_groups_of_its_own_file_alone() {
    let (fixture, created) = create_table_of(&[column("v", Type::Float64)], &[], &[]).await;
    append(
        &created,
        vec![
            write_file_with_a_nan(&fixture, "first", None),
            write_file_with_a_nan(&fixture, "counted", Some(1)),
            write_file_with_a_nan(&fixture, "last", None),
        ],
    )
    .await;

    let (files_opened, row_groups_kept) = scan_above_hundred(&load(&fixture));

    assert_eq!(files_opened, 3);
    assert_eq!(row_groups_kept.len(), 1, "{row_groups_kept:?}");
    assert!(row_groups_kept[0].ends_with("counted.parquet"));
}

#[tokio::test]
async fn a_second_scan_of_every_partition_reads_no_manifest_that_holds_several() {
    let (fixture, created) = create_partitioned_table().await;
    append(
        &created,
        vec![
            fixture.write_file("seven", 7),
            fixture.write_file("nine", 9),
        ],
    )
    .await;
    let opened = load(&fixture);
    selected(&opened, &[]);
    fixture.delete_data_manifests(&opened);

    let files = selected(&opened, &[]);

    assert_eq!(files, ["seven.parquet", "nine.parquet"]);
}

#[tokio::test]
async fn a_scan_of_one_partition_leaves_the_files_of_the_others_in_its_manifest_held() {
    let (fixture, created) = create_partitioned_table().await;
    append(
        &created,
        vec![
            fixture.write_file("seven", 7),
            fixture.write_file("nine", 9),
        ],
    )
    .await;
    let opened = load(&fixture);
    selected(&opened, &v_equals(7));
    fixture.delete_data_manifests(&opened);

    let files = selected(&opened, &v_equals(9));

    assert_eq!(files, ["nine.parquet"]);
}

#[tokio::test]
async fn a_scan_filtered_on_a_column_no_scan_compared_before_reads_no_manifest() {
    let columns = [column("v", Type::Int64), column("w", Type::Int64)];
    let (fixture, created) = create_table_of(&columns, &[], &[]).await;
    append(
        &created,
        vec![
            entry_of_v_and_w("low", 1, 10),
            entry_of_v_and_w("high", 2, 20),
        ],
    )
    .await;
    let opened = load(&fixture);
    opened.select_scan(&v_equals(5)).unwrap();
    fixture.delete_data_manifests(&opened);

    let selection = opened.select_scan(&w_equals(99)).unwrap();

    assert!(selection.row_groups.row_groups().is_empty());
}

#[tokio::test]
async fn a_version_under_another_partition_spec_scans_through_the_parts_an_earlier_one_read() {
    let (fixture, created) = create_partitioned_table().await;
    let written = append(&created, vec![fixture.write_file("seven", 7)]).await;
    written.select_scan(&[]).unwrap();
    let repartitioned = repartition(&fixture, &[("v", "v_bucket", Transform::Bucket(4))]);
    fixture.delete_data_manifests(&repartitioned);

    let files = selected(&repartitioned, &[]);

    assert_eq!(files, ["seven.parquet"]);
}

/// The paths the manifest list of `table` gives its data manifests.
fn list_manifest_paths(table: &Table) -> Vec<String> {
    let manifests = table.manifest_list().data_manifests();
    manifests
        .map(|manifest| manifest.manifest_path.clone())
        .collect()
}

#[tokio::test]
async fn forgetting_a_manifest_leaves_no_part_of_it_cached_and_the_parts_of_the_others_held() {
    let (fixture, created) = create_partitioned_table().await;
    let first = append(&created, vec![fixture.write_file("seven", 7)]).await;
    let second = append(&first, vec![fixture.write_file("nine", 9)]).await;
    selected(&second, &[]);
    let manifests = list_manifest_paths(&second);
    let forgotten = fixture.location.find_path_for_uri(&manifests[0]).unwrap();

    second
        .forget_manifests(&[forgotten, ObjectPath::new("seven.parquet")])
        .unwrap();

    assert!(second.list_cached_manifest_parts(&manifests[0]).is_empty());
    assert!(!second.list_cached_manifest_parts(&manifests[1]).is_empty());
}

#[tokio::test]
async fn a_forgotten_manifest_is_read_again() {
    let (fixture, created) = create_partitioned_table().await;
    let written = append(&created, vec![fixture.write_file("seven", 7)]).await;
    written.select_scan(&[]).unwrap();
    let manifests = list_manifest_paths(&written);
    let forgotten = fixture.location.find_path_for_uri(&manifests[0]).unwrap();

    written.forget_manifests(&[forgotten]).unwrap();
    fixture.delete_data_manifests(&written);
    let scan_without_its_manifest = written.select_scan(&[]);

    assert!(scan_without_its_manifest.is_err());
}
