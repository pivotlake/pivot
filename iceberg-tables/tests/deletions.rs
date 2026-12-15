//! Deleting whole files: those selected in a version leave the
//! table in one commit, which loses to whatever another writer committed
//! first, and beats a compaction of the files it removed.

mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::{ArrayRef, BooleanArray, Float64Array, Scalar};
use async_trait::async_trait;
use iceberg::TableCommit;
use iceberg::spec::{
    FormatVersion, NestedField, Operation, PrimitiveType, Schema, SortOrder, TableMetadataBuilder,
    Transform, UnboundPartitionSpec,
};
use iceberg::table::Table as SpecTable;
use iceberg_tables::delete::DeleteOutcome;
use iceberg_tables::test_support::{Faults, MemoryMetadataStore};
use iceberg_tables::types::schema::build_schema;
use iceberg_tables::{Error, MetadataFile, MetadataStore, Table};
use parquet_engine::FileStats;
use planner::catalog::SchemaQualifiedTableName;
use planner::expression::{
    Compare, CompareType, Conjunction, ConjunctionOp, Expression, IsNull, Ref,
};
use planner::types::Type;
use support::{
    Fixture, append, avro_objects, column, columns, commit_replace, create_partitioned_table,
    create_table, create_table_of, entry, int_scalar, list_expired_objects, load,
    load_over_faulty_stores, partition_entry, paths, pause_between_commits, publish_changed,
    repartition, version,
};

/// The table's column `v`, its first, as a statement's condition reads it.
fn read_v() -> Expression {
    Expression::Ref(Ref {
        column_idx: 0,
        return_type: Type::Int64,
        name: Some("v".to_string()),
    })
}

/// The condition `v = value`.
fn v_is(value: i64) -> Arc<[Expression]> {
    [Expression::Compare(Compare {
        left: Box::new(read_v()),
        right: Box::new(Expression::Constant(int_scalar(value))),
        compare_type: CompareType::Equal,
        return_type: Type::Boolean,
    })]
    .into()
}

/// `table` after a commit that deletes the rows `conditions` are true of,
/// and how many those were.
async fn delete(table: &Arc<Table>, conditions: &Arc<[Expression]>) -> (Arc<Table>, u64) {
    match table
        .delete_rows(conditions, &table.field_ids())
        .await
        .unwrap()
    {
        DeleteOutcome::Committed {
            table,
            deleted_rows,
        } => (table.unwrap(), deleted_rows),
        DeleteOutcome::NothingToDelete => panic!("the table holds no such rows"),
        DeleteOutcome::OutOfDate => panic!("another writer committed first"),
    }
}

#[tokio::test]
async fn a_deletion_drops_the_files_of_the_partitions_it_picks() {
    let (fixture, created) = create_partitioned_table().await;
    let entries = vec![
        partition_entry("a", 1, 0),
        partition_entry("b", 2, 0),
        partition_entry("c", 1, 0),
    ];
    let filled = append(&created, entries).await;

    let (deleted, deleted_rows) = delete(&filled, &v_is(1)).await;

    let snapshot = deleted.metadata().current_snapshot().unwrap();
    assert_eq!(deleted_rows, 20);
    assert_eq!(paths(&load(&fixture)), ["b.parquet"]);
    assert_eq!(snapshot.summary().operation, Operation::Delete);
    assert_eq!(
        snapshot.summary().additional_properties["total-records"],
        "10"
    );
}

#[tokio::test]
async fn a_deletion_that_lost_to_an_append_leaves_no_object_and_selects_the_new_file_next() {
    let (fixture, created) = create_partitioned_table().await;
    let filled = append(&created, vec![partition_entry("a", 1, 0)]).await;
    let appended = append(&filled, vec![partition_entry("b", 1, 0)]).await;
    let objects = avro_objects(&fixture.location);

    let lost = filled
        .delete_rows(&v_is(1), &filled.field_ids())
        .await
        .unwrap();
    let objects_after_losing = avro_objects(&fixture.location);
    let (deleted, deleted_rows) = delete(&appended, &v_is(1)).await;

    assert!(matches!(lost, DeleteOutcome::OutOfDate));
    assert_eq!(objects_after_losing, objects);
    assert_eq!(deleted_rows, 20);
    assert!(paths(&deleted).is_empty());
}

#[tokio::test]
async fn a_deletion_that_lost_to_a_compaction_removes_the_merged_file() {
    let (_fixture, created) = create_partitioned_table().await;
    let entries = vec![partition_entry("a", 1, 0), partition_entry("b", 1, 0)];
    let filled = append(&created, entries).await;
    let mut merged = partition_entry("merged", 1, 0);
    merged.file.size += 1;
    let compacted = commit_replace(&filled, &["a.parquet", "b.parquet"], vec![merged])
        .await
        .unwrap()
        .unwrap()
        .into();

    let lost = filled
        .delete_rows(&v_is(1), &filled.field_ids())
        .await
        .unwrap();
    let (deleted, _) = delete(&compacted, &v_is(1)).await;

    assert!(matches!(lost, DeleteOutcome::OutOfDate));
    assert!(paths(&deleted).is_empty());
}

#[tokio::test]
async fn a_compaction_that_lost_to_a_deletion_brings_no_row_back() {
    let (fixture, created) = create_partitioned_table().await;
    let entries = vec![partition_entry("a", 1, 0), partition_entry("b", 1, 0)];
    let filled = append(&created, entries).await;
    let merged_partition = support::find_partition_holding(&filled, "a.parquet");
    let (deleted, _) = delete(&filled, &v_is(1)).await;
    let merge = || {
        let removed = ["a.parquet", "b.parquet"].map(|path| iceberg_tables::commit::RemovedFile {
            partition: Arc::clone(&merged_partition),
            path: object_storage::ObjectPath::new(path),
        });
        (removed.into(), vec![partition_entry("merged", 1, 0)])
    };

    let (removed, added) = merge();
    let lost = filled.commit(removed, added).await.unwrap();
    let (removed, added) = merge();
    let refused = deleted.commit(removed, added).await;

    assert!(lost.is_none());
    assert!(
        matches!(refused, Err(Error::RemovedFileNotLive { .. })),
        "{:?}",
        refused.err()
    );
    assert!(paths(&load(&fixture)).is_empty());
}

/// A metadata store whose table's objects cannot be read any more once it
/// has applied a commit.
struct UnreadableAfterCommit {
    metadata_store: Arc<MemoryMetadataStore>,
    faults: Arc<Faults>,
}

#[async_trait]
impl MetadataStore for UnreadableAfterCommit {
    async fn load_latest(
        &self,
        name: &SchemaQualifiedTableName,
    ) -> iceberg_tables::Result<MetadataFile> {
        self.metadata_store.load_latest(name).await
    }

    async fn commit(&self, base: &SpecTable, commit: TableCommit) -> iceberg::Result<SpecTable> {
        let committed = self.metadata_store.commit(base, commit).await?;
        self.faults.fail_gets.store(true, Ordering::SeqCst);
        Ok(committed)
    }
}

#[tokio::test]
async fn a_deletion_whose_version_cannot_be_loaded_still_counts_its_rows() {
    let (fixture, created) = create_partitioned_table().await;
    append(&created, vec![partition_entry("a", 1, 0)]).await;
    let faults = Arc::new(Faults::default());
    let metadata_store = Arc::new(UnreadableAfterCommit {
        metadata_store: fixture.metadata_store.clone(),
        faults: Arc::clone(&faults),
    });
    let table = load_over_faulty_stores(&fixture, metadata_store, &faults);

    let outcome = table
        .delete_rows(&v_is(1), &table.field_ids())
        .await
        .unwrap();

    assert!(matches!(
        outcome,
        DeleteOutcome::Committed {
            table: Err(Error::CommittedTableUnloaded { .. }),
            deleted_rows: 10,
        }
    ));
    assert!(paths(&load(&fixture)).is_empty());
}

#[tokio::test]
async fn an_expiry_leaves_to_delete_every_file_of_a_table_that_was_emptied() {
    let (_fixture, created) = create_partitioned_table().await;
    let entries = vec![partition_entry("a", 1, 0), partition_entry("b", 2, 0)];
    let filled = append(&created, entries).await;
    let (emptied, deleted_rows) = delete(&filled, &Arc::from([])).await;
    pause_between_commits();

    let expiry = support::expire_at(&emptied, i64::MAX / 2).await;
    let expired = list_expired_objects(&expiry);

    assert_eq!(deleted_rows, 20);
    for file in ["a.parquet", "b.parquet"] {
        assert!(expired.iter().any(|object| object == file), "{expired:?}");
    }
}

#[tokio::test]
async fn a_deletion_that_may_split_a_file_is_refused_and_names_it() {
    let (fixture, created) = create_table(&[]).await;
    let whole = entry("whole", 1, 1, 1);
    let filled = append(&created, vec![whole, entry("split", 5, 1, 5)]).await;
    let also_split = append(&filled, vec![entry("z", 5, 0, 1)]).await;

    let one = filled.delete_rows(&v_is(1), &filled.field_ids()).await;
    let two = also_split
        .delete_rows(&v_is(1), &also_split.field_ids())
        .await;

    let (one, two) = (
        one.err().unwrap().to_string(),
        two.err().unwrap().to_string(),
    );
    assert!(one.contains("`split.parquet` of table"), "{one}");
    assert!(two.contains(" and 1 other file of table"), "{two}");
    assert_eq!(
        version(&fixture, &load(&fixture)),
        version(&fixture, &also_split)
    );
}

#[tokio::test]
async fn a_file_laid_out_in_another_way_is_judged_by_its_bounds() {
    let (fixture, created) = create_table(&[]).await;
    append(&created, vec![entry("a", 1, 1, 1), entry("b", 1, 2, 3)]).await;
    let repartitioned = repartition(&fixture, &[("v", "v", Transform::Identity)]);

    let (deleted, _) = delete(&repartitioned, &v_is(1)).await;
    let refused = deleted.delete_rows(&v_is(2), &deleted.field_ids()).await;

    assert_eq!(paths(&deleted), ["b.parquet"]);
    assert!(matches!(refused, Err(Error::PartlyMatchingFiles { .. })));
}

#[tokio::test]
async fn a_file_without_column_bounds_is_judged_by_its_partition() {
    let (_fixture, created) = create_partitioned_table().await;
    let without_bounds = |name, value| {
        let mut entry = partition_entry(name, value, 0);
        let stats = Arc::get_mut(entry.stats.as_mut().unwrap()).unwrap();
        stats.min_values.clear();
        stats.max_values.clear();
        stats.null_counts.clear();
        entry
    };
    let entries = vec![without_bounds("a", 1), without_bounds("b", 2)];
    let filled = append(&created, entries).await;

    let (deleted, deleted_rows) = delete(&filled, &v_is(1)).await;

    assert_eq!(deleted_rows, 10);
    assert_eq!(paths(&deleted), ["b.parquet"]);
}

#[tokio::test]
async fn conditions_neither_the_partition_nor_the_bounds_settle_together_are_refused() {
    let columns = [column("v", Type::Int64), column("w", Type::Int64)];
    let (_fixture, created) = create_table_of(&columns, &["v".to_string()], &[]).await;
    let bounded_by_w = |name, value, w: i64| {
        let mut entry = partition_entry(name, value, 0);
        let bound = int_scalar(w).into_inner();
        entry.stats = Some(Arc::new(FileStats {
            num_records: Some(10),
            min_values: HashMap::from([("w".to_string(), Arc::clone(&bound))]),
            max_values: HashMap::from([("w".to_string(), bound)]),
            null_counts: HashMap::from([("w".to_string(), 0)]),
            nan_counts: HashMap::new(),
        }));
        entry
    };
    let entries = vec![
        bounded_by_w("a", 1, 7),
        bounded_by_w("b", 1, 8),
        bounded_by_w("c", 2, 7),
    ];
    let filled = append(&created, entries).await;
    let w_is_seven = Expression::Compare(Compare {
        left: Box::new(Expression::Ref(Ref {
            column_idx: 1,
            return_type: Type::Int64,
            name: Some("w".to_string()),
        })),
        right: Box::new(Expression::Constant(int_scalar(7))),
        compare_type: CompareType::Equal,
        return_type: Type::Boolean,
    });
    let conditions = [v_is(1)[0].clone(), w_is_seven].into();

    let refused = filled.delete_rows(&conditions, &filled.field_ids()).await;

    assert!(matches!(refused, Err(Error::PartlyMatchingFiles { .. })));
}

#[tokio::test]
async fn a_file_whose_nans_nobody_counted_is_not_skipped_for_a_condition_a_nan_meets() {
    let columns = [column("v", Type::Int64), column("amount", Type::Float64)];
    let (fixture, created) = create_table_of(&columns, &[], &[]).await;
    let double = |value: f64| Arc::new(Float64Array::from(vec![value])) as ArrayRef;
    let with_amount = |name, low, high, amount: f64, nan_counts| {
        let mut entry = entry(name, 2, low, high);
        let stats = Arc::get_mut(entry.stats.as_mut().unwrap()).unwrap();
        let amount_column = "amount".to_string();
        stats
            .min_values
            .insert(amount_column.clone(), double(amount));
        stats
            .max_values
            .insert(amount_column.clone(), double(amount));
        stats.null_counts.insert(amount_column, 0);
        stats.nan_counts = nan_counts;
        entry
    };
    let entries = vec![
        with_amount("one_and_a_half_and_nan", 1, 2, 1.5, HashMap::new()),
        with_amount(
            "three",
            3,
            3,
            1.5,
            HashMap::from([("amount".to_string(), 0)]),
        ),
    ];
    let filled = append(&created, entries).await;
    let amount_is_not = Expression::Compare(Compare {
        left: Box::new(Expression::Ref(Ref {
            column_idx: 1,
            return_type: Type::Float64,
            name: Some("amount".to_string()),
        })),
        right: Box::new(Expression::Constant(Scalar::new(double(1.5)))),
        compare_type: CompareType::NotEqual,
        return_type: Type::Boolean,
    });
    let either = Expression::Conjunction(Conjunction {
        op: ConjunctionOp::Or,
        children: vec![v_is(3)[0].clone(), amount_is_not],
    });

    let refused = filled
        .delete_rows(&Arc::from([either]), &filled.field_ids())
        .await;

    assert!(
        matches!(refused, Err(Error::PartlyMatchingFiles { .. })),
        "{:?}",
        refused.err()
    );
    assert_eq!(
        paths(&load(&fixture)),
        ["one_and_a_half_and_nan.parquet", "three.parquet"]
    );
}

/// `fixture`'s table after another writer made its one column the field
/// `field_id`, named `name`, of the same type.
fn change_column(fixture: &Fixture, field_id: i32, name: &str) -> Arc<Table> {
    let field = NestedField::optional(field_id, name, PrimitiveType::Long.into());
    let changed = Schema::builder()
        .with_fields([field.into()])
        .build()
        .unwrap();
    publish_changed(fixture, |builder| {
        let builder = builder.add_schema(changed).unwrap();
        builder.set_current_schema(-1).unwrap()
    })
}

#[tokio::test]
async fn a_condition_on_a_column_that_was_dropped_and_added_again_since_is_refused() {
    let (fixture, created) = create_table(&[]).await;
    let filled = append(&created, vec![entry("a", 10, 1, 1)]).await;
    let changed = change_column(&fixture, 100, "v");
    let v_is_null = Expression::IsNull(IsNull {
        input: Box::new(read_v()),
        negated: false,
    });

    let refused = changed
        .delete_rows(&Arc::from([v_is_null]), &filled.field_ids())
        .await;

    assert!(
        matches!(refused, Err(Error::ConditionColumnChanged { .. })),
        "{:?}",
        refused.err()
    );
    assert_eq!(paths(&load(&fixture)), ["a.parquet"]);
}

#[tokio::test]
async fn a_condition_on_a_column_that_was_renamed_since_deletes_by_it() {
    let (fixture, created) = create_table(&[]).await;
    let entries = vec![entry("a", 10, 1, 1), entry("b", 10, 2, 2)];
    let filled = append(&created, entries).await;
    let field_id = filled.field_ids()[0];
    let renamed = change_column(&fixture, field_id, "w");

    renamed
        .delete_rows(&v_is(1), &filled.field_ids())
        .await
        .unwrap();

    assert_eq!(paths(&load(&fixture)), ["b.parquet"]);
}

#[tokio::test]
async fn a_condition_that_is_false_or_null_of_every_row_selects_nothing() {
    let (fixture, created) = create_partitioned_table().await;
    let filled = append(&created, vec![partition_entry("a", 1, 0)]).await;

    for value in [Some(false), None] {
        let constant: ArrayRef = Arc::new(BooleanArray::from(vec![value]));
        let condition = Expression::Constant(Scalar::new(constant));
        let outcome = filled
            .delete_rows(&Arc::from([condition]), &filled.field_ids())
            .await;
        assert!(matches!(outcome, Ok(DeleteOutcome::NothingToDelete)));
    }

    assert_eq!(version(&fixture, &load(&fixture)), 2);
}

#[tokio::test]
async fn a_table_of_format_version_1_refuses_a_deletion() {
    let fixture = Fixture::new();
    let metadata = TableMetadataBuilder::new(
        build_schema(&columns()).unwrap(),
        UnboundPartitionSpec::builder().build(),
        SortOrder::unsorted_order(),
        "file:///t".to_string(),
        FormatVersion::V1,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let table = Arc::new(fixture.build_table_at(metadata));

    let refused = table.delete_rows(&Arc::from([]), &table.field_ids()).await;

    assert!(
        matches!(refused, Err(Error::UnsupportedFormatVersion { .. })),
        "{:?}",
        refused.err()
    );
}
