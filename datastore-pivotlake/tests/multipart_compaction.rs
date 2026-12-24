//! Read compacted objects back through an independent Parquet reader.

mod common;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, builder::BinaryBuilder};
use object_storage::{ObjectPath, ObjectStore, test_support};
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::file::metadata::PageIndexPolicy;
use parquet_engine::TableColumns;
use parquet_engine::writing::{ROW_GROUP_ROWS, compactions::compact_to_object_store};
use std::sync::Arc;

/// Give every full row group just over one part of hard-to-compress bytes.
fn input(rows: usize) -> RecordBatch {
    let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows as i64));
    const PAYLOAD_BYTES: usize = 144;
    let mut payload = BinaryBuilder::with_capacity(rows, rows * PAYLOAD_BYTES);
    for _ in 0..rows {
        let mut bytes = [0; PAYLOAD_BYTES];
        for chunk in bytes.as_chunks_mut::<{ size_of::<uuid::Uuid>() }>().0 {
            chunk.copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        }
        payload.append_value(bytes);
    }
    RecordBatch::try_from_iter([
        ("key", keys),
        ("payload", Arc::new(payload.finish()) as ArrayRef),
    ])
    .unwrap()
}

fn compact(
    store: Arc<dyn ObjectStore>,
    rows: &RecordBatch,
    sort_keys: &[String],
    target: usize,
) -> Vec<bytes::Bytes> {
    let dispatcher = common::dispatch_with_buffers(4, 256);
    compact_on(&dispatcher, store, rows, sort_keys, target, usize::MAX)
}

fn compact_on(
    dispatcher: &common::DispatchGuard,
    store: Arc<dyn ObjectStore>,
    rows: &RecordBatch,
    sort_keys: &[String],
    target: usize,
    max_waiting_bytes_in_memory: usize,
) -> Vec<bytes::Bytes> {
    let (_directory, table) = common::parquet_table(dispatcher, std::slice::from_ref(rows), false);
    let directory = ObjectPath::new("output");
    let files = compact_to_object_store(
        dispatcher,
        &table,
        parquet_engine::writing::compactions::InputOrder::Sorted(sort_keys),
        store.clone(),
        &directory,
        &TableColumns::by_name(Vec::new()),
        parquet_engine::writing::compactions::CompactionSize {
            row_group_rows: parquet_engine::writing::ROW_GROUP_ROWS,
            target_file_bytes: target,
            max_waiting_bytes_in_memory,
        },
    )
    .unwrap();
    files
        .into_iter()
        .map(|file| {
            store
                .get(&directory.resolve(&file.file.path))
                .unwrap()
                .unwrap()
                .into()
        })
        .collect()
}

fn assert_contiguous(metadata: &parquet::file::metadata::ParquetMetaData) {
    let mut end = b"PAR1".len() as u64;
    for group in metadata.row_groups() {
        for column in group.columns() {
            let (offset, length) = column.byte_range();
            assert_eq!(offset, end);
            end += length;
        }
    }
}

#[test]
fn local_parts_form_one_readable_file() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::create_dir(directory.path().join("output")).unwrap();
    let store = object_storage::LocalStore::new(directory.path()).unwrap();
    let rows = input(ROW_GROUP_ROWS);

    let files = compact(Arc::new(store), &rows, &["key".into()], usize::MAX);
    let batches = ParquetRecordBatchReaderBuilder::try_new(files[0].clone())
        .unwrap()
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();

    assert_eq!(files.len(), 1);
    assert!(files[0].len() > 16 * 1024 * 1024);
    assert_eq!(
        arrow_select::concat::concat_batches(&rows.schema(), &batches).unwrap(),
        rows
    );
}

#[test]
fn multipart_round_trip_keeps_row_groups_contiguous() {
    let Some(backend) = test_support::s3("compaction-parts") else {
        return;
    };
    let rows = input(2 * ROW_GROUP_ROWS + 1);
    let target_bytes = 20 * 1024 * 1024;

    let files = compact(backend.store.into(), &rows, &["key".into()], target_bytes);
    let options = ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Required);
    let reader =
        ParquetRecordBatchReaderBuilder::try_new_with_options(files[0].clone(), options).unwrap();

    assert_eq!(files.len(), 1);
    assert!(files[0].len() >= target_bytes);
    assert_eq!(reader.metadata().num_row_groups(), 3);
    assert_contiguous(reader.metadata());
    let batches = reader
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        arrow_select::concat::concat_batches(&rows.schema(), &batches).unwrap(),
        rows
    );
}

#[test]
fn row_groups_spilled_while_they_wait_are_read_back_in_order() {
    let Some(backend) = test_support::s3("compaction-spill") else {
        return;
    };
    let spill_directory = tempfile::tempdir().unwrap();
    let dispatcher = common::dispatch_spilling_into(4, 256, spill_directory.path());
    let rows = input(4 * ROW_GROUP_ROWS + 1);

    let files = compact_on(
        &dispatcher,
        backend.store.into(),
        &rows,
        &["key".into()],
        usize::MAX,
        0,
    );
    let reader = ParquetRecordBatchReaderBuilder::try_new(files[0].clone()).unwrap();

    assert_eq!(files.len(), 1);
    assert_contiguous(reader.metadata());
    let batches = reader
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        arrow_select::concat::concat_batches(&rows.schema(), &batches).unwrap(),
        rows
    );
}

#[test]
fn separate_files_preserve_sort_order() {
    let Some(backend) = test_support::s3("compaction-files") else {
        return;
    };
    let rows = RecordBatch::try_from_iter([(
        "key",
        Arc::new(Int64Array::from_iter_values(0..=ROW_GROUP_ROWS as i64)) as ArrayRef,
    )])
    .unwrap();

    let files = compact(backend.store.into(), &rows, &["key".into()], 1);

    assert_eq!(files.len(), 2);
    let last = ParquetRecordBatchReaderBuilder::try_new(files[1].clone())
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(last, rows.slice(ROW_GROUP_ROWS, 1));
}

#[test]
fn unkeyed_compaction_keeps_unsorted_rows_in_input_order() {
    let Some(backend) = test_support::s3("compaction-unkeyed") else {
        return;
    };
    let values: ArrayRef = Arc::new(Int64Array::from(vec![3, 1, 2]));
    let rows = RecordBatch::try_from_iter([("value", values)]).unwrap();

    let files = compact(backend.store.into(), &rows, &[], usize::MAX);
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(files[0].clone())
        .unwrap()
        .build()
        .unwrap();

    assert_eq!(files.len(), 1);
    assert_eq!(reader.next().unwrap().unwrap(), rows);
    assert!(reader.next().is_none());
}

fn variant_rows(json: &[&str]) -> RecordBatch {
    let strings: ArrayRef = Arc::new(arrow_array::StringArray::from(json.to_vec()));
    let documents = parquet_variant_compute::json_to_variant(&strings).unwrap();
    let schema = arrow_schema::Schema::new(vec![documents.field("attrs")]);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(documents.into_inner())]).unwrap()
}

#[test]
fn multipart_compaction_preserves_sampled_variant_documents() {
    use parquet_variant_compute::{VariantArray, unshred_variant};
    use parquet_variant_json::VariantToJson;
    let Some(backend) = test_support::s3("compaction-variants") else {
        return;
    };
    let json = [r#"{"id":1}"#, "{}", r#"{"id":3}"#];
    let rows = variant_rows(&json);

    let files = compact(backend.store.into(), &rows, &[], usize::MAX);
    let batch = ParquetRecordBatchReaderBuilder::try_new(files[0].clone())
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();

    let stored = VariantArray::try_new(batch.column(0).as_ref()).unwrap();
    assert!(stored.typed_value_field().is_some());
    let actual = unshred_variant(&stored).unwrap();
    assert_eq!(batch.num_rows(), json.len());
    for (row, expected) in json.iter().enumerate() {
        let mut bytes = Vec::new();
        actual.value(row).to_json(&mut bytes).unwrap();
        assert_eq!(bytes, expected.as_bytes());
    }
}

#[test]
fn compaction_preserves_a_binary_value_spanning_three_ring_buffers() {
    let Some(backend) = test_support::s3("compaction-large-value") else {
        return;
    };
    let mut bytes = vec![0; 2 * dispatch::BUFFER_SIZE + 1024];
    for chunk in bytes.as_chunks_mut::<{ size_of::<uuid::Uuid>() }>().0 {
        chunk.copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    }
    let payload: ArrayRef = Arc::new(arrow_array::BinaryArray::from_iter_values([
        bytes.as_slice(),
        b"tail",
    ]));
    let rows = RecordBatch::try_from_iter([("payload", payload)]).unwrap();

    let files = compact(backend.store.into(), &rows, &[], usize::MAX);
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(files[0].clone())
        .unwrap()
        .build()
        .unwrap();

    assert_eq!(files.len(), 1);
    assert_eq!(reader.next().unwrap().unwrap(), rows);
    assert!(reader.next().is_none());
}
