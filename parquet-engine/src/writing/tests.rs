//! Round-trip INSERT output with an independent Parquet reader. Inputs can
//! contain plain documents or batches shredded on different paths.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Date32Array, Float64Array, Int64Array, RecordBatch, Scalar,
    StringArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use dispatch::{BUFFER_SIZE, Dispatch, values_input};
use parquet::arrow::arrow_reader::{
    ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector,
};
use parquet::basic::ColumnOrder;
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet_variant_compute::{
    ShreddedSchemaBuilder, VariantArray, json_to_variant, shred_variant, unshred_variant,
};
use parquet_variant_json::VariantToJson;
use planner::expression::{Compare, CompareType, Expression, Ref};
use planner::types::Type;

use crate::types::page_locations::FilePageLocations;

use super::{AssembledFile, Partitioning, encode_record_batches_spec, unshred_batches_spec};
use crate::{ParquetTable, PushedPredicate};

/// A 64 MiB file-cache ring, as the other in-crate write tests use.
const RING_BUFFERS: usize = 64 * 1024 * 1024 / BUFFER_SIZE;

/// The column name every test writes its documents under.
const COLUMN: &str = "attrs";

/// A batch of input rows for the pipeline, one per test shape below.
trait IntoBatch {
    fn into_batch(self) -> Result<RecordBatch, ArrowError>;
}

/// One batch's worth of JSON documents, converted to an unshredded variant
/// column — what a producer feeding JSON into the pipeline looks like.
struct JsonItem(Vec<String>);

impl IntoBatch for JsonItem {
    fn into_batch(self) -> Result<RecordBatch, ArrowError> {
        variant_batch(&self.0, None)
    }
}

/// Documents already shredded on `paths`.
struct ShreddedItem {
    rows: Vec<String>,
    paths: Vec<&'static str>,
}

impl IntoBatch for ShreddedItem {
    fn into_batch(self) -> Result<RecordBatch, ArrowError> {
        variant_batch(&self.rows, Some(&self.paths))
    }
}

/// Documents under an integer tag column, so a test can steer rows into
/// separate partitions — and so separate files.
struct TaggedJsonItem {
    file_tag: i64,
    rows: Vec<String>,
}

impl IntoBatch for TaggedJsonItem {
    fn into_batch(self) -> Result<RecordBatch, ArrowError> {
        let variant = variant_batch(&self.rows, None)?;
        let schema = Schema::new(vec![
            Field::new("file_tag", DataType::Int64, false),
            variant.schema().field(0).clone(),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(vec![self.file_tag; variant.num_rows()])),
                variant.column(0).clone(),
            ],
        )
    }
}

/// A one-column batch of `rows` as a variant, shredded on `paths` if given.
fn variant_batch(rows: &[String], paths: Option<&[&str]>) -> Result<RecordBatch, ArrowError> {
    let json: ArrayRef = Arc::new(StringArray::from(rows.to_vec()));
    let mut variants = json_to_variant(&json)?;
    if let Some(paths) = paths {
        let mut builder = ShreddedSchemaBuilder::new();
        for path in paths {
            builder = builder.with_path(*path, &arrow_schema::DataType::Int64)?;
        }
        variants = shred_variant(&variants, &builder.build())?;
    }
    let schema = Schema::new(vec![variants.field(COLUMN)]);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(variants.into_inner())])
}

/// Run the write pipeline over `items` (one unpartitioned, unsorted stream —
/// so one output file) and return the finished files' bytes. `rows_per_group`
/// caps a row group's rows, so a test can force a file of several groups.
fn write<T: IntoBatch>(items: Vec<T>, rows_per_group: usize) -> Vec<Vec<u8>> {
    write_grouped(items, &[], &[], rows_per_group)
}

/// Writes files ordered by the named columns.
fn write_sorted<T: IntoBatch>(
    items: Vec<T>,
    sort_column_names: &[&str],
    rows_per_group: usize,
) -> Vec<Vec<u8>> {
    write_grouped(items, &[], sort_column_names, rows_per_group)
}

/// Writes one ordered file for each partition represented by the input.
fn write_grouped<T: IntoBatch>(
    items: Vec<T>,
    partition_column_names: &[&str],
    sort_column_names: &[&str],
    rows_per_group: usize,
) -> Vec<Vec<u8>> {
    let dispatch = Dispatch::spin_up(2, RING_BUFFERS, None);
    let batches: Vec<RecordBatch> = items
        .into_iter()
        .map(|item| item.into_batch().unwrap())
        .collect();
    let schema = batches[0].schema();
    let spec = unshred_batches_spec(values_input(dispatch.dispatcher(), batches).record_batches());
    let partition_column_names: Arc<[String]> = partition_column_names
        .iter()
        .map(|name| name.to_string())
        .collect();
    let sort_column_names: Arc<[String]> = sort_column_names
        .iter()
        .map(|name| name.to_string())
        .collect();
    // Copy worker-owned ring memory before returning the bytes to the test
    // thread.
    let files: Vec<Vec<u8>> = encode_record_batches_spec(
        spec,
        schema,
        Partitioning::by_columns(&partition_column_names),
        sort_column_names,
        rows_per_group,
        usize::MAX,
    )
    .map_each(|file: AssembledFile| Ok(file.bytes.runs().flatten().copied().collect::<Vec<u8>>()))
    .collect()
    .unwrap();
    dispatch.exit();
    files
}

/// Writes one file per value of the batches' last column, which keys the
/// partition without being written, and returns each file's bytes with the
/// partition values the pipeline reported for it.
fn write_by_derived_key<T: IntoBatch>(
    items: Vec<T>,
    key_column: &str,
) -> Vec<(Vec<u8>, Option<crate::PartitionValues>)> {
    let dispatch = Dispatch::spin_up(2, RING_BUFFERS, None);
    let batches: Vec<RecordBatch> = items
        .into_iter()
        .map(|item| item.into_batch().unwrap())
        .collect();
    let schema = batches[0].schema();
    let spec = unshred_batches_spec(values_input(dispatch.dispatcher(), batches).record_batches());
    let files = encode_record_batches_spec(
        spec,
        schema,
        Partitioning {
            key_columns: Arc::from([key_column.to_string()]),
            unwritten_trailing_columns: 1,
        },
        Arc::from([]),
        1_024,
        usize::MAX,
    )
    .map_each(|file: AssembledFile| {
        Ok((
            file.bytes.runs().flatten().copied().collect::<Vec<u8>>(),
            file.partition,
        ))
    })
    .collect()
    .unwrap();
    dispatch.exit();
    files
}

/// Read a file back through arrow-rs's strict reader, as another engine would.
fn read_back(bytes: &[u8]) -> RecordBatch {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
        .unwrap()
        .build()
        .unwrap();
    let batches: Vec<RecordBatch> = reader.map(|b| b.unwrap()).collect();
    arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap()
}

/// A file's first row group's statistics per leaf, keyed by dotted path.
fn leaf_stats(bytes: &[u8]) -> Vec<(String, Option<u64>, bool)> {
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes)).unwrap();
    let row_group = reader.metadata().row_group(0);
    (0..row_group.num_columns())
        .map(|i| {
            let column = row_group.column(i);
            let stats = column.statistics();
            (
                column.column_path().string(),
                stats.and_then(|s| s.null_count_opt()),
                stats.is_some_and(|s| s.min_bytes_opt().is_some()),
            )
        })
        .collect()
}

/// A batch of plain columns, for the tests about which encoding a column's
/// values take.
struct ColumnsItem(Vec<(&'static str, ArrayRef)>);

impl IntoBatch for ColumnsItem {
    fn into_batch(self) -> Result<RecordBatch, ArrowError> {
        let fields: Vec<_> = self
            .0
            .iter()
            .map(|(name, array)| {
                arrow_schema::Field::new(*name, array.data_type().clone(), array.null_count() != 0)
            })
            .collect();
        let arrays = self.0.into_iter().map(|(_, array)| array).collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
    }
}

/// The encodings a file's footer reports per leaf, keyed by column name.
fn leaf_encodings(bytes: &[u8]) -> Vec<(String, Vec<String>)> {
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes)).unwrap();
    let row_group = reader.metadata().row_group(0);
    (0..row_group.num_columns())
        .map(|i| {
            let column = row_group.column(i);
            (
                column.column_path().string(),
                column
                    .encodings()
                    .map(|e| e.to_string())
                    .collect::<Vec<String>>(),
            )
        })
        .collect()
}

/// A file's leaf column paths, dotted — the shape the writer actually stamped
/// into the footer.
fn leaf_paths(bytes: &[u8]) -> Vec<String> {
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes)).unwrap();
    reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .map(|c| c.path().string())
        .collect()
}

/// Render the variant column back to one JSON string per row, exactly as a query
/// does: fold the typed leaves back into the binary value, then render each row.
/// The documents must survive shredding whole.
fn documents(batch: &RecordBatch) -> Vec<String> {
    let variants = VariantArray::try_new(batch.column(0).as_ref()).unwrap();
    let variants = unshred_variant(&variants).unwrap();
    (0..variants.len())
        .map(|row| {
            let mut text = Vec::new();
            variants.value(row).to_json(&mut text).unwrap();
            String::from_utf8(text).unwrap()
        })
        .collect()
}

fn rows(docs: &[&str]) -> Vec<String> {
    docs.iter().map(|d| d.to_string()).collect()
}

/// JSON fed in as a variant column comes out as a real shredded VARIANT: the
/// footer carries a typed leaf per agreed path beside the binary fallback, and a
/// strict reader accepts the file.
#[test]
fn json_writes_as_a_shredded_variant_column() {
    let files = write(
        vec![JsonItem(rows(&[
            r#"{"id": 1, "name": "a"}"#,
            r#"{"id": 2, "name": "b"}"#,
        ]))],
        128 * 1024,
    );

    assert_eq!(files.len(), 1);
    assert_eq!(
        leaf_paths(&files[0]),
        vec![
            "attrs.metadata",
            "attrs.value",
            "attrs.typed_value.id.value",
            "attrs.typed_value.id.typed_value",
            "attrs.typed_value.name.value",
            "attrs.typed_value.name.typed_value",
        ]
    );
}

#[test]
fn a_scan_distinguishes_empty_and_missing_shredded_objects() {
    let expected = rows(&[r#"{"user":{"id":1}}"#, r#"{"user":{}}"#, "{}"]);
    let files = write(vec![JsonItem(expected.clone())], expected.len());
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("objects.parquet");
    std::fs::write(&path, &files[0]).unwrap();
    let dispatch = Dispatch::spin_up(2, RING_BUFFERS, None);
    let table = crate::ParquetTable::from_files(dispatch.dispatcher(), &[path], &[]).unwrap();

    let batches = crate::table_input(
        dispatch.dispatcher(),
        &Arc::new(table),
        dispatch::Projection::columns([0]),
        false,
    )
    .collect()
    .unwrap();
    let actual = batches.iter().flat_map(documents).collect::<Vec<_>>();
    dispatch.exit();

    assert_eq!(actual, expected);
}

/// Writes `documents` into one file of `rows_per_group`-row groups and scans
/// the bare `user` extract, returning each row as JSON (`None` for SQL NULL),
/// sorted so the result does not depend on the order row groups arrive in.
fn scan_user_extract(documents: &[&str], rows_per_group: usize) -> Vec<Option<String>> {
    let files = write(vec![JsonItem(rows(documents))], rows_per_group);
    scan_user_extract_from_file(&files[0])
}

/// Scans the bare `user` extract of the Parquet `file`, returning each row as
/// JSON (`None` for SQL NULL), sorted.
fn scan_user_extract_from_file(file: &[u8]) -> Vec<Option<String>> {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("objects.parquet");
    std::fs::write(&path, file).unwrap();
    let dispatch = Dispatch::spin_up(2, RING_BUFFERS, None);
    let table = crate::ParquetTable::from_files(dispatch.dispatcher(), &[path], &[]).unwrap();
    let projection = dispatch::Projection::columns_with_extracts(
        vec![0],
        vec![Some(dispatch::VariantExtract {
            path: vec!["user".to_string()],
            as_type: None,
        })],
    );
    let batches = crate::table_input(dispatch.dispatcher(), &Arc::new(table), projection, false)
        .collect()
        .unwrap();
    dispatch.exit();

    let mut users = Vec::new();
    for batch in &batches {
        let extracted = VariantArray::try_new(batch.column(0).as_ref()).unwrap();
        let extracted = unshred_variant(&extracted).unwrap();
        users.extend((0..extracted.len()).map(|row| {
            extracted
                .is_valid(row)
                .then(|| extracted.value(row).to_json_string().unwrap())
        }));
    }
    users.sort();
    users
}

#[test]
fn an_extract_distinguishes_empty_and_missing_shredded_objects() {
    let documents = [r#"{"user":{"id":1}}"#, r#"{"user":{}}"#, "{}"];

    let users = scan_user_extract(&documents, documents.len());

    let expected = [None, Some(r#"{"id":1}"#), Some("{}")].map(|user| user.map(str::to_string));
    assert_eq!(users, expected);
}

/// A row group holding only empty objects has nothing but nulls in every leaf
/// under the path, and the objects are still there.
#[test]
fn an_extract_reads_empty_shredded_objects_from_a_row_group_of_their_own() {
    let documents = [r#"{"user":{"id":1}}"#, r#"{"user":{}}"#, "{}"];

    let users = scan_user_extract(&documents, 1);

    let expected = [None, Some(r#"{"id":1}"#), Some("{}")].map(|user| user.map(str::to_string));
    assert_eq!(users, expected);
}

#[test]
fn an_extract_keeps_empty_objects_nested_in_a_shredded_object() {
    let documents = [
        r#"{"user":{"address":{"city":"Oslo"}}}"#,
        r#"{"user":{"address":{}}}"#,
        r#"{"user":{}}"#,
    ];

    let users = scan_user_extract(&documents, documents.len());

    let expected = [r#"{"address":{"city":"Oslo"}}"#, r#"{"address":{}}"#, "{}"]
        .map(|user| Some(user.to_string()));
    assert_eq!(users, expected);
}

/// A nested object's leaves sit one level too deep to say whether the object
/// around them exists.
#[test]
fn an_extract_keeps_an_empty_object_whose_first_field_is_an_object() {
    let documents = [
        r#"{"user":{"address":{"city":"Oslo"},"id":1}}"#,
        r#"{"user":{}}"#,
        "{}",
    ];

    let users = scan_user_extract(&documents, documents.len());

    let expected = [
        None,
        Some(r#"{"address":{"city":"Oslo"},"id":1}"#),
        Some("{}"),
    ]
    .map(|user| user.map(str::to_string));
    assert_eq!(users, expected);
}

/// Writes `variants` into a file whose only typed leaf is `leaf_type` at
/// `path`, a layout this crate's own writer does not produce for that type.
fn write_file_shredding_path(variants: &VariantArray, path: &str, leaf_type: &DataType) -> Vec<u8> {
    let shredding = ShreddedSchemaBuilder::new()
        .with_path(path, leaf_type)
        .unwrap()
        .build();
    let variants = shred_variant(variants, &shredding).unwrap();
    let schema = Arc::new(Schema::new(vec![variants.field(COLUMN)]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(variants.into_inner())]);
    let mut writer = parquet::arrow::ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
    writer.write(&batch.unwrap()).unwrap();
    writer.into_inner().unwrap()
}

/// A file can type a field as a decimal, and that leaf then says which rows
/// hold the object around it.
#[test]
fn an_extract_keeps_an_empty_object_beside_a_decimal_leaf() {
    let documents = [r#"{"user":{"price":3}}"#, r#"{"user":{}}"#, "{}"];
    let json: ArrayRef = Arc::new(StringArray::from(documents.to_vec()));
    let variants = json_to_variant(&json).unwrap();
    let file = write_file_shredding_path(&variants, "user.price", &DataType::Decimal128(10, 2));

    let users = scan_user_extract_from_file(&file);

    let expected = [None, Some(r#"{"price":3}"#), Some("{}")].map(|user| user.map(str::to_string));
    assert_eq!(users, expected);
}

#[test]
fn an_extract_keeps_an_empty_object_beside_a_timestamp_leaf() {
    use arrow_array::{StructArray, TimestampMicrosecondArray};
    let seen = TimestampMicrosecondArray::from(vec![Some(1_700_000_000_000_000), None, None])
        .with_timezone("UTC");
    let seen_type = seen.data_type().clone();
    let user = StructArray::new(
        vec![Field::new("seen", seen_type.clone(), true)].into(),
        vec![Arc::new(seen)],
        Some(arrow_buffer::NullBuffer::from(vec![true, true, false])),
    );
    let user_field = Field::new("user", user.data_type().clone(), true);
    let documents = StructArray::new(vec![user_field].into(), vec![Arc::new(user)], None);
    let variants = parquet_variant_compute::cast_to_variant(&documents).unwrap();
    let file = write_file_shredding_path(&variants, "user.seen", &seen_type);

    let users = scan_user_extract_from_file(&file);

    let expected = [
        None,
        Some(r#"{"seen":"2023-11-14T22:13:20+00:00"}"#),
        Some("{}"),
    ]
    .map(|user| user.map(str::to_string));
    assert_eq!(users, expected);
}

/// Writes `documents` into one file of `rows_per_group`-row groups and names
/// the file leaves a scan fetches from `row_group` to extract `user`.
fn list_leaves_fetched_for_user_extract(
    documents: &[&str],
    rows_per_group: usize,
    row_group: usize,
) -> Vec<String> {
    let files = write(vec![JsonItem(rows(documents))], rows_per_group);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("objects.parquet");
    std::fs::write(&path, &files[0]).unwrap();
    let dispatch = Dispatch::spin_up(2, RING_BUFFERS, None);
    let table = crate::ParquetTable::from_files(dispatch.dispatcher(), &[path], &[]).unwrap();
    dispatch.exit();
    let projection = dispatch::Projection::columns_with_extracts(
        vec![0],
        vec![Some(dispatch::VariantExtract {
            path: vec!["user".to_string()],
            as_type: None,
        })],
    );
    let metadata = crate::QueryRowGroupMetadata::new(
        &table,
        row_group,
        crate::RowSelection::All,
        Arc::new(projection),
    );
    let names = leaf_paths(&files[0]);
    metadata
        .projected_leaves()
        .into_iter()
        .map(|leaf| names[leaf].clone())
        .collect()
}

/// A typed leaf fetched for its values already says which rows hold the
/// object, so no all-null leaf is fetched beside it.
#[test]
fn an_object_extract_fetches_no_all_null_leaf_beside_a_typed_leaf_with_values() {
    let documents = [r#"{"user":{"id":1}}"#, r#"{"user":{}}"#, "{}"];

    let leaves = list_leaves_fetched_for_user_extract(&documents, documents.len(), 0);

    assert_eq!(
        leaves,
        [
            "attrs.metadata",
            "attrs.typed_value.user.typed_value.id.typed_value",
        ]
    );
}

/// In a row group where no field of the object has a value, one all-null leaf
/// is all that says which rows hold the object.
#[test]
fn an_object_extract_fetches_one_all_null_leaf_when_no_field_has_a_value() {
    let documents = [r#"{"user":{"id":1}}"#, r#"{"user":{}}"#, "{}"];

    let leaves = list_leaves_fetched_for_user_extract(&documents, 1, 1);

    assert_eq!(
        leaves,
        [
            "attrs.metadata",
            "attrs.typed_value.user.typed_value.id.value",
        ]
    );
}

/// Shredding never loses a document: the rows read back are the rows written,
/// both the shredded fields and the ones left in the binary fallback.
#[test]
fn a_shredded_document_reads_back_whole() {
    let files = write(
        vec![JsonItem(rows(&[
            r#"{"id": 1, "extra": true}"#,
            r#"{"id": 2, "extra": false}"#,
        ]))],
        128 * 1024,
    );

    let batch = read_back(&files[0]);

    // `id` shredded into a typed leaf, `extra` (a boolean, which has no leaf
    // type) stayed in `value` — and both come back.
    assert_eq!(
        documents(&batch),
        vec![r#"{"extra":true,"id":1}"#, r#"{"extra":false,"id":2}"#]
    );
}

/// A row whose value at a shredded path is of another type keeps that value in
/// the binary fallback rather than losing it — which is why one file can shred a
/// path its rows only mostly agree on.
#[test]
fn a_row_that_disagrees_on_a_shredded_types_falls_back() {
    let files = write(
        vec![JsonItem(rows(&[
            r#"{"v": 1}"#,
            r#"{"v": 2}"#,
            r#"{"v": "not a number"}"#,
        ]))],
        128 * 1024,
    );

    let batch = read_back(&files[0]);

    assert!(leaf_paths(&files[0]).contains(&"attrs.typed_value.v.typed_value".to_string()));
    assert_eq!(
        documents(&batch),
        vec![r#"{"v":1}"#, r#"{"v":2}"#, r#"{"v":"not a number"}"#]
    );
}

/// Each file shreds to its own rows: two partitions' files whose documents
/// disagree get different layouts, which the read path resolves per file.
#[test]
fn each_file_shreds_to_its_own_rows() {
    // One file per partition, so each tag's documents shred on their own.
    let files = write_grouped(
        vec![
            TaggedJsonItem {
                file_tag: 1,
                rows: rows(&[r#"{"id": 1}"#, r#"{"id": 2}"#]),
            },
            TaggedJsonItem {
                file_tag: 2,
                rows: rows(&[r#"{"host": "a"}"#, r#"{"host": "b"}"#]),
            },
        ],
        &["file_tag"],
        &[],
        128 * 1024,
    );

    assert_eq!(files.len(), 2);
    let layouts: Vec<Vec<String>> = files.iter().map(|f| leaf_paths(f)).collect();
    assert!(
        layouts
            .iter()
            .any(|l| l.contains(&"attrs.typed_value.id.typed_value".to_string()))
    );
    assert!(
        layouts
            .iter()
            .any(|l| l.contains(&"attrs.typed_value.host.typed_value".to_string()))
    );
    assert_ne!(layouts[0], layouts[1]);
}

/// Documents with no path worth shredding stay as the plain `{metadata, value}`
/// pair — a legal variant column, and still readable.
#[test]
fn a_column_with_nothing_worth_shredding_stays_unshredded() {
    let files = write(
        vec![JsonItem(rows(&[r#"{"ok": true}"#, r#"{"ok": false}"#]))],
        128 * 1024,
    );

    assert_eq!(leaf_paths(&files[0]), vec!["attrs.metadata", "attrs.value"]);
    assert_eq!(
        documents(&read_back(&files[0])),
        vec![r#"{"ok":true}"#, r#"{"ok":false}"#]
    );
}

/// INSERT chooses one shredding layout across differently shredded batches.
#[test]
fn already_shredded_input_re_shreds_to_the_merged_rows() {
    let files = write(
        vec![
            ShreddedItem {
                rows: rows(&[r#"{"id": 1, "n": 10}"#, r#"{"id": 2, "n": 20}"#]),
                paths: vec!["id"],
            },
            ShreddedItem {
                rows: rows(&[r#"{"id": 3, "n": 30}"#, r#"{"id": 4, "n": 40}"#]),
                paths: vec!["n"],
            },
        ],
        128 * 1024,
    );

    // One file, and it shreds *both* paths — neither input's layout survived as
    // such; the output decided afresh from all four rows.
    assert_eq!(files.len(), 1);
    assert_eq!(
        leaf_paths(&files[0]),
        vec![
            "attrs.metadata",
            "attrs.value",
            "attrs.typed_value.id.value",
            "attrs.typed_value.id.typed_value",
            "attrs.typed_value.n.value",
            "attrs.typed_value.n.typed_value",
        ]
    );

    let mut got = documents(&read_back(&files[0]));
    got.sort();
    assert_eq!(
        got,
        vec![
            r#"{"id":1,"n":10}"#,
            r#"{"id":2,"n":20}"#,
            r#"{"id":3,"n":30}"#,
            r#"{"id":4,"n":40}"#,
        ]
    );
}

/// Every leaf carries footer statistics, shredded or not, so a reader can prune
/// row groups by any of them. Typed leaves get a range; binary variant leaves
/// always get a null count and get a range only for canonical JSON nulls.
#[test]
fn every_leaf_carries_footer_statistics() {
    let files = write(
        vec![JsonItem(rows(&[r#"{"id": 1}"#, r#"{"id": 5}"#]))],
        128 * 1024,
    );

    let stats = leaf_stats(&files[0]);

    assert!(
        stats.iter().all(|(_, null_count, _)| null_count.is_some()),
        "every leaf needs a null count: {stats:?}"
    );
    let typed = stats
        .iter()
        .find(|(path, ..)| path == "attrs.typed_value.id.typed_value")
        .unwrap();
    assert_eq!(typed.1, Some(0), "every row shredded into the typed leaf");
    assert!(typed.2, "a typed leaf carries a min/max to prune on");
}

/// A reader following the spec ignores every chunk's `min_value`/`max_value`
/// unless the footer names an order for each leaf column, so the writer has to
/// stamp one per leaf.
#[test]
fn the_footer_names_a_type_defined_order_for_every_leaf() {
    let files = write(
        vec![JsonItem(rows(&[r#"{"id": 1, "name": "a"}"#]))],
        128 * 1024,
    );

    let reader = SerializedFileReader::new(bytes::Bytes::copy_from_slice(&files[0])).unwrap();
    let file_metadata = reader.metadata().file_metadata();
    let column_orders = file_metadata.column_orders().unwrap();

    assert_eq!(
        column_orders.len(),
        file_metadata.schema_descr().num_columns()
    );
    assert!(
        column_orders
            .iter()
            .all(|order| matches!(order, ColumnOrder::TYPE_DEFINED_ORDER(_))),
        "{column_orders:?}"
    );
}

/// A shredded path may only be pruned by its typed leaf when the `value`
/// fallback beside it holds nothing, and a reader establishes that from the
/// fallback's null count against the row count. So an unused fallback has to
/// record one, even though it is all-null and has no range to report.
#[test]
fn an_unused_fallback_leaf_records_a_full_null_count() {
    let documents = rows(&[r#"{"id": 1}"#, r#"{"id": 5}"#, r#"{"id": 9}"#]);
    let files = write(vec![JsonItem(documents.clone())], 128 * 1024);

    let stats = leaf_stats(&files[0]);

    let fallback = stats
        .iter()
        .find(|(path, ..)| path == "attrs.typed_value.id.value")
        .unwrap();
    assert_eq!(
        fallback.1,
        Some(documents.len() as u64),
        "every row shredded, so the fallback is null throughout: {stats:?}"
    );
    assert!(!fallback.2, "an all-null leaf has no min/max to report");
}

#[test]
fn a_json_null_only_binary_leaf_records_its_canonical_bounds() {
    // Setup
    let nulls: ArrayRef = Arc::new(BinaryViewArray::from(vec![
        Some(&[0_u8][..]),
        None,
        Some(&[0_u8][..]),
    ]));
    let mixed: ArrayRef = Arc::new(BinaryViewArray::from(vec![
        &[0_u8][..],
        &[1_u8][..],
        &[0_u8][..],
    ]));

    // Execute
    let files = write(
        vec![ColumnsItem(vec![("nulls", nulls), ("mixed", mixed)])],
        100_000,
    );
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&files[0])).unwrap();
    let row_group = reader.metadata().row_group(0);
    let null_stats = row_group.column(0).statistics();
    let mixed_stats = row_group.column(1).statistics();

    // Assert
    assert_eq!(
        null_stats.and_then(|stats| stats.min_bytes_opt()),
        Some(&[0_u8][..])
    );
    assert_eq!(
        null_stats.and_then(|stats| stats.max_bytes_opt()),
        Some(&[0_u8][..])
    );
    assert_eq!(mixed_stats.and_then(|stats| stats.min_bytes_opt()), None);
    assert_eq!(mixed_stats.and_then(|stats| stats.max_bytes_opt()), None);
}

/// A nested path shreds into nested groups, and the document still reads back
/// whole through them.
#[test]
fn a_nested_path_shreds_and_reads_back() {
    let files = write(
        vec![JsonItem(rows(&[
            r#"{"user": {"id": 1}}"#,
            r#"{"user": {"id": 2}}"#,
        ]))],
        128 * 1024,
    );

    assert!(
        leaf_paths(&files[0])
            .contains(&"attrs.typed_value.user.typed_value.id.typed_value".to_string())
    );
    assert_eq!(
        documents(&read_back(&files[0])),
        vec![r#"{"user":{"id":1}}"#, r#"{"user":{"id":2}}"#]
    );
}

/// A column with too many distinct values to dictionary-encode used to fall to
/// PLAIN and pay the full width per value. It now packs its differences, and
/// another implementation reads the values back unchanged.
#[test]
fn a_high_cardinality_integer_column_packs_its_differences() {
    let values: Vec<i64> = (0..50_000).map(|i| 1_000_000 + i * 7919).collect();
    let column: ArrayRef = Arc::new(Int64Array::from(values.clone()));

    let files = write(vec![ColumnsItem(vec![("key", column)])], 128 * 1024);

    assert_eq!(
        leaf_encodings(&files[0]),
        vec![("key".to_string(), vec!["DELTA_BINARY_PACKED".to_string()])]
    );
    let batch = read_back(&files[0]);
    let read: Vec<i64> = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec();
    assert_eq!(read, values);
}

/// Values that fall as well as rise, and that span far enough for a difference
/// to need every bit of its width.
#[test]
fn packed_differences_survive_falling_and_wide_values() {
    let values: Vec<i64> = (0..200_000)
        .map(|i: i64| match i % 3 {
            0 => -i * 1_000_003,
            1 => i64::MAX / 2 - i,
            _ => i64::MIN / 2 + i,
        })
        .collect();
    let column: ArrayRef = Arc::new(Int64Array::from(values.clone()));

    let files = write(vec![ColumnsItem(vec![("key", column)])], 128 * 1024);

    let batch = read_back(&files[0]);
    let read: Vec<i64> = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec();
    assert_eq!(read, values);
}

/// A string column past the dictionary drops the four-byte length it used to
/// spend per value, packing the lengths instead and laying the bytes end to end.
#[test]
fn a_high_cardinality_string_column_packs_its_lengths() {
    let values: Vec<String> = (0..40_000)
        .map(|i: usize| {
            if i.is_multiple_of(7) {
                String::new()
            } else {
                format!("value {i} with enough tail to not inline")
            }
        })
        .collect();
    let column: ArrayRef = Arc::new(StringArray::from(values.clone()));

    let files = write(vec![ColumnsItem(vec![("name", column)])], 100_000);

    assert_eq!(
        leaf_encodings(&files[0]),
        vec![(
            "name".to_string(),
            vec!["DELTA_LENGTH_BYTE_ARRAY".to_string()]
        )]
    );
    let batch = read_back(&files[0]);
    let read: Vec<String> = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .iter()
        .map(|v| v.unwrap().to_string())
        .collect();
    assert_eq!(read, values);
}

/// Few enough distinct values and the dictionary still wins, which is what the
/// delta forms are a fallback from, not a replacement for.
#[test]
fn a_repeating_column_still_dictionary_encodes() {
    let values: Vec<String> = (0..40_000).map(|i| format!("colour {}", i % 8)).collect();
    let column: ArrayRef = Arc::new(StringArray::from(values));

    let files = write(vec![ColumnsItem(vec![("colour", column)])], 100_000);

    let (_, encodings) = leaf_encodings(&files[0]).pop().unwrap();
    assert!(
        encodings.contains(&"RLE_DICTIONARY".to_string()),
        "expected a dictionary, got {encodings:?}"
    );
}

/// Floats are not whole numbers and have no delta form, so they keep taking
/// PLAIN rather than being packed as something they are not.
#[test]
fn a_float_column_stays_plain() {
    let values: Vec<f64> = (0..200_000).map(|i| i as f64 * 1.5).collect();
    let column: ArrayRef = Arc::new(Float64Array::from(values.clone()));

    let files = write(vec![ColumnsItem(vec![("measure", column)])], 128 * 1024);

    assert_eq!(
        leaf_encodings(&files[0]),
        vec![("measure".to_string(), vec!["PLAIN".to_string()])]
    );
    let batch = read_back(&files[0]);
    let read: Vec<f64> = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap()
        .values()
        .to_vec();
    assert_eq!(read, values);
}

/// `bytes`, a Parquet file, with every NaN bound in its footer replaced by
/// `bound`: the bounds of a writer that leaves NaNs out of them.
fn replace_nan_bounds(mut bytes: Vec<u8>, bound: f64) -> Vec<u8> {
    let footer_end = bytes.len() - 8;
    let footer_len = u32::from_le_bytes(bytes[footer_end..footer_end + 4].try_into().unwrap());
    let footer = &mut bytes[footer_end - footer_len as usize..footer_end];
    while let Some(start) = footer
        .windows(8)
        .position(|window| window == f64::NAN.to_le_bytes())
    {
        footer[start..start + 8].copy_from_slice(&bound.to_le_bytes());
    }
    bytes
}

#[test]
fn a_row_group_is_kept_for_a_nan_its_footer_counts_and_its_bounds_leave_out() {
    let measures: ArrayRef = Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, f64::NAN]));
    let dispatch = Dispatch::spin_up(1, RING_BUFFERS, None);
    let above_hundred = Expression::Compare(Compare {
        left: Box::new(Expression::Ref(Ref {
            column_idx: 0,
            return_type: Type::Float64,
            name: None,
        })),
        right: Box::new(Expression::Constant(Scalar::new(Arc::new(
            Float64Array::from(vec![100.0]),
        )))),
        compare_type: CompareType::Greater,
        return_type: Type::Boolean,
    });

    let files = write(vec![ColumnsItem(vec![("measure", measures)])], 2);
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), replace_nan_bounds(files[0].clone(), 3.0)).unwrap();
    let table = ParquetTable::from_files(dispatch.dispatcher(), &[file.path()], &[]).unwrap();
    let nan_counts: Vec<Option<i64>> = table
        .row_groups()
        .iter()
        .map(|row_group| row_group.column_statistics(0).unwrap().nan_count)
        .collect();
    let kept = table.prune_row_groups(&PushedPredicate::from_filter(&above_hundred));

    assert_eq!(nan_counts, [Some(0), Some(1)]);
    assert_eq!(kept.row_groups().len(), 1);
    assert_eq!(kept.row_groups()[0].file_row_group_idx, 1);
}

/// What the fallback buys, measured rather than assumed. A key scattered over
/// twenty million values has no run to exploit, so every difference still needs
/// most of its width; the packing is what takes the column from the eight bytes
/// PLAIN spends per value to a little over three.
#[test]
fn packing_a_scattered_key_costs_a_third_of_writing_it_whole() {
    let mut seed = 12_345u64;
    let mut next = || {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (seed >> 33) as i64
    };
    let values: Vec<i64> = (0..200_000).map(|_| 1 + next() % 20_000_000).collect();
    let column: ArrayRef = Arc::new(Int64Array::from(values.clone()));

    let bytes = write(vec![ColumnsItem(vec![("key", column)])], 128 * 1024)[0].len();

    let per_value = bytes as f64 / values.len() as f64;
    assert!(per_value < 4.0, "{per_value} bytes a value");
}

/// Rows written under a sort key read back in key order however they arrived,
/// each row's other columns still on it — across row groups, since the file is
/// forced to hold several.
#[test]
fn a_sort_key_orders_a_files_rows() {
    let keys: Vec<i64> = (0..10_000).map(|i| (i * 7919) % 10_000).collect();
    let names: Vec<String> = keys.iter().map(|key| format!("row {key}")).collect();
    let item = |range: std::ops::Range<usize>| {
        ColumnsItem(vec![
            (
                "key",
                Arc::new(Int64Array::from(keys[range.clone()].to_vec())) as ArrayRef,
            ),
            ("name", Arc::new(StringArray::from(names[range].to_vec()))),
        ])
    };

    let files = write_sorted(vec![item(0..5_000), item(5_000..10_000)], &["key"], 1_000);

    assert_eq!(files.len(), 1);
    let batch = read_back(&files[0]);
    let read_keys: Vec<i64> = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec();
    assert_eq!(read_keys, (0..10_000).collect::<Vec<i64>>());
    let read_names = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    for (row, key) in read_keys.iter().enumerate() {
        assert_eq!(read_names.value(row), format!("row {key}"));
    }
}

/// A small in-memory target produces several internally ordered files without
/// dropping or duplicating rows. Parallel batch arrival makes the exact file
/// count nondeterministic.
#[test]
fn a_stream_past_the_file_target_cuts_several_sorted_files() {
    let keys: Vec<i64> = (0..3_000).map(|i| (i * 7_919) % 3_000).collect();
    let items: Vec<ColumnsItem> = keys
        .chunks(500)
        .map(|chunk| {
            ColumnsItem(vec![(
                "key",
                Arc::new(Int64Array::from(chunk.to_vec())) as ArrayRef,
            )])
        })
        .collect();

    let dispatch = Dispatch::spin_up(2, RING_BUFFERS, None);
    let batches: Vec<RecordBatch> = items
        .into_iter()
        .map(|item| item.into_batch().unwrap())
        .collect();
    let schema = batches[0].schema();
    let spec = values_input(dispatch.dispatcher(), batches).record_batches();
    let files: Vec<Vec<u8>> = encode_record_batches_spec(
        spec,
        schema,
        Partitioning::default(),
        Arc::from(["key".to_string()]),
        500,
        8 * 1024,
    )
    .map_each(|file: AssembledFile| Ok(file.bytes.runs().flatten().copied().collect::<Vec<u8>>()))
    .collect()
    .unwrap();
    dispatch.exit();

    assert!(files.len() >= 2, "24KB of rows against an 8KB file target");
    let mut all_keys = Vec::new();
    for file in &files {
        let batch = read_back(file);
        let file_keys: Vec<i64> = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec();
        assert!(file_keys.windows(2).all(|pair| pair[0] <= pair[1]));
        all_keys.extend(file_keys);
    }
    all_keys.sort();
    assert_eq!(all_keys, (0..3_000).collect::<Vec<i64>>());
}

/// A partitioned, sorted write cuts one file per partition tuple, each file
/// single-partition with its rows in key order.
#[test]
fn a_partitioned_sorted_write_cuts_one_sorted_file_per_partition() {
    let parts: Vec<i64> = (0..2_000).map(|i| i % 2).collect();
    let keys: Vec<i64> = (0..2_000).map(|i| (i * 7919) % 2_000).collect();
    let files = write_grouped(
        vec![ColumnsItem(vec![
            ("part", Arc::new(Int64Array::from(parts)) as ArrayRef),
            ("key", Arc::new(Int64Array::from(keys))),
        ])],
        &["part"],
        &["key"],
        500,
    );

    assert_eq!(files.len(), 2);
    for file in &files {
        let batch = read_back(file);
        let parts = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert!(parts.values().iter().all(|&part| part == parts.value(0)));
        let keys = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values();
        assert!(keys.windows(2).all(|pair| pair[0] <= pair[1]));
        assert_eq!(keys.len(), 1_000);
    }
}

/// A key column that only derives the partition splits the files and names
/// their partition values, and is not in the files themselves.
#[test]
fn a_derived_key_column_partitions_the_files_without_being_written() {
    let ids: Vec<i64> = (0..100).collect();
    let days: Vec<i32> = (0..100).map(|i| i % 2).collect();
    let files = write_by_derived_key(
        vec![ColumnsItem(vec![
            ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
            ("day", Arc::new(arrow_array::Int32Array::from(days))),
        ])],
        "day",
    );

    assert_eq!(files.len(), 2);
    let mut keyed_days: Vec<i32> = Vec::new();
    for (bytes, partition) in &files {
        let batch = read_back(bytes);
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["id"]
        );
        assert_eq!(batch.num_rows(), 50);
        let partition = partition.as_ref().unwrap();
        let (day, _) = arrow_array::Datum::get(&partition["day"]);
        keyed_days.push(day.as_primitive::<arrow_array::types::Int32Type>().value(0));
    }
    keyed_days.sort();
    assert_eq!(keyed_days, [0, 1]);
}

/// A string sort key orders a file's rows too, through the general sort path
/// rather than the fixed-width one.
#[test]
fn a_string_sort_key_orders_a_files_rows() {
    let names: Vec<String> = (0..2_000)
        .map(|i| format!("name {:04}", (i * 7919) % 2_000))
        .collect();
    let keys: Vec<i64> = (0..2_000).collect();
    let files = write_sorted(
        vec![ColumnsItem(vec![
            (
                "name",
                Arc::new(StringArray::from(names.clone())) as ArrayRef,
            ),
            ("key", Arc::new(Int64Array::from(keys))),
        ])],
        &["name"],
        1_000,
    );

    assert_eq!(files.len(), 1);
    let batch = read_back(&files[0]);
    let read_names: Vec<String> = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .iter()
        .map(|value| value.unwrap().to_string())
        .collect();
    let mut expected = names;
    expected.sort();
    assert_eq!(read_names, expected);
}

/// A string-and-integer key sorts lexicographically: rows tied on the string
/// order by the integer.
#[test]
fn a_string_and_int_key_sort_ties_by_the_int() {
    let names: Vec<String> = (0..2_000).map(|i| format!("name {}", i % 4)).collect();
    let keys: Vec<i64> = (0..2_000).map(|i| (i * 7919) % 2_000).collect();
    let files = write_sorted(
        vec![ColumnsItem(vec![
            (
                "name",
                Arc::new(StringArray::from(names.clone())) as ArrayRef,
            ),
            ("key", Arc::new(Int64Array::from(keys.clone()))),
        ])],
        &["name", "key"],
        1_000,
    );

    let batch = read_back(&files[0]);
    let read: Vec<(String, i64)> = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .iter()
        .zip(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
        )
        .map(|(name, &key)| (name.unwrap().to_string(), key))
        .collect();
    let mut expected: Vec<(String, i64)> = names.into_iter().zip(keys).collect();
    expected.sort();
    assert_eq!(read, expected);
}

/// A date column writes as the day count its INT32 storage holds, annotated so
/// a reader knows it is a date and not a plain integer. Arrow's reader reads it
/// back as a date, which is what a table with a date column needs to round trip
/// at all.
#[test]
fn a_date_column_reads_back_as_a_date() {
    // 9204 days after the epoch is 1995-03-15.
    let days: Vec<i32> = (0..50_000).map(|i| 9_204 + i % 2_557).collect();
    let column: ArrayRef = Arc::new(Date32Array::from(days.clone()));

    let files = write(vec![ColumnsItem(vec![("shipdate", column)])], 100_000);

    let batch = read_back(&files[0]);
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Date32);
    let read: Vec<i32> = batch
        .column(0)
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap()
        .values()
        .to_vec();
    assert_eq!(read, days);
}

/// The four unsigned columns, each holding values past the signed maximum of
/// the physical type it is stored in — the values a file that lost the column's
/// width or signedness reads back wrong.
fn unsigned_columns() -> Vec<(&'static str, ArrayRef)> {
    let bytes: Vec<u8> = (0..2_000).map(|i| (128 + i % 128) as u8).collect();
    let shorts: Vec<u16> = (0..2_000).map(|i| 40_000 + i as u16).collect();
    let ints: Vec<u32> = (0..2_000).map(|i| 4_000_000_000 + i as u32).collect();
    let longs: Vec<u64> = (0..2_000)
        .map(|i| 18_000_000_000_000_000_000 + i as u64)
        .collect();
    vec![
        ("u8", Arc::new(UInt8Array::from(bytes)) as ArrayRef),
        ("u16", Arc::new(UInt16Array::from(shorts))),
        ("u32", Arc::new(UInt32Array::from(ints))),
        ("u64", Arc::new(UInt64Array::from(longs))),
    ]
}

/// An unsigned column stores its bits in a signed physical type, so a value past
/// that type's maximum comes back as a negative number unless the file says how
/// wide the column really is and that it is unsigned. Arrow-rs reading these
/// back as their own unsigned types is what says the annotation landed.
#[test]
fn unsigned_columns_read_back_unsigned() {
    let columns = unsigned_columns();

    let files = write(vec![ColumnsItem(columns.clone())], 100_000);

    let batch = read_back(&files[0]);
    for (i, (name, written)) in columns.iter().enumerate() {
        assert_eq!(batch.schema().field(i).name(), name);
        assert_eq!(batch.column(i), written, "column {name} round trips");
    }
}

/// An unsigned column that repeats itself takes the dictionary, whose page
/// stores the distinct values through the same encoder a PLAIN page uses. Both
/// paths write the values, so both are covered: this one and the all-distinct
/// column below.
#[test]
fn a_repeating_unsigned_column_round_trips_through_the_dictionary() {
    let values: Vec<u8> = (0..2_000).map(|i| (128 + i % 64) as u8).collect();
    let column: ArrayRef = Arc::new(UInt8Array::from(values.clone()));

    let files = write(vec![ColumnsItem(vec![("u8", column)])], 128 * 1024);

    let (_, encodings) = leaf_encodings(&files[0]).pop().unwrap();
    assert!(
        encodings.contains(&"RLE_DICTIONARY".to_string()),
        "expected a dictionary, got {encodings:?}"
    );
    let batch = read_back(&files[0]);
    assert_eq!(batch.column(0).as_ref(), &UInt8Array::from(values));
}

/// An all-distinct unsigned column falls out of the dictionary and takes PLAIN,
/// since the delta form the signed integers take is not open to it (its values
/// would not fit the width the physical type declares).
#[test]
fn an_all_distinct_unsigned_column_round_trips_through_plain() {
    let values: Vec<u64> = (0..2_000)
        .map(|i| 18_000_000_000_000_000_000 + i as u64)
        .collect();
    let column: ArrayRef = Arc::new(UInt64Array::from(values.clone()));

    let files = write(vec![ColumnsItem(vec![("u64", column)])], 128 * 1024);

    let (_, encodings) = leaf_encodings(&files[0]).pop().unwrap();
    assert_eq!(encodings, vec!["PLAIN".to_string()]);
    let batch = read_back(&files[0]);
    assert_eq!(batch.column(0).as_ref(), &UInt64Array::from(values));
}

/// An unsigned column's footer bounds have to be ordered as unsigned, or a
/// reader pruning row groups by them drops live rows: every value here is past
/// the signed maximum, so signed bounds would order the whole column below zero.
#[test]
fn unsigned_column_bounds_are_ordered_unsigned() {
    let values: Vec<u32> = vec![4_000_000_000, 7, 2_147_483_648, 4_294_967_295];
    let column: ArrayRef = Arc::new(UInt32Array::from(values));

    let files = write(vec![ColumnsItem(vec![("u32", column)])], 100_000);

    let reader =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&files[0])).unwrap();
    let stats = reader.metadata().row_group(0).column(0).statistics();
    let bounds = stats.map(|s| {
        (
            s.min_bytes_opt().map(<[u8]>::to_vec),
            s.max_bytes_opt().map(<[u8]>::to_vec),
        )
    });
    assert_eq!(
        bounds,
        Some((
            Some(7u32.to_le_bytes().to_vec()),
            Some(4_294_967_295u32.to_le_bytes().to_vec())
        ))
    );
}

/// The dictionary is left behind on how many distinct values a column has, not
/// on how large they are. This column's dictionary is only 400 KB, well inside
/// the size guard, but every value is distinct, so the dictionary would store
/// each one once and then spend an index per row on top. It packs instead.
#[test]
fn a_column_of_distinct_values_packs_rather_than_dictionary_encodes() {
    let values: Vec<i64> = (0..50_000).map(|i| 7_000_000 + i * 13).collect();
    let column: ArrayRef = Arc::new(Int64Array::from(values.clone()));

    let files = write(vec![ColumnsItem(vec![("key", column)])], 128 * 1024);

    assert_eq!(
        leaf_encodings(&files[0]),
        vec![("key".to_string(), vec!["DELTA_BINARY_PACKED".to_string()])]
    );
}

/// A column that repeats itself often enough still takes the dictionary, even
/// where the values themselves are long: it is the repetition that pays, and
/// this is what keeps a low-cardinality string column dictionary-encoded, where
/// a reader can prune a row group by the dictionary alone.
#[test]
fn a_column_that_repeats_takes_the_dictionary_however_long_its_values() {
    let values: Vec<String> = (0..50_000)
        .map(|i: usize| format!("a fairly long repeated value number {}", i % 100))
        .collect();
    let column: ArrayRef = Arc::new(StringArray::from(values));

    let files = write(vec![ColumnsItem(vec![("label", column)])], 128 * 1024);

    let (_, encodings) = leaf_encodings(&files[0]).pop().unwrap();
    assert!(
        encodings.contains(&"RLE_DICTIONARY".to_string()),
        "expected a dictionary, got {encodings:?}"
    );
}

/// A column whose first values are all different looks like one that will not
/// fit a dictionary, and still takes one when the rest of it repeats them.
#[test]
fn a_column_that_starts_distinct_and_then_repeats_takes_the_dictionary() {
    let values: Vec<String> = (0..40_000)
        .map(|i| format!("label {}", i % 4_000))
        .collect();
    let column: ArrayRef = Arc::new(StringArray::from(values.clone()));

    let files = write(vec![ColumnsItem(vec![("label", column)])], 100_000);

    let (_, encodings) = leaf_encodings(&files[0]).pop().unwrap();
    assert!(
        encodings.contains(&"RLE_DICTIONARY".to_string()),
        "expected a dictionary, got {encodings:?}"
    );
    let read = arrow_cast::cast(read_back(&files[0]).column(0), &DataType::Utf8).unwrap();
    assert_eq!(read.as_string::<i32>(), &StringArray::from(values));
}

/// Equal values next to each other are one dictionary entry also when each
/// row holds its own copy of the bytes.
#[test]
fn equal_values_in_separate_copies_share_a_dictionary_entry() {
    let values: Vec<String> = (0..40_000)
        .map(|i| format!("a value too long to sit inside a view {}", i / 1_000))
        .collect();
    let column: ArrayRef = Arc::new(arrow_array::StringViewArray::from_iter_values(&values));

    let files = write(vec![ColumnsItem(vec![("label", column)])], 100_000);

    let (_, encodings) = leaf_encodings(&files[0]).pop().unwrap();
    assert!(
        encodings.contains(&"RLE_DICTIONARY".to_string()),
        "expected a dictionary, got {encodings:?}"
    );
    let read = arrow_cast::cast(read_back(&files[0]).column(0), &DataType::Utf8).unwrap();
    assert_eq!(read.as_string::<i32>(), &StringArray::from(values));
}

/// Stretches of null and non-null rows read back whether they are longer than
/// the block their levels are compared in or change inside one.
#[test]
fn long_and_short_stretches_of_nulls_read_back() {
    let values: Vec<Option<i64>> = (0..1_000)
        .map(|row| (row % 100 < 70 || row % 7 == 0).then_some(row))
        .collect();
    let column: ArrayRef = Arc::new(Int64Array::from(values.clone()));

    let files = write(vec![ColumnsItem(vec![("value", column)])], 100_000);

    let batch = read_back(&files[0]);
    assert_eq!(
        batch
            .column(0)
            .as_primitive::<arrow_array::types::Int64Type>(),
        &Int64Array::from(values)
    );
}

/// A date column that falls out of the dictionary still writes: every step of
/// the encode path has to know the type, not just the value encoders, and a
/// small row group is enough to tip a column of few distinct dates out.
#[test]
fn a_date_column_writes_whichever_encoding_it_takes() {
    let days: Vec<i32> = (0..2_000).map(|i| 9_204 + i).collect();
    let column: ArrayRef = Arc::new(Date32Array::from(days.clone()));

    let files = write(vec![ColumnsItem(vec![("shipdate", column)])], 128 * 1024);

    let (_, encodings) = leaf_encodings(&files[0]).pop().unwrap();
    assert_eq!(encodings, vec!["DELTA_BINARY_PACKED".to_string()]);
    let batch = read_back(&files[0]);
    let read: Vec<i32> = batch
        .column(0)
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap()
        .values()
        .to_vec();
    assert_eq!(read, days);
}

/// arrow-rs, told to require the offset index, reads the last row of a column of
/// several pages. It finds that row's page through the offset index the
/// file carries.
#[test]
fn another_reader_finds_the_page_of_a_row_through_the_offset_index() {
    let row_count = 40_000;
    let texts: Vec<String> = (0..row_count).map(|row| format!("{row:0>100}")).collect();
    let column: ArrayRef = Arc::new(StringArray::from(texts));

    let files = write(vec![ColumnsItem(vec![("text", column)])], row_count);

    let options = ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Required);
    let file = bytes::Bytes::copy_from_slice(&files[0]);
    let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options).unwrap();
    let page_count = reader.metadata().offset_index().unwrap()[0][0]
        .page_locations()
        .len();
    let last_row = RowSelection::from(vec![
        RowSelector::skip(row_count - 1),
        RowSelector::select(1),
    ]);
    let batches: Vec<RecordBatch> = reader
        .with_row_selection(last_row)
        .build()
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let last_text = arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap();
    assert!(page_count > 1);
    assert_eq!(last_text, format!("{:0>100}", row_count - 1));
}

/// A written file is handed on with its page locations, so that nobody has
/// to read its offset indexes back. They have to be the ones a reader of
/// the file would parse.
#[test]
fn a_written_file_is_handed_on_with_the_page_locations_a_reader_would_parse() {
    let dispatch = Dispatch::spin_up(2, RING_BUFFERS, None);
    let row_count = 40_000;
    let texts: Vec<String> = (0..row_count).map(|row| format!("{row:0>100}")).collect();
    let column: ArrayRef = Arc::new(StringArray::from(texts));
    let batch = ColumnsItem(vec![("text", column)]).into_batch().unwrap();
    let schema = batch.schema();
    let spec =
        unshred_batches_spec(values_input(dispatch.dispatcher(), vec![batch]).record_batches());
    let no_columns: Arc<[String]> = Arc::new([]);

    let files = encode_record_batches_spec(
        spec,
        schema,
        Partitioning::by_columns(&no_columns),
        no_columns.clone(),
        row_count,
        usize::MAX,
    )
    .map_each(|file: AssembledFile| {
        let bytes: Vec<u8> = file.bytes.runs().flatten().copied().collect();
        let parsed = FilePageLocations::parse(&file.metadata, &[(0, bytes)]).unwrap();
        Ok((
            file.page_locations.into_pages().to_vec(),
            parsed.into_pages().to_vec(),
        ))
    })
    .collect()
    .unwrap();
    dispatch.exit();

    let (handed_on, parsed) = &files[0];
    assert!(handed_on.len() > 1);
    assert_eq!(handed_on, parsed);
}

#[test]
fn dictionary_runs_survive_partial_groups_of_packed_indices() {
    let values = [1, 7, 8, 9, 15, 16, 17, 127, 128, 129, 1025]
        .into_iter()
        .enumerate()
        .flat_map(|(index, count)| std::iter::repeat_n(index as i64 % 3, count));
    let column = Int64Array::from_iter_values(values);
    let input = ColumnsItem(vec![("key", Arc::new(column.clone()))]);

    let files = write(vec![input], 4096);

    assert!(
        leaf_encodings(&files[0])[0]
            .1
            .iter()
            .any(|encoding| encoding == "RLE_DICTIONARY")
    );
    assert_eq!(read_back(&files[0]).column(0).as_ref(), &column);
}

#[test]
fn a_missing_parent_masks_present_children() {
    use arrow_array::StructArray;
    let children: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), None, Some(4)]));
    let fields = vec![Field::new("id", DataType::Int64, true)].into();
    let parent = StructArray::new(
        fields,
        vec![children],
        Some(vec![true, false, true, true].into()),
    );
    let input = ColumnsItem(vec![("parent", Arc::new(parent.clone()))]);

    let files = write(vec![input], 4);

    let batch = read_back(&files[0]);
    assert_eq!(batch.column(0).as_struct(), &parent);
}

#[test]
fn nullable_slices_respect_the_first_validity_bit() {
    let values = Int64Array::from_iter((0..151).map(|row| (row % 5 < 3).then_some(row)));
    let slice = values.slice(5, 137);
    let input = ColumnsItem(vec![("value", Arc::new(slice.clone()))]);

    let files = write(vec![input], 137);

    assert_eq!(read_back(&files[0]).column(0).as_ref(), &slice);
}

#[test]
fn distinct_strings_with_identical_ends_still_exceed_the_dictionary_limit() {
    let values = StringArray::from_iter_values(
        (0..12000).map(|row| format!("common-prefix-{row:05}-common-suffix")),
    );
    let input = ColumnsItem(vec![("label", Arc::new(values.clone()))]);

    let files = write(vec![input], 12000);

    assert!(
        !leaf_encodings(&files[0])[0]
            .1
            .iter()
            .any(|encoding| encoding == "RLE_DICTIONARY")
    );
    let labels = arrow_cast::cast(read_back(&files[0]).column(0), &DataType::Utf8).unwrap();
    assert_eq!(labels.as_string::<i32>(), &values);
}

#[test]
fn long_strings_that_differ_only_at_the_end_stay_distinct() {
    let labels = ["same prefix and length A", "same prefix and length B"].repeat(64);
    let views = arrow_array::StringViewArray::from_iter_values(&labels);
    let input = ColumnsItem(vec![("label", Arc::new(views))]);

    let files = write(vec![input], labels.len());

    let stored = arrow_cast::cast(read_back(&files[0]).column(0), &DataType::Utf8).unwrap();
    assert_eq!(stored.as_string::<i32>(), &StringArray::from(labels));
}

#[test]
fn recurring_integer_keys_keep_their_indices_after_many_collisions() {
    let keys = Int64Array::from_iter_values((0..32768).map(|row| row % 4096));
    let input = ColumnsItem(vec![("key", Arc::new(keys.clone()))]);

    let files = write(vec![input], keys.len());

    assert!(
        leaf_encodings(&files[0])[0]
            .1
            .iter()
            .any(|encoding| encoding == "RLE_DICTIONARY")
    );
    assert_eq!(read_back(&files[0]).column(0).as_ref(), &keys);
}

#[test]
fn absent_children_keep_their_parents_validity() {
    use arrow_array::StructArray;
    let fields = vec![Field::new("id", DataType::Int64, true)].into();
    let children: ArrayRef = Arc::new(Int64Array::new_null(4));
    let parent = StructArray::new(
        fields,
        vec![children],
        Some(vec![false, true, true, false].into()),
    );
    let input = ColumnsItem(vec![("parent", Arc::new(parent.clone()))]);

    let files = write(vec![input], 4);

    assert_eq!(read_back(&files[0]).column(0).as_struct(), &parent);
}

#[test]
fn repeated_fixed_width_values_preserve_their_high_bytes() {
    let values = Int64Array::from_iter_values(
        [0, 1i64 << 56, i64::MIN, i64::MAX]
            .into_iter()
            .flat_map(|value| std::iter::repeat_n(value, 33)),
    );
    let input = ColumnsItem(vec![("value", Arc::new(values.clone()))]);

    let files = write(vec![input], values.len());

    assert_eq!(read_back(&files[0]).column(0).as_ref(), &values);
}

#[test]
fn two_binary_values_can_share_a_page_larger_than_a_ring_buffer() {
    // 768 KiB is below the page target. Adding 1.5 MiB crosses the slab limit.
    const FIRST_VALUE_BYTES: usize = 768 * 1024;
    let mut bytes = vec![0; 3 * FIRST_VALUE_BYTES];
    for chunk in bytes.as_chunks_mut::<{ size_of::<uuid::Uuid>() }>().0 {
        chunk.copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    }
    let (first, second) = bytes.split_at(FIRST_VALUE_BYTES);
    let values = BinaryViewArray::from_iter_values([first, second]);
    let input = ColumnsItem(vec![("data", Arc::new(values.clone()))]);

    let files = write(vec![input], 2);

    let options = ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Required);
    let file = bytes::Bytes::copy_from_slice(&files[0]);
    let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options).unwrap();
    let pages = reader.metadata().offset_index().unwrap()[0][0].page_locations();
    assert_eq!(pages.len(), 1);
    assert!(pages[0].compressed_page_size as usize > BUFFER_SIZE);
    let stored = arrow_cast::cast(read_back(&files[0]).column(0), &DataType::BinaryView).unwrap();
    assert_eq!(stored.as_ref(), &values);
}

#[test]
fn binary_pages_survive_changes_in_compression_buffer_size() {
    const PAGE_BYTES: usize = 1024 * 1024;
    let first = vec![7_u8; PAGE_BYTES];
    let oversized = vec![9_u8; BUFFER_SIZE + 1];
    let values =
        BinaryViewArray::from_iter_values([first.as_slice(), oversized.as_slice(), b"tail"]);
    let input = ColumnsItem(vec![("data", Arc::new(values.clone()))]);

    let files = write(vec![input], values.len());

    let stored = arrow_cast::cast(read_back(&files[0]).column(0), &DataType::BinaryView).unwrap();
    assert_eq!(stored.as_ref(), &values);
}

#[test]
fn nullable_booleans_preserve_levels_and_partial_bytes() {
    let column = arrow_array::BooleanArray::from_iter(
        (0..353).map(|row| (row % 5 != 0).then_some(row % 3 == 0)),
    );
    let input = ColumnsItem(vec![("flag", Arc::new(column.clone()))]);

    let files = write(vec![input], column.len());

    assert_eq!(read_back(&files[0]).column(0).as_ref(), &column);
}
