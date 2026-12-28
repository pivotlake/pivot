//! Read the compacted variant bytes with the independent Arrow decoder.

use super::{encoded_columns, read_leaf, variant_table};
use arrow_array::{ArrayRef, BinaryArray, RecordBatch, StructArray};
use parquet::data_type::{ByteArray, ByteArrayType};
use parquet_variant::Variant;
use serde_json::{Value, json};
use std::sync::Arc;

// Keep a field present in every source row below the combined 5% threshold.
const EMPTY_ROWS_PER_SOURCE_ROW: usize = 20;

/// The first file shreds its own fields. Enough empty objects in the second
/// file make every one of those paths rare in the combined table.
fn compact_to_plain(documents: &[&str]) -> (Vec<ByteArray>, Vec<ByteArray>) {
    let empty = vec!["{}"; documents.len() * EMPTY_ROWS_PER_SOURCE_ROW];
    let (_directory, table) = variant_table(&[documents, &empty]);
    let columns = encoded_columns(&table, None);
    let [metadata, values] = columns[&(0, 1)].as_slice() else {
        panic!("expected all fields to move into the fallback")
    };
    (
        read_leaf::<ByteArrayType>(metadata, 0).1,
        read_leaf::<ByteArrayType>(values, 1).1,
    )
}

/// Input keys interleave the two files. Read just the first file's rows.
fn round_trip(documents: &[&str]) -> Vec<Value> {
    const INTERLEAVED_FILES: usize = 2;
    let (metadata, values) = compact_to_plain(documents);
    let selected = |data: &[ByteArray]| -> ArrayRef {
        Arc::new(BinaryArray::from_iter_values(
            data.iter()
                .step_by(INTERLEAVED_FILES)
                .take(documents.len())
                .map(ByteArray::data),
        ))
    };
    let batch = RecordBatch::try_from_iter([
        ("metadata", selected(&metadata)),
        ("value", selected(&values)),
    ])
    .unwrap();
    let array: ArrayRef = Arc::new(StructArray::from(batch));
    let json = parquet_variant_compute::variant_to_json(&array).unwrap();
    json.iter()
        .map(|row| serde_json::from_str(row.unwrap()).unwrap())
        .collect()
}

#[test]
fn inserts_fields_before_between_and_after_existing_keys() {
    let input = r#"{"z":9,"m":true,"a":1,"x":false,"n":2}"#;

    let (metadata, values) = compact_to_plain(&[input]);
    let result = Variant::try_new(metadata[0].data(), values[0].data()).unwrap();
    let names: Vec<_> = result
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, _)| name)
        .collect();

    assert_eq!(names, ["a", "m", "n", "x", "z"]);
}

#[test]
fn preserves_the_original_payload_before_the_new_values() {
    let input = r#"{"a":1,"z":[true,{"nested":"untouched"}]}"#;
    let json: ArrayRef = Arc::new(arrow_array::StringArray::from(vec![input]));
    let source = parquet_variant_compute::json_to_variant(&json).unwrap();
    let original = source.value(0);
    let list = original.as_object().unwrap().get("z").unwrap();
    let payload = list.as_list().unwrap().value;
    let (_, added) = parquet_variant::VariantBuilder::new()
        .with_value(1_i64)
        .finish();
    let expected_payload = [payload, &added].concat();

    let (metadata, values) = compact_to_plain(&[input]);
    let result = Variant::try_new(metadata[0].data(), values[0].data()).unwrap();

    assert!(values[0].data().ends_with(&expected_payload));
    assert_eq!(
        result.as_object().unwrap().get("a").unwrap().as_int64(),
        Some(1)
    );
}

#[test]
fn distinguishes_missing_explicit_null_and_empty_object() {
    let inputs = [r#"{"x":7}"#, r#"{"x":null}"#, "{}", r#"{"x":{}}"#];

    let result = round_trip(&inputs);

    assert_eq!(
        result,
        [
            json!({"x":7}),
            json!({"x":null}),
            json!({}),
            json!({"x":{}})
        ]
    );
}

#[test]
fn keeps_scalar_rows_beside_objects() {
    let inputs = [r#"{"x":3}"#, "false", "[1,2]", "null", r#""string""#];

    let result = round_trip(&inputs);

    assert_eq!(
        result,
        [
            json!({"x":3}),
            json!(false),
            json!([1, 2]),
            Value::Null,
            json!("string")
        ]
    );
}

#[test]
fn merges_nested_objects_with_their_own_fallback() {
    let input = r#"{"user":{"id":42,"enabled":false,"address":{"zip":"101","flags":[true]}}}"#;

    let result = round_trip(&[input]);

    assert_eq!(result, [serde_json::from_str::<Value>(input).unwrap()]);
}

#[test]
fn preserves_empty_and_missing_nested_objects() {
    let inputs = [
        r#"{"a":{"b":{"c":1}}}"#,
        r#"{"a":{"b":{}}}"#,
        r#"{"a":{}}"#,
        "{}",
    ];

    let result = round_trip(&inputs);

    assert_eq!(
        result,
        inputs.map(|input| serde_json::from_str::<Value>(input).unwrap())
    );
}

#[test]
fn moves_signed_integers_and_floating_point_values() {
    let input = r#"{"neg":-9000000000,"fraction":-1.125,"positive":123}"#;

    let result = round_trip(&[input]);

    assert_eq!(result, [serde_json::from_str::<Value>(input).unwrap()]);
}

#[test]
fn keeps_an_outlier_from_the_removed_fields_own_fallback() {
    let inputs = [r#"{"n":2}"#, r#"{"n":"two"}"#, r#"{"n":3}"#];

    let result = round_trip(&inputs);

    assert_eq!(result, [json!({"n":2}), json!({"n":"two"}), json!({"n":3})]);
}

#[test]
fn keeps_inline_and_out_of_line_fallbacks_when_the_typed_field_is_missing() {
    let inputs = [
        r#"{"id":3}"#,
        r#"{"ok":true}"#,
        r#"{"payload":["long enough to require a buffer"]}"#,
        r#"{"id":4}"#,
    ];

    let result = round_trip(&inputs);

    assert_eq!(
        result,
        inputs.map(|input| serde_json::from_str::<Value>(input).unwrap())
    );
}

#[test]
fn handles_short_and_long_string_headers_and_wider_offsets() {
    let inputs = [0, 63, 64, 255, 256, 65535, 65536]
        .map(|length| json!({"name":"a".repeat(length),"more":false}));
    let documents = inputs.each_ref().map(Value::to_string);

    let result = round_trip(&documents.each_ref().map(String::as_str));

    assert_eq!(result, inputs);
}

#[test]
fn grows_the_directory_past_255_entries_and_one_byte_field_ids() {
    let mut object = json!({});
    for index in 0..256 {
        object[format!("key{index:03}")] = json!(true);
    }
    object["z"] = json!(42);

    let result = round_trip(&[&object.to_string()]);

    assert_eq!(result, [object]);
}

#[test]
fn partial_removal_only_writes_a_fallback_where_needed() {
    let first = [
        r#"{"id":1,"old":2}"#,
        r#"{"id":3}"#,
        r#"{"id":4,"ok":true}"#,
    ];
    let others = [r#"{"id":5}"#; EMPTY_ROWS_PER_SOURCE_ROW];
    let (_directory, table) = variant_table(&[&first, &others]);

    let columns = encoded_columns(&table, None);
    let [_, fallback, _, ids] = columns[&(0, 1)].as_slice() else {
        panic!("expected only id to stay typed")
    };
    let (levels, values) = read_leaf::<ByteArrayType>(fallback, 1);

    assert_eq!(&levels[..first.len() * 2], [1, 0, 0, 0, 1, 0]);
    assert_eq!(values.len(), 2);
    assert_eq!(
        read_leaf::<parquet::data_type::Int64Type>(ids, 2).1.len(),
        first.len() + others.len()
    );
}

#[test]
fn expands_the_field_count_at_256_without_widening_field_ids() {
    let mut object = json!({});
    for index in 0..255 {
        object[format!("field{index}")] = json!(false);
    }
    object["last"] = json!(8);

    let result = round_trip(&[&object.to_string()]);

    assert_eq!(result, [object]);
}

#[test]
fn orders_unicode_keys_by_name_and_preserves_multibyte_text() {
    let object = json!({"λ":"🦀".repeat(16), "名":true, "a":"café", "東京":-17});

    let result = round_trip(&[&object.to_string()]);

    assert_eq!(result, [object]);
}

#[test]
fn resolves_field_ids_separately_for_each_row() {
    let rows = [r#"{"n":1,"z":true}"#, r#"{"a":false,"n":2}"#, r#"{"n":3}"#];

    let result = round_trip(&rows);

    assert_eq!(
        result,
        rows.map(|row| serde_json::from_str::<Value>(row).unwrap())
    );
}

#[test]
fn nested_fields_can_precede_an_older_payload_at_both_levels() {
    let object = json!({"a":{"first":12,"last":[true, null]}, "z":[1,2,3]});

    let result = round_trip(&[&object.to_string()]);

    assert_eq!(result, [object]);
}

/// Arrow can shred booleans, which Pivot keeps in the binary fallback.
fn with_typed_boolean(documents: &[&str]) -> RecordBatch {
    use arrow_schema::{DataType, Field, Schema};
    let json: ArrayRef = Arc::new(arrow_array::StringArray::from_iter_values(documents));
    let plain = parquet_variant_compute::json_to_variant(&json).unwrap();
    let user = DataType::Struct(
        vec![
            Field::new("id", DataType::Int64, true),
            Field::new("active", DataType::Boolean, true),
        ]
        .into(),
    );
    let layout = DataType::Struct(vec![Field::new("user", user, true)].into());
    let shredded = parquet_variant_compute::shred_variant(&plain, &layout).unwrap();
    let schema = Arc::new(Schema::new(vec![shredded.field("attrs")]));
    RecordBatch::try_new(schema, vec![Arc::new(shredded.into_inner())]).unwrap()
}

#[test]
fn moving_a_typed_boolean_to_fallback_preserves_missing_objects() {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet_variant_compute::{VariantArray, unshred_variant};
    use parquet_variant_json::VariantToJson;
    let documents = [
        r#"{"user":{"id":1,"active":true}}"#,
        r#"{"id":1}"#,
        r#"{"user":null}"#,
        r#"{"user":{}}"#,
    ];
    let (_directory, table) = super::write_table(&[vec![with_typed_boolean(&documents)]]);

    let bytes = super::compact(&table, &[], None).unwrap();
    let batch = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let values = VariantArray::try_new(batch.column(0).as_ref()).unwrap();
    let plain = unshred_variant(&values).unwrap();

    for (row, expected) in documents.iter().enumerate() {
        let actual = plain.value(row).to_json_string().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&actual).unwrap(),
            serde_json::from_str::<Value>(expected).unwrap()
        );
    }
}
