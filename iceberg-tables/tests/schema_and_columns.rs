//! A table's declared shape as Iceberg metadata and back: its columns as a
//! schema, its partition and sort columns as a spec and a sort order, the
//! Pivot types Iceberg has no spelling for as a property, and the partition
//! keys an INSERT's files are cut by.

mod support;

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::spec::{
    FormatVersion, NestedField, NullOrder, PrimitiveType, Schema, SortDirection, SortField,
    SortOrder, TableMetadata, TableMetadataBuilder, Transform, Type as IcebergType,
    UnboundPartitionSpec, VariantType,
};
use iceberg_tables::types::schema::{
    LOGICAL_TYPES_PROPERTY, build_partition_spec, build_schema, build_sort_order,
    find_writer_sort_order_id, logical_types_property, name_mapping_property,
};
use iceberg_tables::{Error, PartitionKeys, check_partition_terms};
use planner::catalog::Column;
use planner::types::Type;
use support::{Fixture, column, create_table_of, describe, load};

#[test]
fn columns_become_optional_fields_numbered_in_order() {
    let columns = [
        column("id", Type::UInt64),
        column("doc", Type::Variant),
        column("day", Type::Date),
    ];

    let schema = build_schema(&columns).unwrap();

    let fields = schema.as_struct().fields();
    assert_eq!(
        fields
            .iter()
            .map(|field| (field.id, field.name.as_str(), field.required))
            .collect::<Vec<_>>(),
        [(1, "id", false), (2, "doc", false), (3, "day", false)]
    );
    assert_eq!(
        fields[0].field_type.as_ref(),
        &IcebergType::Primitive(PrimitiveType::Long)
    );
    assert_eq!(
        fields[1].field_type.as_ref(),
        &IcebergType::Variant(VariantType)
    );
    assert_eq!(schema.highest_field_id(), 3);
}

#[tokio::test]
async fn a_created_table_declares_a_variant_column_as_one_variant_field() {
    let columns = [
        column("tiny", Type::Int8),
        column("doc", Type::Variant),
        column("day", Type::Date),
    ];

    let (_fixture, created) = create_table_of(&columns, &[], &[]).await;

    let metadata = serde_json::to_value(created.metadata()).unwrap();
    assert_eq!(
        metadata["schemas"][0]["fields"][1],
        serde_json::json!({"id": 2, "name": "doc", "required": false, "type": "variant"})
    );
    assert_eq!(metadata["last-column-id"], 3);
    assert_eq!(
        metadata["properties"][LOGICAL_TYPES_PROPERTY],
        r#"{"1":"Int8"}"#
    );
}

#[test]
fn types_without_an_iceberg_form_are_refused_naming_the_column() {
    let error = build_schema(&[column("big", Type::Int128)]).unwrap_err();

    assert!(
        matches!(&error, Error::UnsupportedPivotType { column, .. } if column == "big"),
        "{error}"
    );
}

#[tokio::test]
async fn logical_types_round_trip_through_the_property() {
    let columns = [
        column("tiny", Type::Int8),
        column("plain", Type::Int64),
        column("doc", Type::Variant),
    ];
    let schema = build_schema(&columns).unwrap();

    let property = logical_types_property(&schema, &columns).unwrap();
    let (fixture, created) = create_table_of(&columns, &[], &[]).await;
    let loaded = load(&fixture);

    assert_eq!(property, r#"{"1":"Int8"}"#);
    assert_eq!(
        created.metadata().properties()[LOGICAL_TYPES_PROPERTY],
        property
    );
    assert_eq!(loaded.columns(), columns);
    assert!(logical_types_property(&schema, &[column("plain", Type::Int64)]).is_none());
}

#[test]
fn partition_and_sort_columns_bind_to_their_fields_by_identity() {
    let columns = [column("day", Type::Date), column("id", Type::Int64)];
    let schema = build_schema(&columns).unwrap();

    let spec = build_partition_spec(&schema, &["day".to_string()]).unwrap();
    let order = build_sort_order(&schema, &["id".to_string()]).unwrap();

    assert_eq!(spec.fields().len(), 1);
    assert_eq!(spec.fields()[0].source_id, 1);
    assert_eq!(spec.fields()[0].transform, Transform::Identity);
    assert_eq!(order.order_id, 1);
    assert_eq!(order.fields[0].source_id, 2);
    assert!(build_sort_order(&schema, &[]).unwrap().is_unsorted());
}

#[test]
fn partition_terms_become_fields_with_their_transform_and_conventional_name() {
    let columns = [
        column("id", Type::Int64),
        column("ts", Type::Timestamp),
        column("name", Type::Utf8),
        column("region", Type::Utf8),
    ];
    let schema = build_schema(&columns).unwrap();
    let terms = [
        "year(ts)",
        "bucket(16, id)",
        "TRUNCATE( 4 , name )",
        "region",
    ]
    .map(String::from);

    let spec = build_partition_spec(&schema, &terms).unwrap();

    let fields: Vec<(i32, Transform, &str)> = spec
        .fields()
        .iter()
        .map(|field| (field.source_id, field.transform, field.name.as_str()))
        .collect();
    assert_eq!(
        fields,
        [
            (2, Transform::Year, "ts_year"),
            (1, Transform::Bucket(16), "id_bucket"),
            (3, Transform::Truncate(4), "name_trunc"),
            (4, Transform::Identity, "region"),
        ]
    );
}

#[tokio::test]
async fn a_loaded_table_spells_its_partition_fields_as_the_terms_that_made_them() {
    let columns = [
        column("id", Type::Int64),
        column("ts", Type::Timestamp),
        column("region", Type::Utf8),
    ];
    let terms = ["day(ts)", "bucket(8, id)", "region"].map(String::from);
    let (fixture, _created) = create_table_of(&columns, &terms, &[]).await;

    let loaded = load(&fixture);
    let keys = loaded.plan_partition_keys().unwrap();

    assert_eq!(describe(&loaded).partition_by, terms);
    assert_eq!(keys.list_column_keys(), ["region"]);
    assert_eq!(keys.list_derived_keys(), ["ts_day", "id_bucket"]);
}

#[tokio::test]
async fn the_plural_time_transforms_are_the_singular_ones_and_are_shown_singular() {
    let columns = [
        column("a", Type::Timestamp),
        column("b", Type::Date),
        column("c", Type::TimestampTz),
        column("d", Type::Timestamp),
    ];
    let terms = ["years(a)", "months(b)", "DAYS(c)", "hours(d)"].map(String::from);
    let (fixture, _created) = create_table_of(&columns, &terms, &[]).await;

    let loaded = load(&fixture);

    assert_eq!(
        describe(&loaded).partition_by,
        ["year(a)", "month(b)", "day(c)", "hour(d)"]
    );
    let transforms: Vec<Transform> = loaded
        .metadata()
        .default_partition_spec()
        .fields()
        .iter()
        .map(|field| field.transform)
        .collect();
    assert_eq!(
        transforms,
        [
            Transform::Year,
            Transform::Month,
            Transform::Day,
            Transform::Hour
        ]
    );
}

#[test]
fn a_term_a_table_cannot_be_partitioned_by_is_refused_naming_it() {
    let columns = [
        column("id", Type::Int64),
        column("ts", Type::Timestamp),
        column("name", Type::Utf8),
        column("d", Type::Date),
    ];
    let terms = [
        "day(name)",
        "hour(d)",
        "weekly(ts)",
        "month(nope)",
        "nope",
        "bucket(0, name)",
        "truncate(4, ts)",
        "day(ts",
    ];

    let refusals: Vec<Error> = terms
        .iter()
        .map(|term| {
            check_partition_terms("db.t", &columns, &[term.to_string()])
                .expect_err("the term is refused")
        })
        .collect();

    for (term, refusal) in terms.iter().zip(&refusals) {
        assert!(
            matches!(refusal, Error::InvalidPartitionTerm { term: refused, .. } if refused == term),
            "{term}: {refusal}"
        );
    }
}

#[test]
fn a_transform_of_an_unsigned_bigint_is_refused_as_one_an_insert_cannot_compute() {
    let columns = [column("id", Type::UInt64)];

    let error = check_partition_terms("db.t", &columns, &["bucket(4, id)".to_string()])
        .expect_err("a bucket of a UBIGINT is refused");

    assert!(
        matches!(&error, Error::UnsupportedPartitionTransform { field, .. } if field == "id_bucket"),
        "{error}"
    );
}

/// The metadata of a table of `columns` whose default sort order is the
/// one field `sort_field`.
fn build_metadata_sorted_by(columns: &[Column], sort_field: SortField) -> TableMetadata {
    let sort_order = SortOrder::builder()
        .with_order_id(1)
        .with_sort_field(sort_field)
        .build_unbound()
        .unwrap();
    TableMetadataBuilder::new(
        build_schema(columns).unwrap(),
        UnboundPartitionSpec::builder().build(),
        sort_order,
        "file:///t".to_string(),
        FormatVersion::V3,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

#[test]
fn only_an_ascending_nulls_first_order_over_plain_columns_is_the_writers() {
    let signed = [column("id", Type::Int64)];
    let unsigned = [column("id", Type::UInt64)];
    let field = |transform, direction, null_order| SortField {
        source_id: 1,
        transform,
        direction,
        null_order,
    };
    let (ascending, descending) = (SortDirection::Ascending, SortDirection::Descending);
    let written = field(Transform::Identity, ascending, NullOrder::First);

    let ids = [
        find_writer_sort_order_id(&build_metadata_sorted_by(&signed, written.clone()), &signed),
        find_writer_sort_order_id(
            &build_metadata_sorted_by(
                &signed,
                field(Transform::Identity, descending, NullOrder::First),
            ),
            &signed,
        ),
        find_writer_sort_order_id(
            &build_metadata_sorted_by(
                &signed,
                field(Transform::Identity, ascending, NullOrder::Last),
            ),
            &signed,
        ),
        find_writer_sort_order_id(
            &build_metadata_sorted_by(
                &signed,
                field(Transform::Bucket(4), ascending, NullOrder::First),
            ),
            &signed,
        ),
        find_writer_sort_order_id(&build_metadata_sorted_by(&unsigned, written), &unsigned),
    ];

    assert_eq!(ids, [Some(1), None, None, None, None]);
}

#[test]
fn the_name_mapping_lists_every_top_level_field() {
    let schema = build_schema(&[column("a", Type::Int64), column("b", Type::Utf8)]).unwrap();

    assert_eq!(
        name_mapping_property(&schema),
        r#"[{"field-id":1,"names":["a"]},{"field-id":2,"names":["b"]}]"#
    );
}

/// The metadata of a table whose schema is `fields` and whose properties
/// are `properties`.
fn build_metadata(fields: Vec<NestedField>, properties: HashMap<String, String>) -> TableMetadata {
    let schema = Schema::builder()
        .with_fields(fields.into_iter().map(Arc::new))
        .build()
        .unwrap();
    TableMetadataBuilder::new(
        schema,
        UnboundPartitionSpec::builder().build(),
        SortOrder::unsorted_order(),
        "file:///t".to_string(),
        FormatVersion::V3,
        properties,
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

#[test]
fn a_recorded_logical_type_overrides_the_fields_iceberg_type() {
    let fields = vec![
        NestedField::optional(1, "tiny", IcebergType::Primitive(PrimitiveType::Int)),
        NestedField::optional(2, "wide", IcebergType::Primitive(PrimitiveType::Long)),
    ];
    let logical_types = HashMap::from([(
        LOGICAL_TYPES_PROPERTY.to_string(),
        r#"{"1":"Int8"}"#.to_string(),
    )]);
    let fixture = Fixture::new();

    let table = fixture.build_table_at(build_metadata(fields, logical_types));

    assert_eq!(table.columns()[0].col_type, Type::Int8);
    assert_eq!(table.columns()[1].col_type, Type::Int64);
}

#[test]
fn a_variant_field_reads_as_a_variant_column_with_no_property() {
    let fields = vec![
        NestedField::required(1, "id", IcebergType::Primitive(PrimitiveType::Long)),
        NestedField::optional(2, "doc", IcebergType::Variant(VariantType)),
    ];
    let fixture = Fixture::new();

    let table = fixture.build_table_at(build_metadata(fields, HashMap::new()));

    assert_eq!(
        table.columns(),
        [column("id", Type::Int64), column("doc", Type::Variant)]
    );
}

#[test]
fn a_property_naming_a_variant_is_an_error() {
    let fields = vec![NestedField::optional(
        1,
        "doc",
        IcebergType::Variant(VariantType),
    )];
    let recorded_variant = HashMap::from([(
        LOGICAL_TYPES_PROPERTY.to_string(),
        r#"{"1":"Variant"}"#.to_string(),
    )]);
    let fixture = Fixture::new();

    let error = fixture
        .try_build_table_at(build_metadata(fields, recorded_variant))
        .err()
        .expect("a table recording a type Pivot never records is refused");

    assert!(matches!(error, Error::MalformedProperty { .. }), "{error}");
}

#[test]
fn a_property_naming_an_unknown_type_is_an_error() {
    let fields = vec![NestedField::optional(
        1,
        "big",
        IcebergType::Primitive(PrimitiveType::Long),
    )];
    let unknown_type = HashMap::from([(
        LOGICAL_TYPES_PROPERTY.to_string(),
        r#"{"1":"Int128"}"#.to_string(),
    )]);
    let fixture = Fixture::new();

    let error = fixture
        .try_build_table_at(build_metadata(fields, unknown_type))
        .err()
        .expect("a table recording a type Pivot never records is refused");

    assert!(matches!(error, Error::MalformedProperty { .. }), "{error}");
}

#[test]
fn columns_named_by_a_table_key_identity_fields_with_nothing_derived() {
    let keys = PartitionKeys::by_columns(&["region".to_string()]);

    let partitioning = keys.partitioning();

    assert_eq!(partitioning.key_columns.as_ref(), ["region".to_string()]);
    assert_eq!(partitioning.unwritten_trailing_columns, 0);
    assert_eq!(keys.derived_fields().count(), 0);
}

#[tokio::test]
async fn list_element_ids_and_narrow_types_survive_metadata_round_trip() {
    let columns = [
        column(
            "groups",
            Type::List(Box::new(Type::List(Box::new(Type::UInt16)))),
        ),
        column("ids", Type::List(Box::new(Type::Int64))),
        column("id", Type::Int32),
    ];
    let schema = build_schema(&columns).unwrap();

    let (fixture, created) = create_table_of(&columns, &[], &[]).await;
    let loaded = load(&fixture);
    let mapping: serde_json::Value = serde_json::from_str(&name_mapping_property(&schema)).unwrap();

    assert_eq!(schema.highest_field_id(), 6);
    assert_eq!(mapping[0]["fields"][0]["field-id"], 4);
    assert_eq!(mapping[0]["fields"][0]["fields"][0]["field-id"], 5);
    assert_eq!(mapping[1]["fields"][0]["field-id"], 6);
    assert_eq!(
        mapping[1]["fields"][0]["names"],
        serde_json::json!(["element"])
    );
    assert_eq!(
        created.metadata().properties()[LOGICAL_TYPES_PROPERTY],
        r#"{"5":"UInt16"}"#
    );
    assert_eq!(loaded.columns(), columns);
}

#[test]
fn required_list_elements_are_checked_only_for_visible_values() {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    use arrow_array::{Array, Int32Array, ListArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::{DataType, Field};
    use iceberg::spec::ListType;
    use iceberg_tables::io::sink::{write_batch, write_schema};
    use parquet_engine::PARQUET_FIELD_ID_METADATA_KEY as FIELD_ID;

    let items = NestedField::optional(
        7,
        "items",
        IcebergType::List(ListType::new(Arc::new(NestedField::list_element(
            42,
            IcebergType::Primitive(PrimitiveType::Int),
            true,
        )))),
    );
    let iceberg = Schema::builder()
        .with_fields([Arc::new(items)])
        .build()
        .unwrap();
    let columns = [column("items", Type::List(Box::new(Type::Int32)))];
    let schema = write_schema(&columns, Some(&iceberg));
    let lists = ListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        OffsetBuffer::from_lengths([1, 1, 2, 1, 1]),
        Arc::new(Int32Array::from(vec![
            None,
            Some(8),
            None,
            None,
            Some(9),
            None,
        ])),
        Some(NullBuffer::from(vec![true, true, false, true, true])),
    );

    let batch = write_batch(schema.clone(), vec![Arc::new(lists.slice(1, 3))]).unwrap();
    let invalid = write_batch(schema, vec![Arc::new(lists)]);

    let items = batch.column(0).as_list::<i32>();
    let DataType::List(element) = items.data_type() else {
        unreachable!()
    };
    assert_eq!(batch.schema().field(0).metadata()[FIELD_ID], "7");
    assert_eq!(element.metadata()[FIELD_ID], "42");
    assert!(!element.is_nullable());
    assert_eq!(items.value_offsets(), [0, 1, 1, 2]);
    assert!(items.is_null(1));
    assert_eq!(items.values().as_primitive::<Int32Type>().values(), &[8, 9]);
    assert!(invalid.unwrap_err().to_string().contains("null"));
}

#[test]
fn list_columns_cannot_be_partition_or_sort_keys() {
    let schema = build_schema(&[column("ids", Type::List(Box::new(Type::Int32)))]).unwrap();

    let partition = build_partition_spec(&schema, &["ids".into()]);
    let sort = build_sort_order(&schema, &["ids".into()]);

    assert!(matches!(partition, Err(Error::InvalidPartitionTerm { .. })));
    assert!(matches!(sort, Err(Error::ListSortColumn { .. })));
}

#[test]
fn list_elements_are_not_independent_key_columns() {
    let schema = build_schema(&[column("ids", Type::List(Box::new(Type::Int32)))]).unwrap();

    let partition = build_partition_spec(&schema, &["ids.element".into()]);
    let sort = build_sort_order(&schema, &["ids.element".into()]);

    assert!(matches!(partition, Err(Error::InvalidPartitionTerm { .. })));
    assert!(matches!(sort, Err(Error::UnknownSortColumn { .. })));
}
