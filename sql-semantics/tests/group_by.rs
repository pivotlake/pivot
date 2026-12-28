//! What the proofs take for granted about pivot's own `GROUP BY`.

use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal64Array, Decimal128Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray,
};
use arrow_cast::display::array_value_to_string;
use dispatch::AggregationKind::{AnyValue, Count, CountStar, First, Max, Min, Sum};
use dispatch::{
    AggregationKind, AggregationSlot, AggregationValue, Compiled, CountSlot, CountValidSlot,
    Dispatch, Distinct, Dynamic, GroupLimit, IntKeyExtractor, IntPairKeyExtractor,
    IntStrKeyExtractor, KeyExtractor, MaxSlot, MinSlot, NoKeyConfig, RecordBatchOperatorSpec,
    RowKeyExtractor, StringKeyExtractor, SumSlot, values_input,
};
use planner::types::{Type, physical_arrow_type};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::group_by::keys::create_row_key_schema;
use std::collections::BTreeMap;
use std::sync::Arc;

const ROW_COUNT: i64 = 60_000;
const BATCH_ROWS: usize = 10_000;

fn create_slot(kind: AggregationKind, column: usize, returned: &Type) -> AggregationSlot {
    AggregationSlot::new(kind, column, physical_arrow_type(returned))
}

fn create_chain(dispatch: &Dispatch, columns: Vec<ArrayRef>) -> RecordBatchOperatorSpec {
    let columns = columns.into_iter().enumerate();
    let columns = columns.map(|(i, column)| (i.to_string(), column));
    let rows = RecordBatch::try_from_iter(columns).unwrap();
    let starts = (0..rows.num_rows()).step_by(BATCH_ROWS);
    let batches: Vec<_> = starts
        .map(|start| rows.slice(start, BATCH_ROWS.min(rows.num_rows() - start)))
        .collect();
    RecordBatchOperatorSpec::from_spec(values_input(dispatch.dispatcher(), batches))
}

/// The values of each row as text, in the order of the texts.
fn write_rows(batches: &[RecordBatch]) -> Vec<String> {
    let rows = batches.iter().flat_map(|batch| {
        (0..batch.num_rows()).map(|row| {
            let values = batch.columns().iter();
            let values = values.map(|column| array_value_to_string(column, row).unwrap());
            values.collect::<Vec<_>>().join(",")
        })
    });
    sort_texts(rows)
}

/// The only value of `array` as text.
fn write_value(array: impl Array) -> String {
    array_value_to_string(&array, 0).unwrap()
}

fn sort_texts(rows: impl Iterator<Item = String>) -> Vec<String> {
    let mut rows: Vec<String> = rows.collect();
    rows.sort();
    rows
}

/// Groups by the first `key_count` columns and returns the groups as texts.
fn group_rows<Key: KeyExtractor<Config = NoKeyConfig>, Values: AggregationValue + ?Sized>(
    columns: Vec<ArrayRef>,
    key_count: usize,
    slots: Vec<AggregationSlot>,
) -> Vec<String> {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let keys = (0..key_count).collect();
    let groups = create_chain(&dispatch, columns)
        .group_by_aggregate::<Key, Values>(keys, slots, None, NoKeyConfig)
        .collect()
        .unwrap();
    dispatch.exit();
    write_rows(&groups)
}

/// Groups by all of `columns` and compares the number of rows of each group. The key has columns
/// of the types `returned`, whose integers are the same as those of `types`.
fn check_key<Key: KeyExtractor>(
    config: Key::Config,
    columns: Vec<ArrayRef>,
    types: &[Type],
    returned: &[Type],
) {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let mut expected = BTreeMap::new();
    for row in 0..ROW_COUNT as usize {
        let values = columns.iter();
        let values = values.map(|column| array_value_to_string(column, row).unwrap());
        let key = values.collect::<Vec<_>>().join(",");
        *expected.entry(key).or_insert(0) += 1;
    }

    let mut groups = create_chain(&dispatch, columns)
        .group_by_aggregate::<Key, Compiled<(CountSlot,)>>(
            (0..types.len()).collect(),
            vec![create_slot(CountStar, 0, &Type::Int64)],
            None,
            config,
        )
        .collect()
        .unwrap();

    for (column, returned) in returned.iter().enumerate() {
        let returned = physical_arrow_type(returned);
        assert!(
            groups
                .iter()
                .all(|batch| *batch.column(column).data_type() == returned)
        );
    }
    for (column, own_type) in types.iter().enumerate() {
        for batch in &mut groups {
            *batch = batch.reinterpret_column(column, own_type.clone()).unwrap();
        }
    }
    let expected = expected.iter().map(|(key, count)| format!("{key},{count}"));
    assert_eq!(write_rows(&groups), sort_texts(expected));
    dispatch.exit();
}

fn create_decimal_type(precision: u8, scale: i8) -> Type {
    Type::Decimal { precision, scale }
}

#[test]
fn groups_by_columns_without_nulls() {
    let rows = 0..ROW_COUNT;
    let texts: ArrayRef = Arc::new(StringViewArray::from_iter_values(
        rows.clone()
            .map(|row| format!("a text with number {}", row % 40)),
    ));
    let times: ArrayRef = Arc::new(TimestampMicrosecondArray::from_iter_values(
        rows.clone().map(|row| row % 700 - 350),
    ));
    let days: ArrayRef = Arc::new(Date32Array::from_iter_values(
        rows.clone().map(|row| (row % 30) as i32 - 15),
    ));
    let decimals = Decimal64Array::from_iter_values(rows.clone().map(|row| row % 700 - 350));
    let wide_decimals =
        Decimal128Array::from_iter_values(rows.map(|row| i128::from(row % 700 - 350)));

    let types = [Type::Utf8];
    check_key::<StringKeyExtractor>(NoKeyConfig, vec![texts.clone()], &types, &types);
    let types = [Type::Timestamp, Type::Date];
    check_key::<IntPairKeyExtractor<TimestampMicrosecondType, Date32Type>>(
        NoKeyConfig,
        vec![times, days.clone()],
        &types,
        &types,
    );
    let types = [Type::Date, Type::Utf8];
    let days_and_texts = vec![days, texts];
    check_key::<IntStrKeyExtractor<Date32Type>>(NoKeyConfig, days_and_texts, &types, &types);
    check_key::<IntKeyExtractor<Decimal64Type>>(
        NoKeyConfig,
        vec![Arc::new(decimals.with_precision_and_scale(10, 3).unwrap())],
        &[create_decimal_type(10, 3)],
        &[create_decimal_type(18, 6)],
    );
    check_key::<IntKeyExtractor<Decimal128Type>>(
        NoKeyConfig,
        vec![Arc::new(
            wide_decimals.with_precision_and_scale(30, 3).unwrap(),
        )],
        &[create_decimal_type(30, 3)],
        &[create_decimal_type(38, 10)],
    );
}

#[test]
fn groups_by_any_number_of_columns_with_nulls() {
    let rows = 0..ROW_COUNT;
    let decimals = Decimal64Array::from_iter_values(rows.clone().map(|row| row % 7 * 150));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from_iter(
            rows.clone()
                .map(|row| (row % 3 != 0).then_some(row % 3 == 1)),
        )),
        Arc::new(Date32Array::from_iter_values(
            rows.clone().map(|row| (row % 2) as i32 * 400),
        )),
        Arc::new(TimestampMicrosecondArray::from_iter(
            rows.clone()
                .map(|row| (row % 5 != 0).then_some(row % 5 - 3)),
        )),
        Arc::new(decimals.with_precision_and_scale(10, 2).unwrap()),
        Arc::new(StringViewArray::from_iter(rows.map(|row| {
            (row % 4 != 0).then(|| format!("team number {}", row % 4))
        }))),
    ];
    let decimal = create_decimal_type(10, 2);
    let written = [
        Type::Int8,
        Type::Int32,
        Type::Int64,
        decimal.clone(),
        Type::Utf8,
    ];

    let schema = create_row_key_schema(
        written.iter().map(physical_arrow_type).collect(),
        vec![true, false, true, false, true],
    );
    let types = [
        Type::Boolean,
        Type::Date,
        Type::Timestamp,
        decimal,
        Type::Utf8,
    ];
    check_key::<RowKeyExtractor>(schema, columns, &types, &written);
}

#[test]
fn computes_the_functions_it_was_compiled_for() {
    // The first ten groups have no value, and the others none in every third row.
    let value =
        |row: i64| (row % 60 >= 10 && row / 60 % 3 != 0).then_some(row % 60 * 1_000 + row / 60);
    let rows = 0..ROW_COUNT;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(
            rows.clone().map(|row| row % 60),
        )),
        Arc::new(Int64Array::from_iter(rows.clone().map(value))),
        Arc::new(TimestampMicrosecondArray::from_iter(rows.map(value))),
    ];
    let slots = vec![
        create_slot(CountStar, 0, &Type::Int64),
        create_slot(Count, 1, &Type::Int64),
        create_slot(Sum, 1, &Type::Int64),
        create_slot(Sum, 1, &Type::Int128),
        create_slot(Min, 1, &Type::Int64),
        create_slot(Max, 2, &Type::Timestamp),
    ];

    type Functions = (
        CountSlot,
        CountValidSlot,
        SumSlot<Int64Type>,
        SumSlot<Int64Type, i128>,
        MinSlot<Int64Type>,
        MaxSlot<TimestampMicrosecondType>,
    );
    let groups =
        group_rows::<IntKeyExtractor<Int64Type>, Compiled<Functions, u8>>(columns, 1, slots);

    let expected = (0..60).map(|key| {
        let rows = (0..ROW_COUNT / 60).map(|i| i * 60 + key);
        let values: Vec<i64> = rows.filter_map(value).collect();
        let (Some(min), Some(max)) = (values.iter().min(), values.iter().max()) else {
            return format!("{key},1000,0,,,,");
        };
        let time = write_value(TimestampMicrosecondArray::from(vec![*max]));
        let sum: i64 = values.iter().sum();
        format!("{key},1000,{},{sum},{sum},{min},{time}", values.len())
    });
    assert_eq!(groups, sort_texts(expected));
}

#[test]
fn computes_any_number_of_functions_over_any_types() {
    // Each group has every value of 0..60 a hundred times, and NULL instead of 0.
    let rows = 0..ROW_COUNT;
    let value = |row: i64| (row % 60 != 0).then_some(row % 60);
    let decimals = Decimal64Array::from_iter(rows.clone().map(value));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(
            rows.clone().map(|row| row / 60 % 10),
        )),
        Arc::new(StringViewArray::from_iter(rows.clone().map(|row| {
            value(row).map(|value| format!("a text with number {value:02}"))
        }))),
        Arc::new(Float64Array::from_iter(
            rows.clone()
                .map(|row| value(row).map(|value| value as f64 / 4.0)),
        )),
        Arc::new(decimals.with_precision_and_scale(10, 2).unwrap()),
        Arc::new(TimestampMicrosecondArray::from_iter(
            rows.clone().map(value),
        )),
        Arc::new(Date32Array::from_iter(
            rows.map(|row| value(row).map(|value| value as i32)),
        )),
    ];

    let slots = vec![
        create_slot(CountStar, 0, &Type::Int64),
        create_slot(Count, 1, &Type::Int64),
        create_slot(Min, 1, &Type::Utf8),
        create_slot(Max, 1, &Type::Utf8),
        create_slot(Sum, 2, &Type::Float64),
        create_slot(Max, 2, &Type::Float64),
        create_slot(Sum, 3, &create_decimal_type(38, 2)),
        create_slot(Min, 3, &create_decimal_type(10, 2)),
        create_slot(Max, 4, &Type::Timestamp),
        create_slot(Max, 5, &Type::Date),
        create_slot(First, 0, &Type::Int64),
        create_slot(AnyValue, 0, &Type::Int64),
    ];
    let groups =
        group_rows::<IntKeyExtractor<Int64Type>, Dynamic<i128, false, u8>>(columns, 1, slots);

    let time = write_value(TimestampMicrosecondArray::from(vec![59]));
    let date = write_value(Date32Array::from(vec![59]));
    let expected = (0..10).map(|key| {
        [
            &format!("{key},6000,5900,a text with number 01,a text with number 59"),
            "44250.0,14.75,1770.00,0.01",
            &format!("{time},{date},{key},{key}"),
        ]
        .join(",")
    });
    assert_eq!(groups, sort_texts(expected));
}

#[test]
fn keeps_values_of_any_functions_in_64_bits() {
    let rows = 0..ROW_COUNT;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(
            rows.clone().map(|row| row % 100),
        )),
        Arc::new(Int32Array::from_iter_values(
            rows.clone().map(|row| (row / 100) as i32),
        )),
        Arc::new(TimestampMicrosecondArray::from_iter_values(
            rows.map(|row| row / 100),
        )),
    ];
    let sums = vec![
        create_slot(CountStar, 0, &Type::Int64),
        create_slot(Sum, 0, &Type::Int64),
        create_slot(Sum, 1, &Type::Int128),
        create_slot(Count, 1, &Type::Int64),
    ];
    let mut sums_and_max = sums.clone();
    sums_and_max.push(create_slot(Max, 2, &Type::Timestamp));

    type Key = IntKeyExtractor<Int64Type>;
    let only_sums = group_rows::<Key, Dynamic<i64, true>>(columns.clone(), 1, sums);
    let all = group_rows::<Key, Dynamic<i64>>(columns, 1, sums_and_max);

    let time = write_value(TimestampMicrosecondArray::from(vec![599]));
    let expected = (0..100).map(|key| format!("{key},600,{},179700,600", key * 600));
    assert_eq!(only_sums, sort_texts(expected.clone()));
    let expected = expected.map(|group| format!("{group},{time}"));
    assert_eq!(all, sort_texts(expected));
}

#[test]
fn adds_up_more_than_64_bits_have_room_for() {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringViewArray::from(vec!["low", "high", "low", "high"])),
        Arc::new(Int64Array::from(vec![
            i64::MIN,
            i64::MAX,
            i64::MIN,
            i64::MAX,
        ])),
    ];

    let slots = vec![create_slot(Sum, 1, &Type::Int128)];
    let groups =
        group_rows::<StringKeyExtractor, Compiled<(SumSlot<Int64Type, i128>,)>>(columns, 1, slots);

    let double = |value: i64| i128::from(value) * 2;
    let expected = [
        format!("high,{}", double(i64::MAX)),
        format!("low,{}", double(i64::MIN)),
    ];
    assert_eq!(groups, expected);
}

#[test]
fn can_group_the_groups_of_another_one() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let rows = 0..ROW_COUNT;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from_iter_values(
            rows.clone().map(|row| (row % 10) as i32),
        )),
        Arc::new(Int64Array::from_iter_values(rows.map(|row| row % 1_000))),
    ];
    let count = create_slot(CountStar, 0, &Type::Int64);
    let add_up = create_slot(Sum, 2, &Type::Int64);

    let groups = create_chain(&dispatch, columns)
        .group_by_aggregate::<IntPairKeyExtractor<Int32Type, Int64Type>, Compiled<(CountSlot,)>>(
            vec![0, 1],
            vec![count.clone()],
            None,
            NoKeyConfig,
        )
        .group_by_aggregate::<
            IntKeyExtractor<Int32Type>,
            Compiled<(CountSlot, SumSlot<Int64Type>)>,
        >(vec![0], vec![count, add_up], None, NoKeyConfig)
        .collect()
        .unwrap();

    let expected = (0..10).map(|key| format!("{key},100,{}", ROW_COUNT / 10));
    assert_eq!(write_rows(&groups), sort_texts(expected));
    dispatch.exit();
}

#[test]
fn sends_no_batch_without_rows() {
    let dispatch = Dispatch::spin_up(2, 64, None);
    let keys: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));

    let groups = create_chain(&dispatch, vec![keys])
        .group_by_aggregate::<IntKeyExtractor<Int64Type>, Compiled<(CountSlot,)>>(
            vec![0],
            vec![create_slot(CountStar, 0, &Type::Int64)],
            None,
            NoKeyConfig,
        )
        .collect()
        .unwrap();

    assert!(groups.is_empty());
    dispatch.exit();
}

#[test]
fn returns_each_key_once_without_functions() {
    let texts = (0..ROW_COUNT).map(|row| format!("text {}", row % 500));
    let texts: ArrayRef = Arc::new(StringViewArray::from_iter_values(texts));

    let groups = group_rows::<StringKeyExtractor, Distinct>(vec![texts], 1, vec![]);

    let expected = (0..500).map(|key| format!("text {key}"));
    assert_eq!(groups, sort_texts(expected));
}

/// Groups in which key `k` has `k / 2 + 1` rows, so that two keys have as many each.
fn count_with_limit(limit: GroupLimit) -> Vec<i64> {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let keys = (0..2_000_i64).flat_map(|key| (0..key / 2 + 1).map(move |_| key));
    let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(keys));

    let groups = create_chain(&dispatch, vec![keys])
        .group_by_aggregate::<IntKeyExtractor<Int64Type>, Compiled<(CountSlot,)>>(
            vec![0],
            vec![create_slot(CountStar, 0, &Type::Int64)],
            Some(limit),
            NoKeyConfig,
        )
        .collect()
        .unwrap();

    dispatch.exit();
    let keys = write_rows(&groups).into_iter().map(|group| {
        let (key, count) = group.split_once(',').unwrap();
        let (key, count): (i64, i64) = (key.parse().unwrap(), count.parse().unwrap());
        assert_eq!(count, key / 2 + 1);
        key
    });
    keys.collect()
}

#[test]
fn returns_the_groups_that_a_limit_needs() {
    let largest = |with_ties| GroupLimit::TopK {
        slot: 0,
        limit: 3,
        with_ties,
    };

    let any = count_with_limit(GroupLimit::First { limit: 7 });
    let without_ties = count_with_limit(largest(false));
    let with_ties = count_with_limit(largest(true));

    assert!(any.len() >= 7);
    assert!([1_998, 1_999].iter().all(|key| without_ties.contains(key)));
    assert!(without_ties.contains(&1_996) || without_ties.contains(&1_997));
    assert!((1_996..2_000).all(|key| with_ties.contains(&key)));
}
