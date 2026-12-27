//! Groups rows with pivot's own `GROUP BY`, called from a chain.

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal64Array, Decimal128Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray,
};
use arrow_cast::display::array_value_to_string;
use dispatch::{Dispatch, RecordBatchOperatorSpec, values_input};
use planner::types::Type;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain::BoxedChain;
use sql_semantics::pipeline::column_value::{Days, Microseconds};
use sql_semantics::pipeline::group_by::keys::{
    Decimal64Key, Decimal128Key, GroupKey, IntKey, IntPairKey, IntStringKey, KeyColumn, RowKey,
    StringKey,
};
use sql_semantics::pipeline::group_by::limit::NeededGroups;
use sql_semantics::pipeline::group_by::slot_list::{ListedSlot, SlotList};
use sql_semantics::pipeline::group_by::slots::{
    CountSlot, CountValuesSlot, MaxSlot, MinSlot, SumSlot,
};
use sql_semantics::pipeline::group_by::{
    NoValues, WithNulls, WithoutNulls, group_by, group_by_with_limit,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use vstd::prelude::Ghost;

const ROW_COUNT: i64 = 60_000;
const BATCH_ROWS: usize = 10_000;

fn create_chain(dispatch: &Dispatch, columns: Vec<ArrayRef>) -> BoxedChain<RecordBatch> {
    let columns = columns.into_iter().enumerate();
    let columns = columns.map(|(i, column)| (i.to_string(), column));
    let rows = RecordBatch::try_from_iter(columns).unwrap();
    let starts = (0..rows.num_rows()).step_by(BATCH_ROWS);
    let batches: Vec<_> = starts
        .map(|start| rows.slice(start, BATCH_ROWS.min(rows.num_rows() - start)))
        .collect();
    values_input(dispatch.dispatcher(), batches).boxed()
}

/// The values of each row as text, in the order of the texts.
fn collect_rows(chain: BoxedChain<RecordBatch>) -> Vec<String> {
    let batches = RecordBatchOperatorSpec::from_spec(chain);
    let batches = batches.collect().unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let values = batch.columns().iter();
            let values = values.map(|column| array_value_to_string(column, row).unwrap());
            rows.push(values.collect::<Vec<_>>().join(","));
        }
    }
    rows.sort();
    rows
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

/// Groups by all of `columns` and compares the number of rows of each group.
fn check_counts<Key: GroupKey>(key: Key, columns: Vec<ArrayRef>) {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let count = WithoutNulls {
        slots: (CountSlot {},),
    };

    let mut expected = BTreeMap::new();
    for row in 0..ROW_COUNT as usize {
        let values = columns.iter();
        let values = values.map(|column| array_value_to_string(column, row).unwrap());
        let key = values.collect::<Vec<_>>().join(",");
        *expected.entry(key).or_insert(0) += 1;
    }
    let groups = collect_rows(group_by(create_chain(&dispatch, columns), key, count));

    let expected = expected.iter().map(|(key, count)| format!("{key},{count}"));
    assert_eq!(groups, sort_texts(expected));
    dispatch.exit();
}

#[test]
fn groups_by_columns_with_nulls() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let team = |row: i64| (row % 7 != 0).then(|| format!("team number {}", row % 5));
    let size = |row: i64| (row % 3 != 0).then_some((row % 3) as i32);
    // The rows whose size is 1 have no value.
    let value = |row: i64| (row % 3 != 1).then_some(row - 1_000);
    let rows = 0..ROW_COUNT;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter(rows.clone().map(value))),
        Arc::new(Int32Array::from_iter(rows.clone().map(size))),
        Arc::new(StringViewArray::from_iter(rows.clone().map(team))),
    ];
    let key_column = |column, column_type| KeyColumn {
        column,
        column_type,
        is_nullable: true,
    };
    let key = RowKey {
        columns: vec![key_column(2, Type::Utf8), key_column(1, Type::Int32)],
    };
    let values = WithNulls {
        slots: (
            CountSlot {},
            SumSlot::<i64, i64>::new(0, Ghost::assume_new()),
            SumSlot::<i32, i128>::new(1, Ghost::assume_new()),
        ),
    };

    let groups = collect_rows(group_by(create_chain(&dispatch, columns), key, values));

    let mut expected = BTreeMap::new();
    for row in rows {
        let (count, sum, size_sum) = expected
            .entry((team(row), size(row)))
            .or_insert((0, None, None));
        *count += 1;
        *sum = value(row).map(|value| sum.unwrap_or(0) + value).or(*sum);
        *size_sum = size(row)
            .map(|size| size_sum.unwrap_or(0) + i64::from(size))
            .or(*size_sum);
    }
    let write = |value: Option<i64>| value.map_or(String::new(), |value| value.to_string());
    let expected = expected
        .into_iter()
        .map(|((team, size), (count, sum, size_sum))| {
            let [size, sum, size_sum] = [size.map(i64::from), sum, size_sum].map(write);
            format!(
                "{},{size},{count},{sum},{size_sum}",
                team.unwrap_or_default()
            )
        });
    assert_eq!(groups, sort_texts(expected));
    dispatch.exit();
}

#[test]
fn adds_up_values_that_were_cast() {
    let dispatch = Dispatch::spin_up(2, 128, None);
    let keys = Arc::new(Int64Array::from_iter_values(
        (0..ROW_COUNT).map(|i| i % 300),
    ));
    let keys = RecordBatch::try_from_iter([("key", keys as ArrayRef)]).unwrap();

    let keys = keys.cast_column(0, Type::Int32).unwrap();
    let keys = keys.column(0).clone();
    let key = IntKey::<i32>::new(0);
    let values = WithoutNulls {
        slots: (SumSlot::<i32, i64>::new(0, Ghost::assume_new()),),
    };
    let groups = collect_rows(group_by(create_chain(&dispatch, vec![keys]), key, values));

    let expected = (0..300).map(|key| format!("{key},{}", key * ROW_COUNT / 300));
    assert_eq!(groups, sort_texts(expected));
    dispatch.exit();
}

#[test]
fn adds_up_more_than_64_bits_have_room_for() {
    let dispatch = Dispatch::spin_up(2, 128, None);
    let keys: ArrayRef = Arc::new(StringViewArray::from(vec!["low", "high", "low", "high"]));
    let values = vec![i64::MIN, i64::MAX, i64::MIN, i64::MAX];
    let columns = vec![keys, Arc::new(Int64Array::from(values)) as ArrayRef];

    let key = StringKey { column: 0 };
    let values = WithoutNulls {
        slots: (SumSlot::<i64, i128>::new(1, Ghost::assume_new()),),
    };
    let groups = collect_rows(group_by(create_chain(&dispatch, columns), key, values));

    let double = |value: i64| i128::from(value) * 2;
    let expected = [
        format!("high,{}", double(i64::MAX)),
        format!("low,{}", double(i64::MIN)),
    ];
    assert_eq!(groups, expected);
    dispatch.exit();
}

#[test]
fn can_group_the_groups_of_another_one() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let rows = 0..ROW_COUNT;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(rows.clone().map(|i| i % 10))),
        Arc::new(Int64Array::from_iter_values(rows.map(|i| i % 1_000))),
    ];
    let columns_of_key = [0, 1].map(|column| KeyColumn {
        column,
        column_type: Type::Int64,
        is_nullable: false,
    });

    let both = RowKey {
        columns: columns_of_key.to_vec(),
    };
    let count = WithoutNulls {
        slots: (CountSlot {},),
    };
    let count_and_add_up = WithoutNulls {
        slots: (
            CountSlot {},
            SumSlot::<i64, i64>::new(2, Ghost::assume_new()),
        ),
    };
    let groups = group_by(create_chain(&dispatch, columns), both, count);
    let groups = group_by(groups, IntKey::<i64>::new(0), count_and_add_up);

    let expected = (0..10).map(|key| format!("{key},100,{}", ROW_COUNT / 10));
    assert_eq!(collect_rows(groups), sort_texts(expected));
    dispatch.exit();
}

#[test]
fn has_no_groups_without_rows() {
    let dispatch = Dispatch::spin_up(2, 64, None);
    let keys: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));

    let count = WithoutNulls {
        slots: (CountSlot {},),
    };
    let groups = group_by(
        create_chain(&dispatch, vec![keys]),
        IntKey::<i64>::new(0),
        count,
    );

    assert!(collect_rows(groups).is_empty());
    dispatch.exit();
}

#[test]
fn finds_the_smallest_and_largest_value_of_each_minute() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    const MINUTE: i64 = 60_000_000;
    let rows = 0..ROW_COUNT;
    // The first minute has no value, and the others none in every third row.
    let value = |row: i64| (row >= 1_000 && row % 3 != 0).then_some(500 - row as i32);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampMicrosecondArray::from_iter_values(
            rows.clone().map(|row| row / 1_000 * MINUTE),
        )),
        Arc::new(Int32Array::from_iter(rows.clone().map(value))),
        Arc::new(Date32Array::from_iter(rows.map(value))),
    ];

    let values = WithNulls {
        slots: (
            MinSlot::<i32>::new(1),
            MaxSlot::<Days>::new(2),
            MaxSlot::<Microseconds>::new(0),
            CountValuesSlot { column: 1 },
        ),
    };
    let groups = group_by(
        create_chain(&dispatch, columns),
        IntKey::<Microseconds>::new(0),
        values,
    );
    let groups = collect_rows(groups);

    let time = |minute: i64| write_value(TimestampMicrosecondArray::from(vec![minute * MINUTE]));
    let date = |day: i32| write_value(Date32Array::from(vec![day]));
    let expected = (0..ROW_COUNT / 1_000).map(|minute| {
        let values = (minute * 1_000..(minute + 1) * 1_000).filter_map(value);
        let values: Vec<i32> = values.collect();
        let min = values.iter().min().map_or(String::new(), i32::to_string);
        let max = values.iter().max().map_or(String::new(), |day| date(*day));
        format!("{0},{min},{max},{0},{1}", time(minute), values.len())
    });
    assert_eq!(groups, sort_texts(expected));
    dispatch.exit();
}

#[test]
fn groups_by_values_that_are_kept_as_integers() {
    let rows = 0..ROW_COUNT;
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
        Arc::new(
            Decimal64Array::from_iter_values(rows.map(|row| row % 7 * 150))
                .with_precision_and_scale(10, 2)
                .unwrap(),
        ),
    ];
    let types = [
        Type::Boolean,
        Type::Date,
        Type::Timestamp,
        Type::Decimal {
            precision: 10,
            scale: 2,
        },
    ];
    let key_columns = types.into_iter().enumerate();
    let key_columns = key_columns.map(|(column, column_type)| KeyColumn {
        column,
        column_type,
        is_nullable: true,
    });
    let key = RowKey {
        columns: key_columns.collect(),
    };
    check_counts(key, columns);
}

#[test]
fn computes_any_number_of_functions_over_any_types() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    // Each group has every value of 0..60 a hundred times, and NULL instead of 0.
    let rows = 0..ROW_COUNT;
    let value = |row: i64| (row % 60 != 0).then_some(row % 60);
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
        Arc::new(
            Decimal64Array::from_iter(rows.clone().map(value))
                .with_precision_and_scale(10, 2)
                .unwrap(),
        ),
        Arc::new(TimestampMicrosecondArray::from_iter(
            rows.clone().map(value),
        )),
        Arc::new(Date32Array::from_iter(
            rows.map(|row| value(row).map(|value| value as i32)),
        )),
    ];
    let decimal = Type::Decimal {
        precision: 10,
        scale: 2,
    };
    let sum = |column, column_type| ListedSlot::Sum {
        column,
        column_type,
        farthest: Ghost::assume_new(),
    };
    let min = |column, column_type| ListedSlot::Min {
        column,
        column_type,
    };
    let max = |column, column_type| ListedSlot::Max {
        column,
        column_type,
    };

    let slots = vec![
        ListedSlot::CountStar,
        ListedSlot::Count { column: 1 },
        min(1, Type::Utf8),
        max(1, Type::Utf8),
        sum(2, Type::Float64),
        max(2, Type::Float64),
        sum(3, decimal.clone()),
        min(3, decimal.clone()),
        max(3, decimal),
        max(4, Type::Timestamp),
        max(5, Type::Date),
        ListedSlot::First {
            column: 0,
            column_type: Type::Int64,
        },
        ListedSlot::AnyValue {
            column: 0,
            column_type: Type::Int64,
        },
    ];
    let values = WithNulls {
        slots: SlotList::<i128, false>::new(slots),
    };
    let groups = group_by(
        create_chain(&dispatch, columns),
        IntKey::<i64>::new(0),
        values,
    );
    let groups = collect_rows(groups);

    let time = write_value(TimestampMicrosecondArray::from(vec![59]));
    let date = write_value(Date32Array::from(vec![59]));
    let expected = (0..10).map(|key| {
        [
            &format!("{key},6000,5900,a text with number 01,a text with number 59"),
            "44250.0,14.75,1770.00,0.01,0.59",
            &format!("{time},{date},{key},{key}"),
        ]
        .join(",")
    });
    assert_eq!(groups, sort_texts(expected));
    dispatch.exit();
}

#[test]
fn keeps_a_list_of_values_in_64_bits() {
    let dispatch = Dispatch::spin_up(4, 256, None);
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
    let sum = |column, column_type| ListedSlot::Sum {
        column,
        column_type,
        farthest: Ghost::assume_new(),
    };
    let sums = || {
        vec![
            ListedSlot::CountStar,
            sum(0, Type::Int64),
            sum(1, Type::Int32),
            ListedSlot::Count { column: 1 },
        ]
    };
    let mut sums_and_extremes = sums();
    sums_and_extremes.push(ListedSlot::Max {
        column: 2,
        column_type: Type::Timestamp,
    });

    let only_sums = WithoutNulls {
        slots: SlotList::<i64, true>::new(sums()),
    };
    let only_sums = group_by(
        create_chain(&dispatch, columns.clone()),
        IntKey::<i64>::new(0),
        only_sums,
    );
    let all = WithoutNulls {
        slots: SlotList::<i64, false>::new(sums_and_extremes),
    };
    let all = group_by(create_chain(&dispatch, columns), IntKey::<i64>::new(0), all);

    let time = write_value(TimestampMicrosecondArray::from(vec![599]));
    let expected = (0..100).map(|key| format!("{key},600,{0},179700,600", key * 600));
    assert_eq!(collect_rows(only_sums), sort_texts(expected.clone()));
    let expected = expected.map(|group| format!("{group},{time}"));
    assert_eq!(collect_rows(all), sort_texts(expected));
    dispatch.exit();
}

#[test]
fn returns_each_key_once_without_functions() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let texts = (0..ROW_COUNT).map(|row| format!("text {}", row % 500));
    let texts: ArrayRef = Arc::new(StringViewArray::from_iter_values(texts));

    let groups = group_by(
        create_chain(&dispatch, vec![texts]),
        StringKey { column: 0 },
        NoValues {},
    );

    let expected = (0..500).map(|key| format!("text {key}"));
    assert_eq!(collect_rows(groups), sort_texts(expected));
    dispatch.exit();
}

#[test]
fn groups_by_a_pair_of_columns() {
    let rows = 0..ROW_COUNT;
    let times: ArrayRef = Arc::new(TimestampMicrosecondArray::from_iter_values(
        rows.clone().map(|row| row % 700 - 350),
    ));
    let days: ArrayRef = Arc::new(Date32Array::from_iter_values(
        rows.clone().map(|row| (row % 30) as i32 - 15),
    ));
    let texts: ArrayRef = Arc::new(StringViewArray::from_iter_values(
        rows.map(|row| format!("a text with number {}", row % 40)),
    ));

    let times_and_days = IntPairKey {
        first: IntKey::<Microseconds>::new(0),
        second: IntKey::<Days>::new(1),
    };
    check_counts(times_and_days, vec![times, days.clone()]);
    let days_and_texts = IntStringKey {
        first: IntKey::<Days>::new(0),
        second: StringKey { column: 1 },
    };
    check_counts(days_and_texts, vec![days, texts]);
}

#[test]
fn groups_by_decimals_without_changing_their_scale() {
    let decimals = Decimal64Array::from_iter_values((0..ROW_COUNT).map(|row| row % 700 - 350));
    let decimals: ArrayRef = Arc::new(decimals.with_precision_and_scale(10, 3).unwrap());
    let wide_decimals =
        Decimal128Array::from_iter_values((0..ROW_COUNT).map(|row| i128::from(row % 700 - 350)));
    let wide_decimals: ArrayRef = Arc::new(wide_decimals.with_precision_and_scale(30, 3).unwrap());

    let narrow = Decimal64Key {
        column: 0,
        precision: 10,
        scale: 3,
    };
    check_counts(narrow, vec![decimals]);
    let wide = Decimal128Key {
        column: 0,
        precision: 30,
        scale: 3,
    };
    check_counts(wide, vec![wide_decimals]);
}

/// Groups in which key `k` has `k / 2 + 1` rows, so that two keys have as many each.
fn count_with_limit(needed: NeededGroups) -> Vec<i64> {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let keys = (0..2_000_i64).flat_map(|key| (0..key / 2 + 1).map(move |_| key));
    let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(keys));

    let count = WithoutNulls {
        slots: (CountSlot {},),
    };
    let groups = create_chain(&dispatch, vec![keys]);
    let groups = group_by_with_limit(groups, IntKey::<i64>::new(0), count, needed);
    let groups = collect_rows(groups);

    dispatch.exit();
    let keys = groups.iter().map(|group| {
        let (key, count) = group.split_once(',').unwrap();
        let (key, count): (i64, i64) = (key.parse().unwrap(), count.parse().unwrap());
        assert_eq!(count, key / 2 + 1);
        key
    });
    keys.collect()
}

#[test]
fn returns_the_groups_that_a_limit_needs() {
    let largest = |with_ties| NeededGroups::Largest {
        slot: 0,
        limit: 3,
        with_ties,
    };

    let any = count_with_limit(NeededGroups::Any { limit: 7 });
    let without_ties = count_with_limit(largest(false));
    let with_ties = count_with_limit(largest(true));

    assert!(any.len() >= 7);
    assert!([1_998, 1_999].iter().all(|key| without_ties.contains(key)));
    assert!(without_ties.contains(&1_996) || without_ties.contains(&1_997));
    assert!((1_996..2_000).all(|key| with_ties.contains(&key)));
}
