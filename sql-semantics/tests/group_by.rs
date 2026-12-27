//! Groups rows with pivot's own `GROUP BY`, called from a chain.

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringViewArray};
use arrow_cast::display::array_value_to_string;
use dispatch::{Dispatch, RecordBatchOperatorSpec, values_input};
use sql_semantics::pipeline::chain::Chain;
use sql_semantics::pipeline::group_by::{
    CountSlot, IntKey, KeyColumn, KeyType, RowKey, StringKey, SumSlot, WithNulls, WithoutNulls,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use vstd::prelude::Ghost;

const ROW_COUNT: i64 = 60_000;
const BATCH_ROWS: usize = 10_000;

fn create_chain(dispatch: &Dispatch, columns: Vec<ArrayRef>) -> Chain<RecordBatch> {
    let columns = columns.into_iter().enumerate();
    let columns = columns.map(|(i, column)| (i.to_string(), column));
    let rows = RecordBatch::try_from_iter(columns).unwrap();
    let starts = (0..rows.num_rows()).step_by(BATCH_ROWS);
    let batches: Vec<_> = starts
        .map(|start| rows.slice(start, BATCH_ROWS.min(rows.num_rows() - start)))
        .collect();
    Chain::from_spec(values_input(dispatch.dispatcher(), batches))
}

/// The values of each row as text, in the order of the texts.
fn collect_rows(chain: Chain<RecordBatch>) -> Vec<String> {
    let batches = RecordBatchOperatorSpec::from_spec(chain.into_spec());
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

fn sort_texts(rows: impl Iterator<Item = String>) -> Vec<String> {
    let mut rows: Vec<String> = rows.collect();
    rows.sort();
    rows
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
    let key_column = |column, key_type| KeyColumn {
        column,
        key_type,
        is_nullable: true,
    };
    let key = RowKey {
        columns: vec![key_column(2, KeyType::Text), key_column(1, KeyType::Int32)],
    };
    let values = WithNulls {
        slots: (
            CountSlot {},
            SumSlot::<i64, i64>::new(0, Ghost::assume_new()),
            SumSlot::<i32, i128>::new(1, Ghost::assume_new()),
        ),
    };

    let groups = collect_rows(create_chain(&dispatch, columns).group_by(key, values));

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
fn reads_integers_of_any_width_as_the_width_of_the_key() {
    let dispatch = Dispatch::spin_up(2, 128, None);
    let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(
        (0..ROW_COUNT).map(|i| i % 300),
    ));

    let key = IntKey::<i16>::new(0);
    let values = WithoutNulls {
        slots: (SumSlot::<i32, i64>::new(0, Ghost::assume_new()),),
    };
    let groups = collect_rows(create_chain(&dispatch, vec![keys]).group_by(key, values));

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
    let groups = collect_rows(create_chain(&dispatch, columns).group_by(key, values));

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
        key_type: KeyType::Int64,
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
    let groups = create_chain(&dispatch, columns)
        .group_by(both, count)
        .group_by(IntKey::<i64>::new(0), count_and_add_up);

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
    let groups = create_chain(&dispatch, vec![keys]).group_by(IntKey::<i64>::new(0), count);

    assert!(collect_rows(groups).is_empty());
    dispatch.exit();
}
