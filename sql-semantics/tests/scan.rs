//! Scans a Parquet file with conditions, which let the scan leave out rows that fail them.

mod common;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int16Array,
    Int32Array, Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt64Array,
};
use common::{ROWS_PER_ROW_GROUP, create_rows, sort_rows, write_table};
use dispatch::{Dispatch, copy_out};
use sql_semantics::pipeline::column_value::{Days, Decimal, Microseconds, Nanoseconds};
use sql_semantics::scan::parquet_scan::ParquetScan;
use sql_semantics::scan::scan_condition::ScanCondition;
use sql_semantics::scan::scan_operators::Table;
use sql_semantics::sql::compare_type::CompareType;
use std::ops::Range;
use std::sync::Arc;

/// Writes `rows` to a file and scans `columns` of it.
fn scan(rows: &RecordBatch, columns: Vec<usize>, conditions: Vec<ScanCondition>) -> RecordBatch {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directory, table) = write_table(&dispatch, rows);
    let scan = ParquetScan::new(dispatch.dispatcher(), table).unwrap();
    let batches = scan.scan(columns.clone(), conditions).into_spec();
    let mut batches = batches
        .map_each(|batch| copy_out(&batch))
        .collect()
        .unwrap();
    if batches.is_empty() {
        batches.push(rows.project(&columns).unwrap().slice(0, 0));
    }
    dispatch.exit();
    sort_rows(&batches)
}

/// The numbers in the first column.
fn read_numbers(rows: &RecordBatch) -> Vec<i64> {
    rows.column(0).as_primitive::<Int64Type>().values().to_vec()
}

#[test]
fn returns_all_rows_without_conditions() {
    let rows = create_rows(500_000);

    let scanned = scan(&rows, vec![0, 2], Vec::new());

    assert_eq!(scanned, rows.project(&[0, 2]).unwrap());
}

#[test]
fn leaves_out_row_groups_without_the_value() {
    let rows = create_rows(500_000);
    let is_hundreds = ScanCondition::new(1, CompareType::Equal, 4_321_i64);

    let numbers = read_numbers(&scan(&rows, vec![0, 1], vec![is_hundreds]));

    assert_eq!(numbers, Vec::from_iter(400_000..500_000));
}

#[test]
fn a_condition_counts_the_columns_that_are_read() {
    let rows = create_rows(500_000);
    let is_early = ScanCondition::new(1, CompareType::Less, 1_000_i64);

    let scanned = scan(&rows, vec![2, 0], vec![is_early]);

    assert_eq!(scanned.num_rows(), ROWS_PER_ROW_GROUP);
}

#[test]
fn several_conditions_leave_out_more() {
    let rows = create_rows(3 * ROWS_PER_ROW_GROUP);
    let is_after = ScanCondition::new(0, CompareType::GreaterEqual, 200_000_i64);
    let is_before = ScanCondition::new(0, CompareType::Less, 400_000_i64);

    let numbers = read_numbers(&scan(&rows, vec![0], vec![is_after, is_before]));

    assert_eq!(numbers, Vec::from_iter(200_000..400_000));
}

#[test]
fn returns_nothing_if_no_row_group_can_pass() {
    let rows = create_rows(500_000);
    let is_negative = ScanCondition::new(0, CompareType::Less, 0_i64);

    let scanned = scan(&rows, vec![0], vec![is_negative]);

    assert_eq!(scanned.num_rows(), 0);
}

/// Every hundred rows have the same number, and so the same value in `create_column`.
fn create_values(create_column: fn(Vec<i64>) -> ArrayRef) -> RecordBatch {
    let rows = 0..2 * ROWS_PER_ROW_GROUP as i64;
    let numbers = rows.clone().map(|row| row / 100).collect();
    let rows = Arc::new(Int64Array::from_iter_values(rows)) as ArrayRef;
    RecordBatch::try_from_iter([("row", rows), ("value", create_column(numbers))]).unwrap()
}

/// Checks that the rows `equal` arrive, and that the first row group is left out.
fn check_equal(rows: &RecordBatch, condition: ScanCondition, equal: Range<i64>) {
    let numbers = read_numbers(&scan(rows, vec![0, 1], vec![condition]));

    let data_type = rows.column(1).data_type();
    assert!(numbers[0] >= ROWS_PER_ROW_GROUP as i64, "{data_type}");
    assert!(equal.clone().all(|row| numbers.binary_search(&row).is_ok()));
}

#[test]
fn compares_integers_of_any_width() {
    let is_3000 = || ScanCondition::new(1, CompareType::Equal, 3_000_i64);
    let narrow = create_values(|values| {
        Arc::new(Int16Array::from_iter_values(
            values.iter().map(|value| *value as i16),
        ))
    });
    let medium = create_values(|values| {
        Arc::new(Int32Array::from_iter_values(
            values.iter().map(|value| *value as i32),
        ))
    });
    let unsigned = create_values(|values| {
        Arc::new(UInt64Array::from_iter_values(
            values.iter().map(|value| *value as u64),
        ))
    });

    for rows in [narrow, medium, unsigned] {
        check_equal(&rows, is_3000(), 300_000..300_100);
    }
}

#[test]
fn compares_values_of_other_types() {
    let texts = create_values(|values| {
        Arc::new(StringViewArray::from_iter_values(
            values
                .iter()
                .map(|value| format!("a longer text {value:05}")),
        ))
    });
    let floats = create_values(|values| {
        Arc::new(Float64Array::from_iter_values(
            values.iter().map(|value| *value as f64 / 2.0),
        ))
    });
    let days = create_values(|values| {
        Arc::new(Date32Array::from_iter_values(
            values.iter().map(|value| *value as i32),
        ))
    });
    let times = create_values(|values| Arc::new(TimestampMicrosecondArray::from(values)));
    let decimals = create_values(|values| {
        let digits = Decimal128Array::from_iter_values(values.into_iter().map(i128::from));
        Arc::new(digits.with_precision_and_scale(10, 2).unwrap())
    });
    let text: &[u8] = b"a longer text 03000";
    let decimal = Decimal {
        digits: 3_000,
        scale: 2,
    };
    let equal = CompareType::Equal;

    check_equal(&texts, ScanCondition::new(1, equal, text), 300_000..300_100);
    check_equal(
        &floats,
        ScanCondition::new(1, equal, 1500.0),
        300_000..300_100,
    );
    check_equal(
        &days,
        ScanCondition::new(1, equal, Days(3_000)),
        300_000..300_100,
    );
    let time = Microseconds(3_000);
    check_equal(&times, ScanCondition::new(1, equal, time), 300_000..300_100);
    let time = Nanoseconds(3_000_000);
    check_equal(&times, ScanCondition::new(1, equal, time), 300_000..300_100);
    check_equal(
        &decimals,
        ScanCondition::new(1, equal, decimal),
        300_000..300_100,
    );
}

#[test]
fn a_value_that_the_column_cannot_hold_leaves_out_nothing() {
    let times = create_values(|values| Arc::new(TimestampMicrosecondArray::from(values)));
    let booleans = create_values(|values| {
        Arc::new(BooleanArray::from_iter(
            values.iter().map(|value| Some(*value > 2_500)),
        ))
    });
    let integers = create_values(|values| {
        Arc::new(Int16Array::from_iter_values(
            values.iter().map(|value| *value as i16),
        ))
    });
    // 2000.5 microseconds, which is after the 2000 that the second row group begins with.
    let is_before = ScanCondition::new(1, CompareType::Less, Nanoseconds(2_000_500));
    let is_below = ScanCondition::new(1, CompareType::Less, 100_000_i64);
    let is_true = ScanCondition::new(1, CompareType::Equal, true);
    let not_utf8: &[u8] = &[0xff];
    let is_not_utf8 = ScanCondition::new(2, CompareType::Greater, not_utf8);

    assert_eq!(
        scan(&times, vec![0, 1], vec![is_before]).num_rows(),
        400_000
    );
    assert_eq!(
        scan(&integers, vec![0, 1], vec![is_below]).num_rows(),
        400_000
    );
    let numbers = read_numbers(&scan(&booleans, vec![0, 1], vec![is_true]));
    assert!((250_100..400_000).all(|row| numbers.binary_search(&row).is_ok()));
    let texts = create_rows(400_000);
    assert_eq!(
        scan(&texts, vec![0, 1, 2], vec![is_not_utf8]).num_rows(),
        400_000
    );
}
