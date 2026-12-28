//! Scans a Parquet file with predicates, which let the scan leave out rows that fail them.

mod common;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int16Array, Int32Array,
    Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt64Array,
};
use common::{ROWS_PER_ROW_GROUP, create_rows, sort_rows, write_table};
use dispatch::{Dispatch, Projection, copy_out};
use parquet_engine::{
    ParquetTable, PushedPredicate, ScanOrder, equality_predicates,
    table_input_with_filter_and_eq_predicates,
};
use sql_semantics::pipeline::column_value::{
    ColumnValue, Days, Decimal, Microseconds, Nanoseconds,
};
use sql_semantics::scan::predicate::create_predicate;
use sql_semantics::sql::compare_type::CompareType;
use std::ops::Range;
use std::sync::Arc;

/// Writes `rows` to a file and scans it, with the predicates that `create_predicates` makes for
/// the table.
fn scan(
    rows: &RecordBatch,
    projection: Projection,
    scan_order: Option<ScanOrder>,
    create_predicates: impl Fn(&ParquetTable) -> Vec<Option<PushedPredicate>>,
) -> Vec<RecordBatch> {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directory, table) = write_table(&dispatch, rows);
    let predicates: Option<Vec<_>> = create_predicates(&table).into_iter().collect();
    let predicates = predicates.expect("the columns have the values");
    let batches = table_input_with_filter_and_eq_predicates(
        dispatch.dispatcher(),
        &Arc::new(table.prune_row_groups(&predicates)),
        projection,
        false,
        None,
        scan_order,
        Arc::new(equality_predicates(&predicates)),
    );
    let batches = batches.into_spec();
    let batches = batches.map_each(|batch| copy_out(&batch)).collect();
    dispatch.exit();
    batches.unwrap()
}

/// The numbers in the first column that a scan with the predicates returns.
fn scan_numbers(
    rows: &RecordBatch,
    create_predicates: impl Fn(&ParquetTable) -> Vec<Option<PushedPredicate>>,
) -> Vec<i64> {
    let batches = scan(rows, Projection::columns(vec![0]), None, create_predicates);
    if batches.is_empty() {
        return Vec::new();
    }
    let numbers = sort_rows(&batches);
    let numbers = numbers.column(0).as_primitive::<Int64Type>();
    numbers.values().to_vec()
}

#[test]
fn returns_all_rows_without_predicates() {
    let rows = create_rows(500_000);

    let scanned = scan(&rows, Projection::columns(vec![0, 2]), None, |_| Vec::new());

    assert_eq!(sort_rows(&scanned), rows.project(&[0, 2]).unwrap());
}

#[test]
fn returns_a_row_for_each_even_without_columns() {
    let rows = create_rows(500_000);

    let scanned = scan(&rows, Projection::columns(vec![]), None, |_| Vec::new());

    let row_count: usize = scanned.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(row_count, 500_000);
    assert!(scanned.iter().all(|batch| batch.num_columns() == 0));
}

#[test]
fn returns_all_rows_in_any_order_of_the_row_groups() {
    let rows = create_rows(500_000);

    for descending in [false, true] {
        let scan_order = ScanOrder {
            column_idx: 1,
            descending,
        };
        let scanned = scan(&rows, Projection::all(3), Some(scan_order), |_| Vec::new());

        assert_eq!(sort_rows(&scanned), rows);
    }
}

#[test]
fn leaves_out_row_groups_without_the_value() {
    let rows = create_rows(500_000);

    let numbers = scan_numbers(&rows, |table| {
        vec![create_predicate(table, 1, CompareType::Equal, 4_321_i64)]
    });

    assert_eq!(numbers, Vec::from_iter(400_000..500_000));
}

#[test]
fn several_predicates_leave_out_more() {
    let rows = create_rows(3 * ROWS_PER_ROW_GROUP);

    let numbers = scan_numbers(&rows, |table| {
        vec![
            create_predicate(table, 0, CompareType::GreaterEqual, 200_000_i64),
            create_predicate(table, 0, CompareType::Less, 400_000_i64),
        ]
    });

    assert_eq!(numbers, Vec::from_iter(200_000..400_000));
}

#[test]
fn returns_nothing_if_no_row_group_can_pass() {
    let rows = create_rows(500_000);

    let numbers = scan_numbers(&rows, |table| {
        vec![create_predicate(table, 0, CompareType::Less, 0_i64)]
    });

    assert!(numbers.is_empty());
}

/// Every hundred rows have the same number, and so the same value in `create_column`.
fn create_values(create_column: fn(Vec<i64>) -> ArrayRef) -> RecordBatch {
    let rows = 0..2 * ROWS_PER_ROW_GROUP as i64;
    let numbers = rows.clone().map(|row| row / 100).collect();
    let rows = Arc::new(Int64Array::from_iter_values(rows)) as ArrayRef;
    RecordBatch::try_from_iter([("row", rows), ("value", create_column(numbers))]).unwrap()
}

/// Checks that the rows `equal` arrive when their value is looked for, and that the first row
/// group is left out.
fn check_equal<T: ColumnValue<'static> + Copy>(
    create_column: fn(Vec<i64>) -> ArrayRef,
    value: T,
    equal: Range<i64>,
) {
    let rows = create_values(create_column);

    let numbers = scan_numbers(&rows, |table| {
        vec![create_predicate(table, 1, CompareType::Equal, value)]
    });

    let data_type = rows.column(1).data_type();
    assert!(numbers[0] >= ROWS_PER_ROW_GROUP as i64, "{data_type}");
    assert!(equal.clone().all(|row| numbers.binary_search(&row).is_ok()));
}

fn create_narrow_integers(values: Vec<i64>) -> ArrayRef {
    let values = values.into_iter().map(|value| value as i16);
    Arc::new(Int16Array::from_iter_values(values))
}

fn create_times(values: Vec<i64>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(values))
}

fn create_booleans(values: Vec<i64>) -> ArrayRef {
    let values = values.into_iter().map(|value| Some(value > 2_500));
    Arc::new(BooleanArray::from_iter(values))
}

#[test]
fn compares_integers_of_any_width() {
    let equal = 300_000..300_100;

    check_equal(create_narrow_integers, 3_000_i64, equal.clone());
    check_equal(
        |values| {
            let values = values.into_iter().map(|value| value as i32);
            Arc::new(Int32Array::from_iter_values(values))
        },
        3_000_i64,
        equal.clone(),
    );
    check_equal(
        |values| {
            let values = values.into_iter().map(|value| value as u64);
            Arc::new(UInt64Array::from_iter_values(values))
        },
        3_000_i64,
        equal,
    );
}

#[test]
fn compares_values_of_other_types() {
    let equal = 300_000..300_100;
    let text: &[u8] = b"a longer text 03000";
    let decimal = Decimal {
        digits: 3_000,
        scale: 2,
    };

    check_equal(
        |values| {
            let texts = values
                .iter()
                .map(|value| format!("a longer text {value:05}"));
            Arc::new(StringViewArray::from_iter_values(texts))
        },
        text,
        equal.clone(),
    );
    check_equal(
        |values| {
            let halves = values.into_iter().map(|value| value as f64 / 2.0);
            Arc::new(Float64Array::from_iter_values(halves))
        },
        1500.0,
        equal.clone(),
    );
    check_equal(
        |values| {
            let days = values.into_iter().map(|value| value as i32);
            Arc::new(Date32Array::from_iter_values(days))
        },
        Days(3_000),
        equal.clone(),
    );
    check_equal(create_times, Microseconds(3_000), equal.clone());
    check_equal(create_times, Nanoseconds(3_000_000), equal.clone());
    check_equal(
        |values| {
            let digits = Decimal128Array::from_iter_values(values.into_iter().map(i128::from));
            Arc::new(digits.with_precision_and_scale(10, 2).unwrap())
        },
        decimal,
        equal,
    );
}

#[test]
fn a_comparison_with_a_boolean_leaves_out_no_row_that_passes() {
    let rows = create_values(create_booleans);

    let numbers = scan_numbers(&rows, |table| {
        vec![create_predicate(table, 1, CompareType::Equal, true)]
    });

    assert!((250_100..400_000).all(|row| numbers.binary_search(&row).is_ok()));
}

#[test]
fn there_is_no_predicate_for_a_value_that_the_column_cannot_hold() {
    let dispatch = Dispatch::spin_up(1, 64, None);
    let (_times, times) = write_table(&dispatch, &create_values(create_times));
    let (_integers, integers) = write_table(&dispatch, &create_values(create_narrow_integers));
    let (_texts, texts) = write_table(&dispatch, &create_rows(100));
    let not_utf8: &[u8] = &[0xff];

    let predicates = [
        create_predicate(&times, 1, CompareType::Less, Nanoseconds(2_000_500)),
        create_predicate(&integers, 1, CompareType::Less, 100_000_i64),
        create_predicate(&texts, 2, CompareType::Greater, not_utf8),
    ];
    dispatch.exit();

    assert!(predicates.iter().all(Option::is_none));
}
