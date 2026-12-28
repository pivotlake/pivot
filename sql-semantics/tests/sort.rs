//! What the proofs take for granted about pivot's own `ORDER BY`.

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Decimal64Array, Float64Array,
    Int64Array, RecordBatch, StringViewArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use dispatch::{BoundarySlot, Dispatch, OrderBy, RecordBatchOperatorSpec, values_input};
use std::cmp::Ordering;
use std::sync::Arc;

const ROW_COUNT: i64 = 60_000;
const BATCH_ROWS: usize = 10_000;

/// Runs `add_sort` on a table of `columns` and the number of each row. Returns the numbers.
fn sort_rows(
    columns: Vec<ArrayRef>,
    add_sort: impl FnOnce(RecordBatchOperatorSpec) -> RecordBatchOperatorSpec,
) -> Vec<i64> {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let row_count = columns[0].len();
    let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values(0..row_count as i64));
    let columns = columns.into_iter().chain([numbers]).enumerate();
    let columns = columns.map(|(i, column)| (i.to_string(), column, true));
    let rows = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
    let starts = (0..row_count).step_by(BATCH_ROWS);
    let batches = starts.map(|start| rows.slice(start, BATCH_ROWS.min(row_count - start)));
    let batches: Vec<_> = batches.collect();
    let chain = RecordBatchOperatorSpec::from_spec(values_input(dispatch.dispatcher(), batches));

    let sorted = add_sort(chain).collect().unwrap();

    dispatch.exit();
    let numbers = sorted.iter().flat_map(|batch| {
        let numbers = batch.columns().last().unwrap();
        numbers.as_primitive::<Int64Type>().values().to_vec()
    });
    numbers.collect()
}

/// How two values that can be NULL compare for a `column`.
fn compare<T: Ord>(column: &OrderBy, left: Option<T>, right: Option<T>) -> Ordering {
    let null_order = match column.nulls_first() {
        true => Ordering::Less,
        false => Ordering::Greater,
    };
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => null_order,
        (Some(_), None) => null_order.reverse(),
        (Some(left), Some(right)) if column.descending() => right.cmp(&left),
        (Some(left), Some(right)) => left.cmp(&right),
    }
}

#[test]
fn sorts_by_several_columns_with_nulls() {
    let team = |row: i64| (row % 7 != 0).then(|| format!("a team with number {}", row * 31 % 50));
    let size = |row: i64| (row % 11 != 0).then_some(row * 7_919 % 1_000);
    let numbers = 0..ROW_COUNT;
    for (is_descending, has_nulls_first) in
        [(false, false), (false, true), (true, false), (true, true)]
    {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringViewArray::from_iter(numbers.clone().map(team))),
            Arc::new(Int64Array::from_iter(numbers.clone().map(size))),
        ];
        let by_team = OrderBy::new(0, is_descending, has_nulls_first);
        let by_size = OrderBy::new(1, !is_descending, has_nulls_first);
        // No two rows have the same number, so there is one right order.
        let keys = vec![
            by_team.clone(),
            by_size.clone(),
            OrderBy::new(2, true, false),
        ];

        let all = sort_rows(columns.clone(), |chain| chain.order_by(keys.clone()));
        let page = sort_rows(columns, |chain| {
            chain.order_by_limit_offset(keys, 100, 8_500, None)
        });

        let mut expected: Vec<i64> = numbers.clone().collect();
        expected.sort_by(|&left, &right| {
            compare(&by_team, team(left), team(right))
                .then(compare(&by_size, size(left), size(right)))
                .then(right.cmp(&left))
        });
        assert_eq!(page, expected[8_500..8_600]);
        assert_eq!(all, expected);
    }
}

#[test]
fn sorts_values_of_each_type() {
    let values = [3, -1, 2];
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
        Arc::new(Date32Array::from(values.map(|value| value as i32).to_vec())),
        Arc::new(TimestampMicrosecondArray::from(values.to_vec())),
        Arc::new(Time64MicrosecondArray::from(vec![86_399_999_999, 0, 7])),
        Arc::new(BinaryViewArray::from(vec![
            b"\xff".as_slice(),
            b"",
            b"\xfe and more than twelve bytes",
        ])),
        Arc::new(Decimal64Array::from(values.to_vec())),
        Arc::new(Float64Array::from(vec![f64::NAN, -0.0, 0.0])),
    ];

    for column in columns {
        let by_column = vec![OrderBy::new(0, false, false)];
        let expected = match column.null_count() > 0 {
            true => [1, 0, 2],
            false => [1, 2, 0],
        };

        let all = sort_rows(vec![column.clone()], |chain| {
            chain.order_by(by_column.clone())
        });
        let slot = Arc::new(BoundarySlot::new());
        let first = sort_rows(vec![column.clone()], |chain| {
            chain.order_by_limit_offset(by_column, 2, 0, Some(slot.clone()))
        });

        assert_eq!(all, expected);
        assert_eq!(first, expected[..2]);
        if let Some(boundary) = slot.boundary() {
            let second_row = column.slice(expected[1] as usize, 1);
            assert_eq!(*boundary.into_inner(), *second_row);
        }
    }
}

#[test]
fn returns_as_many_of_the_equal_rows_as_the_limit_says() {
    let value = |row: i64| row % 3;
    let columns = || -> Vec<ArrayRef> {
        let values = (0..ROW_COUNT).map(value);
        vec![Arc::new(Int64Array::from_iter_values(values))]
    };
    let by_value = || vec![OrderBy::new(0, true, false)];

    let rows = sort_rows(columns(), |chain| {
        chain.order_by_limit_offset(by_value(), 200, ROW_COUNT as usize / 3 - 50, None)
    });

    let values: Vec<i64> = rows.iter().map(|&row| value(row)).collect();
    assert_eq!(values, [vec![2; 50], vec![1; 150]].concat());
}

#[test]
fn a_page_can_be_empty_or_end_early() {
    let columns = || -> Vec<ArrayRef> { vec![Arc::new(Int64Array::from(vec![5, 4, 3]))] };
    let sort = |row_count, skipped| {
        sort_rows(columns(), |chain| {
            chain.order_by_limit_offset(
                vec![OrderBy::new(0, false, false)],
                row_count,
                skipped,
                None,
            )
        })
    };

    let none = sort(0, 0);
    let past_the_end = sort(2, 3);
    let last = sort(usize::MAX - 2, 2);

    assert!(none.is_empty());
    assert!(past_the_end.is_empty());
    assert_eq!(last, [0]);
}

#[test]
fn sorts_no_rows() {
    let columns = || -> Vec<ArrayRef> { vec![Arc::new(Int64Array::from(Vec::<i64>::new()))] };
    let by_column = || vec![OrderBy::new(0, false, false)];

    let all = sort_rows(columns(), |chain| chain.order_by(by_column()));
    let first = sort_rows(columns(), |chain| {
        chain.order_by_limit_offset(by_column(), 1, 0, None)
    });

    assert!(all.is_empty() && first.is_empty());
}

#[test]
fn a_limit_publishes_a_value_that_enough_rows_come_up_to() {
    let size = |row: i64| (row % 11 != 0).then_some(row * 7_919 % 1_000);
    let sizes: Vec<Option<i64>> = (0..ROW_COUNT).map(size).collect();
    for (is_descending, has_nulls_first, row_count, offset) in [
        (false, false, 100, 20),
        (true, false, 1, 0),
        (true, false, 5_000, 0),
        (false, true, 6_000, 100),
        (true, true, 100, 0),
    ] {
        let column = OrderBy::new(0, is_descending, has_nulls_first);
        let slot = Arc::new(BoundarySlot::new());
        let sizes_column: ArrayRef = Arc::new(Int64Array::from(sizes.clone()));

        sort_rows(vec![sizes_column], |chain| {
            let slot = Some(slot.clone());
            chain.order_by_limit_offset(vec![column.clone()], row_count, offset, slot)
        });

        let bound = slot.boundary().map(|bound| {
            let bound = bound.into_inner();
            assert!(bound.is_valid(0));
            bound.as_primitive::<Int64Type>().value(0)
        });
        // More rows than the limit are NULL, and come first.
        assert_eq!(
            bound.is_none(),
            has_nulls_first && row_count + offset < 1_000
        );
        if let Some(bound) = bound {
            let up_to = sizes
                .iter()
                .filter(|size| compare(&column, **size, Some(bound)).is_le());
            assert!(up_to.count() >= row_count + offset);
            assert!(sizes.contains(&Some(bound)));
        }
    }
}
