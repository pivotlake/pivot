//! Sorts rows with pivot's own `ORDER BY`, called from a chain.

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal64Array, Float64Array, Int64Array,
    RecordBatch, StringViewArray, TimestampMicrosecondArray,
};
use dispatch::{Dispatch, RecordBatchOperatorSpec, values_input};
use sql_semantics::pipeline::chain::BoxedChain;
use sql_semantics::pipeline::sort::{self, SortColumn};
use std::cmp::Ordering;
use std::sync::Arc;

const ROW_COUNT: i64 = 60_000;
const BATCH_ROWS: usize = 10_000;

/// Runs `add_sort` on a table of `columns` and the number of each row. Returns the numbers.
fn sort_rows(
    columns: Vec<ArrayRef>,
    add_sort: impl FnOnce(BoxedChain<RecordBatch>) -> BoxedChain<RecordBatch>,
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
    let chain = values_input(dispatch.dispatcher(), batches).boxed();

    let sorted = RecordBatchOperatorSpec::from_spec(add_sort(chain));
    let sorted = sorted.keep_order().collect().unwrap();

    dispatch.exit();
    let numbers = sorted.iter().flat_map(|batch| {
        let numbers = batch.columns().last().unwrap();
        numbers.as_primitive::<Int64Type>().values().to_vec()
    });
    numbers.collect()
}

fn sort_column(column: usize, is_descending: bool, has_nulls_first: bool) -> SortColumn {
    SortColumn {
        column,
        is_descending,
        has_nulls_first,
    }
}

/// How two values that can be NULL compare for a `column`.
fn compare<T: Ord>(column: SortColumn, left: Option<T>, right: Option<T>) -> Ordering {
    let null_order = match column.has_nulls_first {
        true => Ordering::Less,
        false => Ordering::Greater,
    };
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => null_order,
        (Some(_), None) => null_order.reverse(),
        (Some(left), Some(right)) if column.is_descending => right.cmp(&left),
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
        let by_team = sort_column(0, is_descending, has_nulls_first);
        let by_size = sort_column(1, !is_descending, has_nulls_first);
        // No two rows have the same number, so there is one right order.
        let keys = vec![by_team, by_size, sort_column(2, true, false)];

        let all = sort_rows(columns.clone(), |chain| {
            sort::sort_rows(chain, keys.clone())
        });
        let page = sort_rows(columns, |chain| {
            sort::sort_with_limit(chain, keys, 100, 8_500)
        });

        let mut expected: Vec<i64> = numbers.clone().collect();
        expected.sort_by(|&left, &right| {
            compare(by_team, team(left), team(right))
                .then(compare(by_size, size(left), size(right)))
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
        Arc::new(Decimal64Array::from(values.to_vec())),
        Arc::new(Float64Array::from(vec![f64::NAN, -0.0, 0.0])),
    ];

    for column in columns {
        let by_column = vec![sort_column(0, false, false)];
        let expected = match column.null_count() > 0 {
            true => [1, 0, 2],
            false => [1, 2, 0],
        };

        let all = sort_rows(vec![column.clone()], |chain| {
            sort::sort_rows(chain, by_column.clone())
        });
        let first = sort_rows(vec![column], |chain| {
            sort::sort_with_limit(chain, by_column, 2, 0)
        });

        assert_eq!(all, expected);
        assert_eq!(first, expected[..2]);
    }
}

#[test]
fn returns_as_many_of_the_equal_rows_as_the_limit_says() {
    let value = |row: i64| row % 3;
    let columns = || -> Vec<ArrayRef> {
        let values = (0..ROW_COUNT).map(value);
        vec![Arc::new(Int64Array::from_iter_values(values))]
    };
    let by_value = || vec![sort_column(0, true, false)];

    let rows = sort_rows(columns(), |chain| {
        sort::sort_with_limit(chain, by_value(), 200, ROW_COUNT as usize / 3 - 50)
    });

    let values: Vec<i64> = rows.iter().map(|&row| value(row)).collect();
    assert_eq!(values, [vec![2; 50], vec![1; 150]].concat());
}

#[test]
fn a_page_can_be_empty_or_end_early() {
    let columns = || -> Vec<ArrayRef> { vec![Arc::new(Int64Array::from(vec![5, 4, 3]))] };
    let sort = |row_count, skipped| {
        sort_rows(columns(), |chain| {
            sort::sort_with_limit(
                chain,
                vec![sort_column(0, false, false)],
                row_count,
                skipped,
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
    let by_column = || vec![sort_column(0, false, false)];

    let all = sort_rows(columns(), |chain| sort::sort_rows(chain, by_column()));
    let first = sort_rows(columns(), |chain| {
        sort::sort_with_limit(chain, by_column(), 1, 0)
    });

    assert!(all.is_empty() && first.is_empty());
}
