//! What the proofs take for granted about the operators that dispatch adds to a chain of batches.

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Float64Array, Int64Array, RecordBatch, StringViewArray,
    Time64MicrosecondArray,
};
use arrow_cast::display::array_value_to_string;
use dispatch::memory::SlabAllocator;
use dispatch::{
    AggregationKind, AggregationSlot, Dispatch, HashOnlyIntKeyExtractor, KeyExtractor, OrderBy,
    RecordBatchOperatorSpec, RowDelivery, RowSelection, SelectionScratch, StringKeyExtractor,
    WindowFunction, WindowRowLimit, WindowSpec, values_input,
};
use planner::types::{Type, physical_arrow_type};
use sql_semantics::pipeline::shared_batches::share_batches;
use std::sync::Arc;

const ROW_COUNT: i64 = 60_000;
const BATCH_ROWS: usize = 7_000;

/// Runs what `add_operators` creates from a chain with batches of `columns`.
fn run(
    columns: Vec<ArrayRef>,
    add_operators: impl FnOnce(RecordBatchOperatorSpec) -> RecordBatchOperatorSpec,
) -> Vec<RecordBatch> {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let columns = columns.into_iter().enumerate();
    let columns = columns.map(|(i, column)| (i.to_string(), column, true));
    let rows = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
    let starts = (0..rows.num_rows()).step_by(BATCH_ROWS);
    let batches: Vec<_> = starts
        .map(|start| rows.slice(start, BATCH_ROWS.min(rows.num_rows() - start)))
        .collect();
    let chain = RecordBatchOperatorSpec::from_spec(values_input(dispatch.dispatcher(), batches));

    let sent = add_operators(chain).collect().unwrap();

    dispatch.exit();
    sent
}

fn create_numbers() -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(0..ROW_COUNT))
}

fn read_numbers(batches: &[RecordBatch], column: usize) -> Vec<Option<i64>> {
    let batches = batches.iter();
    let values = batches.flat_map(|batch| batch.column(column).as_primitive::<Int64Type>());
    values.collect()
}

fn sort<T: Ord>(mut values: Vec<T>) -> Vec<T> {
    values.sort();
    values
}

/// Selects the numbers that are a multiple of `divisor`, in the way that `selection` says.
fn select_multiples(
    batch: &RecordBatch,
    scratch: &mut SelectionScratch,
    divisor: i64,
    selection: RowSelection,
) -> RowSelection {
    let numbers = batch.column(0).as_primitive::<Int64Type>().values();
    let mut passing = (0..numbers.len()).filter(|&row| numbers[row] % divisor == 0);
    match selection {
        RowSelection::All => {}
        RowSelection::Indices => scratch.positions.extend(passing.map(|row| row as u32)),
        RowSelection::Mask => {
            scratch.mask_words.clear();
            scratch.mask_words.resize(numbers.len().div_ceil(64), 0);
            passing
                .by_ref()
                .for_each(|row| scratch.mask_words[row / 64] |= 1 << (row % 64));
        }
    }
    selection
}

#[test]
fn a_filter_sends_the_selected_rows() {
    let selections: [(fn() -> RowSelection, i64); 3] = [
        (|| RowSelection::All, 1),
        (|| RowSelection::Indices, 7),
        (|| RowSelection::Mask, 7),
    ];
    for (create_selection, divisor) in selections {
        let select = move || {
            move |batch: &RecordBatch, _: &mut SlabAllocator, scratch: &mut SelectionScratch| {
                assert!(scratch.positions.is_empty());
                Ok(select_multiples(
                    batch,
                    scratch,
                    divisor,
                    create_selection(),
                ))
            }
        };
        let descending = vec![OrderBy::new(0, true, false)];

        let kept = run(vec![create_numbers()], |chain| chain.filter(select));
        let kept_in_order = run(vec![create_numbers()], |chain| {
            let sorted = chain.order_by(descending);
            sorted.filter_with_delivery(select, RowDelivery::Immediate)
        });

        let expected = (0..ROW_COUNT).filter(|number| number % divisor == 0);
        let expected: Vec<_> = expected.map(Some).collect();
        assert_eq!(sort(read_numbers(&kept, 0)), expected);
        assert!(
            read_numbers(&kept_in_order, 0)
                .iter()
                .eq(expected.iter().rev())
        );
    }
}

#[test]
fn a_projection_keeps_the_order() {
    let double = |batch: RecordBatch| {
        let numbers = batch.column(0).as_primitive::<Int64Type>();
        let doubled = numbers.unary::<_, Int64Type>(|number| number * 2);
        Ok(RecordBatch::try_from_iter([("doubled", Arc::new(doubled) as ArrayRef)]).unwrap())
    };

    let doubled = run(vec![create_numbers()], |chain| {
        let sorted = chain.order_by(vec![OrderBy::new(0, true, false)]);
        sorted.project(|| double)
    });

    let expected = (0..ROW_COUNT).rev().map(|number| Some(number * 2));
    assert!(read_numbers(&doubled, 0).into_iter().eq(expected));
}

#[test]
fn an_unnest_sends_each_row_once_for_every_element() {
    let add_element = |batch: &RecordBatch, element: usize| {
        let elements = Int64Array::from_value(element as i64, batch.num_rows());
        Ok(vec![Arc::new(elements) as ArrayRef])
    };

    let unnested = run(vec![create_numbers()], |chain| {
        chain.unnest(3, || add_element)
    });

    let pairs = read_numbers(&unnested, 0).into_iter();
    let pairs = sort(pairs.zip(read_numbers(&unnested, 1)).collect());
    let expected = (0..ROW_COUNT).flat_map(|row| (0..3).map(move |i| (Some(row), Some(i))));
    assert!(pairs.into_iter().eq(expected));
}

#[test]
fn a_limit_takes_the_first_rows_of_an_order() {
    let ascending = || vec![OrderBy::new(0, false, false)];
    for (row_count, offset) in [(10, 0), (9_000, 6_500), (100, 59_950), (5, 70_000), (0, 3)] {
        let first = run(vec![create_numbers()], |chain| {
            chain.order_by(ascending()).limit(row_count, offset)
        });
        let any = run(vec![create_numbers()], |chain| {
            chain.limit(row_count, offset)
        });
        let sorted = run(vec![create_numbers()], |chain| {
            chain.order_by_limit(ascending(), row_count.max(1))
        });

        let end = ROW_COUNT.min((offset + row_count) as i64);
        let expected: Vec<_> = (offset as i64..end).map(Some).collect();
        assert_eq!(read_numbers(&first, 0), expected);
        let mut any = sort(read_numbers(&any, 0));
        assert_eq!(any.len(), expected.len());
        any.dedup();
        assert_eq!(any.len(), expected.len());
        let expected = (0..row_count.max(1) as i64).map(Some);
        assert!(read_numbers(&sorted, 0).into_iter().eq(expected));
    }
}

#[test]
fn an_aggregation_sends_one_row() {
    let numbers = (0..ROW_COUNT).map(|row| (row % 3 != 0).then_some(row - 100));
    let texts = (0..ROW_COUNT).map(|row| (row % 5 != 0).then(|| format!("text {}", row % 77)));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter(numbers.clone())),
        Arc::new(StringViewArray::from_iter(texts)),
    ];
    let slots = || {
        let (int64, utf8) = (
            physical_arrow_type(&Type::Int64),
            physical_arrow_type(&Type::Utf8),
        );
        vec![
            AggregationSlot::new(AggregationKind::CountStar, 0, int64.clone()),
            AggregationSlot::new(AggregationKind::Count, 0, int64.clone()),
            AggregationSlot::new(AggregationKind::Sum, 0, int64.clone()),
            AggregationSlot::new(AggregationKind::Min, 0, int64.clone()),
            AggregationSlot::new(AggregationKind::Max, 0, int64),
            AggregationSlot::new(AggregationKind::Max, 1, utf8),
        ]
    };
    let no_rows = columns.iter().map(|column| column.slice(0, 0)).collect();

    let narrow = run(columns.clone(), |chain| chain.aggregate::<i64>(slots()));
    let wide = run(columns, |chain| chain.aggregate::<i128>(slots()));
    let of_nothing = run(no_rows, |chain| chain.aggregate::<i64>(slots()));

    let numbers: Vec<i64> = numbers.flatten().collect();
    let expected = [
        Some(ROW_COUNT),
        Some(numbers.len() as i64),
        Some(numbers.iter().sum()),
        numbers.iter().min().copied(),
        numbers.iter().max().copied(),
    ];
    for results in [narrow, wide] {
        let results: Vec<_> = results
            .iter()
            .filter(|batch| batch.num_rows() > 0)
            .collect();
        assert!(results.len() == 1 && results[0].num_rows() == 1);
        for (column, expected) in expected.iter().enumerate() {
            assert_eq!(read_numbers(&[results[0].clone()], column), [*expected]);
        }
        assert_eq!(results[0].column(5).as_string_view().value(0), "text 9");
    }
    assert_eq!(
        of_nothing.iter().map(RecordBatch::num_rows).sum::<usize>(),
        1
    );
    assert_eq!(read_numbers(&of_nothing, 0), [Some(0)]);
    assert_eq!(read_numbers(&of_nothing, 1), [Some(0)]);
    assert!((2..6).all(|column| of_nothing[0].column(column).is_null(0)));
}

/// Players with a team and a score. Some of each are NULL, and several players of a team have the
/// same score.
fn create_scores() -> Vec<ArrayRef> {
    let teams = (0..ROW_COUNT).map(|player| (player % 11 != 0).then_some(player % 50));
    let scores = (0..ROW_COUNT).map(|player| (player % 13 != 0).then_some(player * player % 401));
    vec![
        Arc::new(Int64Array::from_iter(teams)),
        Arc::new(Int64Array::from_iter(scores)),
        create_numbers(),
    ]
}

/// The players of each team, by their score. A player is (score, number). NULL is the largest
/// score.
fn list_teams() -> Vec<Vec<(Option<i64>, i64)>> {
    let columns = create_scores();
    let read = |column: usize| columns[column].as_primitive::<Int64Type>();
    let mut teams: Vec<Vec<_>> = vec![Vec::new(); 51];
    for player in 0..ROW_COUNT as usize {
        let score = read(1).iter().nth(player).unwrap();
        let team = read(0).is_valid(player).then(|| read(0).value(player));
        teams[team.unwrap_or(50) as usize].push((score, player as i64));
    }
    for team in &mut teams {
        team.sort_by_key(|&(score, player)| (score.is_none(), score, player));
    }
    teams
}

/// Runs the window over the scores, and returns its rows by the number of the player.
fn run_window(spec: WindowSpec) -> Vec<(i64, Vec<String>)> {
    let column_count = spec.functions.len();
    let results = run(create_scores(), |chain| chain.window(spec));
    let mut rows = Vec::new();
    for batch in &results {
        let players = batch.column(2).as_primitive::<Int64Type>().values();
        rows.extend(players.iter().enumerate().map(|(row, &player)| {
            let values = batch.columns()[3..].iter();
            let values = values.map(|column| array_value_to_string(column, row).unwrap());
            (player, values.collect())
        }));
        assert_eq!(batch.num_columns(), 3 + column_count);
    }
    sort(rows)
}

fn write<T: ToString>(value: Option<T>) -> String {
    value.map(|value| value.to_string()).unwrap_or_default()
}

/// The sum of the scores of `players`.
fn sum_scores(players: &[(Option<i64>, i64)]) -> Option<i64> {
    let scores = players.iter().filter_map(|player| player.0);
    scores.reduce(|left, right| left + right)
}

#[test]
fn a_window_adds_a_result_to_each_row() {
    let (row_number, sum) = (
        WindowFunction::RowNumber,
        WindowFunction::RunningSum {
            column: 1,
            through_tie_group: false,
        },
    );
    let lag = WindowFunction::Lag {
        column: 1,
        offset: 2,
    };
    let lead = WindowFunction::Lead {
        column: 2,
        offset: 1,
    };
    let create_spec = |functions, row_limit| WindowSpec {
        partition_by: vec![0],
        order_by: vec![OrderBy::new(1, false, false), OrderBy::new(2, false, false)],
        functions,
        row_limit,
    };

    let all = run_window(create_spec(vec![row_number, lag, sum, lead], None));
    let first = run_window(create_spec(
        vec![lag, sum, row_number],
        Some(WindowRowLimit {
            function_index: 2,
            limit: 90,
        }),
    ));

    let (mut expected, mut expected_first) = (Vec::new(), Vec::new());
    for team in list_teams() {
        for (i, &(_, player)) in team.iter().enumerate() {
            let number = (i + 1).to_string();
            let lag = write(i.checked_sub(2).and_then(|i| team[i].0));
            let lead = write(team.get(i + 1).map(|next| next.1));
            let sum = write(sum_scores(&team[..=i]));
            if i < 90 {
                expected_first.push((player, vec![lag.clone(), sum.clone(), number.clone()]));
            }
            expected.push((player, vec![number, lag, sum, lead]));
        }
    }
    assert!(all == sort(expected));
    assert!(first == sort(expected_first));
}

#[test]
fn a_window_gives_equal_rows_the_same_rank() {
    let ranks = [WindowFunction::Rank, WindowFunction::DenseRank];
    let sum = WindowFunction::RunningSum {
        column: 1,
        through_tie_group: true,
    };
    let create_spec = |functions, row_limit| WindowSpec {
        partition_by: vec![0],
        order_by: vec![OrderBy::new(1, false, false)],
        functions,
        row_limit,
    };

    let percent_rank = WindowFunction::PercentRank;
    let all = run_window(create_spec(
        vec![ranks[0], ranks[1], sum, percent_rank],
        None,
    ));
    let first = run_window(create_spec(
        vec![ranks[0], ranks[1], sum],
        Some(WindowRowLimit {
            function_index: 1,
            limit: 7,
        }),
    ));

    let (mut expected, mut expected_first) = (Vec::new(), Vec::new());
    for team in list_teams() {
        let mut dense_rank = 0;
        for tied in team.chunk_by(|left, right| left.0 == right.0) {
            let first = team
                .iter()
                .position(|player| player.0 == tied[0].0)
                .unwrap();
            dense_rank += 1;
            let sum = write(sum_scores(&team[..first + tied.len()]));
            let percent_rank = first as f64 / (team.len() - 1) as f64;
            let values = vec![(first + 1).to_string(), dense_rank.to_string(), sum];
            for &(_, player) in tied {
                if dense_rank <= 7 {
                    expected_first.push((player, values.clone()));
                }
                let percent_rank = Float64Array::from(vec![percent_rank]);
                let percent_rank = array_value_to_string(&percent_rank, 0).unwrap();
                expected.push((player, [values.clone(), vec![percent_rank]].concat()));
            }
        }
    }
    assert!(all == sort(expected));
    assert!(expected_first.len() < ROW_COUNT as usize / 2);
    assert!(first == sort(expected_first));
}

#[test]
fn a_window_has_partitions_of_times_in_the_order_of_bytes() {
    let times = Time64MicrosecondArray::from_iter_values((0..ROW_COUNT).map(|row| row % 100));
    let bytes = (0..ROW_COUNT).map(|row| (ROW_COUNT - row).to_be_bytes());
    let columns: Vec<ArrayRef> = vec![
        Arc::new(times),
        Arc::new(BinaryViewArray::from_iter_values(bytes)),
        create_numbers(),
    ];
    let spec = WindowSpec {
        partition_by: vec![0],
        order_by: vec![OrderBy::new(1, false, false)],
        functions: vec![WindowFunction::RowNumber],
        row_limit: None,
    };

    let results = run(columns, |chain| chain.window(spec));

    let rows = read_numbers(&results, 2)
        .into_iter()
        .zip(read_numbers(&results, 3));
    let rows = rows.map(|(row, place)| (row.unwrap(), place.unwrap()));
    let expected = (0..ROW_COUNT).map(|row| (row, (ROW_COUNT - 1 - row) / 100 + 1));
    assert!(sort(rows.collect()).into_iter().eq(expected));
}

#[test]
fn every_reader_gets_all_shared_batches() {
    let count = || {
        let returned = physical_arrow_type(&Type::Int64);
        vec![AggregationSlot::new(AggregationKind::Sum, 0, returned)]
    };

    let results = run(vec![create_numbers()], |chain| {
        let (mut readers, shared) = share_batches(chain, 3);
        let sum = readers.pop().unwrap().aggregate::<i64>(count());
        let all = readers
            .pop()
            .unwrap()
            .union_all(vec![readers.pop().unwrap(), sum], vec![true]);
        shared.run_with(all)
    });

    let numbers = sort(read_numbers(&results, 0));
    let expected = (0..ROW_COUNT).flat_map(|number| [Some(number); 2]);
    let expected = expected.chain([Some((0..ROW_COUNT).sum())]);
    assert!(numbers.into_iter().eq(expected));
}

#[test]
fn counts_of_different_keys_add_up() {
    fn count<Key: KeyExtractor<Config: Default>>(keys: ArrayRef) -> Vec<Option<i64>> {
        let counts = run(vec![keys], |chain| {
            chain.group_by_distinct_count::<Key>(vec![0])
        });
        read_numbers(&counts, 0)
    }
    let numbers = Arc::new(Int64Array::from_iter_values(
        (0..ROW_COUNT).map(|row| row * row % 9_001),
    ));
    let texts = numbers
        .values()
        .iter()
        .map(|number| format!("key {number}"));
    let texts = Arc::new(StringViewArray::from_iter_values(texts));

    let of_numbers = count::<HashOnlyIntKeyExtractor<Int64Type>>(numbers.clone());
    let of_texts = count::<StringKeyExtractor>(texts);
    let of_nothing = count::<HashOnlyIntKeyExtractor<Int64Type>>(Arc::new(numbers.slice(0, 0)));

    let mut expected = numbers.values().to_vec();
    expected.sort();
    expected.dedup();
    for counts in [of_numbers, of_texts] {
        assert!(counts.iter().all(|count| count.unwrap() > 0));
        let total: i64 = counts.into_iter().flatten().sum();
        assert_eq!(total, expected.len() as i64);
    }
    assert!(of_nothing.is_empty());
}
