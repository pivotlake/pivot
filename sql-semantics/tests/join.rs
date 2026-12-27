//! Joins rows with pivot's own joins, called from a chain.

use arrow_array::{
    ArrayRef, Date32Array, Decimal64Array, Decimal128Array, Int32Array, Int64Array, RecordBatch,
    StringViewArray, TimestampMicrosecondArray, UInt8Array,
};
use arrow_cast::display::array_value_to_string;
use dispatch::{Dispatch, RecordBatchOperatorSpec, values_input};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain::Chain;
use sql_semantics::pipeline::column_type::ColumnType;
use sql_semantics::pipeline::join::{JoinInput, JoinKind, PairCondition, PairFilter};
use sql_semantics::pipeline::new_column::{ColumnBuilder, NewColumn};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::verified_operator::OperatorError;
use sql_semantics::sql::compare_type::CompareType;
use std::sync::Arc;

const BATCH_ROWS: usize = 1_000;

const KINDS: [JoinKind; 8] = [
    JoinKind::Inner,
    JoinKind::ProbeOuter,
    JoinKind::BuildOuter,
    JoinKind::ProbeSemi,
    JoinKind::BuildSemi,
    JoinKind::ProbeAnti,
    JoinKind::BuildAnti,
    JoinKind::ProbeMark,
];

fn create_chain(dispatch: &Dispatch, columns: &[ArrayRef]) -> Chain<RecordBatch> {
    let columns = columns.iter().cloned().enumerate();
    let columns = columns.map(|(i, column)| (i.to_string(), column, true));
    let rows = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
    let starts = (0..rows.num_rows()).step_by(BATCH_ROWS);
    let batches = starts.map(|start| rows.slice(start, BATCH_ROWS.min(rows.num_rows() - start)));
    let batches: Vec<_> = batches.collect();
    Chain::from_spec(values_input(dispatch.dispatcher(), batches))
}

/// Joins two tables. Returns the values of each row as text, in the order of the texts.
fn join_tables(
    probe: &[ArrayRef],
    build: &[ArrayRef],
    join: impl FnOnce(Chain<RecordBatch>, Chain<RecordBatch>) -> Chain<RecordBatch>,
) -> Vec<String> {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let joined = join(
        create_chain(&dispatch, probe),
        create_chain(&dispatch, build),
    );
    let batches = RecordBatchOperatorSpec::from_spec(joined.into_spec());
    let batches = batches.collect().unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let values = batch.columns().iter();
            let values = values.map(|column| array_value_to_string(column, row).unwrap());
            rows.push(values.collect::<Vec<_>>().join(","));
        }
    }
    dispatch.exit();
    rows.sort();
    rows
}

/// The rows of a join of two tables that have `probe_count` and `build_count` rows, as the
/// numbers of the rows. `matches` says whether two rows match, or `None` if that is NULL.
fn find_expected(
    kind: JoinKind,
    probe_count: i64,
    build_count: i64,
    matches: impl Fn(i64, i64) -> Option<bool>,
) -> Vec<String> {
    let is_match = |probe, build| matches(probe, build) == Some(true);
    let probe_has_match = |&probe: &i64| (0..build_count).any(|build| is_match(probe, build));
    let build_has_match = |&build: &i64| (0..probe_count).any(|probe| is_match(probe, build));
    let list_pairs = || {
        let pairs =
            (0..probe_count).flat_map(|probe| (0..build_count).map(move |build| (probe, build)));
        let pairs = pairs.filter(|&(probe, build)| is_match(probe, build));
        pairs
            .map(|(probe, build)| format!("{probe},{build}"))
            .collect::<Vec<_>>()
    };
    let probe_rows = 0..probe_count;
    let build_rows = 0..build_count;
    let mut rows: Vec<String> = match kind {
        JoinKind::Inner => list_pairs(),
        JoinKind::ProbeOuter => {
            let others = probe_rows.filter(|probe| !probe_has_match(probe));
            let others = others.map(|probe| format!("{probe},"));
            list_pairs().into_iter().chain(others).collect()
        }
        JoinKind::BuildOuter => {
            let others = build_rows.filter(|build| !build_has_match(build));
            let others = others.map(|build| format!(",{build}"));
            list_pairs().into_iter().chain(others).collect()
        }
        JoinKind::ProbeSemi => probe_rows
            .filter(probe_has_match)
            .map(|row| row.to_string())
            .collect(),
        JoinKind::BuildSemi => build_rows
            .filter(build_has_match)
            .map(|row| row.to_string())
            .collect(),
        JoinKind::ProbeAnti => {
            let rows = probe_rows.filter(|probe| !probe_has_match(probe));
            rows.map(|row| row.to_string()).collect()
        }
        JoinKind::BuildAnti => {
            let rows = build_rows.filter(|build| !build_has_match(build));
            rows.map(|row| row.to_string()).collect()
        }
        JoinKind::ProbeMark => {
            let rows = probe_rows.map(|probe| {
                let mut results = (0..build_count).map(|build| matches(probe, build));
                let mark = if probe_has_match(&probe) {
                    "true"
                } else if results.any(|result| result.is_none()) {
                    ""
                } else {
                    "false"
                };
                format!("{probe},{mark}")
            });
            rows.collect()
        }
    };
    rows.sort();
    rows
}

/// The numbers of the rows are in column 0. A join sends those of the inputs that it can send.
fn create_inputs(kind: JoinKind, key_types: &[ColumnType]) -> (JoinInput, JoinInput) {
    let create_input = |is_sent: bool| JoinInput {
        column_types: [&[ColumnType::Int64], key_types].concat(),
        keys: (1..=key_types.len()).collect(),
        output: if is_sent { vec![0] } else { Vec::new() },
    };
    let sends_probe = !matches!(kind, JoinKind::BuildSemi | JoinKind::BuildAnti);
    let sends_build = matches!(
        kind,
        JoinKind::Inner
            | JoinKind::ProbeOuter
            | JoinKind::BuildOuter
            | JoinKind::BuildSemi
            | JoinKind::BuildAnti
    );
    (create_input(sends_probe), create_input(sends_build))
}

fn number_rows(row_count: i64) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(0..row_count))
}

/// SQL's `left = right`.
fn are_equal<T: PartialEq>(left: Option<T>, right: Option<T>) -> Option<bool> {
    Some(left? == right?)
}

#[test]
fn joins_on_a_key_with_nulls() {
    let probe_key = |row: i64| (row % 9 != 0).then_some(row % 400);
    let build_key = |row: i64| (row % 7 != 0).then_some(row % 200 * 3);
    for build_count in [0, 1, 300] {
        let keys = Int64Array::from_iter((0..3_000).map(probe_key));
        let probe: Vec<ArrayRef> = vec![number_rows(3_000), Arc::new(keys)];
        let keys = Int64Array::from_iter((0..build_count).map(build_key));
        let build: Vec<ArrayRef> = vec![number_rows(build_count), Arc::new(keys)];
        for kind in KINDS {
            let (probe_input, build_input) = create_inputs(kind, &[ColumnType::Int64]);

            let rows = join_tables(&probe, &build, |probe, build| {
                probe.join(build, kind, probe_input, build_input)
            });

            let expected = find_expected(kind, 3_000, build_count, |probe, build| {
                are_equal(probe_key(probe), build_key(build))
            });
            assert_eq!(rows, expected, "{kind:?} with {build_count} build rows");
        }
    }
}

#[test]
fn joins_on_several_keys() {
    let team = |row: i64| (row % 11 != 0).then(|| format!("a team with number {}", row % 13));
    let size = |row: i64| (row % 5 != 0).then_some((row % 17) as i32);
    let create_table = |row_count: i64| -> Vec<ArrayRef> {
        vec![
            number_rows(row_count),
            Arc::new(StringViewArray::from_iter((0..row_count).map(team))),
            Arc::new(Int32Array::from_iter((0..row_count).map(size))),
        ]
    };
    for kind in KINDS {
        if kind == JoinKind::ProbeMark {
            continue;
        }
        let (probe_input, build_input) =
            create_inputs(kind, &[ColumnType::Text, ColumnType::Int32]);

        let rows = join_tables(&create_table(2_500), &create_table(120), |probe, build| {
            probe.join(build, kind, probe_input, build_input)
        });

        let expected = find_expected(kind, 2_500, 120, |probe, build| {
            let is_same_team = are_equal(team(probe), team(build))?;
            Some(is_same_team && are_equal(size(probe), size(build))?)
        });
        assert_eq!(rows, expected, "{kind:?}");
    }
}

#[test]
fn joins_on_keys_of_each_type() {
    let values = [5, 7, 7];
    let decimals = |precision, scale| {
        let values = values.map(i128::from).to_vec();
        Decimal128Array::from(values)
            .with_precision_and_scale(precision, scale)
            .unwrap()
    };
    let small_decimals = Decimal64Array::from(values.to_vec());
    let small_decimals = small_decimals.with_precision_and_scale(9, 2).unwrap();
    let days = Date32Array::from(values.map(|value| value as i32).to_vec());
    let keys: [(ArrayRef, ColumnType); 6] = [
        (Arc::new(UInt8Array::from(vec![5, 7, 7])), ColumnType::UInt8),
        (Arc::new(days), ColumnType::Date),
        (
            Arc::new(TimestampMicrosecondArray::from(values.to_vec())),
            ColumnType::Timestamp,
        ),
        (
            Arc::new(small_decimals),
            ColumnType::Decimal64 {
                precision: 9,
                scale: 2,
            },
        ),
        (
            Arc::new(decimals(20, 3)),
            ColumnType::Decimal128 {
                precision: 20,
                scale: 3,
            },
        ),
        (Arc::new(decimals(38, 0)), ColumnType::Int128),
    ];
    for (key, key_type) in keys {
        let table = [number_rows(3), key];
        let (probe_input, build_input) = create_inputs(JoinKind::Inner, &[key_type]);

        let rows = join_tables(&table, &table, |probe, build| {
            probe.join(build, JoinKind::Inner, probe_input, build_input)
        });

        assert_eq!(rows, ["0,0", "1,1", "1,2", "2,1", "2,2"], "{key_type:?}");
    }
}

/// Accepts pairs whose first value is less than the second one. The result is NULL if one of them
/// is.
struct FirstIsLess {
    allocator: SlabAllocator,
}

impl PairFilter<RecordBatch> for FirstIsLess {
    fn evaluate(&mut self, pairs: &RecordBatch) -> Result<NewColumn, OperatorError> {
        let first = Batch::read_column::<i64>(pairs, 0);
        let second = Batch::read_column::<i64>(pairs, 1);
        let mut results = ColumnBuilder::new(&mut self.allocator, pairs.num_rows());
        for row in 0..pairs.num_rows() as u32 {
            let values = first.read(row).zip(second.read(row));
            let is_less = values.map(|(first, second)| first < second);
            results.push(&mut self.allocator, is_less)?;
        }
        Ok(results.finish())
    }
}

#[test]
fn joins_on_a_key_and_another_condition() {
    let key = |row: i64| row % 10;
    let start = |row: i64| (row % 6 != 0).then_some(row * 37 % 100);
    let create_table = |row_count: i64| -> Vec<ArrayRef> {
        vec![
            number_rows(row_count),
            Arc::new(Int64Array::from_iter_values((0..row_count).map(key))),
            Arc::new(Int64Array::from_iter((0..row_count).map(start))),
        ]
    };
    for kind in KINDS {
        if kind == JoinKind::ProbeMark {
            continue;
        }
        let (mut probe_input, mut build_input) = create_inputs(kind, &[ColumnType::Int64]);
        probe_input.column_types.push(ColumnType::Int64);
        build_input.column_types.push(ColumnType::Int64);
        let condition = PairCondition {
            create: || FirstIsLess {
                allocator: SlabAllocator::new(false),
            },
            probe_columns: vec![2],
            build_columns: vec![2],
        };

        let rows = join_tables(&create_table(2_500), &create_table(60), |probe, build| {
            probe.join_with_condition(build, kind, probe_input, build_input, condition)
        });

        let expected = find_expected(kind, 2_500, 60, |probe, build| {
            Some(key(probe) == key(build) && start(probe)? < start(build)?)
        });
        assert_eq!(rows, expected, "{kind:?}");
    }
}

#[test]
fn joins_on_keys_that_are_less_or_greater() {
    let probe_key = |row: i64| (row % 9 != 0).then_some(row % 50);
    let build_key = |row: i64| (row % 7 != 0).then_some(row * 3);
    let keys = Int64Array::from_iter((0..2_000).map(probe_key));
    let probe: Vec<ArrayRef> = vec![number_rows(2_000), Arc::new(keys)];
    let keys = Int64Array::from_iter((0..30).map(build_key));
    let build: Vec<ArrayRef> = vec![number_rows(30), Arc::new(keys)];
    let comparisons = [
        (CompareType::Less, i64::lt as fn(&i64, &i64) -> bool),
        (CompareType::LessEqual, i64::le),
        (CompareType::Greater, i64::gt),
        (CompareType::GreaterEqual, i64::ge),
    ];
    for (compare_type, compare) in comparisons {
        let (probe_input, build_input) = create_inputs(JoinKind::Inner, &[ColumnType::Int64]);

        let rows = join_tables(&probe, &build, |probe, build| {
            probe.range_join(build, probe_input, compare_type, build_input)
        });

        let expected = find_expected(JoinKind::Inner, 2_000, 30, |probe, build| {
            Some(compare(&probe_key(probe)?, &build_key(build)?))
        });
        assert_eq!(rows, expected, "{compare_type:?}");
    }
}
