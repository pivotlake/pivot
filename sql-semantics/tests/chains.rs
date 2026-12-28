//! What the proofs take for granted about chains that do not start with a scan, and about running
//! several chains as one.

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use dispatch::{ChannelInputFull, Dispatch, MapFactory, RecordBatchOperatorSpec, values_input};
use sql_semantics::examples::number_sources::{collect_positive_numbers, make_integers};
use std::sync::Arc;
use std::thread;

const ROW_COUNT: i64 = 60_000;
const BATCH_ROWS: i64 = 1_000;

/// Runs what `create_chain` returns.
fn run(create_chain: impl FnOnce(&Dispatch) -> RecordBatchOperatorSpec) -> Vec<RecordBatch> {
    let dispatch = Dispatch::spin_up(4, 512, None);

    let sent = create_chain(&dispatch).collect().unwrap();

    dispatch.exit();
    sent
}

/// A chain with the integers from 0 on that are less than `ROW_COUNT`, in batches that have the
/// column `create_column` returns for some integers.
fn send_numbers(
    dispatch: &Dispatch,
    create_column: impl Fn(Vec<i64>) -> ArrayRef,
) -> RecordBatchOperatorSpec {
    let starts = (0..ROW_COUNT).step_by(BATCH_ROWS as usize);
    let batches = starts.map(|start| {
        let column = create_column((start..start + BATCH_ROWS).collect());
        RecordBatch::try_from_iter([("number", column)]).unwrap()
    });
    let batches: Vec<_> = batches.collect();
    RecordBatchOperatorSpec::from_spec(values_input(dispatch.dispatcher(), batches))
}

fn create_integers(numbers: Vec<i64>) -> ArrayRef {
    Arc::new(Int64Array::from(numbers))
}

fn create_texts(numbers: Vec<i64>) -> ArrayRef {
    let texts = numbers.iter().map(|number| number.to_string());
    Arc::new(StringViewArray::from_iter_values(texts))
}

fn read_numbers(batches: &[RecordBatch]) -> Vec<Option<i64>> {
    let batches = batches.iter();
    let values = batches.flat_map(|batch| batch.column(0).as_primitive::<Int64Type>());
    values.collect()
}

#[test]
fn workers_make_all_integers_together() {
    for (start, end) in [(-50_000, 70_001), (5, 5), (7, 9), (i64::MAX - 3, i64::MAX)] {
        let sent = run(|dispatch| make_integers(dispatch.dispatcher(), start, end));

        let mut numbers = read_numbers(&sent);
        numbers.sort();
        assert!(numbers.into_iter().eq((start..end).map(Some)));
    }
}

#[test]
fn numbers_arrive_from_a_list_and_while_the_chain_runs() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let listed = (1..=1_000).collect();
    let (sender, chain) = collect_positive_numbers(dispatch.dispatcher(), listed, 16);

    let feeder = thread::spawn(move || {
        for number in 1_001..=5_000 {
            while let Err(ChannelInputFull(refused)) = sender.try_send(number) {
                assert_eq!(refused, number);
                thread::yield_now();
            }
        }
        sender.close();
    });
    let mut numbers = chain.collect().unwrap();

    feeder.join().unwrap();
    dispatch.exit();
    numbers.sort();
    assert!(numbers.into_iter().eq(1..=5_000));
}

#[test]
fn a_chain_without_operators_sends_nothing() {
    let sent = run(|dispatch| RecordBatchOperatorSpec::no_op(dispatch.dispatcher()));

    assert!(sent.is_empty());
}

#[test]
fn united_chains_send_the_rows_of_all() {
    let create_nulls =
        |numbers: Vec<i64>| -> ArrayRef { Arc::new(Int64Array::new_null(numbers.len())) };

    let sent = run(|dispatch| {
        let others = vec![
            send_numbers(dispatch, create_nulls),
            send_numbers(dispatch, create_integers),
        ];
        send_numbers(dispatch, create_integers).union_all(others, vec![true])
    });

    let mut numbers = read_numbers(&sent);
    numbers.sort();
    let nulls = (0..ROW_COUNT).map(|_| None);
    let expected = nulls.chain((0..ROW_COUNT).flat_map(|number| [Some(number); 2]));
    assert!(numbers.into_iter().eq(expected));
}

#[test]
fn one_worker_merges_chains_with_different_types() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let worker = dispatch.dispatcher().next_worker();
    let note_thread = MapFactory(|batch: RecordBatch| Ok((thread::current().id(), batch)));
    let others = [send_numbers(&dispatch, create_texts)];

    let merged = send_numbers(&dispatch, create_integers)
        .merge_on_single_worker(others, worker, note_thread)
        .collect()
        .unwrap();

    dispatch.exit();
    let (threads, batches): (Vec<_>, Vec<_>) = merged.into_iter().unzip();
    assert!(threads.iter().all(|thread| *thread == threads[0]));
    let (integers, texts): (Vec<_>, Vec<_>) = batches
        .into_iter()
        .partition(|batch| batch.column(0).as_primitive_opt::<Int64Type>().is_some());
    let mut numbers = read_numbers(&integers);
    numbers.sort();
    assert!(numbers.into_iter().eq((0..ROW_COUNT).map(Some)));
    let texts = texts.iter().flat_map(|batch| {
        let texts = batch.column(0).as_string_view();
        texts.iter().map(|text| text.unwrap().parse().unwrap())
    });
    let mut numbers: Vec<i64> = texts.collect();
    numbers.sort();
    assert!(numbers.into_iter().eq(0..ROW_COUNT));
}

#[test]
fn the_next_operators_keep_a_stated_order() {
    let sent = run(|dispatch| {
        let batches = send_numbers(dispatch, create_integers);
        let sorted = batches
            .order_by(vec![dispatch::OrderBy::new(0, false, false)])
            .into_spec();
        let ordered = RecordBatchOperatorSpec::from_spec(sorted).keep_order();
        ordered.project(|| |batch: RecordBatch| Ok(batch.slice(0, batch.num_rows().min(100))))
    });

    let numbers = read_numbers(&sent);
    assert!(numbers.len() > 100);
    assert!(numbers.is_sorted());
}
