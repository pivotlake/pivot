//! Calls functions of pivot from an operator.

mod common;
mod planning;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use dispatch::Dispatch;
use planning::plan;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::sql::function::PivotFunction;
use std::sync::Arc;

fn compile_functions(table: &RecordBatch, sql: &str) -> Vec<PivotFunction> {
    let dispatch = Dispatch::spin_up(1, 1, None);
    let (_directories, _, plan) = plan(&dispatch, &[("logs", table)], sql);
    let definition = plan.define_output().unwrap();
    dispatch.exit();
    let functions = definition.functions.iter().map(PivotFunction::compile);
    functions.collect::<Result<_, _>>().unwrap()
}

#[test]
fn calls_a_function_for_each_row() {
    let hosts: ArrayRef = Arc::new(StringViewArray::from(vec![Some("a.com"), None, Some("7")]));
    let logs = RecordBatch::try_from_iter([("host", hosts)]).unwrap();
    let functions = compile_functions(&logs, "SELECT regexp_extract(host, '[a-z]+') FROM logs");
    let mut evaluator = functions[0].create_evaluator();

    let results = logs.call_function(&mut evaluator).unwrap();

    let results = RecordBatch::create(vec![results]);
    let results = results.read_column::<&[u8]>(0);
    let read = |row: u32| results.read(row);
    let nothing: &[u8] = b"";
    assert_eq!([0, 1, 2].map(read), [Some(&b"a"[..]), None, Some(nothing)]);
}

#[test]
fn casts_arguments_to_the_types_of_the_function() {
    let ports: ArrayRef = Arc::new(arrow_array::Int16Array::from(vec![7]));
    let logs = RecordBatch::try_from_iter([("port", ports)]).unwrap();
    let functions = compile_functions(&logs, "SELECT port::VARCHAR FROM logs");
    let batch = |value: i64| {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![value]));
        RecordBatch::try_from_iter([("wide", values)]).unwrap()
    };
    let mut evaluator = functions[0].create_evaluator();

    let text = batch(12).call_function(&mut evaluator).unwrap();
    let too_large = batch(1 << 20).call_function(&mut evaluator);

    let text = RecordBatch::create(vec![text]);
    let text = text.read_column::<&[u8]>(0);
    assert_eq!(text.read(0), Some(&b"12"[..]));
    assert!(too_large.is_err());
}
