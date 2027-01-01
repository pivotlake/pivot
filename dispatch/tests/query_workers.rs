//! Tests for how concurrent dataflows divide the worker pool: each one's
//! shared work is taken only by the workers it was given.

mod common;

use common::*;
use dispatch::worker::WORKER_IDX;
use dispatch::{ChannelInputSender, DataFlowHandle, channel_input};
use std::collections::HashSet;

/// Launch a dataflow that reports which worker handled each item it is fed.
fn launch_reporting_workers(
    dispatch: &DispatchGuard,
) -> (ChannelInputSender<usize>, DataFlowHandle<usize>) {
    let (input, source) = channel_input::<usize>(dispatch, 64, Box::new(|| {}));
    let handle = source.map_each(|_| Ok(WORKER_IDX.get())).execute();
    (input, handle)
}

/// The workers whose position within their node is in `positions`.
fn workers_at(dispatch: &DispatchGuard, positions: std::ops::Range<usize>) -> HashSet<usize> {
    let workers_per_node = dispatch.topology().workers_per_node;
    (0..dispatch.worker_count())
        .filter(|worker| positions.contains(&(worker % workers_per_node)))
        .collect()
}

#[test]
fn the_first_of_two_dataflows_keeps_the_lower_half_of_each_node() {
    let dispatch = dispatch(4);
    let workers_per_node = dispatch.topology().workers_per_node;
    let (first_input, first) = launch_reporting_workers(&dispatch);
    let (_second_input, _second) = launch_reporting_workers(&dispatch);
    // Every worker starts a new pass before it can run this, so none still
    // works from the workers the first dataflow had before the second came.
    dispatch.run_on_workers(|| ());

    (0..32).for_each(|item| assert!(first_input.try_send(item).is_ok()));
    first_input.close();
    let handled_by: HashSet<usize> = first.collect().unwrap().into_iter().collect();

    let lower_half = workers_at(&dispatch, 0..workers_per_node.div_ceil(2));
    assert!(handled_by.is_subset(&lower_half), "{handled_by:?}");
}

#[test]
fn the_second_of_two_dataflows_takes_the_upper_half_of_each_node() {
    let dispatch = dispatch(4);
    let workers_per_node = dispatch.topology().workers_per_node;
    let (_first_input, _first) = launch_reporting_workers(&dispatch);
    let (second_input, second) = launch_reporting_workers(&dispatch);

    (0..32).for_each(|item| assert!(second_input.try_send(item).is_ok()));
    second_input.close();
    let handled_by: HashSet<usize> = second.collect().unwrap().into_iter().collect();

    let upper_half = workers_at(&dispatch, workers_per_node.div_ceil(2)..workers_per_node);
    assert!(handled_by.is_subset(&upper_half), "{handled_by:?}");
}

#[test]
fn a_dataflow_finishes_what_it_is_fed_after_the_other_ends() {
    let dispatch = dispatch(4);
    let (first_input, first) = launch_reporting_workers(&dispatch);
    let (second_input, second) = launch_reporting_workers(&dispatch);
    second_input.close();
    second.collect().unwrap();

    (0..64).for_each(|item| assert!(first_input.try_send(item).is_ok()));
    first_input.close();
    let handled = first.collect().unwrap();

    assert_eq!(handled.len(), 64);
}
