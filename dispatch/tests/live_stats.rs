//! Tests for a query's live stats: the messages a [`LiveStatsSubscription`]
//! receives about a dataflow. First its operators, then every worker's
//! counters while it runs and when it ends, and each custom stat an operator
//! reports.

mod common;

use common::*;
use dispatch::{
    Built, BuiltUnary, CustomStat, CustomStatSender, DataFlowDispatcher, LiveStatsMessage,
    LiveStatsSubscription, OperatorBuildContext, OperatorDescription, OperatorIO, PlanningStat,
    Sender, Unary, UnaryFactory, UnaryResult, WorkerDataFlowStats, channel_input, stealable,
    values_input,
};
use std::sync::{Arc, mpsc};
use std::time::Duration;

const WORKER_COUNT: usize = 2;

/// How often a worker may send its counters in these tests.
const INTERVAL: Duration = Duration::from_millis(1);

/// A dispatcher whose dataflows send their live stats to the returned
/// receiver, each worker's counters at most once per [`INTERVAL`].
fn subscribe_to_live_stats(
    dispatcher: &DataFlowDispatcher,
) -> (DataFlowDispatcher, mpsc::Receiver<LiveStatsMessage>) {
    let (sender, receiver) = mpsc::channel();
    let subscription = LiveStatsSubscription {
        interval: INTERVAL,
        sender: Arc::new(move |message: LiveStatsMessage| {
            let _ = sender.send(message);
        }),
    };
    (dispatcher.clone().with_live_stats(subscription), receiver)
}

/// The workers' counters among the messages received so far.
fn take_statistics(live_stats: &mpsc::Receiver<LiveStatsMessage>) -> Vec<WorkerDataFlowStats> {
    live_stats
        .try_iter()
        .filter_map(|message| match message {
            LiveStatsMessage::Statistics(worker) => Some(worker),
            _ => None,
        })
        .collect()
}

/// The custom stats among the messages received so far.
fn take_custom_stats(live_stats: &mpsc::Receiver<LiveStatsMessage>) -> Vec<CustomStat> {
    live_stats
        .try_iter()
        .filter_map(|message| match message {
            LiveStatsMessage::CustomStat(stat) => Some(stat),
            _ => None,
        })
        .collect()
}

/// Passes every item through, reporting each one as a custom stat.
struct ItemReporter {
    custom_stat_sender: CustomStatSender,
}

impl Unary<i64, i64> for ItemReporter {
    fn consume(
        &mut self,
        item: i64,
        sender: &mut dyn Sender<i64>,
        _io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        self.custom_stat_sender
            .report("item_seen", || serde_json::json!({ "item": item }));
        sender.send(item)?;
        Ok(())
    }
}

struct ItemReporterFactory;

impl UnaryFactory<i64, i64> for ItemReporterFactory {
    type Unary = ItemReporter;

    fn build_unary(self, context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(ItemReporter {
            custom_stat_sender: context.create_custom_stat_sender(),
        })
    }
}

#[test]
fn a_planning_stat_is_sent_the_moment_it_is_reported() {
    let dispatch = dispatch(WORKER_COUNT);
    let (subscribed, live_stats) = subscribe_to_live_stats(&dispatch);

    subscribed.report_planning_stat("input_skipped", || serde_json::json!({ "input": 3 }));

    assert_eq!(
        live_stats.try_recv().unwrap(),
        LiveStatsMessage::PlanningStat(PlanningStat {
            plan_node_id: None,
            name: "input_skipped",
            value: serde_json::json!({ "input": 3 }),
        })
    );
}

#[test]
fn the_first_message_describes_the_operators_and_their_inputs() {
    let dispatch = dispatch(WORKER_COUNT);
    let (subscribed, live_stats) = subscribe_to_live_stats(&dispatch);

    values_input(&subscribed, 0..10i64)
        .map_each(|x| Ok(x * 2))
        .execute()
        .collect_with_stats()
        .unwrap();

    let LiveStatsMessage::OperatorsDescription { operators, .. } = live_stats.try_recv().unwrap()
    else {
        panic!("the first message describes the operators");
    };
    assert_eq!(
        operators,
        vec![
            OperatorDescription {
                name: "Forward",
                inputs: vec![],
                side_inputs: vec![],
                plan_node_id: None,
            },
            OperatorDescription {
                name: "Map",
                inputs: vec![0],
                side_inputs: vec![],
                plan_node_id: None,
            },
        ]
    );
}

#[test]
fn an_operator_is_described_with_the_plan_node_it_was_created_for() {
    let dispatch = dispatch(WORKER_COUNT);
    let (subscribed, live_stats) = subscribe_to_live_stats(&dispatch);
    let batch = strings_and_ints(&["a"], &[1]);

    values_input(&subscribed.for_plan_node(Some(4)), [batch])
        .record_batches()
        .for_plan_node(Some(1))
        .project(|| |batch: arrow_array::RecordBatch| Ok(batch))
        .collect()
        .unwrap();

    let LiveStatsMessage::OperatorsDescription { operators, .. } = live_stats.try_recv().unwrap()
    else {
        panic!("the first message describes the operators");
    };
    let operators_and_plan_nodes: Vec<(&str, Option<usize>)> = operators
        .iter()
        .map(|operator| (operator.name, operator.plan_node_id))
        .collect();
    // The source, the projection, and the stage that hands the result over.
    assert_eq!(
        operators_and_plan_nodes,
        vec![("Forward", Some(4)), ("Map", Some(1)), ("Map", Some(1))]
    );
}

#[test]
fn every_worker_ends_with_a_message_holding_each_operators_counters() {
    let dispatch = dispatch(WORKER_COUNT);
    let (subscribed, live_stats) = subscribe_to_live_stats(&dispatch);

    values_input(&subscribed, 0..1000i64)
        .map_each(|x| Ok(x * 2))
        .execute()
        .collect_with_stats()
        .unwrap();

    let last_messages: Vec<WorkerDataFlowStats> = take_statistics(&live_stats)
        .into_iter()
        .filter(|worker| worker.finished)
        .collect();
    let mut workers: Vec<usize> = last_messages.iter().map(|m| m.worker_idx).collect();
    workers.sort_unstable();
    assert_eq!(workers, vec![0, 1]);
    let map_cpu: Duration = last_messages
        .iter()
        .map(|worker| worker.operators[1].cpu_and_io.cpu)
        .sum();
    assert!(map_cpu > Duration::ZERO);
}

#[test]
fn the_dataflows_total_cpu_includes_what_live_stats_attributed_to_each_operator() {
    let dispatch = dispatch(WORKER_COUNT);
    let (subscribed, live_stats) = subscribe_to_live_stats(&dispatch);

    let (_, totals) = values_input(&subscribed, 0..1000i64)
        .map_each(|x| Ok(x * 2))
        .execute_with_stats()
        .collect_with_stats()
        .unwrap();

    let cpu_attributed_to_operators: Duration = take_statistics(&live_stats)
        .into_iter()
        .filter(|worker| worker.finished)
        .flat_map(|worker| worker.operators)
        .map(|operator| operator.cpu_and_io.cpu)
        .sum();
    assert!(cpu_attributed_to_operators > Duration::ZERO);
    assert!(totals.cpu >= cpu_attributed_to_operators);
}

#[test]
fn a_custom_stat_arrives_with_the_operator_and_worker_that_reported_it() {
    let dispatch = dispatch(WORKER_COUNT);
    let (subscribed, live_stats) = subscribe_to_live_stats(&dispatch);

    values_input(&subscribed, 0..10i64)
        .chain(
            stealable::<i64>(subscribed.topology())
                .into_iter()
                .collect(),
            (0..WORKER_COUNT).map(|_| ItemReporterFactory).collect(),
        )
        .execute()
        .collect_with_stats()
        .unwrap();

    let custom_stats = take_custom_stats(&live_stats);
    let mut items: Vec<i64> = custom_stats
        .iter()
        .map(|stat| stat.value["item"].as_i64().unwrap())
        .collect();
    items.sort_unstable();
    assert_eq!(items, (0..10i64).collect::<Vec<_>>());
    for stat in &custom_stats {
        assert_eq!((stat.name, stat.operator_idx), ("item_seen", 1));
        assert!(stat.worker_idx < WORKER_COUNT);
    }
}

#[test]
fn an_operator_without_live_stats_builds_no_custom_stat() {
    let custom_stat_sender = CustomStatSender::default();
    let mut built_values = 0;

    custom_stat_sender.report("item_seen", || {
        built_values += 1;
        serde_json::json!({})
    });

    assert_eq!(built_values, 0);
}

#[test]
fn a_worker_sends_its_counters_while_the_dataflow_is_still_running() {
    let dispatch = dispatch(WORKER_COUNT);
    let (subscribed, live_stats) = subscribe_to_live_stats(&dispatch);
    let (input, source) = channel_input::<i64>(&subscribed, 16, Box::new(|| {}));
    let handle = source.map_each(Ok).execute();

    // Two items an interval apart: whichever worker takes the second one has
    // counters that are due by then.
    assert!(input.try_send(7).is_ok());
    std::thread::sleep(INTERVAL * 20);
    assert!(input.try_send(8).is_ok());
    let statistics = std::iter::repeat_with(|| {
        live_stats
            .recv_timeout(Duration::from_secs(30))
            .expect("a worker sends its counters before the dataflow ends")
    })
    .find_map(|message| match message {
        LiveStatsMessage::Statistics(worker) => Some(worker),
        _ => None,
    })
    .unwrap();

    assert!(!statistics.finished);
    input.close();
    let mut items = handle.collect().unwrap();
    items.sort_unstable();
    assert_eq!(items, vec![7, 8]);
}
