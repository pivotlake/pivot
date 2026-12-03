//! What each node of an analyzed plan did, worked out from the live stats of
//! the statement's run.

use dispatch::{CpuAndIoCounters, LiveStatsMessage, OperatorDescription, WorkerDataFlowStats};
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

/// The live stats of the statement an `EXPLAIN ANALYZE` runs, added up as
/// they arrive: its subscription hands every message to
/// [`record_message`](Self::record_message), from whichever thread sends it.
///
/// No message is kept. What is held grows with the statement's dataflows,
/// their operators and the workers, and not with how much the statement
/// reads: a scan reports a stat for every row group it reads or skips, and
/// only what the reports of each stat add up to is kept.
#[derive(Debug, Default)]
pub struct ExplainedStatementLiveStats {
    /// The operators of each dataflow the statement launched, by the
    /// dataflow's id.
    operators_by_dataflow: HashMap<usize, Vec<OperatorDescription>>,
    /// Each worker's latest counters for each dataflow, by the dataflow's id
    /// and the worker. A worker's counters are its totals so far, so a later
    /// message replaces an earlier one.
    last_statistics_by_worker: HashMap<(usize, usize), WorkerDataFlowStats>,
    /// What each custom stat adds up to, by the dataflow and operator that
    /// reported it and the stat's name.
    custom_stat_totals: HashMap<(usize, usize, &'static str), u64>,
    /// What each planning stat adds up to, by the plan node it was reported
    /// for and the stat's name.
    planning_stat_totals: HashMap<(usize, &'static str), u64>,
}

impl ExplainedStatementLiveStats {
    /// Add one message of the statement's run.
    ///
    /// A stat whose value is a number stands for that many, and any other
    /// stat for one: a scan reports each row group it reads with the row
    /// group as the value, and how many files its table holds as one stat
    /// with the number as the value.
    pub fn record_message(&mut self, message: LiveStatsMessage) {
        match message {
            // Nobody describes the plan to an `EXPLAIN ANALYZE`, which holds
            // the plan itself.
            LiveStatsMessage::PlanDescription { .. } => {}
            LiveStatsMessage::OperatorsDescription {
                dataflow_id,
                operators,
            } => {
                self.operators_by_dataflow.insert(dataflow_id, operators);
            }
            LiveStatsMessage::Statistics(worker) => {
                self.last_statistics_by_worker
                    .insert((worker.dataflow_id, worker.worker_idx), worker);
            }
            LiveStatsMessage::CustomStat(stat) => {
                *self
                    .custom_stat_totals
                    .entry((stat.dataflow_id, stat.operator_idx, stat.name))
                    .or_default() += stat.value.as_u64().unwrap_or(1);
            }
            LiveStatsMessage::PlanningStat(stat) => {
                // A planning stat reported for no plan node says nothing
                // about any node of the plan.
                if let Some(plan_node_id) = stat.plan_node_id {
                    *self
                        .planning_stat_totals
                        .entry((plan_node_id, stat.name))
                        .or_default() += stat.value.as_u64().unwrap_or(1);
                }
            }
        }
    }
}

/// What one plan node did, summed over the operators created for it and over
/// the workers that ran them.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct PlanNodeStats {
    /// The rows the node produced: those sent by its operators that send
    /// record batches to an operator of another node, or to the statement's
    /// result. `None` when the node has no such operator.
    pub(crate) rows: Option<u64>,
    pub(crate) cpu_and_io: CpuAndIoCounters,
    /// What each custom stat and each planning stat reported for the node
    /// adds up to, by the stat's name.
    pub(crate) reported_stat_totals: BTreeMap<&'static str, u64>,
}

/// What a statement's run did, by node of its plan.
#[derive(Debug, PartialEq)]
pub(crate) struct StatementRunStats {
    /// One entry per plan node, indexed by the node's id.
    pub(crate) plan_nodes: Vec<PlanNodeStats>,
    /// CPU time the workers spent in the statement's dataflows that belongs
    /// to no plan node: time attributed to no operator, and the time of
    /// operators that no plan node stands for.
    pub(crate) cpu_outside_plan_nodes: Duration,
}

impl StatementRunStats {
    /// Work out what each of a plan's `plan_node_count` nodes did from
    /// `live_stats`, which was handed every message of the statement's run.
    ///
    /// A statement can launch several dataflows, so each worker's counters
    /// and each custom stat are read against the description of the dataflow
    /// they name.
    pub(crate) fn from_live_stats(
        plan_node_count: usize,
        live_stats: &ExplainedStatementLiveStats,
    ) -> Self {
        let mut run = Self {
            plan_nodes: (0..plan_node_count)
                .map(|_| PlanNodeStats::default())
                .collect(),
            cpu_outside_plan_nodes: Duration::ZERO,
        };
        for worker in live_stats.last_statistics_by_worker.values() {
            run.add_worker_statistics(
                &live_stats.operators_by_dataflow[&worker.dataflow_id],
                worker,
            );
        }
        for ((dataflow_id, operator_idx, name), total) in &live_stats.custom_stat_totals {
            let operator = &live_stats.operators_by_dataflow[dataflow_id][*operator_idx];
            if let Some(plan_node_id) = operator.plan_node_id {
                *run.plan_nodes[plan_node_id]
                    .reported_stat_totals
                    .entry(*name)
                    .or_default() += total;
            }
        }
        for ((plan_node_id, name), total) in &live_stats.planning_stat_totals {
            *run.plan_nodes[*plan_node_id]
                .reported_stat_totals
                .entry(*name)
                .or_default() += total;
        }
        run
    }

    /// Add one worker's counters for one dataflow, whose operators
    /// `operators` describes, to the plan nodes those operators were created
    /// for.
    fn add_worker_statistics(
        &mut self,
        operators: &[OperatorDescription],
        worker: &WorkerDataFlowStats,
    ) {
        self.cpu_outside_plan_nodes += worker.unattributed_cpu;
        for (operator_idx, (description, stats)) in
            operators.iter().zip(&worker.operators).enumerate()
        {
            let Some(plan_node_id) = description.plan_node_id else {
                self.cpu_outside_plan_nodes += stats.cpu_and_io.cpu;
                continue;
            };
            let plan_node = &mut self.plan_nodes[plan_node_id];
            plan_node.cpu_and_io.merge(&stats.cpu_and_io);
            // The rows an operator sends are the node's rows unless another
            // operator of the same node takes them: a join's node holds the
            // stage that prepares its build side as well as the probe, and
            // only the probe's rows leave the node.
            let is_taken_within_plan_node = operators.iter().any(|other| {
                other.plan_node_id == Some(plan_node_id)
                    && (other.inputs.contains(&operator_idx)
                        || other.side_inputs.contains(&operator_idx))
            });
            if let (Some(rows_sent), false) = (stats.rows_sent, is_taken_within_plan_node) {
                *plan_node.rows.get_or_insert(0) += rows_sent;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dispatch::{CustomStat, OperatorStats, PlanningStat};

    fn describe_operator(plan_node_id: Option<usize>, inputs: Vec<usize>) -> OperatorDescription {
        OperatorDescription {
            name: "Operator",
            inputs,
            side_inputs: vec![],
            plan_node_id,
        }
    }

    fn operator_stats(cpu_millis: u64, rows_sent: Option<u64>) -> OperatorStats {
        OperatorStats {
            cpu_and_io: CpuAndIoCounters {
                cpu: Duration::from_millis(cpu_millis),
                ..CpuAndIoCounters::default()
            },
            rows_sent,
        }
    }

    fn worker_statistics(
        dataflow_id: usize,
        worker_idx: usize,
        operators: Vec<OperatorStats>,
    ) -> LiveStatsMessage {
        LiveStatsMessage::Statistics(WorkerDataFlowStats {
            dataflow_id,
            worker_idx,
            finished: true,
            unattributed_cpu: Duration::ZERO,
            operators,
        })
    }

    /// The stats of a plan of `plan_node_count` nodes whose run sent
    /// `messages`.
    fn analyze_run(plan_node_count: usize, messages: Vec<LiveStatsMessage>) -> StatementRunStats {
        let mut live_stats = ExplainedStatementLiveStats::default();
        for message in messages {
            live_stats.record_message(message);
        }
        StatementRunStats::from_live_stats(plan_node_count, &live_stats)
    }

    #[test]
    fn a_plan_nodes_cpu_is_summed_over_its_operators_and_the_workers() {
        let messages = vec![
            LiveStatsMessage::OperatorsDescription {
                dataflow_id: 7,
                operators: vec![
                    describe_operator(Some(1), vec![]),
                    describe_operator(Some(1), vec![0]),
                    describe_operator(Some(0), vec![1]),
                ],
            },
            worker_statistics(
                7,
                0,
                vec![
                    operator_stats(1, None),
                    operator_stats(2, None),
                    operator_stats(10, None),
                ],
            ),
            worker_statistics(
                7,
                1,
                vec![
                    operator_stats(4, None),
                    operator_stats(8, None),
                    operator_stats(20, None),
                ],
            ),
        ];

        let run = analyze_run(2, messages);

        assert_eq!(run.plan_nodes[0].cpu_and_io.cpu, Duration::from_millis(30));
        assert_eq!(run.plan_nodes[1].cpu_and_io.cpu, Duration::from_millis(15));
    }

    #[test]
    fn a_plan_nodes_rows_are_those_its_operators_send_out_of_the_node() {
        let messages = vec![
            LiveStatsMessage::OperatorsDescription {
                dataflow_id: 7,
                operators: vec![
                    describe_operator(Some(1), vec![]),
                    describe_operator(Some(1), vec![0]),
                    describe_operator(Some(0), vec![1]),
                ],
            },
            worker_statistics(
                7,
                0,
                vec![
                    operator_stats(0, Some(500)),
                    operator_stats(0, Some(40)),
                    operator_stats(0, Some(3)),
                ],
            ),
            worker_statistics(
                7,
                1,
                vec![
                    operator_stats(0, Some(500)),
                    operator_stats(0, Some(60)),
                    operator_stats(0, Some(2)),
                ],
            ),
        ];

        let run = analyze_run(2, messages);

        assert_eq!(run.plan_nodes[1].rows, Some(100));
        assert_eq!(run.plan_nodes[0].rows, Some(5));
    }

    #[test]
    fn a_workers_later_counters_replace_its_earlier_ones() {
        let messages = vec![
            LiveStatsMessage::OperatorsDescription {
                dataflow_id: 7,
                operators: vec![describe_operator(Some(0), vec![])],
            },
            worker_statistics(7, 0, vec![operator_stats(5, Some(10))]),
            worker_statistics(7, 0, vec![operator_stats(9, Some(30))]),
        ];

        let run = analyze_run(1, messages);

        assert_eq!(run.plan_nodes[0].cpu_and_io.cpu, Duration::from_millis(9));
        assert_eq!(run.plan_nodes[0].rows, Some(30));
    }

    #[test]
    fn a_workers_counters_are_read_against_the_dataflow_they_name() {
        let messages = vec![
            LiveStatsMessage::OperatorsDescription {
                dataflow_id: 7,
                operators: vec![describe_operator(Some(0), vec![])],
            },
            LiveStatsMessage::OperatorsDescription {
                dataflow_id: 8,
                operators: vec![describe_operator(Some(1), vec![])],
            },
            worker_statistics(7, 0, vec![operator_stats(5, None)]),
            worker_statistics(8, 0, vec![operator_stats(9, None)]),
        ];

        let run = analyze_run(2, messages);

        assert_eq!(run.plan_nodes[0].cpu_and_io.cpu, Duration::from_millis(5));
        assert_eq!(run.plan_nodes[1].cpu_and_io.cpu, Duration::from_millis(9));
    }

    #[test]
    fn a_reported_stat_is_added_up_for_the_plan_node_it_belongs_to() {
        let row_group_read = |worker_idx| {
            LiveStatsMessage::CustomStat(CustomStat {
                dataflow_id: 7,
                worker_idx,
                operator_idx: 0,
                name: "row_group_read",
                value: serde_json::json!({ "row_group": 0 }),
            })
        };
        let messages = vec![
            LiveStatsMessage::PlanningStat(PlanningStat {
                plan_node_id: Some(1),
                name: "files_in_table",
                value: serde_json::json!(3),
            }),
            LiveStatsMessage::OperatorsDescription {
                dataflow_id: 7,
                operators: vec![
                    describe_operator(Some(1), vec![]),
                    describe_operator(Some(0), vec![0]),
                ],
            },
            row_group_read(0),
            row_group_read(1),
        ];

        let run = analyze_run(2, messages);

        assert_eq!(
            run.plan_nodes[1].reported_stat_totals,
            BTreeMap::from([("files_in_table", 3), ("row_group_read", 2)])
        );
        assert!(run.plan_nodes[0].reported_stat_totals.is_empty());
    }

    #[test]
    fn the_cpu_of_an_operator_of_no_plan_node_is_counted_outside_the_plan_nodes() {
        let messages = vec![
            LiveStatsMessage::OperatorsDescription {
                dataflow_id: 7,
                operators: vec![
                    describe_operator(Some(0), vec![]),
                    describe_operator(None, vec![0]),
                ],
            },
            worker_statistics(7, 0, vec![operator_stats(5, None), operator_stats(3, None)]),
        ];

        let run = analyze_run(1, messages);

        assert_eq!(run.cpu_outside_plan_nodes, Duration::from_millis(3));
    }
}
