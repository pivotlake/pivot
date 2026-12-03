//! Execution counters and the collector that accumulates them for a dataflow.
//!
//! A [`DataFlow`](crate::data_flow::DataFlow) owns a [`StatsCollector`] and
//! exposes it via `stats()`; the worker drives it (`flow.stats().record_*`) as it
//! issues reads, sees them complete, and runs operator work, then ships the tally
//! with [`report`](StatsCollector::report) when the dataflow finishes. The
//! [`DataFlowHandle`](crate::DataFlowHandle) folds every worker's. Collection is
//! gated so it costs nothing — no clock reads, no counting — when a query didn't
//! opt in.
//!
//! A query can also ask for live stats (see [`LiveStatsSubscription`]). While
//! the query is planned its subscriber receives each [`PlanningStat`] the
//! planning reports. Then, for each dataflow, it receives the dataflow's
//! operators and how they feed each other, and, while the dataflow runs, a
//! [`WorkerDataFlowStats`] from each worker once per interval, holding the
//! counters of every operator on that worker so far, and each [`CustomStat`]
//! an operator reports, the moment it reports it.

use crate::Identifier;
use crate::io::{DataFlowRequest, FsRequest, ReadyBytesLen, RemoteReadTime, RemoteSplit};
use crate::worker::WORKER_IDX;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Once, mpsc};
use std::time::{Duration, Instant};

/// CPU time and IO counters of some work: of one operator on one worker, or,
/// folded together, of a whole dataflow across the workers that ran it.
///
/// The `cpu` and `*_time` figures are sums (over workers, and for the IO times
/// over in-flight operations), so they can each exceed the query's wall time. The
/// shape they reveal is the point: a high `*_time` relative to `cpu` means the
/// work spent its time waiting on I/O. A remote read split across tiers counts
/// each piece in its own tier, so the HTTP and disk-cache counters never hide each
/// other; GET/upload and read/write latency also stay in separate time buckets.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct CpuAndIoCounters {
    /// HTTP operations issued: uploads, plus one fetch per hole piece of a
    /// remote read. A read split across the cache and the network counts a fetch
    /// here and a cache read under `disk_cache_requests`.
    pub http_requests: u64,
    /// Bytes transferred over HTTP, summed over fetches and uploads.
    pub http_bytes: u64,
    /// Wall time HTTP GETs were in flight.
    pub http_get_time: Duration,
    /// HTTP fetches issued again because their connection stalled. A count of
    /// these well above zero means packets are being lost on the way in or the
    /// store is slow to answer.
    pub http_reissues: u64,
    /// Wall time HTTP uploads were in flight.
    pub http_upload_time: Duration,
    /// Cache-file reads issued, one per resident piece of a remote read (a hit
    /// serving a read or part of one). Pairs with `disk_cache_time`.
    pub disk_cache_requests: u64,
    /// Bytes served from the on-disk cache file (the resident pieces), summed over
    /// every cache read.
    pub disk_cache_bytes: u64,
    /// Wall time the cache-file reads were in flight, summed over every cache read.
    pub disk_cache_time: Duration,
    /// Filesystem operations issued (local object reads and writes).
    pub disk_requests: u64,
    /// Bytes transferred by those filesystem operations.
    pub disk_bytes: u64,
    /// Wall time local-filesystem reads were in flight.
    pub disk_read_time: Duration,
    /// Wall time local-filesystem writes were in flight.
    pub disk_write_time: Duration,
    /// CPU time spent running operators (decode, group-by, …). Excludes time
    /// parked waiting on IO.
    pub cpu: Duration,
}

impl CpuAndIoCounters {
    /// Add `other`'s counters to these: one operator's into its dataflow's,
    /// or one worker's into the total over workers.
    pub fn merge(&mut self, other: &Self) {
        self.http_requests += other.http_requests;
        self.http_bytes += other.http_bytes;
        self.http_get_time += other.http_get_time;
        self.http_reissues += other.http_reissues;
        self.http_upload_time += other.http_upload_time;
        self.disk_cache_requests += other.disk_cache_requests;
        self.disk_cache_bytes += other.disk_cache_bytes;
        self.disk_cache_time += other.disk_cache_time;
        self.disk_requests += other.disk_requests;
        self.disk_bytes += other.disk_bytes;
        self.disk_read_time += other.disk_read_time;
        self.disk_write_time += other.disk_write_time;
        self.cpu += other.cpu;
    }

    /// Log the IO tally at WARN when any operation happened, for a path that has no
    /// other reporting: a failed query never reaches the server's stats NOTICE,
    /// so this keeps a slow or failed scan diagnosable. A no-op when the query did
    /// no IO (or did not opt into stats, leaving every counter zero).
    pub fn log_failed_query(&self) {
        if self.http_requests + self.disk_requests + self.disk_cache_requests == 0 {
            return;
        }
        tracing::warn!(
            http_requests = self.http_requests,
            http_mib = self.http_bytes >> 20,
            http_get_ms = self.http_get_time.as_millis() as u64,
            http_reissues = self.http_reissues,
            http_upload_ms = self.http_upload_time.as_millis() as u64,
            disk_cache_requests = self.disk_cache_requests,
            disk_cache_mib = self.disk_cache_bytes >> 20,
            disk_requests = self.disk_requests,
            disk_mib = self.disk_bytes >> 20,
            disk_read_ms = self.disk_read_time.as_millis() as u64,
            disk_write_ms = self.disk_write_time.as_millis() as u64,
            cpu_ms = self.cpu.as_millis() as u64,
            "query failed; IO completed before the failure"
        );
    }
}

/// Something an operator reports about its own work, beyond the counters
/// dispatch keeps for every operator: for example a scan reporting each row
/// group it read or skipped. `name` says what happened and `value` holds the
/// details, in whatever shape the operator chooses.
#[derive(Clone, Debug, PartialEq)]
pub struct CustomStat {
    /// The dataflow the reporting operator belongs to, as
    /// [`LiveStatsMessage::OperatorsDescription`] named it.
    pub dataflow_id: Identifier,
    /// The worker the reporting operator runs on.
    pub worker_idx: usize,
    /// The index of the reporting operator, as
    /// [`LiveStatsMessage::OperatorsDescription`] lists the operators.
    pub operator_idx: Identifier,
    pub name: &'static str,
    pub value: serde_json::Value,
}

/// Something the planning of a query reports about what it decided, before
/// any dataflow runs: for example a scan reporting each row group its
/// planning ruled out. `name` says what happened and `value` holds the
/// details. Unlike a [`CustomStat`] it belongs to no worker and no operator.
#[derive(Clone, Debug, PartialEq)]
pub struct PlanningStat {
    /// The node of the query's plan whose planning reported the stat: the
    /// one the reporting dispatcher handle was set to (see
    /// [`DataFlowDispatcher::for_plan_node`](crate::DataFlowDispatcher::for_plan_node)).
    /// `None` when it was set to none.
    pub plan_node_id: Option<Identifier>,
    pub name: &'static str,
    pub value: serde_json::Value,
}

/// Where a query's live stats go: called once with each [`LiveStatsMessage`],
/// from whichever thread has one to send.
pub type LiveStatsSender = Arc<dyn Fn(LiveStatsMessage) + Send + Sync>;

/// Asks for a query's live stats: `sender` receives each dataflow's
/// [`LiveStatsMessage`]s, where every worker sends its counters at most once
/// per `interval` while the dataflow runs, and once more when it ends.
#[derive(Clone)]
pub struct LiveStatsSubscription {
    pub interval: Duration,
    pub sender: LiveStatsSender,
}

impl std::fmt::Debug for LiveStatsSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveStatsSubscription")
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}

/// What a [`LiveStatsSubscription`] receives.
#[derive(Clone, Debug, PartialEq)]
pub enum LiveStatsMessage {
    /// The nodes of the query's plan, sent once by whoever executes the plan,
    /// before the plan is compiled and so before every other message. A
    /// node's place in `nodes` is its id, which is what
    /// [`OperatorDescription::plan_node_id`] and
    /// [`PlanningStat::plan_node_id`] name it by.
    PlanDescription { nodes: Vec<PlanNodeDescription> },
    /// One stat the query's planning reported, sent the moment it was
    /// reported, so before the `OperatorsDescription` of the dataflow that
    /// planning leads to.
    PlanningStat(PlanningStat),
    /// Sent once per dataflow, before any worker's statistics: the
    /// dataflow's operators, in the order of the operator graph, which is the
    /// same on every worker. A [`WorkerDataFlowStats`] lists its counters in
    /// this order too.
    ///
    /// `dataflow_id` tells the dataflows of one query apart: a query can
    /// launch several, and their messages can arrive mixed. Every
    /// [`WorkerDataFlowStats`] and [`CustomStat`] of the dataflow carries
    /// the same id.
    OperatorsDescription {
        dataflow_id: Identifier,
        operators: Vec<OperatorDescription>,
    },
    /// One worker's counters for a dataflow so far.
    Statistics(WorkerDataFlowStats),
    /// One stat an operator reported, sent the moment it was reported.
    CustomStat(CustomStat),
}

/// One node of a query's plan, as [`LiveStatsMessage::PlanDescription`]
/// describes it.
#[derive(Clone, Debug, PartialEq)]
pub struct PlanNodeDescription {
    /// The node as `EXPLAIN` prints it on its line of the plan.
    pub description: String,
    /// The ids of the nodes whose rows this node reads.
    pub inputs: Vec<Identifier>,
}

/// One operator of a dataflow, as
/// [`LiveStatsMessage::OperatorsDescription`] describes it.
#[derive(Clone, Debug, PartialEq)]
pub struct OperatorDescription {
    /// The operator's type name without its module path and generics, for
    /// example `RowGroupFetcher`.
    pub name: &'static str,
    /// The indices of the operators whose output this operator reads.
    pub inputs: Vec<Identifier>,
    /// The indices of the operators whose result this operator uses without
    /// reading it as input: for a join's probe, the last operator of its
    /// build side.
    pub side_inputs: Vec<Identifier>,
    /// The node of the query's plan this operator was created for, as the
    /// code that compiled the plan numbered its nodes (see
    /// [`DataFlowDispatcher::for_plan_node`](crate::DataFlowDispatcher::for_plan_node)).
    /// One plan node usually becomes several operators. `None` for an
    /// operator that no plan node stands for.
    pub plan_node_id: Option<Identifier>,
}

/// One worker's counters for one dataflow, as of the moment the message was
/// sent. They are totals since the dataflow started on that worker, so a
/// later message from the same worker replaces an earlier one.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkerDataFlowStats {
    /// The dataflow these counters are of, as
    /// [`LiveStatsMessage::OperatorsDescription`] named it.
    pub dataflow_id: Identifier,
    pub worker_idx: usize,
    /// Whether this is the worker's last message for the dataflow.
    pub finished: bool,
    /// Time the worker spent in this dataflow that belongs to no single
    /// operator, such as asking operators that had nothing to do.
    pub unattributed_cpu: Duration,
    /// What each operator did on this worker, in the order
    /// [`LiveStatsMessage::OperatorsDescription`] lists the operators.
    pub operators: Vec<OperatorStats>,
}

/// One operator's part of a [`WorkerDataFlowStats`].
#[derive(Clone, Debug, PartialEq)]
pub struct OperatorStats {
    /// CPU time and IO of this operator alone, on this worker.
    pub cpu_and_io: CpuAndIoCounters,
    /// How many rows this operator sent on this worker, in the record
    /// batches it sent through its output. `None` for an operator whose
    /// output is something other than record batches.
    pub rows_sent: Option<u64>,
}

impl LiveStatsMessage {
    /// This message as JSON, the form a client receives it in. Its `type` is
    /// `plan_description`, `planning_stat`, `operators_description`,
    /// `statistics` or `custom_stat`. Durations are whole microseconds, in the fields whose
    /// names end in `_us`.
    pub fn to_json(&self) -> serde_json::Value {
        match self {
            LiveStatsMessage::PlanDescription { nodes } => {
                let nodes: Vec<serde_json::Value> = nodes
                    .iter()
                    .enumerate()
                    .map(|(plan_node_id, node)| {
                        serde_json::json!({
                            "plan_node": plan_node_id,
                            "description": node.description,
                            "inputs": node.inputs,
                        })
                    })
                    .collect();
                serde_json::json!({
                    "type": "plan_description",
                    "nodes": nodes,
                })
            }
            LiveStatsMessage::PlanningStat(stat) => serde_json::json!({
                "type": "planning_stat",
                "plan_node": stat.plan_node_id,
                "name": stat.name,
                "value": stat.value,
            }),
            LiveStatsMessage::OperatorsDescription {
                dataflow_id,
                operators,
            } => {
                let operators: Vec<serde_json::Value> = operators
                    .iter()
                    .enumerate()
                    .map(|(operator_idx, operator)| {
                        serde_json::json!({
                            "operator": operator_idx,
                            "name": operator.name,
                            "inputs": operator.inputs,
                            "side_inputs": operator.side_inputs,
                            "plan_node": operator.plan_node_id,
                        })
                    })
                    .collect();
                serde_json::json!({
                    "type": "operators_description",
                    "dataflow": dataflow_id,
                    "operators": operators,
                })
            }
            LiveStatsMessage::Statistics(worker) => {
                let operators: Vec<serde_json::Value> = worker
                    .operators
                    .iter()
                    .enumerate()
                    .map(|(operator_idx, operator)| {
                        let counters = &operator.cpu_and_io;
                        serde_json::json!({
                            "operator": operator_idx,
                            "rows_sent": operator.rows_sent,
                            "cpu_us": counters.cpu.as_micros() as u64,
                            "disk_requests": counters.disk_requests,
                            "disk_bytes": counters.disk_bytes,
                            "disk_read_us": counters.disk_read_time.as_micros() as u64,
                            "disk_write_us": counters.disk_write_time.as_micros() as u64,
                            "http_requests": counters.http_requests,
                            "http_bytes": counters.http_bytes,
                            "http_get_us": counters.http_get_time.as_micros() as u64,
                            "http_reissues": counters.http_reissues,
                            "http_upload_us": counters.http_upload_time.as_micros() as u64,
                            "disk_cache_requests": counters.disk_cache_requests,
                            "disk_cache_bytes": counters.disk_cache_bytes,
                            "disk_cache_us": counters.disk_cache_time.as_micros() as u64,
                        })
                    })
                    .collect();
                serde_json::json!({
                    "type": "statistics",
                    "dataflow": worker.dataflow_id,
                    "worker": worker.worker_idx,
                    "finished": worker.finished,
                    "unattributed_cpu_us": worker.unattributed_cpu.as_micros() as u64,
                    "operators": operators,
                })
            }
            LiveStatsMessage::CustomStat(stat) => serde_json::json!({
                "type": "custom_stat",
                "dataflow": stat.dataflow_id,
                "worker": stat.worker_idx,
                "operator": stat.operator_idx,
                "name": stat.name,
                "value": stat.value,
            }),
        }
    }
}

/// What an operator reports its custom stats through. Each one is sent to
/// the query's live-stats subscriber the moment it is reported, carrying the
/// operator's dataflow, its index and its worker.
///
/// An operator is constructed with its own, which the factory building it
/// asks for (see
/// [`OperatorBuildContext::create_custom_stat_sender`](crate::OperatorBuildContext::create_custom_stat_sender)).
/// For a query without live stats that is the default one, which sends
/// nothing, and reporting costs one branch.
#[derive(Clone, Default)]
pub struct CustomStatSender {
    /// The live stats of the dataflow of the operator that owns this
    /// sender, and the operator's index; `None` when the query has no live
    /// stats.
    dataflow_and_operator: Option<(DataFlowLiveStats, Identifier)>,
}

impl CustomStatSender {
    pub(crate) fn new(live_stats: DataFlowLiveStats, operator_idx: Identifier) -> Self {
        Self {
            dataflow_and_operator: Some((live_stats, operator_idx)),
        }
    }

    /// Report one stat: `name` says what happened and `build_value` gives the
    /// details. `build_value` runs only when the query has live stats.
    #[inline]
    pub fn report(&self, name: &'static str, build_value: impl FnOnce() -> serde_json::Value) {
        if let Some((live_stats, operator_idx)) = &self.dataflow_and_operator {
            send_custom_stat(live_stats, *operator_idx, name, build_value);
        }
    }
}

/// Build one custom stat of operator `operator_idx` of the dataflow
/// `live_stats` is of, and send it to that dataflow's subscriber.
///
/// Kept out of [`CustomStatSender::report`] and never inlined, so that the
/// functions reporting a stat, which run for every page or row group of a
/// scan, hold only the test of whether the query has live stats, and not the
/// code that builds the stat's value.
#[cold]
#[inline(never)]
fn send_custom_stat(
    live_stats: &DataFlowLiveStats,
    operator_idx: Identifier,
    name: &'static str,
    build_value: impl FnOnce() -> serde_json::Value,
) {
    (live_stats.subscription.sender)(LiveStatsMessage::CustomStat(CustomStat {
        dataflow_id: live_stats.dataflow_id,
        worker_idx: WORKER_IDX.get(),
        operator_idx,
        name,
        value: build_value(),
    }));
}

/// What the workers that run one dataflow share to send its live stats.
/// Created once when the dataflow is launched, and cloned to every worker.
#[derive(Clone)]
pub(crate) struct DataFlowLiveStats {
    /// Who receives the messages, and how often each worker sends its
    /// counters.
    pub(crate) subscription: LiveStatsSubscription,
    /// The id every message about the dataflow carries. It is the same on
    /// every worker, unlike the id each worker gives its own copy of the
    /// dataflow.
    pub(crate) dataflow_id: Identifier,
    /// Run by the first worker to describe the dataflow's operators, so
    /// that exactly one of them sends the description.
    operators_sent: Arc<Once>,
}

impl DataFlowLiveStats {
    /// The live stats of a dataflow about to be launched, sent to
    /// `subscription`.
    pub(crate) fn new(subscription: LiveStatsSubscription) -> Self {
        static NEXT_DATAFLOW_ID: AtomicUsize = AtomicUsize::new(0);
        Self {
            subscription,
            dataflow_id: NEXT_DATAFLOW_ID.fetch_add(1, Ordering::Relaxed),
            operators_sent: Arc::new(Once::new()),
        }
    }
}

/// The CPU time of the operators of one worker's dataflow, and the clock of
/// the dataflow step being timed.
///
/// The worker's [`StatsCollector`] starts and ends each step here. With live
/// stats, every operator is wrapped in a
/// [`TimedOperator`](crate::operations::timed_operator::TimedOperator) that
/// attributes its part of the step to the operator; the wrappers and the
/// collector share this through an `Rc`, all on the worker's own thread.
pub(crate) struct OperatorCpuTimes {
    /// When the part of the current dataflow step that is attributed to no
    /// one yet began: the start of the step, or the last time within it
    /// that time was attributed to an operator. `None` outside a step.
    unattributed_since: Cell<Option<Instant>>,
    /// Each timed operator's CPU time so far, indexed by operator index.
    /// Empty when only the dataflow's totals are collected, which time no
    /// operator on its own.
    cpu_by_operator: Vec<Cell<Duration>>,
    /// Whether any operator's CPU time grew since the worker last sent its
    /// counters. A worker with nothing new to send sends nothing.
    has_unpublished_cpu_time: Cell<bool>,
}

impl OperatorCpuTimes {
    /// Times for a dataflow of which `timed_operator_count` operators are
    /// timed on their own.
    pub(crate) fn new(timed_operator_count: usize) -> Self {
        Self {
            unattributed_since: Cell::new(None),
            cpu_by_operator: vec![Cell::new(Duration::ZERO); timed_operator_count],
            has_unpublished_cpu_time: Cell::new(false),
        }
    }

    /// Attribute to operator `operator_idx` the time since the current step
    /// began, or since time was last attributed to an operator within it:
    /// this is how an operator's CPU time is measured. Called right after
    /// the operator did work. Does nothing outside a step, where an operator
    /// is only ever dropped.
    pub(crate) fn attribute_elapsed_time_to(&self, operator_idx: Identifier) {
        let Some(unattributed_since) = self.unattributed_since.get() else {
            return;
        };
        let now = Instant::now();
        let cpu = &self.cpu_by_operator[operator_idx];
        cpu.set(cpu.get() + (now - unattributed_since));
        self.unattributed_since.set(Some(now));
        self.has_unpublished_cpu_time.set(true);
    }
}

/// Accumulates one worker's stats for a dataflow, or nothing when the query
/// asked for neither totals nor live stats — in which case every `record_*`
/// is a no-op and no clock is read. Owned by the
/// [`DataFlow`](crate::data_flow::DataFlow) and driven by the worker through
/// `flow.stats()`.
///
/// Counters are kept per operator. [`report`](Self::report) folds them into
/// the dataflow's totals; live stats send them unfolded.
pub struct StatsCollector {
    /// Whether [`report`](Self::report) ships the folded totals.
    reports_totals: bool,
    /// Where [`report`](Self::report) ships the totals for the handle to fold.
    tx: mpsc::Sender<CpuAndIoCounters>,
    /// The live stats of the dataflow, which say who receives this worker's;
    /// `None` when the query did not subscribe.
    live_stats: Option<DataFlowLiveStats>,
    /// One entry per operator of the dataflow, indexed by operator index,
    /// holding its IO counters; its CPU time is in `operator_cpu_times`.
    /// Empty unless totals or live stats are on.
    per_operator: Vec<CpuAndIoCounters>,
    /// CPU time of dataflow steps that was not attributed to an operator.
    unattributed_cpu: Duration,
    /// The clock of the dataflow step being timed and, with live stats, each
    /// operator's CPU time, which the operators' wrappers add to. `None`
    /// when nothing is collected.
    operator_cpu_times: Option<Rc<OperatorCpuTimes>>,
    /// When the worker last sent its counters or found it had nothing new to
    /// send. `None` without live stats.
    last_published: Option<Instant>,
    /// Whether any operator's counters changed since the worker last sent
    /// them. A worker with nothing new sends nothing.
    has_unpublished_changes: bool,
    /// For each operator that sends record batches, its index and the count
    /// of rows it sent, which the operator's sender keeps up to date. Empty
    /// without live stats.
    rows_sent_counters: Vec<(Identifier, Rc<Cell<u64>>)>,
}

impl StatsCollector {
    /// A collector for a dataflow of `operator_count` operators, which keeps
    /// counters only when `reports_totals` is set.
    pub(crate) fn new(
        tx: mpsc::Sender<CpuAndIoCounters>,
        reports_totals: bool,
        operator_count: usize,
    ) -> Self {
        Self {
            reports_totals,
            tx,
            live_stats: None,
            per_operator: if reports_totals {
                vec![CpuAndIoCounters::default(); operator_count]
            } else {
                Vec::new()
            },
            unattributed_cpu: Duration::ZERO,
            // Totals time each step as a whole and no operator on its own.
            operator_cpu_times: reports_totals.then(|| Rc::new(OperatorCpuTimes::new(0))),
            last_published: None,
            has_unpublished_changes: false,
            rows_sent_counters: Vec::new(),
        }
    }

    /// Build a no-op collector for standalone test and benchmark drivers.
    #[cfg(any(test, feature = "test-util"))]
    pub fn disabled() -> Self {
        let (tx, _rx) = mpsc::channel();
        Self::new(tx, false, 0)
    }

    /// Start sending this dataflow's live stats to the subscriber of
    /// `live_stats`.
    ///
    /// `operators` describes each operator, in operator-index order, with its
    /// full type name; the message carries the names without module path and
    /// generics. The first worker of the dataflow to get here sends them as
    /// [`LiveStatsMessage::OperatorsDescription`], and `live_stats`, which
    /// the dataflow's workers share, holds the others back until it has, so
    /// that message comes before any worker's statistics.
    ///
    /// `rows_sent_counters` holds, for each operator that sends record
    /// batches, its index and the count of rows it sent.
    /// `operator_cpu_times` is where the wrappers of the dataflow's
    /// operators add up each operator's CPU time.
    pub(crate) fn enable_live_stats(
        &mut self,
        live_stats: DataFlowLiveStats,
        operators: Vec<OperatorDescription>,
        rows_sent_counters: Vec<(Identifier, Rc<Cell<u64>>)>,
        operator_cpu_times: Rc<OperatorCpuTimes>,
    ) {
        self.per_operator = vec![CpuAndIoCounters::default(); operators.len()];
        self.rows_sent_counters = rows_sent_counters;
        self.operator_cpu_times = Some(operator_cpu_times);
        live_stats.operators_sent.call_once(|| {
            let operators = operators
                .into_iter()
                .map(|operator| {
                    let without_generics = operator
                        .name
                        .split_once('<')
                        .map_or(operator.name, |(before_generics, _)| before_generics);
                    OperatorDescription {
                        name: without_generics
                            .rsplit_once("::")
                            .map_or(without_generics, |(_, last_segment)| last_segment),
                        inputs: operator.inputs,
                        side_inputs: operator.side_inputs,
                        plan_node_id: operator.plan_node_id,
                    }
                })
                .collect();
            (live_stats.subscription.sender)(LiveStatsMessage::OperatorsDescription {
                dataflow_id: live_stats.dataflow_id,
                operators,
            });
        });
        self.last_published = Some(Instant::now());
        self.live_stats = Some(live_stats);
    }

    /// Whether collection is on, so a caller can skip a clock read it would only
    /// hand to a no-op.
    pub fn enabled(&self) -> bool {
        self.reports_totals || self.live_stats.is_some()
    }

    /// The counters of operator `operator_idx`, or `None` when collection is
    /// off. Asking for them marks the worker's counters as changed.
    fn counters_of(&mut self, operator_idx: Identifier) -> Option<&mut CpuAndIoCounters> {
        if !self.enabled() {
            return None;
        }
        self.has_unpublished_changes = true;
        Some(&mut self.per_operator[operator_idx])
    }

    /// Stamp each read with its issue time so its completion can bill the read's
    /// in-flight latency. Shared by the local-filesystem and remote submit paths.
    pub fn stamp_issued<R>(&mut self, requests: &mut [DataFlowRequest<R>]) {
        if self.enabled() {
            let now = Instant::now();
            for request in requests.iter_mut() {
                request.submitted_at = Some(now);
            }
        }
    }

    /// Count local-filesystem operations against the operators that issued
    /// them, total their bytes, and stamp them so their completion can bill
    /// the matching read or write time.
    pub fn record_issued_disk(&mut self, requests: &mut [DataFlowRequest<FsRequest>]) {
        if !self.enabled() {
            return;
        }
        for request in requests.iter() {
            let counters = &mut self.per_operator[request.operator_idx];
            counters.disk_requests += 1;
            counters.disk_bytes += request.request.ready_bytes_len();
        }
        self.has_unpublished_changes = true;
        self.stamp_issued(requests);
    }

    /// Count a remote operation of operator `operator_idx` against the
    /// transports that serve it. Unlike the disk path this is known only
    /// after the requester resolves a GET against the cache or accepts an
    /// upload.
    pub fn record_issued_remote(&mut self, operator_idx: Identifier, split: RemoteSplit) {
        if let Some(counters) = self.counters_of(operator_idx) {
            counters.disk_cache_requests += split.disk_cache_requests;
            counters.disk_cache_bytes += split.disk_cache_bytes;
            counters.http_requests += split.http_requests;
            counters.http_bytes += split.http_bytes;
        }
    }

    /// Bill a completed remote read's in-flight time to operator
    /// `operator_idx`, each piece's wait charged to the tier that served it
    /// (see [`RemoteReadTime`]).
    pub fn record_http_get_time(&mut self, operator_idx: Identifier, time: RemoteReadTime) {
        if let Some(counters) = self.counters_of(operator_idx) {
            counters.http_get_time += time.http;
            counters.http_reissues += time.http_reissues;
            counters.disk_cache_time += time.disk_cache;
        }
    }

    /// Bill one completed HTTP upload of operator `operator_idx` from
    /// submission through response drain.
    pub fn record_http_upload_time(
        &mut self,
        operator_idx: Identifier,
        submitted_at: Option<Instant>,
    ) {
        self.record_elapsed(operator_idx, submitted_at, |counters| {
            &mut counters.http_upload_time
        });
    }

    /// Bill a completed local-filesystem read's in-flight time to operator
    /// `operator_idx`.
    pub fn record_disk_read_time(
        &mut self,
        operator_idx: Identifier,
        submitted_at: Option<Instant>,
    ) {
        self.record_elapsed(operator_idx, submitted_at, |counters| {
            &mut counters.disk_read_time
        });
    }

    /// Bill a completed local-filesystem write's in-flight time to operator
    /// `operator_idx`.
    pub fn record_disk_write_time(
        &mut self,
        operator_idx: Identifier,
        submitted_at: Option<Instant>,
    ) {
        self.record_elapsed(operator_idx, submitted_at, |counters| {
            &mut counters.disk_write_time
        });
    }

    /// Add the time since `submitted_at` to the duration `bucket` picks out
    /// of operator `operator_idx`'s counters. An operation issued while
    /// collection was off carries no `submitted_at` and adds nothing.
    fn record_elapsed(
        &mut self,
        operator_idx: Identifier,
        submitted_at: Option<Instant>,
        bucket: fn(&mut CpuAndIoCounters) -> &mut Duration,
    ) {
        if let (Some(counters), Some(submitted_at)) = (self.counters_of(operator_idx), submitted_at)
        {
            *bucket(counters) += submitted_at.elapsed();
        }
    }

    /// Start timing one dataflow step. With live stats, the wrapper of each
    /// operator that does work in the step attributes its part of the step
    /// to the operator (see
    /// [`OperatorCpuTimes::attribute_elapsed_time_to`]), and
    /// [`finish_cpu_timing`](Self::finish_cpu_timing) counts the rest as
    /// unattributed. Without them no operator is wrapped, and the whole
    /// step is counted as unattributed when it finishes.
    pub(crate) fn start_cpu_timing(&mut self) {
        if let Some(operator_cpu_times) = &self.operator_cpu_times {
            operator_cpu_times
                .unattributed_since
                .set(Some(Instant::now()));
        }
    }

    /// End the dataflow step started by
    /// [`start_cpu_timing`](Self::start_cpu_timing): add the time that was
    /// attributed to no operator to the dataflow's unattributed time, and
    /// send the worker's counters if the subscription's interval has passed
    /// since it last sent them or found nothing new to send. A worker that
    /// goes idle sooner than that keeps what it did last until its next
    /// step.
    pub(crate) fn finish_cpu_timing(&mut self) {
        let Some(unattributed_since) = self
            .operator_cpu_times
            .as_ref()
            .and_then(|operator_cpu_times| operator_cpu_times.unattributed_since.take())
        else {
            return;
        };
        // One clock read serves both: this runs on every step, including the
        // ones in which a worker finds nothing to do.
        let now = Instant::now();
        self.unattributed_cpu += now - unattributed_since;
        let (Some(live_stats), Some(last_published)) = (&self.live_stats, self.last_published)
        else {
            return;
        };
        if now.duration_since(last_published) >= live_stats.subscription.interval {
            self.publish_statistics(false);
        }
    }

    /// Send one [`WorkerDataFlowStats`] message holding every operator's
    /// counters so far. A message that is not the worker's last is sent only
    /// when a counter changed since the previous one. Does nothing without a
    /// subscription.
    fn publish_statistics(&mut self, finished: bool) {
        let (Some(live_stats), Some(operator_cpu_times)) =
            (&self.live_stats, &self.operator_cpu_times)
        else {
            return;
        };
        self.last_published = Some(Instant::now());
        let has_unpublished_cpu_time = operator_cpu_times.has_unpublished_cpu_time.replace(false);
        if !finished && !self.has_unpublished_changes && !has_unpublished_cpu_time {
            return;
        }
        let mut operators: Vec<OperatorStats> = self
            .per_operator
            .iter()
            .zip(&operator_cpu_times.cpu_by_operator)
            .map(|(io_counters, cpu)| OperatorStats {
                cpu_and_io: CpuAndIoCounters {
                    cpu: cpu.get(),
                    ..*io_counters
                },
                rows_sent: None,
            })
            .collect();
        for (operator_idx, rows_sent) in &self.rows_sent_counters {
            operators[*operator_idx].rows_sent = Some(rows_sent.get());
        }
        (live_stats.subscription.sender)(LiveStatsMessage::Statistics(WorkerDataFlowStats {
            dataflow_id: live_stats.dataflow_id,
            worker_idx: WORKER_IDX.get(),
            finished,
            unattributed_cpu: self.unattributed_cpu,
            operators,
        }));
        self.has_unpublished_changes = false;
    }

    /// Ship this worker's final numbers when its dataflow ends: its last
    /// live-stats message, and the totals folded over every operator for the
    /// handle to fold across workers (each a no-op when off).
    pub fn report(&mut self) {
        self.publish_statistics(true);
        if self.reports_totals {
            let mut totals = CpuAndIoCounters::default();
            for counters in &self.per_operator {
                totals.merge(counters);
            }
            totals.cpu += self.unattributed_cpu;
            if let Some(operator_cpu_times) = &self.operator_cpu_times {
                totals.cpu += operator_cpu_times
                    .cpu_by_operator
                    .iter()
                    .map(Cell::get)
                    .sum::<Duration>();
            }
            let _ = self.tx.send(totals);
        }
    }
}
