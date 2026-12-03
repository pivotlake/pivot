// Everything the server reported about one analyzed statement, kept with the
// time each report arrived, so the page can show the statement as it was at
// any moment of its run: now, while it runs, or any earlier moment afterwards.

import type { LiveStatsMessage, WireOperatorCounters, WireOperatorDescription } from "./analysisStream";

// The custom stats a table scan reports about its row groups
// (`parquet-engine/src/reading/scan_live_stats.rs`).
export const ROW_GROUP_READ = "row_group_read";
export const ROW_GROUP_FROM_MEMORY = "row_group_from_memory";
export const ROW_GROUP_PRUNED_BY_STATISTICS = "row_group_pruned_by_statistics";
export const ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER = "row_group_pruned_by_dynamic_filter";
export const ROW_GROUP_PRUNED_BY_DICTIONARY = "row_group_pruned_by_dictionary";
// The planning stats a table scan reports about what it chose from: how many
// files its table holds, how many of them it reads, and how many row groups
// those hold. Each of those row groups is then ruled out by its statistics
// in planning, or read, found in memory or skipped as the scan runs.
export const FILES_IN_TABLE = "files_in_table";
export const FILES_SELECTED = "files_selected";
export const ROW_GROUPS_IN_SELECTED_FILES = "row_groups_in_selected_files";

// How long a stretch the rates of a statement that is still running are
// measured over: its CPU time, rows and bytes during it, divided by its
// length. Workers report every 100 ms and not all at the same instant, so a
// shorter stretch would flicker between them.
const LIVE_RATE_WINDOW_MS = 300;

// How long before the time the backend's reports have got to that stretch
// ends. A worker reports what it did up to 100 ms after doing it, so the
// last moments before then are always missing some workers' work. A stretch
// that reached all the way would count that missing work as idleness and
// show about half the cores that were busy.
const LIVE_REPORT_MARGIN_MS = 150;

// The longest stretch before a worker's report that the CPU time and rows
// the report adds are spread over. A worker that keeps working reports every
// 100 ms, so a report that comes later than this after the one before
// follows a pause, and the pause is not counted as work.
const REPORT_SPREAD_MS = 200;

// The counters of an operator that say what it read and wrote.
const IO_COUNTER_NAMES = [
  "disk_requests",
  "disk_bytes",
  "disk_read_us",
  "disk_write_us",
  "http_requests",
  "http_bytes",
  "http_get_us",
  "http_reissues",
  "http_upload_us",
  "disk_cache_requests",
  "disk_cache_bytes",
  "disk_cache_us",
] as const;

// One node of the statement's plan.
export type RecordedPlanNode = {
  // The node's line of the plan, as `EXPLAIN` prints it.
  description: string;
  // The ids of the nodes whose rows it reads.
  inputs: number[];
};

// One operator of a dataflow. In a dataflow merged by plan node (see
// `RecordedDataflow.mergedByPlanNode`) it is every operator created for one
// node of the plan, as if they were one.
export type RecordedOperator = {
  // The operator's type name, such as `RowGroupFetcher`. For a plan node's
  // operators merged into one, the node's line of the plan.
  name: string;
  // What tells it from another of the same name: `#3` for the dataflow's
  // operator 3, and for a plan node's operators merged into one, for node 3
  // of the plan.
  tag: string;
  // The id of the plan node it was created for. Absent for an operator that
  // no plan node stands for, and when the server did not describe the plan.
  planNode?: number;
  // For a plan node's operators merged into one: those operators, by their
  // indices in the dataflow as the server described it.
  mergedOperators?: number[];
  // The indices of the operators whose output it reads.
  inputs: number[];
  // The indices of the operators whose result it uses without reading it as
  // input: for a join's probe, the last operator of the join's build side.
  sideInputs: number[];
  // Whether the server counts the rows the operator sends. It counts them
  // for an operator whose output is record batches. Unknown, and so false,
  // until a worker first reports on the dataflow.
  countsRowsSent: boolean;
  // The directory of the files the operator reported touching, which for a
  // table scan is the table's. Unknown until it reports a file.
  filesDirectory?: string;
  // What each stat that the planning of its plan node reported adds up to,
  // by the stat's name. A stat whose value is a number stands for that many,
  // and any other for one. Planning happens before the dataflow runs, so
  // these are of the whole run and not of a section of it. On the first of
  // a plan node's operators, and on a plan node's operators merged into one.
  planningStatTotals?: Map<string, number>;
};

// One worker's counters for a dataflow as of one moment. They are totals
// since the dataflow started on the worker.
type WorkerSnapshot = {
  atMs: number;
  // Each operator's CPU time, by operator index.
  cpuUs: Float64Array;
  // How many rows each operator has sent, by operator index. Zero for an
  // operator whose rows are not counted.
  rowsSent: Float64Array;
  // The worker's CPU time in the dataflow: every operator's, and the time
  // that belongs to no single operator.
  totalCpuUs: number;
  unattributedCpuUs: number;
  // The counters of the operators that have done any IO. Most operators
  // never do, so they are kept apart from the CPU times.
  io: WireOperatorCounters[];
};

// Something an operator reported about its own work.
type RecordedCustomStat = {
  atMs: number;
  worker: number;
  operator: number;
  name: string;
};

export type RecordedDataflow = {
  // When the server described the dataflow, which is right before it ran.
  startedAtMs: number;
  operators: RecordedOperator[];
  // Each worker's snapshots, oldest first, by worker index.
  snapshotsByWorker: Map<number, WorkerSnapshot[]>;
  // When each worker sent its last message for the dataflow.
  finishedAtMsByWorker: Map<number, number>;
  // Oldest first.
  customStats: RecordedCustomStat[];
  // The same dataflow with the operators created for each plan node merged
  // into one. Absent when the server did not describe the statement's plan,
  // and on a merged dataflow itself.
  mergedByPlanNode?: PlanNodeMerge;
};

// A dataflow with the operators created for each plan node merged into one,
// which holds what those operators did together. An operator that no plan
// node stands for stays an operator of its own.
export type PlanNodeMerge = {
  dataflow: RecordedDataflow;
  // Where each operator of the dataflow as the server described it went: the
  // index of the merged operator that holds it.
  mergedIndexOfOperator: number[];
  // Whether the rows each of those operators sends count as rows of its
  // merged operator. They do unless another operator of the same plan node
  // takes them: a join's node holds the operators that prepare its build
  // side as well as its probe, and only the probe's rows leave the node.
  sendsRowsOutOfPlanNode: boolean[];
};

export type Recording = {
  // The nodes of the statement's plan, by their ids. Absent when the server
  // did not describe the plan.
  planNodes?: RecordedPlanNode[];
  // In the order they ran.
  dataflows: RecordedDataflow[];
  // The same dataflows, by the ids the server tells them apart by.
  dataflowsById: Map<number, RecordedDataflow>;
  // How many row groups the statement's planning ruled out by their
  // statistics, by the directory of their file.
  rowGroupsPrunedInPlanning: Map<string, number>;
  // What each planning stat adds up to, by the id of the plan node it was
  // reported for and then by the stat's name.
  planningStatTotalsByPlanNode: Map<number, Map<string, number>>;
  // How far into the run the backend's reports have got: the time of its
  // latest report or of its clock, whichever came last. Everything the
  // server reported before then is in the recording.
  reportedUntilMs: number;
};

export function createRecording(): Recording {
  return {
    dataflows: [],
    dataflowsById: new Map(),
    rowGroupsPrunedInPlanning: new Map(),
    planningStatTotalsByPlanNode: new Map(),
    reportedUntilMs: 0,
  };
}

// The totals of the planning stats reported for plan node `planNode`, which
// later planning stats for the node are added to.
function readPlanningStatTotals(recording: Recording, planNode: number): Map<string, number> {
  let totals = recording.planningStatTotalsByPlanNode.get(planNode);
  if (!totals) {
    totals = new Map();
    recording.planningStatTotalsByPlanNode.set(planNode, totals);
  }
  return totals;
}

// The directory a file is in, from the location a scan names it by:
// `lineitem` for `/datasets/tpch/sf100/lineitem/part-0.parquet`.
function readFilesDirectory(statValue: unknown): string | undefined {
  const file = (statValue as { file?: unknown } | null)?.file;
  if (typeof file !== "string") return undefined;
  const segments = file.split("/").filter((segment) => segment !== "");
  return segments.length >= 2 ? segments[segments.length - 2] : undefined;
}

// Adds one live-stats message, which arrived `atMs` after the statement was
// sent, to the recording.
export function recordLiveStats(recording: Recording, atMs: number, message: LiveStatsMessage): void {
  recording.reportedUntilMs = atMs;
  if (message.type === "planning_stat") {
    const directory = readFilesDirectory(message.value);
    if (message.name === ROW_GROUP_PRUNED_BY_STATISTICS && directory !== undefined) {
      const prunedSoFar = recording.rowGroupsPrunedInPlanning.get(directory) ?? 0;
      recording.rowGroupsPrunedInPlanning.set(directory, prunedSoFar + 1);
    }
    if (message.plan_node !== null) {
      const totals = readPlanningStatTotals(recording, message.plan_node);
      const reported = typeof message.value === "number" ? message.value : 1;
      totals.set(message.name, (totals.get(message.name) ?? 0) + reported);
    }
    return;
  }
  if (message.type === "plan_description") {
    recording.planNodes = message.nodes.map((node) => ({ description: node.description, inputs: node.inputs }));
    return;
  }
  if (message.type === "operators_description") {
    const isFirstOfPlanNode = (planNode: number, operatorIndex: number) =>
      message.operators.findIndex((other) => other.plan_node === planNode) === operatorIndex;
    const operators = message.operators.map(
      (operator, operatorIndex): RecordedOperator => ({
        name: operator.name,
        tag: `#${operatorIndex}`,
        planNode: operator.plan_node ?? undefined,
        planningStatTotals:
          operator.plan_node !== null && isFirstOfPlanNode(operator.plan_node, operatorIndex)
            ? readPlanningStatTotals(recording, operator.plan_node)
            : undefined,
        inputs: operator.inputs,
        sideInputs: operator.side_inputs,
        countsRowsSent: false,
      }),
    );
    const dataflow = createDataflow(atMs, operators);
    if (recording.planNodes) {
      dataflow.mergedByPlanNode = mergeOperatorsByPlanNode(atMs, message.operators, recording.planNodes);
      for (const merged of dataflow.mergedByPlanNode.dataflow.operators) {
        if (merged.planNode !== undefined) {
          merged.planningStatTotals = readPlanningStatTotals(recording, merged.planNode);
        }
      }
    }
    recording.dataflows.push(dataflow);
    recording.dataflowsById.set(message.dataflow, dataflow);
    return;
  }

  const dataflow = recording.dataflowsById.get(message.dataflow);
  if (!dataflow) {
    throw new Error(`the server reported on dataflow ${message.dataflow} before describing its operators`);
  }
  const merge = dataflow.mergedByPlanNode;
  if (message.type === "custom_stat") {
    const filesDirectory = readFilesDirectory(message.value);
    const recordCustomStat = (reportedIn: RecordedDataflow, operator: number) => {
      reportedIn.customStats.push({ atMs, worker: message.worker, operator, name: message.name });
      reportedIn.operators[operator].filesDirectory ??= filesDirectory;
    };
    recordCustomStat(dataflow, message.operator);
    if (merge) recordCustomStat(merge.dataflow, merge.mergedIndexOfOperator[message.operator]);
    return;
  }

  const cpuUs = new Float64Array(dataflow.operators.length);
  const rowsSent = new Float64Array(dataflow.operators.length);
  let totalCpuUs = message.unattributed_cpu_us;
  const io: WireOperatorCounters[] = [];
  for (const counters of message.operators) {
    const operatorCpuUs = counters.cpu_us ?? 0;
    cpuUs[counters.operator] = operatorCpuUs;
    totalCpuUs += operatorCpuUs;
    // The count is null for an operator whose rows are not counted, and left
    // out, like any counter, while it is zero.
    if (counters.rows_sent !== null) {
      dataflow.operators[counters.operator].countsRowsSent = true;
      rowsSent[counters.operator] = counters.rows_sent ?? 0;
      if (merge?.sendsRowsOutOfPlanNode[counters.operator]) {
        merge.dataflow.operators[merge.mergedIndexOfOperator[counters.operator]].countsRowsSent = true;
      }
    }
    if (IO_COUNTER_NAMES.some((name) => counters[name] !== undefined)) {
      io.push(counters);
    }
  }
  const snapshot: WorkerSnapshot = {
    atMs,
    cpuUs,
    rowsSent,
    totalCpuUs,
    unattributedCpuUs: message.unattributed_cpu_us,
    io,
  };
  addWorkerSnapshot(dataflow, message.worker, snapshot, message.finished);
  if (merge) {
    addWorkerSnapshot(merge.dataflow, message.worker, mergeSnapshotByPlanNode(merge, snapshot), message.finished);
  }
}

function createDataflow(startedAtMs: number, operators: RecordedOperator[]): RecordedDataflow {
  return { startedAtMs, operators, snapshotsByWorker: new Map(), finishedAtMsByWorker: new Map(), customStats: [] };
}

// Adds what one worker reported about the dataflow, and whether that was its
// last report.
function addWorkerSnapshot(dataflow: RecordedDataflow, worker: number, snapshot: WorkerSnapshot, isLast: boolean) {
  let snapshots = dataflow.snapshotsByWorker.get(worker);
  if (!snapshots) {
    snapshots = [];
    dataflow.snapshotsByWorker.set(worker, snapshots);
  }
  snapshots.push(snapshot);
  if (isLast) {
    dataflow.finishedAtMsByWorker.set(worker, snapshot.atMs);
  }
}

// The dataflow the server described with `operators`, with the operators
// created for each of `planNodes` merged into one. The merged operators are
// in the order their first operators are in. One reads another where any of
// its operators reads any of the other's.
function mergeOperatorsByPlanNode(
  startedAtMs: number,
  operators: WireOperatorDescription[],
  planNodes: RecordedPlanNode[],
): PlanNodeMerge {
  const merged: RecordedOperator[] = [];
  // Where each plan node's operators went, and which operators they are.
  const mergedByPlanNode = new Map<number, { mergedIndex: number; operators: number[] }>();
  const mergedIndexOfOperator = operators.map((operator, operatorIndex) => {
    const planNode = operator.plan_node;
    if (planNode === null) {
      merged.push({ name: operator.name, tag: "", inputs: [], sideInputs: [], countsRowsSent: false });
      return merged.length - 1;
    }
    const existing = mergedByPlanNode.get(planNode);
    if (existing) {
      existing.operators.push(operatorIndex);
      return existing.mergedIndex;
    }
    const mergedOperators = [operatorIndex];
    mergedByPlanNode.set(planNode, { mergedIndex: merged.length, operators: mergedOperators });
    merged.push({
      name: planNodes[planNode].description,
      tag: `#${planNode}`,
      planNode,
      mergedOperators,
      inputs: [],
      sideInputs: [],
      countsRowsSent: false,
    });
    return merged.length - 1;
  });

  // Every input is added before any side input, so that a merged operator
  // that both reads another and uses its result is drawn as reading it.
  const addReads = (pickRead: (operator: WireOperatorDescription) => number[], isSideInput: boolean) => {
    operators.forEach((operator, operatorIndex) => {
      const readerIndex = mergedIndexOfOperator[operatorIndex];
      const reader = merged[readerIndex];
      for (const read of pickRead(operator)) {
        const readIndex = mergedIndexOfOperator[read];
        if (readIndex === readerIndex || reader.inputs.includes(readIndex) || reader.sideInputs.includes(readIndex)) {
          continue;
        }
        (isSideInput ? reader.sideInputs : reader.inputs).push(readIndex);
      }
    });
  };
  addReads((operator) => operator.inputs, false);
  addReads((operator) => operator.side_inputs, true);

  const sendsRowsOutOfPlanNode = operators.map((_, operatorIndex) =>
    operators.every(
      (reader, readerIndex) =>
        mergedIndexOfOperator[readerIndex] !== mergedIndexOfOperator[operatorIndex] ||
        !(reader.inputs.includes(operatorIndex) || reader.side_inputs.includes(operatorIndex)),
    ),
  );
  return { dataflow: createDataflow(startedAtMs, merged), mergedIndexOfOperator, sendsRowsOutOfPlanNode };
}

// What a worker reported about a dataflow's operators, as a report about the
// dataflow merged by plan node: each merged operator has the CPU time and IO
// of its operators together, and the rows of those that send theirs out of
// the plan node.
function mergeSnapshotByPlanNode(merge: PlanNodeMerge, snapshot: WorkerSnapshot): WorkerSnapshot {
  const mergedCount = merge.dataflow.operators.length;
  const cpuUs = new Float64Array(mergedCount);
  const rowsSent = new Float64Array(mergedCount);
  merge.mergedIndexOfOperator.forEach((mergedIndex, operator) => {
    cpuUs[mergedIndex] += snapshot.cpuUs[operator];
    if (merge.sendsRowsOutOfPlanNode[operator]) rowsSent[mergedIndex] += snapshot.rowsSent[operator];
  });
  const ioByMergedIndex = new Map<number, WireOperatorCounters>();
  for (const counters of snapshot.io) {
    const mergedIndex = merge.mergedIndexOfOperator[counters.operator];
    let mergedCounters = ioByMergedIndex.get(mergedIndex);
    if (!mergedCounters) {
      mergedCounters = { operator: mergedIndex };
      ioByMergedIndex.set(mergedIndex, mergedCounters);
    }
    for (const name of IO_COUNTER_NAMES) {
      const counter = counters[name];
      if (counter !== undefined) mergedCounters[name] = (mergedCounters[name] ?? 0) + counter;
    }
  }
  return { ...snapshot, cpuUs, rowsSent, io: [...ioByMergedIndex.values()] };
}

// The index of the last of `items`, which are ordered by `atMs`, that is not
// after `atMs`, or -1 when all of them are.
function findLastIndexAt(items: { atMs: number }[], atMs: number): number {
  let low = 0;
  let high = items.length;
  while (low < high) {
    const middle = (low + high) >> 1;
    if (items[middle].atMs <= atMs) low = middle + 1;
    else high = middle;
  }
  return low - 1;
}

// What a worker had reported by `atMs`, or nothing if it had not reported.
function findSnapshotAt(snapshots: WorkerSnapshot[], atMs: number): WorkerSnapshot | undefined {
  return snapshots[findLastIndexAt(snapshots, atMs)];
}

// The stretch a running statement's rates are measured over: the latest one
// that every working worker has reported on.
export function findLiveRateSection(recording: Recording): Section {
  const everyWorkerReportedUntilMs = recording.reportedUntilMs - LIVE_REPORT_MARGIN_MS;
  return { startMs: everyWorkerReportedUntilMs - LIVE_RATE_WINDOW_MS, endMs: everyWorkerReportedUntilMs };
}

// Every worker that ran any of the statement's dataflows, in order.
export function listWorkers(recording: Recording): number[] {
  const workers = new Set<number>();
  for (const dataflow of recording.dataflows) {
    for (const worker of dataflow.snapshotsByWorker.keys()) workers.add(worker);
  }
  return [...workers].sort((left, right) => left - right);
}

// The dataflow that was running at `atMs`: the latest one that had started.
// Before the first has started it is the first.
export function findDataflowAt(recording: Recording, atMs: number): number {
  let running = 0;
  recording.dataflows.forEach((dataflow, index) => {
    if (dataflow.startedAtMs <= atMs) running = index;
  });
  return running;
}

// What an operator did, added up over some workers.
export type OperatorTotals = {
  cpuUs: number;
  // Rows it sent to the operators that read it. Zero for an operator whose
  // rows are not counted (see `RecordedOperator.countsRowsSent`).
  rowsSent: number;
  // Fetches over HTTP: what an object store such as S3 is read through.
  httpRequests: number;
  httpBytes: number;
  httpWaitUs: number;
  httpReissues: number;
  // Reads of remote files answered from the server's cache of them on disk.
  diskCacheRequests: number;
  diskCacheBytes: number;
  diskCacheWaitUs: number;
  // Reads and writes of local files.
  diskRequests: number;
  diskBytes: number;
  diskWaitUs: number;
};

function createEmptyTotals(): OperatorTotals {
  return {
    cpuUs: 0,
    rowsSent: 0,
    httpRequests: 0,
    httpBytes: 0,
    httpWaitUs: 0,
    httpReissues: 0,
    diskCacheRequests: 0,
    diskCacheBytes: 0,
    diskCacheWaitUs: 0,
    diskRequests: 0,
    diskBytes: 0,
    diskWaitUs: 0,
  };
}

// A stretch of the statement's run, in milliseconds since it was sent.
export type Section = { startMs: number; endMs: number };

// Every operator's IO counters over `workers` as their reports had them by
// `atMs`. CPU time and rows are left at zero: `sumSectionTotals` adds them.
function sumReportedIoAt(dataflow: RecordedDataflow, workers: ReadonlySet<number>, atMs: number): OperatorTotals[] {
  const operators = dataflow.operators.map(createEmptyTotals);
  for (const [worker, snapshots] of dataflow.snapshotsByWorker) {
    if (!workers.has(worker)) continue;
    const snapshot = findSnapshotAt(snapshots, atMs);
    if (!snapshot) continue;
    for (const counters of snapshot.io) {
      const totals = operators[counters.operator];
      totals.httpRequests += counters.http_requests ?? 0;
      totals.httpBytes += counters.http_bytes ?? 0;
      totals.httpWaitUs += (counters.http_get_us ?? 0) + (counters.http_upload_us ?? 0);
      totals.httpReissues += counters.http_reissues ?? 0;
      totals.diskCacheRequests += counters.disk_cache_requests ?? 0;
      totals.diskCacheBytes += counters.disk_cache_bytes ?? 0;
      totals.diskCacheWaitUs += counters.disk_cache_us ?? 0;
      totals.diskRequests += counters.disk_requests ?? 0;
      totals.diskBytes += counters.disk_bytes ?? 0;
      totals.diskWaitUs += (counters.disk_read_us ?? 0) + (counters.disk_write_us ?? 0);
    }
  }
  return operators;
}

// A worker's CPU times and row counts at a moment between two of its
// reports. A report says how much CPU time the worker had used and how many
// rows it had sent by then, not when, so what one report adds to the one
// before is spread evenly over the stretch before it, up to
// `REPORT_SPREAD_MS` long. A worker's first report is spread no further back
// than the dataflow's start: nothing of it was done before then, and a
// stretch reaching back before the run would put part of the report outside
// the run, where no section counts it.
type CounterEstimate = {
  // The worker's latest report by that moment, if it had made one.
  reported?: WorkerSnapshot;
  // Its next report, if it made another.
  next?: WorkerSnapshot;
  // How much of what the next report adds is counted as already done at
  // that moment, from 0 to 1.
  shareOfNext: number;
};

function estimateCountersAt(dataflow: RecordedDataflow, snapshots: WorkerSnapshot[], atMs: number): CounterEstimate {
  const reportedIndex = findLastIndexAt(snapshots, atMs);
  const reported: WorkerSnapshot | undefined = snapshots[reportedIndex];
  const next: WorkerSnapshot | undefined = snapshots[reportedIndex + 1];
  if (!next) return { reported, shareOfNext: 0 };
  const spreadStartMs = Math.max(reported ? reported.atMs : dataflow.startedAtMs, next.atMs - REPORT_SPREAD_MS);
  const shareOfNext = Math.max(0, (atMs - spreadStartMs) / (next.atMs - spreadStartMs));
  return { reported, next, shareOfNext };
}

// One of the estimate's counters, which `read` picks out of a report.
function readEstimatedCounter(estimate: CounterEstimate, read: (snapshot: WorkerSnapshot) => number): number {
  const reported = estimate.reported ? read(estimate.reported) : 0;
  if (!estimate.next) return reported;
  return reported + (read(estimate.next) - reported) * estimate.shareOfNext;
}

// How much one worker's counter grew during `section`: the CPU time it used
// or the rows it sent then. `read` picks the counter out of a report.
function measureGrowthIn(
  dataflow: RecordedDataflow,
  snapshots: WorkerSnapshot[],
  section: Section,
  read: (snapshot: WorkerSnapshot) => number,
) {
  return (
    readEstimatedCounter(estimateCountersAt(dataflow, snapshots, section.endMs), read) -
    readEstimatedCounter(estimateCountersAt(dataflow, snapshots, section.startMs), read)
  );
}

// What every operator did during `section`, added up over `workers`, and the
// CPU time those workers spent in the dataflow then that belongs to no
// operator.
function sumSectionTotals(
  dataflow: RecordedDataflow,
  workers: ReadonlySet<number>,
  section: Section,
): { operators: OperatorTotals[]; unattributedCpuUs: number } {
  const atStart = sumReportedIoAt(dataflow, workers, section.startMs);
  const operators = sumReportedIoAt(dataflow, workers, section.endMs);
  operators.forEach((totals, operator) => {
    for (const counter of Object.keys(totals) as (keyof OperatorTotals)[]) {
      totals[counter] -= atStart[operator][counter];
    }
  });
  let unattributedCpuUs = 0;
  for (const [worker, snapshots] of dataflow.snapshotsByWorker) {
    if (!workers.has(worker)) continue;
    unattributedCpuUs += measureGrowthIn(dataflow, snapshots, section, (snapshot) => snapshot.unattributedCpuUs);
    operators.forEach((totals, operator) => {
      totals.cpuUs += measureGrowthIn(dataflow, snapshots, section, (snapshot) => snapshot.cpuUs[operator]);
      totals.rowsSent += measureGrowthIn(dataflow, snapshots, section, (snapshot) => snapshot.rowsSent[operator]);
    });
  }
  return { operators, unattributedCpuUs };
}

function sumIoBytes(totals: OperatorTotals): number {
  return totals.httpBytes + totals.diskCacheBytes + totals.diskBytes;
}

// One operator during one section of the run, over the workers looked at.
export type OperatorState = {
  // What it did during the section.
  totals: OperatorTotals;
  // How many cores' worth of CPU it used, on average over the stretch its
  // rates are measured over.
  coresBusy: number;
  // Rows a second it sent over that stretch.
  rowsPerSecond: number;
  // Bytes a second it read or wrote over that stretch, over HTTP, from the
  // disk cache and from local files together.
  ioBytesPerSecond: number;
  // The share of one core each of the dataflow's workers spent in the
  // operator over that stretch, in the order of `DataflowState.workers`.
  // This covers every worker, looked at or not.
  coresBusyByWorker: number[];
  // How many times it reported each custom stat during the section, by the
  // stat's name.
  customStatCounts: Map<string, number>;
};

// One dataflow during one section of the run.
export type DataflowState = {
  // The workers that had reported on the dataflow by the end of the
  // recording, in order.
  workers: number[];
  operators: OperatorState[];
  // CPU time the workers looked at spent in the dataflow during the section:
  // all of it, and the part that belongs to no operator.
  totalCpuUs: number;
  unattributedCpuUs: number;
  // How many cores' worth of CPU the workers looked at used, on average over
  // the stretch rates are measured over.
  coresBusy: number;
  // The share of one core each worker used over that stretch, in the order
  // of `workers`.
  coresBusyByWorker: number[];
  // Which of `workers` had finished the dataflow by the section's end.
  finishedWorkers: Set<number>;
};

// What the dataflow did during `section`, added up over `lookedAtWorkers`.
//
// Rates (cores busy, bytes a second) are averages over `rateSection`. For a
// statement that is still running that is the last moments before now, so
// the rates say what is happening now while the totals cover the run so far.
// For a section picked from a finished run it is the section itself.
export function readDataflowState(
  dataflow: RecordedDataflow,
  lookedAtWorkers: ReadonlySet<number>,
  section: Section,
  rateSection: Section,
): DataflowState {
  const inSection = sumSectionTotals(dataflow, lookedAtWorkers, section);
  const isRateOverSection = rateSection.startMs === section.startMs && rateSection.endMs === section.endMs;
  const inRateSection = isRateOverSection ? inSection : sumSectionTotals(dataflow, lookedAtWorkers, rateSection);
  const rateUs = (rateSection.endMs - rateSection.startMs) * 1000;

  const workers = [...dataflow.snapshotsByWorker.keys()].sort((left, right) => left - right);
  const workerSnapshots = workers.map((worker) => dataflow.snapshotsByWorker.get(worker) as WorkerSnapshot[]);

  // The stats reported after the section's start and by its end.
  const firstStatIndex = findLastIndexAt(dataflow.customStats, section.startMs) + 1;
  const lastStatIndex = findLastIndexAt(dataflow.customStats, section.endMs);
  const customStatCounts = dataflow.operators.map(() => new Map<string, number>());
  for (let index = firstStatIndex; index <= lastStatIndex; index += 1) {
    const stat = dataflow.customStats[index];
    if (!lookedAtWorkers.has(stat.worker)) continue;
    const counts = customStatCounts[stat.operator];
    counts.set(stat.name, (counts.get(stat.name) ?? 0) + 1);
  }

  const operators = inSection.operators.map(
    (totals, operator): OperatorState => ({
      totals,
      coresBusy: inRateSection.operators[operator].cpuUs / rateUs,
      rowsPerSecond: inRateSection.operators[operator].rowsSent / (rateUs / 1_000_000),
      ioBytesPerSecond: sumIoBytes(inRateSection.operators[operator]) / (rateUs / 1_000_000),
      coresBusyByWorker: workerSnapshots.map(
        (snapshots) => measureGrowthIn(dataflow, snapshots, rateSection, (snapshot) => snapshot.cpuUs[operator]) / rateUs,
      ),
      customStatCounts: customStatCounts[operator],
    }),
  );

  const sumOperatorsCpuUs = (totals: OperatorTotals[]) => totals.reduce((sum, each) => sum + each.cpuUs, 0);
  const finishedWorkers = new Set<number>();
  for (const [worker, finishedAtMs] of dataflow.finishedAtMsByWorker) {
    if (finishedAtMs <= section.endMs) finishedWorkers.add(worker);
  }
  return {
    workers,
    operators,
    totalCpuUs: sumOperatorsCpuUs(inSection.operators) + inSection.unattributedCpuUs,
    unattributedCpuUs: inSection.unattributedCpuUs,
    coresBusy: (sumOperatorsCpuUs(inRateSection.operators) + inRateSection.unattributedCpuUs) / rateUs,
    coresBusyByWorker: workerSnapshots.map(
      (snapshots) => measureGrowthIn(dataflow, snapshots, rateSection, (snapshot) => snapshot.totalCpuUs) / rateUs,
    ),
    finishedWorkers,
  };
}

// What one worker did in one operator during one section.
export type OperatorWorkerTotals = { worker: number; totals: OperatorTotals };

// What operator `operator` of the dataflow did during `section` on each of
// the dataflow's workers apart, in the order of `DataflowState.workers`.
export function readOperatorByWorker(
  dataflow: RecordedDataflow,
  operator: number,
  section: Section,
): OperatorWorkerTotals[] {
  return [...dataflow.snapshotsByWorker.keys()]
    .sort((left, right) => left - right)
    .map((worker) => ({
      worker,
      totals: sumSectionTotals(dataflow, new Set([worker]), section).operators[operator],
    }));
}

// How many cores' worth of CPU `lookedAtWorkers` used through the statement:
// its first `durationMs` cut into `sampleCount` equal stretches, and for each
// the CPU time spent in it, over every dataflow, divided by its length.
export function sampleCoresBusy(
  recording: Recording,
  lookedAtWorkers: ReadonlySet<number>,
  durationMs: number,
  sampleCount: number,
): number[] {
  const sampleMs = durationMs / sampleCount;
  const cpuUsAtEdge = new Float64Array(sampleCount + 1);
  for (const dataflow of recording.dataflows) {
    for (const [worker, snapshots] of dataflow.snapshotsByWorker) {
      if (!lookedAtWorkers.has(worker)) continue;
      for (let edge = 0; edge <= sampleCount; edge += 1) {
        cpuUsAtEdge[edge] += readEstimatedCounter(
          estimateCountersAt(dataflow, snapshots, edge * sampleMs),
          (snapshot) => snapshot.totalCpuUs,
        );
      }
    }
  }
  return Array.from(
    { length: sampleCount },
    (_, sample) => (cpuUsAtEdge[sample + 1] - cpuUsAtEdge[sample]) / (sampleMs * 1000),
  );
}
