// Everything the server reported about one analyzed statement, kept with the
// time each report arrived, so the page can show the statement as it was at
// any moment of its run: now, while it runs, or any earlier moment afterwards.

import type { LiveStatsMessage, WireOperatorCounters } from "./analysisStream";

// The custom stats a table scan reports about its row groups
// (`parquet-engine/src/reading/scan_live_stats.rs`).
export const ROW_GROUP_READ = "row_group_read";
export const ROW_GROUP_FROM_MEMORY = "row_group_from_memory";
export const ROW_GROUP_PRUNED_BY_STATISTICS = "row_group_pruned_by_statistics";
export const ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER = "row_group_pruned_by_dynamic_filter";
export const ROW_GROUP_PRUNED_BY_DICTIONARY = "row_group_pruned_by_dictionary";

// How far back an operator's rate "now" looks: its CPU time and bytes over
// this long, divided by it. Workers report every 100 ms and not all at the
// same instant, so a shorter window would flicker between them.
const RATE_WINDOW_MS = 300;

// The longest stretch before a worker's report that the CPU time the report
// adds is spread over. A worker that keeps working reports every 100 ms, so
// a report that comes later than this after the one before follows a pause,
// and the pause is not counted as work.
const REPORT_SPREAD_MS = 200;

// One operator of a dataflow.
export type RecordedOperator = {
  // The operator's type name, such as `RowGroupFetcher`.
  name: string;
  // The indices of the operators whose output it reads.
  inputs: number[];
  // The indices of the operators whose result it uses without reading it as
  // input: for a join's probe, the last operator of the join's build side.
  sideInputs: number[];
  // The directory of the files the operator reported touching, which for a
  // table scan is the table's. Unknown until it reports a file.
  filesDirectory?: string;
};

// One worker's counters for a dataflow as of one moment. They are totals
// since the dataflow started on the worker.
type WorkerSnapshot = {
  atMs: number;
  // Each operator's CPU time, by operator index.
  cpuUs: Float64Array;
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
};

export type Recording = {
  // In the order they ran.
  dataflows: RecordedDataflow[];
  // How many row groups the statement's planning ruled out by their
  // statistics, by the directory of their file.
  rowGroupsPrunedInPlanning: Map<string, number>;
  // When the latest report arrived.
  lastReportAtMs: number;
};

export function createRecording(): Recording {
  return { dataflows: [], rowGroupsPrunedInPlanning: new Map(), lastReportAtMs: 0 };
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
  recording.lastReportAtMs = atMs;
  if (message.type === "planning_stat") {
    const directory = readFilesDirectory(message.value);
    if (message.name === ROW_GROUP_PRUNED_BY_STATISTICS && directory !== undefined) {
      const prunedSoFar = recording.rowGroupsPrunedInPlanning.get(directory) ?? 0;
      recording.rowGroupsPrunedInPlanning.set(directory, prunedSoFar + 1);
    }
    return;
  }
  if (message.type === "operators_description") {
    recording.dataflows.push({
      startedAtMs: atMs,
      operators: message.operators.map((operator) => ({
        name: operator.name,
        inputs: operator.inputs,
        sideInputs: operator.side_inputs,
      })),
      snapshotsByWorker: new Map(),
      finishedAtMsByWorker: new Map(),
      customStats: [],
    });
    return;
  }

  // The server describes a dataflow before it sends anything else about it.
  const dataflow = recording.dataflows[recording.dataflows.length - 1];
  if (message.type === "custom_stat") {
    dataflow.customStats.push({
      atMs,
      worker: message.worker,
      operator: message.operator,
      name: message.name,
    });
    const operator = dataflow.operators[message.operator];
    operator.filesDirectory ??= readFilesDirectory(message.value);
    return;
  }

  const cpuUs = new Float64Array(dataflow.operators.length);
  let totalCpuUs = message.unattributed_cpu_us;
  const io: WireOperatorCounters[] = [];
  for (const counters of message.operators) {
    const operatorCpuUs = counters.cpu_us ?? 0;
    cpuUs[counters.operator] = operatorCpuUs;
    totalCpuUs += operatorCpuUs;
    // Beyond its index and its CPU time, all an operator has is IO.
    const fieldCount = Object.keys(counters).length;
    if (fieldCount > (counters.cpu_us === undefined ? 1 : 2)) {
      io.push(counters);
    }
  }
  let snapshots = dataflow.snapshotsByWorker.get(message.worker);
  if (!snapshots) {
    snapshots = [];
    dataflow.snapshotsByWorker.set(message.worker, snapshots);
  }
  snapshots.push({ atMs, cpuUs, totalCpuUs, unattributedCpuUs: message.unattributed_cpu_us, io });
  if (message.finished) {
    dataflow.finishedAtMsByWorker.set(message.worker, atMs);
  }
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

// Every operator's totals over `workers` as of `atMs`, and the CPU time of
// those workers that belongs to no operator.
function sumTotalsAt(
  dataflow: RecordedDataflow,
  workers: ReadonlySet<number>,
  atMs: number,
): { operators: OperatorTotals[]; unattributedCpuUs: number } {
  const operators = dataflow.operators.map(createEmptyTotals);
  let unattributedCpuUs = 0;
  for (const [worker, snapshots] of dataflow.snapshotsByWorker) {
    if (!workers.has(worker)) continue;
    const snapshot = findSnapshotAt(snapshots, atMs);
    if (!snapshot) continue;
    unattributedCpuUs += snapshot.unattributedCpuUs;
    snapshot.cpuUs.forEach((operatorCpuUs, operator) => {
      operators[operator].cpuUs += operatorCpuUs;
    });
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
  return { operators, unattributedCpuUs };
}

// A worker's CPU counters at a moment between two of its reports. A report
// says how much CPU time the worker had used by then, not when it used it,
// so the time between two reports is spread evenly over the stretch before
// the later one, up to `REPORT_SPREAD_MS` long.
type CpuEstimate = {
  // The worker's latest report by that moment, if it had made one.
  reported?: WorkerSnapshot;
  // Its next report, if it made another.
  next?: WorkerSnapshot;
  // How much of the CPU time between the two reports is counted as already
  // used at that moment, from 0 to 1.
  shareOfNext: number;
};

function estimateCpuAt(snapshots: WorkerSnapshot[], atMs: number): CpuEstimate {
  const reportedIndex = findLastIndexAt(snapshots, atMs);
  const reported: WorkerSnapshot | undefined = snapshots[reportedIndex];
  const next: WorkerSnapshot | undefined = snapshots[reportedIndex + 1];
  if (!next) return { reported, shareOfNext: 0 };
  const spreadStartMs = Math.max(reported ? reported.atMs : -Infinity, next.atMs - REPORT_SPREAD_MS);
  const shareOfNext = Math.max(0, (atMs - spreadStartMs) / (next.atMs - spreadStartMs));
  return { reported, next, shareOfNext };
}

// One of the estimate's CPU counters, which `read` picks out of a report.
function readEstimatedCpuUs(estimate: CpuEstimate, read: (snapshot: WorkerSnapshot) => number): number {
  const reportedCpuUs = estimate.reported ? read(estimate.reported) : 0;
  if (!estimate.next) return reportedCpuUs;
  return reportedCpuUs + (read(estimate.next) - reportedCpuUs) * estimate.shareOfNext;
}

// One operator as it was at one moment, over the workers being looked at.
export type OperatorState = {
  totals: OperatorTotals;
  // How many cores' worth of CPU the operator was using at that moment.
  coresBusy: number;
  // Bytes a second it was reading or writing at that moment, over HTTP, from
  // the disk cache and from local files together.
  ioBytesPerSecond: number;
  // The share of one core each of the dataflow's workers was spending in the
  // operator at that moment, in the order of `DataflowState.workers`. This
  // covers every worker, looked at or not.
  coresBusyByWorker: number[];
  // How many times it had reported each custom stat, by the stat's name.
  customStatCounts: Map<string, number>;
};

// One dataflow as it was at one moment.
export type DataflowState = {
  // The workers that had reported on the dataflow by the end of the
  // recording, in order.
  workers: number[];
  operators: OperatorState[];
  // CPU time of the workers being looked at: all of it, and the part that
  // belongs to no operator.
  totalCpuUs: number;
  unattributedCpuUs: number;
  // How many cores' worth of CPU the workers being looked at were using.
  coresBusy: number;
  // The share of one core each worker was using, in the order of `workers`.
  coresBusyByWorker: number[];
  // Which of `workers` had finished the dataflow.
  finishedWorkers: Set<number>;
};

// The dataflow as it was `atMs` after the statement was sent, its totals
// added up over `lookedAtWorkers`.
export function readDataflowState(
  dataflow: RecordedDataflow,
  lookedAtWorkers: ReadonlySet<number>,
  atMs: number,
): DataflowState {
  const windowStartMs = atMs - RATE_WINDOW_MS;
  const windowUs = RATE_WINDOW_MS * 1000;
  const now = sumTotalsAt(dataflow, lookedAtWorkers, atMs);
  const before = sumTotalsAt(dataflow, lookedAtWorkers, windowStartMs);

  const workers = [...dataflow.snapshotsByWorker.keys()].sort((left, right) => left - right);
  // Each worker's CPU counters at both ends of the window, found once.
  const workerWindows = workers.map((worker) => {
    const snapshots = dataflow.snapshotsByWorker.get(worker) as WorkerSnapshot[];
    return { now: estimateCpuAt(snapshots, atMs), before: estimateCpuAt(snapshots, windowStartMs) };
  });
  // The share of a core a worker was using for what `read` picks out.
  const measureCoresBusy = (window: (typeof workerWindows)[number], read: (snapshot: WorkerSnapshot) => number) =>
    (readEstimatedCpuUs(window.now, read) - readEstimatedCpuUs(window.before, read)) / windowUs;

  const lastStatIndex = findLastIndexAt(dataflow.customStats, atMs);
  const customStatCounts = dataflow.operators.map(() => new Map<string, number>());
  for (let index = 0; index <= lastStatIndex; index += 1) {
    const stat = dataflow.customStats[index];
    if (!lookedAtWorkers.has(stat.worker)) continue;
    const counts = customStatCounts[stat.operator];
    counts.set(stat.name, (counts.get(stat.name) ?? 0) + 1);
  }

  const sumOverLookedAt = (coresBusyByWorker: number[]) =>
    coresBusyByWorker.reduce(
      (sum, coresBusy, position) => (lookedAtWorkers.has(workers[position]) ? sum + coresBusy : sum),
      0,
    );
  const operators = now.operators.map((totals, operator): OperatorState => {
    const totalsBefore = before.operators[operator];
    const ioBytes = totals.httpBytes + totals.diskCacheBytes + totals.diskBytes;
    const ioBytesBefore = totalsBefore.httpBytes + totalsBefore.diskCacheBytes + totalsBefore.diskBytes;
    const coresBusyByWorker = workerWindows.map((window) =>
      measureCoresBusy(window, (snapshot) => snapshot.cpuUs[operator]),
    );
    return {
      totals,
      coresBusy: sumOverLookedAt(coresBusyByWorker),
      ioBytesPerSecond: (ioBytes - ioBytesBefore) / (RATE_WINDOW_MS / 1000),
      coresBusyByWorker,
      customStatCounts: customStatCounts[operator],
    };
  });

  let totalCpuUs = now.unattributedCpuUs;
  for (const operator of operators) totalCpuUs += operator.totals.cpuUs;
  const coresBusyByWorker = workerWindows.map((window) =>
    measureCoresBusy(window, (snapshot) => snapshot.totalCpuUs),
  );
  const finishedWorkers = new Set<number>();
  for (const [worker, finishedAtMs] of dataflow.finishedAtMsByWorker) {
    if (finishedAtMs <= atMs) finishedWorkers.add(worker);
  }
  return {
    workers,
    operators,
    totalCpuUs,
    unattributedCpuUs: now.unattributedCpuUs,
    coresBusy: sumOverLookedAt(coresBusyByWorker),
    coresBusyByWorker,
    finishedWorkers,
  };
}

// What one worker had done in one operator by one moment.
export type OperatorWorkerTotals = { worker: number; totals: OperatorTotals };

// Operator `operator` of the dataflow as it was at `atMs`, on each of the
// dataflow's workers apart, in the order of `DataflowState.workers`.
export function readOperatorByWorker(
  dataflow: RecordedDataflow,
  operator: number,
  atMs: number,
): OperatorWorkerTotals[] {
  return [...dataflow.snapshotsByWorker.keys()]
    .sort((left, right) => left - right)
    .map((worker) => ({
      worker,
      totals: sumTotalsAt(dataflow, new Set([worker]), atMs).operators[operator],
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
        cpuUsAtEdge[edge] += readEstimatedCpuUs(
          estimateCpuAt(snapshots, edge * sampleMs),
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
