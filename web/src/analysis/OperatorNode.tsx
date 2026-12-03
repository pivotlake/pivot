import type { CSSProperties } from "react";
import { Handle, Position, type Node, type NodeProps } from "@xyflow/react";
import { formatBytes, formatMicroseconds } from "../format";
import {
  FILES_IN_TABLE,
  FILES_SELECTED,
  ROW_GROUPS_IN_SELECTED_FILES,
  ROW_GROUP_FROM_MEMORY,
  ROW_GROUP_PRUNED_BY_DICTIONARY,
  ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER,
  ROW_GROUP_PRUNED_BY_STATISTICS,
  ROW_GROUP_READ,
  type OperatorState,
  type RecordedOperator,
} from "./recording";

export type OperatorFlowNode = Node<
  {
    operator: RecordedOperator;
    // Its index among the operators of the dataflow that is drawn.
    operatorIndex: number;
    // What the operator did during the section shown, over the workers
    // looked at.
    state: OperatorState;
    // The operator's part of the CPU time those workers spent in the
    // dataflow, from 0 to 1.
    shareOfCpu: number;
    // The dataflow's workers, in the order of `state.coresBusyByWorker`, and
    // which of them are looked at.
    workers: number[];
    lookedAtWorkers: ReadonlySet<number>;
    // Whether the statement is still running, so that the operator's rates
    // are what it is doing right now and not averages over the section.
    isLive: boolean;
    // Whether the operator's details are open beside the pipeline.
    isPicked: boolean;
  },
  "operator"
>;

// An operator using fewer cores than this is drawn as idle: a worker that
// only asks it whether it has anything to do bills it a little time.
export const BUSY_CORES_THRESHOLD = 0.02;

// What a scan says of its row groups, in the order a row group meets them.
export const ROW_GROUP_STATS: { name: string; label: string }[] = [
  { name: ROW_GROUP_READ, label: "fetched" },
  { name: ROW_GROUP_FROM_MEMORY, label: "found in memory" },
  { name: ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER, label: "pruned by the dynamic filter" },
  { name: ROW_GROUP_PRUNED_BY_DICTIONARY, label: "pruned by a dictionary" },
];

// What a scan chose from, as its planning reported it. Each is absent when
// the planning did not report it.
export type ScanSelection = {
  filesInTable?: number;
  filesSelected?: number;
  // How many row groups the selected files hold, and how many of those the
  // planning ruled out by their statistics.
  rowGroupsInSelectedFiles?: number;
  rowGroupsPrunedByStatistics?: number;
};

export function readScanSelection(operator: RecordedOperator): ScanSelection {
  const totals = operator.planningStatTotals;
  return {
    filesInTable: totals?.get(FILES_IN_TABLE),
    filesSelected: totals?.get(FILES_SELECTED),
    rowGroupsInSelectedFiles: totals?.get(ROW_GROUPS_IN_SELECTED_FILES),
    rowGroupsPrunedByStatistics: totals?.get(ROW_GROUP_PRUNED_BY_STATISTICS),
  };
}

// How many of a table's files a scan reads, in words: `70 of 78`, or the
// count alone when the table's files were not counted.
export function describeFilesSelected(selection: ScanSelection): string | undefined {
  if (selection.filesSelected === undefined) return undefined;
  const selected = selection.filesSelected.toLocaleString();
  return selection.filesInTable === undefined ? selected : `${selected} of ${selection.filesInTable.toLocaleString()}`;
}

// How many cores an operator used, in words, or nothing for an operator that
// counts as idle.
//
// While the statement runs, that is one using fewer than
// `BUSY_CORES_THRESHOLD` cores right now. Over a section of a finished run
// the figure is an average and is given however small it is: an operator
// that passed millions of rows along at little cost was not idle. There,
// only an operator that used no CPU, sent no rows and read nothing is.
export function describeCoresBusy(state: OperatorState, isLive: boolean): string | undefined {
  const { totals, coresBusy } = state;
  if (isLive) {
    return coresBusy >= BUSY_CORES_THRESHOLD ? `${coresBusy.toFixed(2)} cores` : undefined;
  }
  const requests = totals.httpRequests + totals.diskCacheRequests + totals.diskRequests;
  // Less than a microsecond or a row is what spreading a report's figures
  // over time leaves at a section's edge.
  if (totals.cpuUs < 1 && totals.rowsSent < 1 && requests === 0) return undefined;
  if (coresBusy >= 0.01) return `${coresBusy.toFixed(2)} cores`;
  if (coresBusy >= 0.001) return `${coresBusy.toFixed(3)} cores`;
  return "<0.001 cores";
}

// A share from 0 to 1 as a percentage, with a decimal while it is small.
export function formatShare(share: number): string {
  const percent = share * 100;
  return `${percent.toFixed(percent < 10 && percent > 0 ? 1 : 0)}%`;
}

// What the operator's second line says, when it has anything for one: the
// files it reported on, how much it read from where, and its row groups.
function describeReading(operator: RecordedOperator, state: OperatorState, isLive: boolean): string[] {
  const { totals } = state;
  const parts: string[] = [];
  const selection = readScanSelection(operator);
  if (operator.filesDirectory !== undefined) parts.push(operator.filesDirectory);
  const filesSelected = describeFilesSelected(selection);
  if (filesSelected !== undefined) parts.push(`files ${filesSelected}`);
  if (totals.httpRequests > 0) parts.push(`http ${formatBytes(totals.httpBytes)}`);
  if (totals.diskCacheRequests > 0) parts.push(`disk cache ${formatBytes(totals.diskCacheBytes)}`);
  if (totals.diskRequests > 0) parts.push(`disk ${formatBytes(totals.diskBytes)}`);
  if (isLive && state.ioBytesPerSecond > 0) parts.push(`${formatBytes(state.ioBytesPerSecond)}/s now`);
  // The row groups pruned are those the planning ruled out, which is not of
  // any section of the run, and those skipped during the section shown.
  const countStat = (name: string) => state.customStatCounts.get(name) ?? 0;
  const rowGroupCounts = [
    { count: countStat(ROW_GROUP_READ), label: "fetched" },
    { count: countStat(ROW_GROUP_FROM_MEMORY), label: "in memory" },
    {
      count:
        (selection.rowGroupsPrunedByStatistics ?? 0) +
        countStat(ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER) +
        countStat(ROW_GROUP_PRUNED_BY_DICTIONARY),
      label: "pruned",
    },
  ];
  const rowGroupParts = rowGroupCounts.flatMap(({ count, label }) =>
    count > 0 ? [`${count.toLocaleString()} ${label}`] : [],
  );
  const rowGroupsTotal = selection.rowGroupsInSelectedFiles;
  if (rowGroupParts.length > 0 || rowGroupsTotal !== undefined) {
    const outOf = rowGroupsTotal === undefined ? [] : [`of ${rowGroupsTotal.toLocaleString()}`];
    parts.push(["row groups", rowGroupParts.join(", "), ...outOf].filter((part) => part !== "").join(" "));
  }
  return parts;
}

// One operator of the dataflow as a row: its name, how much of the
// dataflow's CPU time it took, how many cores it is using (right now while
// the statement runs, and on average over the section afterwards), and along
// its bottom edge one segment per worker, lit by how much of a core that
// worker spends in it.
export function OperatorNode({ data }: NodeProps<OperatorFlowNode>) {
  const { operator, state, shareOfCpu, workers, lookedAtWorkers } = data;
  const isBusy = state.coresBusy >= BUSY_CORES_THRESHOLD || state.ioBytesPerSecond > 0;
  const reading = describeReading(operator, state, data.isLive);
  const className = ["operator-row", isBusy && "is-busy", data.isPicked && "is-picked"].filter(Boolean).join(" ");

  // How strongly the row is tinted: the part of the looked-at workers' cores
  // the operator is using, from 0 to 1. The square root keeps an operator
  // that uses one core of sixteen visible from far away.
  const heat = Math.sqrt(Math.min(1, Math.max(0, state.coresBusy) / Math.max(1, lookedAtWorkers.size)));

  return (
    <div className={className} style={{ "--operator-heat": heat } as CSSProperties}>
      {operator.inputs.length + operator.sideInputs.length > 0 && (
        <Handle type="target" position={Position.Top} isConnectable={false} />
      )}
      <Handle type="source" position={Position.Bottom} isConnectable={false} />

      <div className="operator-line">
        <span className="operator-index">{operator.tag}</span>
        <span className="operator-name" title={operator.name}>
          {operator.name}
        </span>
        <span className="operator-cpu-share" title={`${formatShare(shareOfCpu)} of the cpu`}>
          <i style={{ width: `${shareOfCpu * 100}%` }} />
        </span>
        <span className="operator-share">{formatShare(shareOfCpu)}</span>
        <span className="operator-cpu">{formatMicroseconds(state.totals.cpuUs)}</span>
        <span className="operator-now">
          {describeCoresBusy(state, data.isLive)}
        </span>
      </div>
      {reading.length > 0 && (
        <div className="operator-reading" title={reading.join(" · ")}>
          {reading.join(" · ")}
        </div>
      )}

      <div className="operator-workers" aria-hidden="true">
        {workers.map((worker, position) => (
          <i key={worker} className={lookedAtWorkers.has(worker) ? undefined : "is-not-looked-at"}>
            <b style={{ opacity: Math.min(1, Math.max(0, state.coresBusyByWorker[position])) }} />
          </i>
        ))}
      </div>
    </div>
  );
}
