import type { CSSProperties } from "react";
import { Handle, Position, type Node, type NodeProps } from "@xyflow/react";
import { formatBytes, formatMicroseconds } from "../format";
import {
  ROW_GROUP_FROM_MEMORY,
  ROW_GROUP_PRUNED_BY_DICTIONARY,
  ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER,
  ROW_GROUP_READ,
  type OperatorState,
  type RecordedOperator,
} from "./recording";

export type OperatorFlowNode = Node<
  {
    operator: RecordedOperator;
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
export const ROW_GROUP_STATS: { name: string; label: string; shortLabel: string }[] = [
  { name: ROW_GROUP_READ, label: "read", shortLabel: "read" },
  { name: ROW_GROUP_FROM_MEMORY, label: "found in memory", shortLabel: "in memory" },
  { name: ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER, label: "skipped by the dynamic filter", shortLabel: "skipped" },
  { name: ROW_GROUP_PRUNED_BY_DICTIONARY, label: "skipped by a dictionary", shortLabel: "skipped" },
];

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
  if (operator.filesDirectory !== undefined) parts.push(operator.filesDirectory);
  if (totals.httpRequests > 0) parts.push(`http ${formatBytes(totals.httpBytes)}`);
  if (totals.diskCacheRequests > 0) parts.push(`disk cache ${formatBytes(totals.diskCacheBytes)}`);
  if (totals.diskRequests > 0) parts.push(`disk ${formatBytes(totals.diskBytes)}`);
  if (isLive && state.ioBytesPerSecond > 0) parts.push(`${formatBytes(state.ioBytesPerSecond)}/s now`);
  const rowGroupParts = ROW_GROUP_STATS.flatMap(({ name, shortLabel }) => {
    const count = state.customStatCounts.get(name);
    return count ? [`${count.toLocaleString()} ${shortLabel}`] : [];
  });
  if (rowGroupParts.length > 0) parts.push(`row groups ${rowGroupParts.join(", ")}`);
  return parts;
}

// One operator of the dataflow as a row: its name, how much of the
// dataflow's CPU time it took, how many cores it is using (right now while
// the statement runs, and on average over the section afterwards), and along
// its bottom edge one segment per worker, lit by how much of a core that
// worker spends in it.
export function OperatorNode({ data }: NodeProps<OperatorFlowNode>) {
  const { operator, operatorIndex, state, shareOfCpu, workers, lookedAtWorkers } = data;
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
        <span className="operator-index">#{operatorIndex}</span>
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
