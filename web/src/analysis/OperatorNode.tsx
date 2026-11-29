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
    // The operator at the moment being shown, over the workers looked at.
    state: OperatorState;
    // The operator's part of the CPU time those workers have spent in the
    // dataflow's operators, from 0 to 1.
    shareOfCpu: number;
    // The dataflow's workers, in the order of `state.coresBusyByWorker`, and
    // which of them are looked at.
    workers: number[];
    lookedAtWorkers: ReadonlySet<number>;
    // Whether the operator's details are open beside the pipeline.
    isPicked: boolean;
  },
  "operator"
>;

// An operator using less CPU than this is drawn as idle: a worker that only
// asks it whether it has anything to do bills it a little time.
export const BUSY_CORES_THRESHOLD = 0.02;

// What a scan says of its row groups, in the order a row group meets them.
export const ROW_GROUP_STATS: { name: string; label: string; shortLabel: string }[] = [
  { name: ROW_GROUP_READ, label: "read", shortLabel: "read" },
  { name: ROW_GROUP_FROM_MEMORY, label: "found in memory", shortLabel: "in memory" },
  { name: ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER, label: "skipped by the dynamic filter", shortLabel: "skipped" },
  { name: ROW_GROUP_PRUNED_BY_DICTIONARY, label: "skipped by a dictionary", shortLabel: "skipped" },
];

// A share from 0 to 1 as a percentage, with a decimal while it is small.
export function formatShare(share: number): string {
  const percent = share * 100;
  return `${percent.toFixed(percent < 10 && percent > 0 ? 1 : 0)}%`;
}

// What the operator's second line says, when it has anything for one: the
// files it reported on, how much it read from where, and its row groups.
function describeReading(operator: RecordedOperator, state: OperatorState): string[] {
  const { totals } = state;
  const parts: string[] = [];
  if (operator.filesDirectory !== undefined) parts.push(operator.filesDirectory);
  if (totals.httpRequests > 0) parts.push(`http ${formatBytes(totals.httpBytes)}`);
  if (totals.diskCacheRequests > 0) parts.push(`disk cache ${formatBytes(totals.diskCacheBytes)}`);
  if (totals.diskRequests > 0) parts.push(`disk ${formatBytes(totals.diskBytes)}`);
  if (state.ioBytesPerSecond > 0) parts.push(`${formatBytes(state.ioBytesPerSecond)}/s now`);
  const rowGroupParts = ROW_GROUP_STATS.flatMap(({ name, shortLabel }) => {
    const count = state.customStatCounts.get(name);
    return count ? [`${count.toLocaleString()} ${shortLabel}`] : [];
  });
  if (rowGroupParts.length > 0) parts.push(`row groups ${rowGroupParts.join(", ")}`);
  return parts;
}

// One operator of the dataflow as a row: its name, how much of the
// dataflow's CPU time it has taken, how many cores it is using right now,
// and along its bottom edge one segment per worker, lit by how much of a
// core that worker is spending in it.
export function OperatorNode({ data }: NodeProps<OperatorFlowNode>) {
  const { operator, operatorIndex, state, shareOfCpu, workers, lookedAtWorkers } = data;
  const isBusy = state.coresBusy >= BUSY_CORES_THRESHOLD || state.ioBytesPerSecond > 0;
  const reading = describeReading(operator, state);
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
        <span className="operator-cpu-share" title={`${formatShare(shareOfCpu)} of the operators' CPU time`}>
          <i style={{ width: `${shareOfCpu * 100}%` }} />
        </span>
        <span className="operator-share">{formatShare(shareOfCpu)}</span>
        <span className="operator-cpu">{formatMicroseconds(state.totals.cpuUs)}</span>
        <span className="operator-now">
          {state.coresBusy >= BUSY_CORES_THRESHOLD ? `${state.coresBusy.toFixed(2)} cores` : ""}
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
