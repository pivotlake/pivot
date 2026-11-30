import { BaseEdge, EdgeLabelRenderer, getBezierPath, type Edge, type EdgeProps } from "@xyflow/react";
import { formatCount } from "../format";

export type OperatorFlowEdge = Edge<
  {
    // Whether the operator the edge leaves worked during the stretch being
    // shown, and so had output on its way along the edge.
    isFlowing: boolean;
    // Whether the operator the edge reaches uses the other's result without
    // reading it as input, as a join's probe uses its build side.
    isSideInput: boolean;
    // Whether the statement is still running, and the edge shows what is on
    // its way right now.
    isLive: boolean;
    // The rows the operator the edge leaves sent during the section shown,
    // and how many a second. Absent for an operator whose rows the server
    // does not count, and for a side input.
    rows?: { sent: number; perSecond: number };
  },
  "operatorInput"
>;

// One operator's output on its way to an operator that reads it, with how
// many rows went along it, or its result on its way to an operator that uses
// it. The line is still while nothing goes along it, dotted for a result,
// and drawn in the accent where the first operator worked: as dashes moving
// towards the reader while the statement is running.
export function OperatorEdge({
  id,
  sourceX,
  sourceY,
  sourcePosition,
  targetX,
  targetY,
  targetPosition,
  data,
}: EdgeProps<OperatorFlowEdge>) {
  if (!data) {
    throw new Error(`operator edge ${id} does not say what it carries`);
  }
  const [path, labelX, labelY] = getBezierPath({
    sourceX,
    sourceY,
    sourcePosition,
    targetX,
    targetY,
    targetPosition,
  });
  const className = [
    "operator-edge",
    data.isSideInput && "is-side-input",
    data.isFlowing && "is-flowing",
    data.isLive && "is-live",
  ]
    .filter(Boolean)
    .join(" ");
  return (
    <>
      <BaseEdge id={id} path={path} className={className} />
      {data.rows && data.rows.sent >= 1 && (
        <EdgeLabelRenderer>
          <div
            className={data.isFlowing ? "operator-edge-rows is-flowing" : "operator-edge-rows"}
            style={{ transform: `translate(10px, -50%) translate(${labelX}px, ${labelY}px)` }}
          >
            {formatCount(data.rows.sent)} rows
            {data.isLive && data.rows.perSecond > 0 && ` · ${formatCount(data.rows.perSecond)}/s`}
          </div>
        </EdgeLabelRenderer>
      )}
    </>
  );
}
