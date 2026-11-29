import { BaseEdge, getBezierPath, type Edge, type EdgeProps } from "@xyflow/react";

export type OperatorFlowEdge = Edge<
  {
    // Whether the operator the edge leaves is working at the moment being
    // shown, and so has output on its way along the edge.
    isFlowing: boolean;
    // Whether the operator the edge reaches uses the other's result without
    // reading it as input, as a join's probe uses its build side.
    isSideInput: boolean;
  },
  "operatorInput"
>;

// One operator's output on its way to an operator that reads it, or its
// result on its way to an operator that uses it: a still line, dotted for a
// result, or dashes moving towards the reader while the first is working.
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
  const [path] = getBezierPath({ sourceX, sourceY, sourcePosition, targetX, targetY, targetPosition });
  const className = ["operator-edge", data.isSideInput && "is-side-input", data.isFlowing && "is-flowing"]
    .filter(Boolean)
    .join(" ");
  return <BaseEdge id={id} path={path} className={className} />;
}
