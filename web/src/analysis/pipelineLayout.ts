// Where each operator of a dataflow is drawn: the operators that read
// nothing along the top, and every operator below the ones it reads. A
// dataflow is mostly long chains, each operator reading the one before it,
// so each chain becomes a column of rows. A join's build side is a chain of
// its own that ends one row above the probe that uses it.

import dagre from "@dagrejs/dagre";
import type { RecordedOperator } from "./recording";

// The room an operator's row is given. A row is as wide as this. One that
// has files or IO to report is taller than this by a second line, which the
// gap between rows leaves room for.
export const OPERATOR_ROW_WIDTH = 416;
const OPERATOR_ROW_HEIGHT = 34;

const GAP_BETWEEN_CHAINS = 36;
const GAP_BETWEEN_ROWS = 22;

// How much harder the layout tries to keep an operator straight below the
// one it reads than below one whose result it only uses. This keeps a chain
// a straight column and lets a build side come in from beside it.
const INPUT_EDGE_WEIGHT = 4;
const SIDE_INPUT_EDGE_WEIGHT = 1;

// The middle of the top edge of each operator's row, by operator index.
export function layoutOperators(operators: RecordedOperator[]): { x: number; y: number }[] {
  const graph = new dagre.graphlib.Graph();
  graph.setGraph({ rankdir: "TB", ranksep: GAP_BETWEEN_ROWS, nodesep: GAP_BETWEEN_CHAINS });
  operators.forEach((_, operator) => {
    graph.setNode(String(operator), { width: OPERATOR_ROW_WIDTH, height: OPERATOR_ROW_HEIGHT });
  });
  operators.forEach((operator, operatorIndex) => {
    for (const input of operator.inputs) {
      graph.setEdge(String(input), String(operatorIndex), { weight: INPUT_EDGE_WEIGHT });
    }
    for (const sideInput of operator.sideInputs) {
      graph.setEdge(String(sideInput), String(operatorIndex), { weight: SIDE_INPUT_EDGE_WEIGHT });
    }
  });
  dagre.layout(graph);
  return operators.map((_, operator) => {
    const placed = graph.node(String(operator));
    return { x: placed.x, y: placed.y - OPERATOR_ROW_HEIGHT / 2 };
  });
}
