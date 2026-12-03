// Where each operator of a dataflow is drawn: the operators that read
// nothing along the top, and every operator below the ones it reads. A
// dataflow is mostly long chains, each operator reading the one before it,
// so each chain becomes a column of rows. A join's build side is a chain of
// its own that ends one row above the probe that uses it.

import dagre from "@dagrejs/dagre";
import type { RecordedOperator } from "./recording";

// The room an operator's row is given. A row is as wide as this. One that
// has files or IO to report is taller than this by a second line.
export const OPERATOR_ROW_WIDTH = 416;
const OPERATOR_ROW_HEIGHT = 34;
const OPERATOR_SECOND_LINE_HEIGHT = 20;

// How tall a row the layout makes room for. An operator that reads nothing
// is where the dataflow's files are read, so its row is given room for the
// second line from the start: the rows below it then stay where they are
// when the line appears, and the rows sent along the edge below it have the
// gap to themselves. Another operator's second line takes its room from the
// gap below it.
function reserveRowHeight(operator: RecordedOperator): number {
  const readsNothing = operator.inputs.length + operator.sideInputs.length === 0;
  return readsNothing ? OPERATOR_ROW_HEIGHT + OPERATOR_SECOND_LINE_HEIGHT : OPERATOR_ROW_HEIGHT;
}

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
  operators.forEach((operator, operatorIndex) => {
    graph.setNode(String(operatorIndex), { width: OPERATOR_ROW_WIDTH, height: reserveRowHeight(operator) });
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
  return operators.map((operator, operatorIndex) => {
    const placed = graph.node(String(operatorIndex));
    return { x: placed.x, y: placed.y - reserveRowHeight(operator) / 2 };
  });
}
