// Running a statement with the pivot server's live stats on, and reading
// what the backend reports about it while it runs.

import { readFailure } from "../backend";

// What a statement run on the server produced.
export type StatementResult = {
  // The result's column names, none for a statement that returns no rows.
  columns: string[];
  // The result's rows as the server renders them in text.
  rows: (string | null)[][];
  // Whether the result had more rows than the backend hands over.
  isCutShort: boolean;
  elapsedMs: number;
  // What the server said beside the result: the statement's execution stats,
  // when it was run with them.
  notices: string[];
};

// The counters the server keeps for one operator on one worker, by the names
// it sends them under. Each is a total since the dataflow started on that
// worker, and one that is zero is left out of the message.
export type WireOperatorCounters = {
  operator: number;
  // How many rows the operator has sent in record batches. Null for an
  // operator whose output is something else, whose rows are not counted.
  rows_sent?: number | null;
  cpu_us?: number;
  disk_requests?: number;
  disk_bytes?: number;
  disk_read_us?: number;
  disk_write_us?: number;
  http_requests?: number;
  http_bytes?: number;
  http_get_us?: number;
  http_reissues?: number;
  http_upload_us?: number;
  disk_cache_requests?: number;
  disk_cache_bytes?: number;
  disk_cache_us?: number;
};

// One operator of a dataflow, as the server describes it.
export type WireOperatorDescription = {
  operator: number;
  name: string;
  // The operators whose output it reads.
  inputs: number[];
  // The operators whose result it uses without reading it as input, as a
  // join's probe uses the last operator of its build side.
  side_inputs: number[];
  // The node of the statement's plan it was created for. Null for an
  // operator that no plan node stands for.
  plan_node: number | null;
};

// One node of a statement's plan, as the server describes it.
export type WirePlanNodeDescription = {
  plan_node: number;
  // The node's line of the plan, as `EXPLAIN` prints it.
  description: string;
  // The nodes whose rows it reads.
  inputs: number[];
};

// One message of the server's live stats about a running statement. A
// statement can run several dataflows, and `dataflow` says which of them a
// message is about.
export type LiveStatsMessage =
  // The nodes of the statement's plan, sent before anything else.
  | { type: "plan_description"; nodes: WirePlanNodeDescription[] }
  // Something the statement's planning decided, before any dataflow ran.
  | { type: "planning_stat"; plan_node: number | null; name: string; value: unknown }
  // The operators of a dataflow that is about to run.
  | { type: "operators_description"; dataflow: number; operators: WireOperatorDescription[] }
  // One worker's counters for every operator, as of now.
  | {
      type: "statistics";
      dataflow: number;
      worker: number;
      // Whether this is the worker's last message for the dataflow.
      finished: boolean;
      unattributed_cpu_us: number;
      operators: WireOperatorCounters[];
    }
  // Something one operator reported about its own work on one worker.
  | { type: "custom_stat"; dataflow: number; worker: number; operator: number; name: string; value: unknown };

// One thing the backend says about an analyzed statement. Any number of
// `liveStats` and `clock` come first, and exactly one `result` or `failed`
// ends the run.
export type AnalysisEvent =
  // `atMs` is how long after the statement was sent the message arrived.
  | { event: "liveStats"; atMs: number; message: LiveStatsMessage }
  // How long the statement has been running, by the backend's clock. The
  // backend sends it every 100 ms, after everything the server reported
  // before then.
  | { event: "clock"; atMs: number }
  | { event: "result"; result: StatementResult }
  | { event: "failed"; error: string };

// Runs `sql` with live stats on and hands `onEvent` each event as the backend
// writes it. Resolves once the last event has been handed over.
export async function streamAnalyzedStatement(
  sql: string,
  withStats: boolean,
  onEvent: (event: AnalysisEvent) => void,
): Promise<void> {
  const response = await fetch("/api/query/analyze", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ sql, withStats }),
  });
  if (!response.ok || !response.body) {
    throw await readFailure(response);
  }

  // The body is one event per line. A chunk of it can end in the middle of a
  // line, so the unfinished line waits for the next chunk.
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let unfinishedLine = "";
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    const lines = (unfinishedLine + value).split("\n");
    unfinishedLine = lines.pop() as string;
    for (const line of lines) {
      onEvent(JSON.parse(line) as AnalysisEvent);
    }
  }
  if (unfinishedLine !== "") {
    throw new Error("the web backend stopped in the middle of reporting on the statement");
  }
}
