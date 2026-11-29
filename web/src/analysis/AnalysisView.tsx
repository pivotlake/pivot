import { useEffect, useMemo, useState } from "react";
import { Background, BackgroundVariant, Controls, ReactFlow, useNodesState } from "@xyflow/react";
import { formatBytes, formatMicroseconds } from "../format";
import { OperatorDetails } from "./OperatorDetails";
import { OperatorEdge, type OperatorFlowEdge } from "./OperatorEdge";
import { BUSY_CORES_THRESHOLD, OperatorNode, type OperatorFlowNode } from "./OperatorNode";
import { layoutOperators } from "./pipelineLayout";
import {
  findDataflowAt,
  listWorkers,
  readDataflowState,
  sampleCoresBusy,
  type DataflowState,
  type RecordedDataflow,
  type Recording,
} from "./recording";
import { Timeline } from "./Timeline";
import { WorkerPicker, type WorkerChoice } from "./WorkerPicker";

// One statement run with the server's live stats on.
export type AnalyzedRun = {
  // What the server has reported about it. Reports are added to this same
  // object as they arrive, for as long as the statement runs.
  recording: Recording;
  // When the statement was sent, by `performance.now()`.
  sentAt: number;
  // How long the statement ran. Absent while it is still running.
  ranForMs?: number;
};

// How often the view reads the recording again while the statement runs.
const LIVE_REFRESH_MS = 100;
// How often the moment being shown moves on while a recording plays.
const PLAYBACK_REFRESH_MS = 50;
// How many stretches the timeline cuts the run into to draw its CPU use.
const TIMELINE_SAMPLE_COUNT = 240;

const nodeTypes = { operator: OperatorNode };
const edgeTypes = { operatorInput: OperatorEdge };

// Operator `operator`'s part of the CPU time that the workers looked at have
// spent in the dataflow's operators, from 0 to 1.
function measureShareOfCpu(state: DataflowState, operator: number): number {
  const operatorsCpuUs = state.totalCpuUs - state.unattributedCpuUs;
  return operatorsCpuUs > 0 ? state.operators[operator].totals.cpuUs / operatorsCpuUs : 0;
}

// The dataflow's operators as React Flow nodes showing `state`. A node
// already on the graph keeps its object, and with it the size React Flow
// measured and where it was dragged to.
function syncOperatorNodes(
  current: OperatorFlowNode[],
  dataflowIndex: number,
  dataflow: RecordedDataflow,
  positions: { x: number; y: number }[],
  state: DataflowState,
  lookedAtWorkers: ReadonlySet<number>,
  pickedOperator: number | undefined,
): OperatorFlowNode[] {
  return dataflow.operators.map((operator, operatorIndex): OperatorFlowNode => {
    const nodeId = `dataflow-${dataflowIndex}-operator-${operatorIndex}`;
    const data: OperatorFlowNode["data"] = {
      operator,
      operatorIndex,
      state: state.operators[operatorIndex],
      shareOfCpu: measureShareOfCpu(state, operatorIndex),
      workers: state.workers,
      lookedAtWorkers,
      isPicked: operatorIndex === pickedOperator,
    };
    const placed = current.find((node) => node.id === nodeId);
    return placed
      ? { ...placed, data }
      : { id: nodeId, type: "operator", position: positions[operatorIndex], data };
  });
}

// The figures above the pipeline: what the workers looked at have used in
// the dataflow by the moment being shown.
function DataflowSummary(props: { state: DataflowState; rowGroupsPrunedInPlanning: Map<string, number> }) {
  const { state } = props;
  let httpBytes = 0;
  let httpRequests = 0;
  let diskCacheBytes = 0;
  let diskBytes = 0;
  for (const operator of state.operators) {
    httpBytes += operator.totals.httpBytes;
    httpRequests += operator.totals.httpRequests;
    diskCacheBytes += operator.totals.diskCacheBytes;
    diskBytes += operator.totals.diskBytes;
  }
  const prunedInPlanning = [...props.rowGroupsPrunedInPlanning];
  return (
    <div className="analysis-summary">
      <span>
        <b>{state.coresBusy.toFixed(1)}</b> cores busy
      </span>
      <span>
        <b>{formatMicroseconds(state.totalCpuUs)}</b> cpu
      </span>
      <span title="CPU time the workers spent in the dataflow that belongs to no single operator">
        <b>{formatMicroseconds(state.unattributedCpuUs)}</b> outside operators
      </span>
      {httpRequests > 0 && (
        <span>
          <b>{formatBytes(httpBytes)}</b> over http in {httpRequests.toLocaleString()} requests
        </span>
      )}
      {diskCacheBytes > 0 && (
        <span>
          <b>{formatBytes(diskCacheBytes)}</b> from disk cache
        </span>
      )}
      {diskBytes > 0 && (
        <span>
          <b>{formatBytes(diskBytes)}</b> from disk
        </span>
      )}
      {prunedInPlanning.length > 0 && (
        <span title="Row groups the statement's planning ruled out by their statistics, by the directory of their file">
          row groups skipped in planning:{" "}
          {prunedInPlanning.map(([directory, count]) => `${directory} ${count.toLocaleString()}`).join(", ")}
        </span>
      )}
    </div>
  );
}

// An analyzed statement as a pipeline of its operators, at one moment of its
// run: the latest while it runs, and afterwards any moment the timeline is
// moved to.
export function AnalysisView({ run }: { run: AnalyzedRun }) {
  const { recording } = run;
  const isRunning = run.ranForMs === undefined;

  // While the statement runs, the page's clock is read on a timer and kept
  // here, so that everything drawn from one reading agrees.
  const [clock, setClock] = useState(() => performance.now());
  useEffect(() => {
    if (!isRunning) return;
    const refresh = window.setInterval(() => setClock(performance.now()), LIVE_REFRESH_MS);
    return () => window.clearInterval(refresh);
  }, [isRunning]);
  const endMs = run.ranForMs ?? Math.max(0, clock - run.sentAt);

  // The moment being shown: a time since the statement was sent, or the end
  // of what there is, which while the statement runs keeps moving.
  const [shownAt, setShownAt] = useState<"end" | number>("end");
  const atMs = shownAt === "end" ? endMs : Math.min(shownAt, endMs);
  const [isPlaying, setIsPlaying] = useState(false);
  const [speed, setSpeed] = useState(1);
  useEffect(() => {
    if (!isPlaying) return;
    let previousRefresh = performance.now();
    const refresh = window.setInterval(() => {
      const now = performance.now();
      const playedMs = (now - previousRefresh) * speed;
      previousRefresh = now;
      setShownAt((shown) => (shown === "end" ? "end" : shown + playedMs));
    }, PLAYBACK_REFRESH_MS);
    return () => window.clearInterval(refresh);
  }, [isPlaying, speed]);
  // Playing reaches the end: of a finished statement, where it stops, or of
  // a running one, which it then follows.
  useEffect(() => {
    if (shownAt !== "end" && shownAt >= endMs) {
      setShownAt("end");
      setIsPlaying(false);
    }
  }, [shownAt, endMs]);

  const togglePlaying = () => {
    // Playing from the end of a finished statement plays it from the start.
    if (!isPlaying && shownAt === "end") setShownAt(0);
    setIsPlaying(!isPlaying);
  };

  const [workerChoice, setWorkerChoice] = useState<WorkerChoice>("all");
  // Which dataflow is drawn: the one running at the moment being shown, or
  // one picked by its place among the statement's dataflows.
  const [dataflowChoice, setDataflowChoice] = useState<"running" | number>("running");
  const dataflowIndex = dataflowChoice === "running" ? findDataflowAt(recording, atMs) : dataflowChoice;
  const dataflow: RecordedDataflow | undefined = recording.dataflows[dataflowIndex];
  // The operator whose details are open beside the pipeline, and the
  // dataflow it is an operator of.
  const [picked, setPicked] = useState<{ dataflowIndex: number; operator: number }>();
  const pickedOperator = picked?.dataflowIndex === dataflowIndex ? picked.operator : undefined;

  // The recording changes without React knowing, so what is read from it is
  // read again whenever the clock is, which is for as long as it changes.
  const lookedAtWorkers = useMemo(
    () => (workerChoice === "all" ? new Set(listWorkers(recording)) : workerChoice),
    [workerChoice, recording, clock],
  );
  const state = useMemo(
    () => dataflow && readDataflowState(dataflow, lookedAtWorkers, atMs),
    [dataflow, lookedAtWorkers, atMs, clock],
  );
  const coresBusySamples = useMemo(
    () => sampleCoresBusy(recording, lookedAtWorkers, endMs, TIMELINE_SAMPLE_COUNT),
    [recording, lookedAtWorkers, endMs],
  );

  const positions = useMemo(() => dataflow && layoutOperators(dataflow.operators), [dataflow]);
  const [nodes, setNodes, onNodesChange] = useNodesState<OperatorFlowNode>([]);
  useEffect(() => {
    if (!dataflow || !state || !positions) return;
    setNodes((current) =>
      syncOperatorNodes(current, dataflowIndex, dataflow, positions, state, lookedAtWorkers, pickedOperator),
    );
  }, [dataflowIndex, dataflow, positions, state, lookedAtWorkers, pickedOperator, setNodes]);
  const edges = useMemo(() => {
    if (!dataflow || !state) return [];
    return dataflow.operators.flatMap((operator, operatorIndex) => {
      const drawEdge = (from: number, isSideInput: boolean): OperatorFlowEdge => ({
        id: `dataflow-${dataflowIndex}-from-${from}-to-${operatorIndex}`,
        type: "operatorInput",
        source: `dataflow-${dataflowIndex}-operator-${from}`,
        target: `dataflow-${dataflowIndex}-operator-${operatorIndex}`,
        data: { isFlowing: state.operators[from].coresBusy >= BUSY_CORES_THRESHOLD, isSideInput },
      });
      return [
        ...operator.inputs.map((input) => drawEdge(input, false)),
        ...operator.sideInputs.map((sideInput) => drawEdge(sideInput, true)),
      ];
    });
  }, [dataflowIndex, dataflow, state]);

  if (!dataflow || !state) {
    return (
      <p className="page-note">
        {isRunning
          ? "Waiting for the server to describe the statement's operators…"
          : "The server reported no dataflow for this statement, so there is no pipeline to draw."}
      </p>
    );
  }

  return (
    <div className="analysis">
      <div className="analysis-bar">
        <WorkerPicker
          workers={state.workers}
          coresBusyByWorker={state.coresBusyByWorker}
          finishedWorkers={state.finishedWorkers}
          choice={workerChoice}
          onChoose={setWorkerChoice}
        />
        {recording.dataflows.length > 1 && (
          <div className="dataflow-picker" role="group" aria-label="Dataflow to draw">
            <span className="section-label">Dataflow</span>
            <button
              type="button"
              className="worker-button is-all"
              aria-pressed={dataflowChoice === "running"}
              title="Draw whichever dataflow was running at the moment being shown"
              onClick={() => setDataflowChoice("running")}
            >
              running
            </button>
            {recording.dataflows.map((_, index) => (
              <button
                key={index}
                type="button"
                className="worker-button is-all"
                aria-pressed={dataflowChoice === index || (dataflowChoice === "running" && dataflowIndex === index)}
                onClick={() => setDataflowChoice(index)}
              >
                {index + 1}
              </button>
            ))}
          </div>
        )}
      </div>
      <DataflowSummary state={state} rowGroupsPrunedInPlanning={recording.rowGroupsPrunedInPlanning} />

      <div className="analysis-pipeline">
        <ReactFlow
          // A different dataflow is a different graph, fitted to the view anew.
          key={dataflowIndex}
          nodes={nodes}
          edges={edges}
          nodeTypes={nodeTypes}
          edgeTypes={edgeTypes}
          onNodesChange={onNodesChange}
          onNodeClick={(_, node) => setPicked({ dataflowIndex, operator: node.data.operatorIndex })}
          onPaneClick={() => setPicked(undefined)}
          nodeOrigin={[0.5, 0]}
          fitView
          fitViewOptions={{ padding: "14px" }}
          minZoom={0.1}
          maxZoom={2}
          nodesConnectable={false}
          elementsSelectable={false}
          nodesFocusable={false}
          edgesFocusable={false}
          deleteKeyCode={null}
        >
          <Background variant={BackgroundVariant.Dots} gap={22} size={1.5} />
          <Controls showInteractive={false} />
        </ReactFlow>
        {pickedOperator !== undefined && (
          <OperatorDetails
            dataflow={dataflow}
            operatorIndex={pickedOperator}
            state={state.operators[pickedOperator]}
            shareOfCpu={measureShareOfCpu(state, pickedOperator)}
            workers={state.workers}
            lookedAtWorkers={lookedAtWorkers}
            atMs={atMs}
            onClose={() => setPicked(undefined)}
          />
        )}
      </div>

      <Timeline
        endMs={endMs}
        atMs={atMs}
        isFollowingEnd={shownAt === "end"}
        isRunning={isRunning}
        isPlaying={isPlaying}
        speed={speed}
        coresBusySamples={coresBusySamples}
        coresBusyCeiling={Math.max(1, lookedAtWorkers.size)}
        dataflowStartsMs={recording.dataflows.map((each) => each.startedAtMs)}
        onSeek={(seekMs) => setShownAt(seekMs)}
        onFollowEnd={() => {
          setShownAt("end");
          setIsPlaying(false);
        }}
        onTogglePlaying={togglePlaying}
        onChangeSpeed={setSpeed}
      />
    </div>
  );
}
