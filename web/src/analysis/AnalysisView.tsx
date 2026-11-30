import { useEffect, useMemo, useReducer, useState } from "react";
import { Background, BackgroundVariant, Controls, ReactFlow, useNodesState } from "@xyflow/react";
import { formatBytes, formatMicroseconds } from "../format";
import { OperatorDetails } from "./OperatorDetails";
import { OperatorEdge, type OperatorFlowEdge } from "./OperatorEdge";
import { BUSY_CORES_THRESHOLD, OperatorNode, type OperatorFlowNode } from "./OperatorNode";
import { layoutOperators } from "./pipelineLayout";
import {
  findDataflowAt,
  findLiveRateSection,
  listWorkers,
  readDataflowState,
  sampleCoresBusy,
  type DataflowState,
  type RecordedDataflow,
  type Recording,
  type Section,
} from "./recording";
import { Timeline } from "./Timeline";
import { WorkerPicker, type WorkerChoice } from "./WorkerPicker";

// One statement run with the server's live stats on.
export type AnalyzedRun = {
  // What the server has reported about it. Reports are added to this same
  // object as they arrive, for as long as the statement runs.
  recording: Recording;
  // How long the statement ran. Absent while it is still running.
  ranForMs?: number;
};

// How often the view is drawn again from the recording while the statement
// runs.
const LIVE_REFRESH_MS = 100;
// How many stretches the timeline cuts the run into to draw its CPU use.
const TIMELINE_SAMPLE_COUNT = 240;

const nodeTypes = { operator: OperatorNode };
const edgeTypes = { operatorInput: OperatorEdge };

// Operator `operator`'s part of the CPU time that the workers looked at spent
// in the dataflow, from 0 to 1. That time includes what belongs to no
// operator, so the operators' parts add up to a little under 1.
function measureShareOfCpu(state: DataflowState, operator: number): number {
  return state.totalCpuUs > 0 ? state.operators[operator].totals.cpuUs / state.totalCpuUs : 0;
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
  isLive: boolean,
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
      isLive,
      isPicked: operatorIndex === pickedOperator,
    };
    const placed = current.find((node) => node.id === nodeId);
    return placed
      ? { ...placed, data }
      : { id: nodeId, type: "operator", position: positions[operatorIndex], data };
  });
}

// The figures above the pipeline: what the workers looked at used in the
// dataflow during the section shown. `isLive` says the statement is still
// running, when the cores are those busy right now and not an average.
function DataflowSummary(props: {
  state: DataflowState;
  isLive: boolean;
  rowGroupsPrunedInPlanning: Map<string, number>;
}) {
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
        <b>{state.coresBusy.toFixed(1)}</b> cores busy{props.isLive ? "" : " on average"}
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

// An analyzed statement as a pipeline of its operators. While the statement
// runs the pipeline shows the run so far, and what each operator is doing
// right now. Once it has finished the pipeline shows one section of the run,
// first all of it, which the timeline picks: what each operator did during
// that section, and how busy it was on average over it.
export function AnalysisView({ run }: { run: AnalyzedRun }) {
  const { recording } = run;
  const isRunning = run.ranForMs === undefined;

  // While the statement runs, reports are added to the recording without
  // React knowing, so the view is drawn again on a timer.
  const [, redraw] = useReducer((drawCount: number) => drawCount + 1, 0);
  useEffect(() => {
    if (!isRunning) return;
    const timer = window.setInterval(redraw, LIVE_REFRESH_MS);
    return () => window.clearInterval(timer);
  }, [isRunning]);
  // How far into the run the view goes. While the statement runs that is as
  // far as the backend's reports have got, by the backend's clock and not
  // the page's: reports that arrive late over a slow connection show the
  // same run later, never a run that takes longer than it did.
  const endMs = run.ranForMs ?? recording.reportedUntilMs;

  // The section of a finished run that was picked on the timeline. Until one
  // is picked the pipeline shows the whole run.
  const [pickedSection, setPickedSection] = useState<Section>();
  const { startMs: sectionStartMs, endMs: sectionEndMs } =
    isRunning || !pickedSection ? { startMs: 0, endMs } : pickedSection;
  const section = useMemo(
    (): Section => ({ startMs: sectionStartMs, endMs: sectionEndMs }),
    [sectionStartMs, sectionEndMs],
  );
  // The stretch that rates are averages over: the latest moments the workers
  // have reported on while the statement runs, and the section itself
  // afterwards.
  const rateSection = useMemo(
    (): Section => (isRunning ? findLiveRateSection(recording) : section),
    [isRunning, recording, section],
  );

  const [workerChoice, setWorkerChoice] = useState<WorkerChoice>("all");
  // Which dataflow is drawn: the one running at the end of the section
  // shown, or one picked by its place among the statement's dataflows.
  const [dataflowChoice, setDataflowChoice] = useState<"running" | number>("running");
  const dataflowIndex =
    dataflowChoice === "running" ? findDataflowAt(recording, section.endMs) : dataflowChoice;
  const dataflow: RecordedDataflow | undefined = recording.dataflows[dataflowIndex];
  // The operator whose details are open beside the pipeline, and the
  // dataflow it is an operator of.
  const [picked, setPicked] = useState<{ dataflowIndex: number; operator: number }>();
  const pickedOperator = picked?.dataflowIndex === dataflowIndex ? picked.operator : undefined;

  // The recording changes without React knowing. Whenever it gains a report
  // the run's end moves, so what is read from it is read again when that
  // does.
  const lookedAtWorkers = useMemo(
    () => (workerChoice === "all" ? new Set(listWorkers(recording)) : workerChoice),
    [workerChoice, recording, endMs],
  );
  const state = useMemo(
    () => dataflow && readDataflowState(dataflow, lookedAtWorkers, section, rateSection),
    [dataflow, lookedAtWorkers, section, rateSection],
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
      syncOperatorNodes(
        current,
        dataflowIndex,
        dataflow,
        positions,
        state,
        lookedAtWorkers,
        isRunning,
        pickedOperator,
      ),
    );
  }, [dataflowIndex, dataflow, positions, state, lookedAtWorkers, isRunning, pickedOperator, setNodes]);
  const edges = useMemo(() => {
    if (!dataflow || !state) return [];
    return dataflow.operators.flatMap((operator, operatorIndex) => {
      const drawEdge = (from: number, isSideInput: boolean): OperatorFlowEdge => ({
        id: `dataflow-${dataflowIndex}-from-${from}-to-${operatorIndex}`,
        type: "operatorInput",
        source: `dataflow-${dataflowIndex}-operator-${from}`,
        target: `dataflow-${dataflowIndex}-operator-${operatorIndex}`,
        data: {
          isFlowing: state.operators[from].coresBusy >= BUSY_CORES_THRESHOLD,
          isSideInput,
          isLive: isRunning,
          // A side input is a finished result, not rows on their way.
          rows:
            dataflow.operators[from].countsRowsSent && !isSideInput
              ? { sent: state.operators[from].totals.rowsSent, perSecond: state.operators[from].rowsPerSecond }
              : undefined,
        },
      });
      return [
        ...operator.inputs.map((input) => drawEdge(input, false)),
        ...operator.sideInputs.map((sideInput) => drawEdge(sideInput, true)),
      ];
    });
  }, [dataflowIndex, dataflow, state, isRunning]);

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
              title="Draw whichever dataflow was running at the end of the section shown"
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
      <DataflowSummary
        state={state}
        isLive={isRunning}
        rowGroupsPrunedInPlanning={recording.rowGroupsPrunedInPlanning}
      />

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
            section={section}
            isLive={isRunning}
            onClose={() => setPicked(undefined)}
          />
        )}
      </div>

      <Timeline
        endMs={endMs}
        isRunning={isRunning}
        section={section}
        coresBusySamples={coresBusySamples}
        coresBusyCeiling={Math.max(1, lookedAtWorkers.size)}
        dataflowStartsMs={recording.dataflows.map((each) => each.startedAtMs)}
        onPickSection={setPickedSection}
      />
    </div>
  );
}
