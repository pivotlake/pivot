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

// What a row of the pipeline stands for: one operator of the dataflow, or
// every operator that was created for one node of the statement's plan.
type PipelineRows = "operators" | "planNodes";
// Where the page keeps which of the two was last picked.
const STORED_PIPELINE_ROWS_KEY = "pivot-web.analysis-pipeline-rows";

function readStoredPipelineRows(): PipelineRows {
  return window.localStorage.getItem(STORED_PIPELINE_ROWS_KEY) === "operators" ? "operators" : "planNodes";
}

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
  graphKey: string,
  dataflow: RecordedDataflow,
  positions: { x: number; y: number }[],
  state: DataflowState,
  lookedAtWorkers: ReadonlySet<number>,
  isLive: boolean,
  pickedOperator: number | undefined,
): OperatorFlowNode[] {
  return dataflow.operators.map((operator, operatorIndex): OperatorFlowNode => {
    const nodeId = `${graphKey}-operator-${operatorIndex}`;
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
  const recordedDataflow: RecordedDataflow | undefined = recording.dataflows[dataflowIndex];
  // What a row of the pipeline stands for. A plan node's operators can only
  // be drawn as one when the server described the statement's plan.
  const [pipelineRows, setPipelineRows] = useState(readStoredPipelineRows);
  const choosePipelineRows = (rows: PipelineRows) => {
    window.localStorage.setItem(STORED_PIPELINE_ROWS_KEY, rows);
    setPipelineRows(rows);
  };
  const planNodeMerge = pipelineRows === "planNodes" ? recordedDataflow?.mergedByPlanNode : undefined;
  // The dataflow that is drawn: the one the server described, or that one
  // with every plan node's operators merged into one.
  const dataflow = planNodeMerge ? planNodeMerge.dataflow : recordedDataflow;
  // Tells this dataflow's graph from the graph of another, and from the
  // graph of the same dataflow drawn the other way.
  const graphKey = `${planNodeMerge ? "plan-nodes" : "operators"}-of-dataflow-${dataflowIndex}`;
  // The operator whose details are open beside the pipeline, and the graph
  // it is drawn in.
  const [picked, setPicked] = useState<{ graphKey: string; operator: number }>();
  const pickedOperator = picked?.graphKey === graphKey ? picked.operator : undefined;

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

  const [nodes, setNodes, onNodesChange] = useNodesState<OperatorFlowNode>([]);
  // The nodes are brought up to date after a draw, so the first draw of
  // another graph still holds the nodes of the graph before it. Those are
  // left out: React Flow fits the view to the first nodes it measures, and
  // would fit it to the graph that was drawn before.
  const graphNodes = useMemo(
    () => nodes.filter((node) => node.id.startsWith(`${graphKey}-operator-`)),
    [nodes, graphKey],
  );
  const positions = useMemo(() => dataflow && layoutOperators(dataflow.operators), [dataflow]);
  useEffect(() => {
    if (!dataflow || !state || !positions) return;
    setNodes((current) =>
      syncOperatorNodes(
        current,
        graphKey,
        dataflow,
        positions,
        state,
        lookedAtWorkers,
        isRunning,
        pickedOperator,
      ),
    );
  }, [graphKey, dataflow, positions, state, lookedAtWorkers, isRunning, pickedOperator, setNodes]);
  const edges = useMemo(() => {
    if (!dataflow || !state) return [];
    return dataflow.operators.flatMap((operator, operatorIndex) => {
      const drawEdge = (from: number, isSideInput: boolean): OperatorFlowEdge => ({
        id: `${graphKey}-from-${from}-to-${operatorIndex}`,
        type: "operatorInput",
        source: `${graphKey}-operator-${from}`,
        target: `${graphKey}-operator-${operatorIndex}`,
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
  }, [graphKey, dataflow, state, isRunning]);

  // The operators merged into the picked row, each with the CPU time it used
  // during the section shown, when the row is a plan node's operators.
  const mergedOperatorsOfPicked = useMemo(() => {
    const mergedOperators =
      pickedOperator === undefined ? undefined : dataflow?.operators[pickedOperator].mergedOperators;
    if (!recordedDataflow || !mergedOperators) return undefined;
    const operatorsState = readDataflowState(recordedDataflow, lookedAtWorkers, section, rateSection);
    return mergedOperators.map((operatorIndex) => ({
      operator: recordedDataflow.operators[operatorIndex],
      cpuUs: operatorsState.operators[operatorIndex].totals.cpuUs,
    }));
  }, [recordedDataflow, dataflow, pickedOperator, lookedAtWorkers, section, rateSection]);

  if (!recordedDataflow || !dataflow || !state) {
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
        {recordedDataflow.mergedByPlanNode && (
          <div className="dataflow-picker" role="group" aria-label="What a row of the pipeline stands for">
            <span className="section-label">Graph</span>
            <button
              type="button"
              className="worker-button is-all"
              aria-pressed={pipelineRows === "planNodes"}
              title="One row for every node of the statement's plan, holding what the operators created for it did together"
              onClick={() => choosePipelineRows("planNodes")}
            >
              plan nodes
            </button>
            <button
              type="button"
              className="worker-button is-all"
              aria-pressed={pipelineRows === "operators"}
              title="One row for every operator of the dataflow"
              onClick={() => choosePipelineRows("operators")}
            >
              operators
            </button>
          </div>
        )}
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
          // A different dataflow is a different graph, fitted to the view anew,
          // and so is the same dataflow drawn the other way.
          key={graphKey}
          nodes={graphNodes}
          edges={edges}
          nodeTypes={nodeTypes}
          edgeTypes={edgeTypes}
          onNodesChange={onNodesChange}
          onNodeClick={(_, node) => setPicked({ graphKey, operator: node.data.operatorIndex })}
          onPaneClick={() => setPicked(undefined)}
          nodeOrigin={[0.5, 0]}
          fitView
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
            planNodes={recording.planNodes}
            mergedOperators={mergedOperatorsOfPicked}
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
