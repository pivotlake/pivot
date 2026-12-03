import { formatBytes, formatCount, formatMicroseconds } from "../format";
import {
  describeCoresBusy,
  describeFilesSelected,
  formatShare,
  readScanSelection,
  ROW_GROUP_STATS,
} from "./OperatorNode";
import {
  readOperatorByWorker,
  type OperatorState,
  type OperatorTotals,
  type RecordedDataflow,
  type RecordedOperator,
  type RecordedPlanNode,
  type Section,
} from "./recording";

// One kind of IO an operator did: how much, in how many requests, and how
// long those requests were in flight, added up over them.
function IoFact(props: { label: string; bytes: number; requests: number; waitUs: number; note?: string }) {
  if (props.requests === 0) return null;
  return (
    <>
      <dt>{props.label}</dt>
      <dd>
        {formatBytes(props.bytes)} in {props.requests.toLocaleString()} requests,{" "}
        {formatMicroseconds(props.waitUs)} in flight
        {props.note}
      </dd>
    </>
  );
}

function sumIoBytes(totals: OperatorTotals): number {
  return totals.httpBytes + totals.diskCacheBytes + totals.diskBytes;
}

// Everything known about one operator during the section shown: its figures
// over the workers looked at, and then every worker's own. For a plan node's
// operators merged into one, the figures are of those operators together,
// and the operators are listed.
export function OperatorDetails(props: {
  // The dataflow that is drawn, and the operator's index in it.
  dataflow: RecordedDataflow;
  operatorIndex: number;
  state: OperatorState;
  // The nodes of the statement's plan, when the server described it.
  planNodes?: RecordedPlanNode[];
  // The operators merged into this one, each with the CPU time it used
  // during the section over the workers looked at. Absent for an operator
  // that is drawn as itself.
  mergedOperators?: { operator: RecordedOperator; cpuUs: number }[];
  // The operator's part of the CPU time the workers looked at spent in the
  // dataflow, from 0 to 1.
  shareOfCpu: number;
  // The dataflow's workers, in the order of `state.coresBusyByWorker`.
  workers: number[];
  lookedAtWorkers: ReadonlySet<number>;
  section: Section;
  // Whether the statement is still running, so that the rates are what the
  // operator is doing right now and not averages over the section.
  isLive: boolean;
  onClose: () => void;
}) {
  const { dataflow, operatorIndex, state, planNodes, mergedOperators, lookedAtWorkers, section, isLive } = props;
  const operator = dataflow.operators[operatorIndex];
  const { totals } = state;
  const byWorker = readOperatorByWorker(dataflow, operatorIndex, section);
  const hasIo = byWorker.some(({ totals: workerTotals }) => sumIoBytes(workerTotals) > 0);
  const coresBusy = describeCoresBusy(state, isLive);
  const selection = readScanSelection(operator);
  const filesSelected = describeFilesSelected(selection);
  // What became of the row groups of the files the scan reads: ruled out
  // when the statement was planned, or fetched, found in memory or ruled out as
  // the scan ran.
  const rowGroupLines: string[] = [];
  if (selection.rowGroupsPrunedByStatistics) {
    rowGroupLines.push(`${selection.rowGroupsPrunedByStatistics.toLocaleString()} pruned by statistics`);
  }
  for (const { name, label } of ROW_GROUP_STATS) {
    const count = state.customStatCounts.get(name);
    if (count) rowGroupLines.push(`${count.toLocaleString()} ${label}`);
  }
  const otherStats = [...state.customStatCounts].filter(
    ([name]) => !ROW_GROUP_STATS.some((rowGroupStat) => rowGroupStat.name === name),
  );

  return (
    <aside className="operator-details">
      <div className="operator-details-heading">
        <span className="operator-details-name" title={operator.name}>
          {operator.name}
        </span>
        <span className="operator-index">{operator.tag}</span>
        <button type="button" title="Close" onClick={props.onClose}>
          ×
        </button>
      </div>
      <div className="section-label">
        {isLive
          ? `so far, at ${(section.endMs / 1000).toFixed(2)} s`
          : `${(section.startMs / 1000).toFixed(2)} s to ${(section.endMs / 1000).toFixed(2)} s`}
        , over {lookedAtWorkers.size}{" "}
        {lookedAtWorkers.size === 1 ? "worker" : "workers"}
      </div>

      <dl className="operator-facts">
        {mergedOperators && (
          <>
            <dt title="This node's line of the statement's plan, as EXPLAIN prints it">plan node</dt>
            <dd>{operator.name}</dd>
          </>
        )}
        {!mergedOperators && planNodes && operator.planNode !== undefined && (
          <>
            <dt title="The node of the statement's plan this operator was created for">plan node</dt>
            <dd>
              #{operator.planNode} {planNodes[operator.planNode].description}
            </dd>
          </>
        )}
        {operator.sideInputs.map((sideInput) => (
          <div key={sideInput} className="operator-fact-pair">
            <dt title="An operator whose result this one uses without reading it as input, as a join's probe uses its build side">
              uses
            </dt>
            <dd>
              the result of {dataflow.operators[sideInput].name} {dataflow.operators[sideInput].tag}
            </dd>
          </div>
        ))}
        {operator.filesDirectory !== undefined && (
          <>
            <dt title="The directory of the files this operator reported on">files in</dt>
            <dd>{operator.filesDirectory}</dd>
          </>
        )}
        <dt>cpu</dt>
        <dd>
          {formatMicroseconds(totals.cpuUs)}, {formatShare(props.shareOfCpu)} of the cpu
        </dd>
        <dt>{isLive ? "right now" : "on average"}</dt>
        <dd>
          {coresBusy ? `${coresBusy} busy` : "idle"}
          {state.rowsPerSecond > 0 && `, sending ${formatCount(state.rowsPerSecond)} rows/s`}
          {state.ioBytesPerSecond > 0 && `, reading ${formatBytes(state.ioBytesPerSecond)}/s`}
        </dd>
        {operator.countsRowsSent && (
          <>
            <dt>rows sent</dt>
            <dd>{Math.round(totals.rowsSent).toLocaleString()}</dd>
          </>
        )}
        <IoFact
          label="http"
          bytes={totals.httpBytes}
          requests={totals.httpRequests}
          waitUs={totals.httpWaitUs}
          note={totals.httpReissues > 0 ? `, ${totals.httpReissues.toLocaleString()} reissued` : undefined}
        />
        <IoFact
          label="disk cache"
          bytes={totals.diskCacheBytes}
          requests={totals.diskCacheRequests}
          waitUs={totals.diskCacheWaitUs}
        />
        <IoFact label="disk" bytes={totals.diskBytes} requests={totals.diskRequests} waitUs={totals.diskWaitUs} />
        {filesSelected !== undefined && (
          <>
            <dt title="How many of the table's files the scan reads: those its filters could not rule out">
              files read
            </dt>
            <dd>{filesSelected}</dd>
          </>
        )}
        {rowGroupLines.length > 0 && (
          <>
            <dt title="What became of the row groups of the files the scan reads">row groups</dt>
            <dd>
              {rowGroupLines.map((line) => (
                <div key={line}>{line}</div>
              ))}
            </dd>
          </>
        )}
        {otherStats.map(([name, count]) => (
          <div key={name} className="operator-fact-pair">
            <dt>{name}</dt>
            <dd>{count.toLocaleString()}</dd>
          </div>
        ))}
      </dl>

      {mergedOperators && (
        <table className="operator-by-worker">
          <thead>
            <tr>
              <th title="The operators the server created for this plan node">operator</th>
              <th>cpu</th>
            </tr>
          </thead>
          <tbody>
            {mergedOperators.map(({ operator: mergedOperator, cpuUs }) => (
              <tr key={mergedOperator.tag}>
                <td>
                  {mergedOperator.name} {mergedOperator.tag}
                </td>
                <td>{formatMicroseconds(cpuUs)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      <table className="operator-by-worker">
        <thead>
          <tr>
            <th>worker</th>
            <th>cpu</th>
            <th>{isLive ? "of a core now" : "of a core"}</th>
            {operator.countsRowsSent && <th>rows</th>}
            {hasIo && <th>read</th>}
          </tr>
        </thead>
        <tbody>
          {byWorker.map(({ worker, totals: workerTotals }, position) => {
            const coresBusy = Math.max(0, state.coresBusyByWorker[position]);
            return (
              <tr key={worker} className={lookedAtWorkers.has(worker) ? undefined : "is-not-looked-at"}>
                <td>{worker}</td>
                <td>{formatMicroseconds(workerTotals.cpuUs)}</td>
                <td>
                  <span className="operator-by-worker-busy">
                    <i style={{ width: `${Math.min(1, coresBusy) * 100}%` }} />
                  </span>
                  {formatShare(coresBusy)}
                </td>
                {operator.countsRowsSent && <td>{formatCount(workerTotals.rowsSent)}</td>}
                {hasIo && <td>{formatBytes(sumIoBytes(workerTotals))}</td>}
              </tr>
            );
          })}
        </tbody>
      </table>
    </aside>
  );
}
