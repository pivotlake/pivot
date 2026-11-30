import { formatBytes, formatCount, formatMicroseconds } from "../format";
import { describeCoresBusy, formatShare, ROW_GROUP_STATS } from "./OperatorNode";
import {
  readOperatorByWorker,
  type OperatorState,
  type OperatorTotals,
  type RecordedDataflow,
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
// over the workers looked at, and then every worker's own.
export function OperatorDetails(props: {
  dataflow: RecordedDataflow;
  operatorIndex: number;
  state: OperatorState;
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
  const { dataflow, operatorIndex, state, lookedAtWorkers, section, isLive } = props;
  const operator = dataflow.operators[operatorIndex];
  const { totals } = state;
  const byWorker = readOperatorByWorker(dataflow, operatorIndex, section);
  const hasIo = byWorker.some(({ totals: workerTotals }) => sumIoBytes(workerTotals) > 0);
  const coresBusy = describeCoresBusy(state, isLive);
  const otherStats = [...state.customStatCounts].filter(
    ([name]) => !ROW_GROUP_STATS.some((rowGroupStat) => rowGroupStat.name === name),
  );

  return (
    <aside className="operator-details">
      <div className="operator-details-heading">
        <span className="operator-details-name">{operator.name}</span>
        <span className="operator-index">#{operatorIndex}</span>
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
        {operator.sideInputs.map((sideInput) => (
          <div key={sideInput} className="operator-fact-pair">
            <dt title="An operator whose result this one uses without reading it as input, as a join's probe uses its build side">
              uses
            </dt>
            <dd>
              the result of {dataflow.operators[sideInput].name} #{sideInput}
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
        {ROW_GROUP_STATS.map(({ name, label }) => {
          const count = state.customStatCounts.get(name);
          return count ? (
            <div key={name} className="operator-fact-pair">
              <dt>row groups</dt>
              <dd>
                {count.toLocaleString()} {label}
              </dd>
            </div>
          ) : null;
        })}
        {otherStats.map(([name, count]) => (
          <div key={name} className="operator-fact-pair">
            <dt>{name}</dt>
            <dd>{count.toLocaleString()}</dd>
          </div>
        ))}
      </dl>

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
