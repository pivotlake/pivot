import { formatBytes, formatMicroseconds } from "../format";
import { BUSY_CORES_THRESHOLD, formatShare, ROW_GROUP_STATS } from "./OperatorNode";
import {
  readOperatorByWorker,
  type OperatorState,
  type OperatorTotals,
  type RecordedDataflow,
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

// Everything known about one operator at the moment being shown: its
// figures over the workers looked at, and then every worker's own.
export function OperatorDetails(props: {
  dataflow: RecordedDataflow;
  operatorIndex: number;
  state: OperatorState;
  // The operator's part of the CPU time the workers looked at have spent in
  // the dataflow's operators, from 0 to 1.
  shareOfCpu: number;
  // The dataflow's workers, in the order of `state.coresBusyByWorker`.
  workers: number[];
  lookedAtWorkers: ReadonlySet<number>;
  atMs: number;
  onClose: () => void;
}) {
  const { dataflow, operatorIndex, state, lookedAtWorkers } = props;
  const operator = dataflow.operators[operatorIndex];
  const { totals } = state;
  const byWorker = readOperatorByWorker(dataflow, operatorIndex, props.atMs);
  const hasIo = byWorker.some(({ totals: workerTotals }) => sumIoBytes(workerTotals) > 0);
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
        at {(props.atMs / 1000).toFixed(2)} s, over {lookedAtWorkers.size}{" "}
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
          {formatMicroseconds(totals.cpuUs)}, {formatShare(props.shareOfCpu)} of the operators' CPU time
        </dd>
        <dt>right now</dt>
        <dd>
          {state.coresBusy >= BUSY_CORES_THRESHOLD ? `${state.coresBusy.toFixed(2)} cores busy` : "idle"}
          {state.ioBytesPerSecond > 0 && `, reading ${formatBytes(state.ioBytesPerSecond)}/s`}
        </dd>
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
            <th>of a core now</th>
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
                {hasIo && <td>{formatBytes(sumIoBytes(workerTotals))}</td>}
              </tr>
            );
          })}
        </tbody>
      </table>
    </aside>
  );
}
