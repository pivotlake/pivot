// Which workers the pipeline's figures are added up over: all of them, or
// the ones picked here.
export type WorkerChoice = "all" | ReadonlySet<number>;

// The workers picked after `worker`'s button is pressed. Out of all of them
// it picks that one alone; after that it adds the worker or takes it away,
// and taking the last one away is all of them again.
function toggleWorker(choice: WorkerChoice, worker: number): WorkerChoice {
  if (choice === "all") return new Set([worker]);
  const picked = new Set(choice);
  if (!picked.delete(worker)) picked.add(worker);
  return picked.size === 0 ? "all" : picked;
}

// A button for every worker, filled by how much of a core the worker is
// using at the moment being shown, and one for all of them.
export function WorkerPicker(props: {
  // The workers that ran the dataflow being shown.
  workers: number[];
  // The share of a core each is using, in the order of `workers`.
  coresBusyByWorker: number[];
  finishedWorkers: ReadonlySet<number>;
  choice: WorkerChoice;
  onChoose: (choice: WorkerChoice) => void;
}) {
  const { workers, choice } = props;
  return (
    <div className="worker-picker" role="group" aria-label="Workers to look at">
      <span className="section-label">Workers</span>
      <button
        type="button"
        className="worker-button is-all"
        aria-pressed={choice === "all"}
        onClick={() => props.onChoose("all")}
      >
        all {workers.length}
      </button>
      {workers.map((worker, position) => {
        const coresBusy = Math.min(1, Math.max(0, props.coresBusyByWorker[position]));
        const isFinished = props.finishedWorkers.has(worker);
        return (
          <button
            key={worker}
            type="button"
            className={isFinished ? "worker-button is-finished" : "worker-button"}
            aria-pressed={choice !== "all" && choice.has(worker)}
            title={`worker ${worker}: ${(coresBusy * 100).toFixed(0)}% of a core${
              isFinished ? ", finished this dataflow" : ""
            }`}
            onClick={() => props.onChoose(toggleWorker(choice, worker))}
          >
            <i style={{ height: `${coresBusy * 100}%` }} aria-hidden="true" />
            <span>{worker}</span>
          </button>
        );
      })}
    </div>
  );
}
