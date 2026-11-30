import { useMemo, useState } from "react";
import { AnalysisView, type AnalyzedRun } from "./analysis/AnalysisView";
import { streamAnalyzedStatement, type StatementResult } from "./analysis/analysisStream";
import { createRecording, recordLiveStats } from "./analysis/recording";
import { postBackend, readBackend } from "./backend";
import { SqlEditor, type SqlColumn } from "./components/SqlEditor";
import { fetchTables } from "./tables";
import { usePolledReading } from "./usePolledReading";

// Where the browser keeps the statement being written, so it is still there
// after a visit to another page.
const STORED_STATEMENT_KEY = "pivot-web.statement";
// Where it keeps whether statements are run with the server's stats.
const STORED_STATS_KEY = "pivot-web.with-stats";
// Where it keeps whether statements are analyzed while they run.
const STORED_ANALYZE_KEY = "pivot-web.analyze";
const FIRST_STATEMENT =
  "SELECT datastore, schema, name, total_rows, bytes\nFROM system.tables\nORDER BY bytes DESC;";

// The server's own tables, which the backend's table list leaves out.
const SYSTEM_TABLES = ["datastores", "tables", "columns", "table_files", "memory_blocks", "connections"];

type Run =
  | { status: "idle" }
  | { status: "running" }
  | { status: "done"; result: StatementResult }
  | { status: "failed"; reason: string };

// The browser's storage can be switched off or full; the editor then just
// starts from the first statement and forgets what is written in it.
function readStoredStatement(): string {
  try {
    return window.localStorage.getItem(STORED_STATEMENT_KEY) ?? FIRST_STATEMENT;
  } catch {
    return FIRST_STATEMENT;
  }
}

function storeStatement(statement: string): void {
  try {
    window.localStorage.setItem(STORED_STATEMENT_KEY, statement);
  } catch {
    // Nowhere to keep it: see `readStoredStatement`.
  }
}

// A switch is off until it is turned on, and off again in a browser that
// keeps nothing.
function readStoredSwitch(key: string): boolean {
  try {
    return window.localStorage.getItem(key) === "on";
  } catch {
    return false;
  }
}

function storeSwitch(key: string, isOn: boolean): void {
  try {
    window.localStorage.setItem(key, isOn ? "on" : "off");
  } catch {
    // Nowhere to keep it: see `readStoredSwitch`.
  }
}

// The parts of a notice, which the server writes as one line with its
// groups of figures set apart by a bar or by wider gaps.
function splitNotice(notice: string): string[] {
  return notice.split(/\s\|\s|\s{2,}/);
}

// A name as SQL takes it: bare when it is plain lower-case and no keyword the
// server reserves, and quoted otherwise.
function quoteName(name: string): string {
  return /^[a-z_][a-z0-9_]*$/.test(name) && name !== "default" ? name : `"${name.replaceAll('"', '""')}"`;
}

export function QueryPage() {
  const [statement, setStatement] = useState(readStoredStatement);
  const [run, setRun] = useState<Run>({ status: "idle" });
  // Whether the server measures each statement and reports where its time
  // went, which it does at some cost to the statement.
  const [withStats, setWithStats] = useState(() => readStoredSwitch(STORED_STATS_KEY));
  // Whether the server reports what every worker is doing while a statement
  // runs, which the page draws as a pipeline of the statement's operators.
  const [isAnalyzing, setIsAnalyzing] = useState(() => readStoredSwitch(STORED_ANALYZE_KEY));
  // The latest statement that was run analyzed, and how many such runs there
  // have been, which tells one run's pipeline from the next's.
  const [analyzed, setAnalyzed] = useState<{ run: AnalyzedRun; runCount: number }>();
  // Which of an analyzed statement's two views is open.
  const [openView, setOpenView] = useState<"pipeline" | "result">("pipeline");
  const tables = usePolledReading("tables", fetchTables);
  // The names the editor completes from. Without them it still completes
  // keywords, so a failed read is not reported here.
  const loadedColumns = usePolledReading("columns", () =>
    readBackend<{ columns: SqlColumn[] }>("/api/columns"),
  );
  // Every reading is a new list even when nothing changed; the editor is only
  // handed a new one when its contents differ, so a reading does not shut the
  // list of completions on someone using it.
  const columnsJson = loadedColumns.status === "live" ? JSON.stringify(loadedColumns.reading.columns) : "[]";
  const columns = useMemo(() => JSON.parse(columnsJson) as SqlColumn[], [columnsJson]);

  // Runs `sql` with the server's live stats on. The pipeline is drawn from
  // the recording while reports are still being added to it.
  const runAnalyzedStatement = async (sql: string) => {
    const analyzedRun: AnalyzedRun = { recording: createRecording() };
    const runCount = (analyzed?.runCount ?? 0) + 1;
    setAnalyzed({ run: analyzedRun, runCount });
    setOpenView("pipeline");
    // The statement ran for as long as the backend measured, or, when it
    // failed, for as long as the backend's reports about it go.
    const finishRun = (ranForMs: number) => setAnalyzed({ run: { ...analyzedRun, ranForMs }, runCount });
    await streamAnalyzedStatement(sql, withStats, (event) => {
      if (event.event === "liveStats") {
        recordLiveStats(analyzedRun.recording, event.atMs, event.message);
      } else if (event.event === "clock") {
        analyzedRun.recording.reportedUntilMs = event.atMs;
      } else if (event.event === "result") {
        finishRun(Math.max(event.result.elapsedMs, analyzedRun.recording.reportedUntilMs));
        setRun({ status: "done", result: event.result });
      } else {
        finishRun(analyzedRun.recording.reportedUntilMs);
        setRun({ status: "failed", reason: event.error });
      }
    });
  };

  const runStatement = async (sql: string) => {
    setRun({ status: "running" });
    try {
      if (isAnalyzing) {
        await runAnalyzedStatement(sql);
      } else {
        setAnalyzed(undefined);
        const result = await postBackend<StatementResult>("/api/query", { sql, withStats });
        setRun({ status: "done", result });
      }
    } catch (error) {
      setAnalyzed(undefined);
      setRun({ status: "failed", reason: error instanceof Error ? error.message : String(error) });
    }
  };

  const toggleStats = () => {
    setWithStats(!withStats);
    storeSwitch(STORED_STATS_KEY, !withStats);
  };

  const toggleAnalyzing = () => {
    setIsAnalyzing(!isAnalyzing);
    storeSwitch(STORED_ANALYZE_KEY, !isAnalyzing);
  };

  const isResultOpen = !analyzed || openView === "result";

  const writeStatement = (sql: string) => {
    setStatement(sql);
    storeStatement(sql);
  };

  // Picking a table writes a statement that reads its first rows, and runs it.
  const openTable = (qualifiedName: string) => {
    const sql = `SELECT * FROM ${qualifiedName} LIMIT 100;`;
    writeStatement(sql);
    runStatement(sql);
  };

  return (
    <div className="tables-page">
      <aside className="table-list">
        <div className="section-label">Tables</div>
        {tables.status === "failed" && (
          <p className="connections-notice is-failed" role="alert">
            Cannot read the server's tables: {tables.reason}
          </p>
        )}
        {tables.status === "live" &&
          tables.reading.tables.map((table) => (
            <button
              key={table.id}
              type="button"
              className="table-link"
              onClick={() =>
                openTable([table.datastore, table.schema, table.name].map(quoteName).join("."))
              }
            >
              <span className="table-link-name">{table.name}</span>
              <span className="table-link-facts">
                {table.datastore}.{table.schema} · {table.totalRows.toLocaleString()} rows
              </span>
            </button>
          ))}
        <div className="section-label table-list-divider">System</div>
        {SYSTEM_TABLES.map((name) => (
          <button key={name} type="button" className="table-link" onClick={() => openTable(`system.${name}`)}>
            <span className="table-link-name">{name}</span>
          </button>
        ))}
      </aside>

      <section className="query-pane">
        <SqlEditor
          value={statement}
          columns={columns}
          onChange={writeStatement}
          onRun={() => runStatement(statement)}
        />
        <div className="query-bar">
          <button
            type="button"
            className="query-run"
            disabled={run.status === "running" || statement.trim() === ""}
            onClick={() => runStatement(statement)}
          >
            Run
          </button>
          <span className="query-hint">Ctrl or ⌘ + Enter</span>
          <label className="query-stats">
            <input type="checkbox" role="switch" checked={withStats} onChange={toggleStats} />
            <span className="query-stats-track" aria-hidden="true" />
            Collect stats
          </label>
          <label className="query-stats" title="Draw the statement's operators as a pipeline while it runs">
            <input type="checkbox" role="switch" checked={isAnalyzing} onChange={toggleAnalyzing} />
            <span className="query-stats-track" aria-hidden="true" />
            Analyze
          </label>
          <span className={withStats || isAnalyzing ? "query-caution is-in-effect" : "query-caution"}>
            Can slow queries down slightly
          </span>
          <span className="query-status">
            {run.status === "running" && "Running…"}
            {run.status === "done" &&
              `${run.result.rows.length.toLocaleString()}${run.result.isCutShort ? "+" : ""} ${
                run.result.rows.length === 1 ? "row" : "rows"
              } · ${run.result.elapsedMs.toLocaleString()} ms`}
          </span>
        </div>

        {run.status === "failed" && (
          <p className="connections-notice is-failed query-failure" role="alert">
            {run.reason}
          </p>
        )}
        {analyzed && (
          <div className="query-views" role="tablist">
            <button
              type="button"
              role="tab"
              aria-selected={openView === "pipeline"}
              onClick={() => setOpenView("pipeline")}
            >
              Pipeline
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={openView === "result"}
              onClick={() => setOpenView("result")}
            >
              Result
            </button>
          </div>
        )}
        {analyzed && openView === "pipeline" && <AnalysisView key={analyzed.runCount} run={analyzed.run} />}
        {isResultOpen &&
          run.status === "done" &&
          run.result.notices.map((notice, noticeIndex) => (
            <p key={noticeIndex} className="query-notice">
              {splitNotice(notice).map((part, partIndex) => (
                <span key={partIndex}>{part}</span>
              ))}
            </p>
          ))}
        {isResultOpen && run.status === "done" && run.result.isCutShort && (
          <p className="page-note">
            Showing the first {run.result.rows.length.toLocaleString()} rows; the result has more.
          </p>
        )}
        {isResultOpen && run.status === "done" && run.result.columns.length === 0 && (
          <p className="page-note">The statement ran and returned no rows.</p>
        )}
        {isResultOpen && run.status === "done" && run.result.columns.length > 0 && (
          <div className="query-result">
            <table className="file-list">
              <thead>
                <tr>
                  {run.result.columns.map((column, index) => (
                    <th key={index}>{column}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {run.result.rows.map((row, rowIndex) => (
                  <tr key={rowIndex}>
                    {row.map((value, columnIndex) =>
                      value === null ? (
                        <td key={columnIndex} className="is-null">
                          NULL
                        </td>
                      ) : (
                        <td key={columnIndex} className="query-value" title={value}>
                          {value}
                        </td>
                      ),
                    )}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </div>
  );
}
