import { useEffect, useMemo, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { EvidenceGraph } from "../components/EvidenceGraph";
import { Badge, EmptyState, ErrorState, PageTitle, Panel, RelativeTimestamp, StatusText } from "../components/ui";
import { buildExecutionGraph } from "../lib/graphBuilders";
import { useApiQuery } from "../lib/queries";
import type { AirflowDag, AirflowDagRun, Page } from "../lib/types";

export function ExecutionsPage() {
  const [selectedDagId, setSelectedDagId] = useState("");
  const [dagOffset, setDagOffset] = useState(0);
  const [runOffset, setRunOffset] = useState(0);
  const dags = useApiQuery<Page<AirflowDag>>(
    ["airflow-dags", dagOffset],
    `/airflow/dags?limit=100&offset=${dagOffset}`,
  );
  const selectedDag = dags.data?.dags?.find((dag) => dag.dag_id === selectedDagId)
    || dags.data?.dags?.[0];
  useEffect(() => {
    setRunOffset(0);
  }, [selectedDag?.dag_id]);
  const runs = useApiQuery<Page<AirflowDagRun>>(
    ["airflow-runs", selectedDag?.dag_id, runOffset],
    `/airflow/dags/${encodeURIComponent(selectedDag?.dag_id || "")}/runs?limit=100&offset=${runOffset}`,
    Boolean(selectedDag?.dag_id),
  );
  const runRows = runs.data?.dag_runs || [];
  const statusCounts = useMemo(() => {
    const counts = new Map<string, number>();
    for (const run of runRows) {
      const state = run.state || "UNKNOWN";
      counts.set(state, (counts.get(state) || 0) + 1);
    }
    return [...counts.entries()].map(([state, count]) => ({ state, count }));
  }, [runRows]);
  const graph = useMemo(
    () => buildExecutionGraph(selectedDag, runRows),
    [selectedDag, runRows],
  );

  return (
    <>
      <PageTitle
        eyebrow="Airflow / Executions"
        title="DAG executions"
        description="Inspect DAG metadata and current run outcomes from the authenticated Airflow REST API."
        actions={<Badge tone="neutral">{dags.data?.total_entries ?? "—"} DAGs discovered</Badge>}
      />
      {dags.isError ? <ErrorState error={dags.error} retry={() => void dags.refetch()} /> : null}
      {runs.isError ? <ErrorState error={runs.error} retry={() => void runs.refetch()} /> : null}
      <div className="toolbar-panel">
        <label htmlFor="dag-select">Airflow DAG</label>
        <select
          id="dag-select"
          value={selectedDag?.dag_id || ""}
          onChange={(event) => {
            setSelectedDagId(event.target.value);
            setRunOffset(0);
          }}
          disabled={!dags.data?.dags?.length}
        >
          {(dags.data?.dags || []).map((dag) => <option key={dag.dag_id} value={dag.dag_id}>{dag.dag_id}</option>)}
        </select>
        {selectedDag ? <StatusText value={selectedDag.is_paused ? "PAUSED" : selectedDag.is_active ? "ACTIVE" : "INACTIVE"} /> : null}
        {selectedDag?.next_dagrun ? <span className="muted">Next run <RelativeTimestamp value={selectedDag.next_dagrun} /></span> : null}
        <div className="pagination-controls">
          <button className="button button-secondary" disabled={dagOffset === 0} onClick={() => setDagOffset(Math.max(0, dagOffset - 100))}>Previous DAGs</button>
          <span className="muted">{dags.data?.total_entries ? `${dagOffset + 1}–${Math.min(dagOffset + 100, dags.data.total_entries)} of ${dags.data.total_entries}` : `0 of ${dags.data?.total_entries ?? "—"}`}</span>
          <button className="button button-secondary" disabled={!dags.data || dagOffset + 100 >= dags.data.total_entries} onClick={() => setDagOffset(dagOffset + 100)}>Next DAGs</button>
        </div>
      </div>
      {!dags.data?.dags?.length && !dags.isError ? <EmptyState title="No DAGs returned" detail="The authenticated Airflow API returned an empty DAG list." /> : null}
      {selectedDag ? (
        <>
          <Panel title="Execution evidence graph" subtitle="Edges represent the API association between the selected DAG and its returned runs.">
            <EvidenceGraph title="Airflow DAG runs" nodes={graph.nodes} edges={graph.edges} />
          </Panel>
          <div className="content-grid">
            <Panel title="Observed run states" subtitle="Counts are computed from the current Airflow result page.">
              {runs.isError ? <p className="muted">Run states are unavailable; no zero counts are inferred.</p>
                : statusCounts.length ? (
                  <div className="chart-container chart-container-small" role="img" aria-label="Observed Airflow run counts by state">
                    <ResponsiveContainer width="100%" height="100%">
                      <BarChart data={statusCounts}>
                        <CartesianGrid stroke="#25354a" strokeDasharray="3 3" />
                        <XAxis dataKey="state" stroke="#90a0b6" />
                        <YAxis allowDecimals={false} stroke="#90a0b6" />
                        <Tooltip />
                        <Bar dataKey="count" name="Returned runs" fill="#31c6aa" radius={[5, 5, 0, 0]} />
                      </BarChart>
                    </ResponsiveContainer>
                  </div>
                ) : <EmptyState title="No run outcomes returned" detail="No DAG runs are present in the current response." />}
            </Panel>
            <Panel title="Run records" subtitle={`${runs.data?.total_entries ?? "—"} total run entries reported by Airflow; showing this page.`}>
              {runRows.length ? (
                <div className="table-scroll">
                  <table>
                    <thead><tr><th>Run ID</th><th>State</th><th>Run type</th><th>Start</th><th>End</th></tr></thead>
                    <tbody>{runRows.map((run) => (
                      <tr key={run.dag_run_id}>
                        <td className="mono">{run.dag_run_id}</td>
                        <td><StatusText value={run.state} /></td>
                        <td>{run.run_type || "Not recorded"}</td>
                        <td><RelativeTimestamp value={run.start_date || run.logical_date} /></td>
                        <td><RelativeTimestamp value={run.end_date} /></td>
                      </tr>
                    ))}</tbody>
                  </table>
                </div>
              ) : !runs.isError ? <EmptyState title="No runs returned" detail="This DAG has no run records in the current API response." /> : null}
              {runs.data ? (
                <div className="pagination-controls pagination-bottom">
                  <button className="button button-secondary" disabled={runOffset === 0} onClick={() => setRunOffset(Math.max(0, runOffset - 100))}>Previous runs</button>
                  <span className="muted">{runs.data.total_entries ? `${runOffset + 1}–${Math.min(runOffset + 100, runs.data.total_entries)} of ${runs.data.total_entries}` : "0 runs"}</span>
                  <button className="button button-secondary" disabled={runOffset + 100 >= runs.data.total_entries} onClick={() => setRunOffset(runOffset + 100)}>Next runs</button>
                </div>
              ) : null}
            </Panel>
          </div>
        </>
      ) : null}
    </>
  );
}
