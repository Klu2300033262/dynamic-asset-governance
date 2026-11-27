import { useMemo } from "react";
import { EvidenceGraph } from "../components/EvidenceGraph";
import { Badge, EmptyState, ErrorState, PageTitle, Panel, RelativeTimestamp, StatusText } from "../components/ui";
import { buildActivationRepairGraph } from "../lib/graphBuilders";
import { useApiQuery } from "../lib/queries";
import type { RepairsResponse, Trigger } from "../lib/types";

export function RepairsPage() {
  const repairs = useApiQuery<RepairsResponse>(["repairs"], "/repairs");
  const triggers = useApiQuery<Trigger[]>(["triggers"], "/triggers?limit=200");
  const history = repairs.data?.history || [];
  const graph = useMemo(
    () => buildActivationRepairGraph(triggers.data || [], history),
    [triggers.data, history],
  );

  return (
    <>
      <PageTitle
        eyebrow="Reliability / Repairs"
        title="Activation & repair evidence"
        description="Inspect trigger records, verified repair candidates, and repair history. Repair execution is intentionally not exposed here."
        actions={<Badge tone="neutral">No execution controls</Badge>}
      />
      {repairs.isError ? <ErrorState error={repairs.error} retry={() => void repairs.refetch()} /> : null}
      {triggers.isError ? <ErrorState error={triggers.error} retry={() => void triggers.refetch()} /> : null}
      {repairs.data?.verification_required ? (
        <div className="notice notice-warning" role="status">
          <strong>Verification required</strong>
          <span>One or more activation candidates could not be authoritatively verified. They are not represented as repair-eligible.</span>
        </div>
      ) : null}
      <Panel title="Trigger and repair evidence graph" subtitle="Relationships use recorded trigger IDs, source run IDs, target DAG/run IDs, and repair IDs only.">
        <EvidenceGraph title="Trigger activation and repair graph" nodes={graph.nodes} edges={graph.edges} />
      </Panel>
      <div className="content-grid">
        <Panel title="Repair history" subtitle="Persisted repair attempts and their latest known target state.">
          {!history.length ? (
            repairs.isError
              ? <p className="muted">Repair history is unavailable.</p>
              : <EmptyState title="No repair records returned" detail="No repair history records are present in the current API response." />
          ) : (
            <div className="table-scroll">
              <table>
                <thead><tr><th>Repair</th><th>Asset / target</th><th>Status</th><th>Target state</th><th>Requested</th></tr></thead>
                <tbody>{history.map((repair, index) => (
                  <tr key={repair.repair_id ?? `repair-${index}`}>
                    <td>{repair.repair_id ? `#${repair.repair_id}` : "ID not returned"}</td>
                    <td>{repair.asset_name || "Asset not recorded"}<span className="table-subline">{repair.target_dag_id || "Target DAG not recorded"}</span></td>
                    <td><StatusText value={repair.repair_status || repair.status} /></td>
                    <td><StatusText value={repair.target_state} /></td>
                    <td><RelativeTimestamp value={repair.repaired_at} /></td>
                  </tr>
                ))}</tbody>
              </table>
            </div>
          )}
        </Panel>
        <Panel title="Current verified candidates" subtitle="Only candidates verified against current Airflow evidence are included.">
          {!repairs.data?.candidates.length ? (
            repairs.isError
              ? <p className="muted">Candidate evidence unavailable; eligibility is unknown.</p>
              : <EmptyState title="No verified candidates returned" detail="The backend returned no currently verified repair candidates." />
          ) : (
            <div className="record-list">
              {repairs.data.candidates.map((candidate, index) => (
                <div className="record-row" key={candidate.repair_id ?? `${candidate.asset_name}-${candidate.source_run_id}-${index}`}>
                  <div className="record-main">
                    <strong>{candidate.asset_name || "Asset not recorded"} · {candidate.target_dag_id || "Target not recorded"}</strong>
                    <span className="mono">{candidate.source_run_id || "Source run not recorded"}</span>
                  </div>
                  <Badge tone="warning">Verified candidate</Badge>
                </div>
              ))}
            </div>
          )}
          {repairs.data?.unverified_candidates?.length ? (
            <details className="protected-records">
              <summary>{repairs.data.unverified_candidates.length} unverified candidates — protected</summary>
              {repairs.data.unverified_candidates.map((candidate, index) => (
                <p key={`${candidate.asset_name}-${candidate.source_run_id}-${index}`}>
                  {candidate.asset_name || "Unknown asset"} · {candidate.target_dag_id || "Unknown target"} · {candidate.status || "UNVERIFIED"}
                </p>
              ))}
            </details>
          ) : null}
        </Panel>
      </div>
      {triggers.data?.length ? (
        <Panel title="Latest trigger records" subtitle="Trigger outcomes and scheduler state returned by the registry.">
          <div className="table-scroll">
            <table>
              <thead><tr><th>Trigger</th><th>Asset</th><th>Target DAG</th><th>Trigger status</th><th>Target state</th><th>Triggered</th></tr></thead>
              <tbody>{triggers.data.slice(0, 50).map((trigger) => (
                <tr key={trigger.trigger_id}>
                  <td>#{trigger.trigger_id}</td><td>{trigger.asset_name}</td><td>{trigger.target_dag_id || "Not recorded"}</td>
                  <td><StatusText value={trigger.trigger_status} /></td><td><StatusText value={trigger.target_state} /></td>
                  <td><RelativeTimestamp value={trigger.triggered_at} /></td>
                </tr>
              ))}</tbody>
            </table>
          </div>
        </Panel>
      ) : null}
    </>
  );
}
