import { Badge, EmptyState, ErrorState, PageTitle, Panel, RelativeTimestamp, StatusText } from "../components/ui";
import { useApiQuery } from "../lib/queries";
import type { RegistryReconciliation, SchedulerFinding } from "../lib/types";

function findingsFromRecord(record: RegistryReconciliation) {
  const nested = record.result.result;
  if (nested && typeof nested === "object" && "findings" in nested && Array.isArray(nested.findings)) {
    return nested.findings;
  }
  if ("findings" in record.result && Array.isArray(record.result.findings)) {
    return record.result.findings;
  }
  return [];
}

export function ReconciliationPage() {
  const registry = useApiQuery<RegistryReconciliation[]>(
    ["registry-reconciliations"],
    "/registry/reconciliations/recent?limit=100",
  );
  const scheduler = useApiQuery<SchedulerFinding[]>(
    ["scheduler-findings"],
    "/scheduler/reconciliation-findings/recent?limit=100",
  );
  return (
    <>
      <PageTitle
        eyebrow="Governance / Reconciliation"
        title="Reconciliation evidence"
        description="Review persisted registry comparisons and scheduler activation findings with their original evidence."
        actions={<Badge tone="neutral">Read-only evidence</Badge>}
      />
      {registry.isError ? <ErrorState error={registry.error} retry={() => void registry.refetch()} /> : null}
      {scheduler.isError ? <ErrorState error={scheduler.error} retry={() => void scheduler.refetch()} /> : null}
      <div className="content-grid">
        <Panel title="Registry reconciliation history" subtitle="Stored comparison records, newest first.">
          {!registry.data?.length ? (
            registry.isError
              ? <p className="muted">Registry reconciliation history is unavailable.</p>
              : <EmptyState title="No registry comparisons returned" detail="The API has no recent reconciliation rows to display." />
          ) : (
            <div className="table-scroll">
              <table>
                <thead><tr><th>Comparison</th><th>DAG / run</th><th>Findings</th><th>Recorded</th></tr></thead>
                <tbody>{registry.data.map((record) => {
                  const findings = findingsFromRecord(record);
                  return (
                    <tr key={record.reconciliation_id}>
                      <td>#{record.reconciliation_id}</td>
                      <td>{record.dag_id}<span className="table-subline mono">{record.dag_run_id}</span></td>
                      <td>{findings.length ? <Badge tone="warning">{findings.length} recorded</Badge> : <Badge tone="healthy">No findings in record</Badge>}</td>
                      <td><RelativeTimestamp value={record.created_at} /></td>
                    </tr>
                  );
                })}</tbody>
              </table>
              <details className="evidence-json">
                <summary>Inspect raw reconciliation evidence</summary>
                {registry.data.map((record) => (
                  <pre key={record.reconciliation_id}><strong>#{record.reconciliation_id}</strong>{"\n"}{JSON.stringify(record.result, null, 2)}</pre>
                ))}
              </details>
            </div>
          )}
        </Panel>
        <Panel title="Scheduler activation findings" subtitle="Freshness and activation state are determined by the backend reconciliation workers.">
          {!scheduler.data?.length ? (
            scheduler.isError
              ? <p className="muted">Scheduler findings are unavailable; no findings are assumed cleared.</p>
              : <EmptyState title="No scheduler findings returned" detail="The recent finding endpoint returned no records." />
          ) : (
            <div className="record-list">
              {scheduler.data.map((finding) => (
                <details className="finding-record" key={finding.finding_id}>
                  <summary>
                    <span className="record-main">
                      <strong>{finding.asset_name} · {finding.target_dag_id}</strong>
                      <span className="mono">{finding.source_run_id}</span>
                    </span>
                    <span className="record-side"><StatusText value={finding.result.state} /><RelativeTimestamp value={finding.observed_at} /></span>
                  </summary>
                  <dl className="detail-grid">
                    <dt>Finding ID</dt><dd>{finding.finding_id}</dd>
                    <dt>Fingerprint</dt><dd className="mono wrap-anywhere">{finding.fingerprint}</dd>
                    <dt>Observed</dt><dd><RelativeTimestamp value={finding.observed_at} /></dd>
                  </dl>
                  <pre>{JSON.stringify(finding.result, null, 2)}</pre>
                </details>
              ))}
            </div>
          )}
        </Panel>
      </div>
    </>
  );
}
