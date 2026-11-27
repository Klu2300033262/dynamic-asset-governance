import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { BellRing, Check, Clock3 } from "lucide-react";
import { Badge, EmptyState, ErrorState, MetricCard, PageTitle, Panel, RelativeTimestamp, StatusText } from "../components/ui";
import { postApi } from "../lib/api";
import { useAuth } from "../lib/auth";
import { useApiQuery } from "../lib/queries";
import type { AlertHistory, MonitoringAlert, MonitoringHealth, MonitoringObservation } from "../lib/types";

export function MonitoringPage() {
  const { session } = useAuth();
  const queryClient = useQueryClient();
  const [selectedAlertId, setSelectedAlertId] = useState<number | null>(null);
  const health = useApiQuery<MonitoringHealth>(["monitoring-health"], "/monitoring/health");
  const activeAlerts = useApiQuery<MonitoringAlert[]>(["monitoring-alerts-active"], "/monitoring/alerts?active_only=true&limit=500");
  const observations = useApiQuery<MonitoringObservation[]>(["monitoring-observations"], "/monitoring/observations?limit=100");
  const history = useApiQuery<AlertHistory[]>(
    ["alert-history", selectedAlertId],
    `/monitoring/alerts/${selectedAlertId || 0}/history`,
    selectedAlertId !== null,
  );
  const acknowledge = useMutation({
    mutationFn: (id: number) => postApi<{ alert_id: number; status: string }>(`/monitoring/alerts/${id}/acknowledge`, {}),
    onSuccess: async () => {
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ["monitoring-alerts-active"] }),
        queryClient.invalidateQueries({ queryKey: ["monitoring-observations"] }),
      ]);
    },
  });

  const unresolved = activeAlerts.data?.filter((alert) => alert.status !== "RESOLVED") || [];
  const critical = unresolved.filter((alert) => alert.severity === "CRITICAL").length;
  const checks = health.data?.components || [];

  return (
    <>
      <PageTitle
        eyebrow="Reliability / Monitoring"
        title="Monitoring & alert lifecycle"
        description="Inspect recent monitoring cycles, active alerts, acknowledgements, and immutable alert history."
        actions={<Badge tone={health.data?.status || "unknown"}>{health.data?.status || "Status unavailable"}</Badge>}
      />
      {health.isError ? <ErrorState error={health.error} retry={() => void health.refetch()} /> : null}
      {activeAlerts.isError ? <ErrorState error={activeAlerts.error} retry={() => void activeAlerts.refetch()} /> : null}
      {observations.isError ? <ErrorState error={observations.error} retry={() => void observations.refetch()} /> : null}
      <div className="metrics-grid metrics-grid-three">
        <MetricCard label="Monitoring status" value={health.data?.status || "—"} detail={health.data?.observed_at ? `Cycle at ${new Date(health.data.observed_at).toLocaleString()}` : "No fresh cycle evidence"} icon={<Clock3 size={18} />} loading={health.isLoading} />
        <MetricCard label="Unresolved alerts" value={activeAlerts.data ? unresolved.length : "—"} detail={activeAlerts.isError ? "Alert source unavailable" : "Open or acknowledged only"} icon={<BellRing size={18} />} loading={activeAlerts.isLoading} />
        <MetricCard label="Critical alerts" value={activeAlerts.data ? critical : "—"} detail={activeAlerts.isError ? "Alert source unavailable" : "Current active records"} icon={<Check size={18} />} loading={activeAlerts.isLoading} />
      </div>

      <div className="content-grid">
        <Panel title="Active alert lifecycle" subtitle="Acknowledgement records do not resolve an underlying condition.">
          {!activeAlerts.data?.length ? (
            activeAlerts.isError
              ? <p className="muted">Alert status is unavailable and cannot be treated as clear.</p>
              : <EmptyState title="No active alerts returned" detail="The monitoring API reports no OPEN or ACKNOWLEDGED alerts." />
          ) : (
            <div className="record-list">
              {activeAlerts.data.map((alert) => (
                <article className="alert-card" key={alert.alert_id}>
                  <div className="alert-card-header">
                    <div className="record-main">
                      <strong>{alert.component} · {alert.condition_key}</strong>
                      <span className="muted">Alert #{alert.alert_id} · last seen <RelativeTimestamp value={alert.last_seen_at} /></span>
                    </div>
                    <div className="record-side"><StatusText value={alert.status} /><StatusText value={alert.severity} /></div>
                  </div>
                  <p className="alert-detail">{JSON.stringify(alert.details)}</p>
                  <div className="inline-actions">
                    <button className="button button-secondary" onClick={() => setSelectedAlertId(alert.alert_id)}>View immutable history</button>
                    {session?.capabilities.operate && alert.status === "OPEN" ? (
                      <button
                        className="button button-primary"
                        disabled={acknowledge.isPending}
                        onClick={() => acknowledge.mutate(alert.alert_id)}
                      >
                        {acknowledge.isPending ? "Acknowledging…" : "Acknowledge"}
                      </button>
                    ) : null}
                  </div>
                </article>
              ))}
            </div>
          )}
          {acknowledge.isError ? <ErrorState error={acknowledge.error} /> : null}
        </Panel>
        <Panel title="Latest monitor observations" subtitle="Each row is a persisted component check from a monitoring cycle.">
          {!observations.data?.length ? (
            observations.isError
              ? <p className="muted">Observation history is unavailable.</p>
              : <EmptyState title="No observations returned" detail="No component observations are available in the current response." />
          ) : (
            <div className="record-list">
              {observations.data.map((observation) => (
                <div className="record-row" key={observation.observation_id}>
                  <div className="record-main">
                    <strong>{observation.component}</strong>
                    <span className="mono">{observation.condition_key}</span>
                  </div>
                  <div className="record-side"><StatusText value={observation.severity} /><RelativeTimestamp value={observation.observed_at} /></div>
                  <Badge tone={observation.is_active ? "warning" : "healthy"}>{observation.is_active ? "Active condition" : "Clear observation"}</Badge>
                </div>
              ))}
            </div>
          )}
        </Panel>
      </div>
      {health.data?.components.length ? (
        <Panel title="Latest cycle components" subtitle={`Cycle ${health.data.cycle_id || "not identified"} · ${checks.length} checks returned`}>
          <div className="table-scroll">
            <table>
              <thead><tr><th>Component</th><th>Condition</th><th>Severity</th><th>State</th><th>Freshness</th><th>Observed</th></tr></thead>
              <tbody>{checks.map((check, index) => (
                <tr key={`${check.condition_key}-${index}`}>
                  <td>{check.component}</td><td>{check.condition_key}</td><td><StatusText value={check.severity} /></td>
                  <td>{check.is_active ? "Active" : "Inactive"}</td><td>{check.stale ? <Badge tone="critical">Stale</Badge> : <Badge tone="healthy">Fresh</Badge>}</td>
                  <td><RelativeTimestamp value={check.observed_at} /></td>
                </tr>
              ))}</tbody>
            </table>
          </div>
        </Panel>
      ) : null}
      {selectedAlertId !== null ? (
        <Panel title={`Alert #${selectedAlertId} immutable history`} subtitle="Chronological audit entries are returned by the monitoring API.">
          {history.isError ? <ErrorState error={history.error} retry={() => void history.refetch()} /> : null}
          {!history.data?.length && !history.isError ? <EmptyState title="No history returned" detail="The selected alert has no history rows in the current response." /> : null}
          {history.data?.map((row) => (
            <div className="mini-record" key={row.history_id}>
              <StatusText value={row.status} /><span>{row.actor}</span><RelativeTimestamp value={row.recorded_at} />
            </div>
          ))}
        </Panel>
      ) : null}
    </>
  );
}
