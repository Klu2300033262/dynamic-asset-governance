import { useMemo } from "react";
import {
  AlertTriangle,
  Boxes,
  CheckCircle2,
  GitCompare,
  ListChecks,
  Workflow,
} from "lucide-react";
import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { PageTitle, MetricCard, Panel, Badge, ErrorState, EmptyState, RelativeTimestamp } from "../components/ui";
import { useApiQuery } from "../lib/queries";
import type {
  AirflowDag,
  Asset,
  AssetEvent,
  MonitoringAlert,
  MonitoringHealth,
  Page,
  RepairsResponse,
  Review,
} from "../lib/types";

function isPending(review: Review) {
  return review.status === "OPEN" || review.status === "IN_REVIEW";
}

export function OverviewPage() {
  const assets = useApiQuery<Asset[]>(["assets"], "/assets");
  const health = useApiQuery<MonitoringHealth>(["monitoring-health"], "/monitoring/health");
  const alerts = useApiQuery<MonitoringAlert[]>(["active-alerts"], "/monitoring/alerts?active_only=true&limit=500");
  const reviews = useApiQuery<Review[]>(["reviews", "overview"], "/governance/reviews?limit=500");
  const repairs = useApiQuery<RepairsResponse>(["repairs"], "/repairs");
  const events = useApiQuery<AssetEvent[]>(["recent-events"], "/events?limit=100");
  const dags = useApiQuery<Page<AirflowDag>>(["airflow-dags"], "/airflow/dags?limit=100");

  const eventCounts = useMemo(() => {
    const counts = new Map<string, number>();
    for (const event of events.data || []) {
      if (!event.event_time) continue;
      const date = new Date(event.event_time);
      if (Number.isNaN(date.getTime())) continue;
      const key = date.toLocaleDateString();
      counts.set(key, (counts.get(key) || 0) + 1);
    }
    return [...counts.entries()].map(([day, count]) => ({ day, count }));
  }, [events.data]);

  const discoveryTypes = useMemo(() => {
    const counts = new Map<string, number>();
    for (const asset of assets.data || []) {
      const key = asset.discovery_type || "Unspecified";
      counts.set(key, (counts.get(key) || 0) + 1);
    }
    return [...counts.entries()].map(([type, count]) => ({ type, count }));
  }, [assets.data]);

  const pendingReviews = reviews.data?.filter(isPending).length;
  const errors = [
    assets.error,
    health.error,
    alerts.error,
    reviews.error,
    repairs.error,
    events.error,
    dags.error,
  ].filter(Boolean);

  return (
    <>
      <PageTitle
        eyebrow="Operations / Overview"
        title="Governance command center"
        description="A current, evidence-backed view of registered assets, scheduler activity, monitoring, and review work."
        actions={<Badge tone={health.data?.status || "unknown"}>{health.data?.status || "Monitoring status unavailable"}</Badge>}
      />
      {errors.map((error, index) => <ErrorState key={index} error={error} />)}
      <div className="metrics-grid">
        <MetricCard
          label="Registered assets"
          value={assets.data?.length ?? "—"}
          detail={assets.isError ? "Registry API unavailable" : "Current registry records"}
          icon={<Boxes size={18} />}
          loading={assets.isLoading}
        />
        <MetricCard
          label="Airflow DAGs"
          value={dags.data?.total_entries ?? "—"}
          detail={dags.isError ? "Airflow API unavailable" : "Discovered through authenticated Airflow API"}
          icon={<Workflow size={18} />}
          loading={dags.isLoading}
        />
        <MetricCard
          label="Active alerts"
          value={alerts.data?.length ?? "—"}
          detail={alerts.isError ? "Alert source unavailable" : "Open or acknowledged rows (API limit 500)"}
          icon={<AlertTriangle size={18} />}
          loading={alerts.isLoading}
        />
        <MetricCard
          label="Reviews requiring attention"
          value={pendingReviews ?? "—"}
          detail={reviews.isError ? "Review queue unavailable" : "OPEN and IN_REVIEW records"}
          icon={<ListChecks size={18} />}
          loading={reviews.isLoading}
        />
        <MetricCard
          label="Repair history"
          value={repairs.data?.history.length ?? "—"}
          detail={repairs.isError ? "Repair evidence unavailable" : `${repairs.data?.candidates.length ?? 0} verified candidates`}
          icon={<GitCompare size={18} />}
          loading={repairs.isLoading}
        />
        <MetricCard
          label="Monitoring checks"
          value={health.data?.components.length ?? "—"}
          detail={health.data?.observed_at ? `Last recorded ${new Date(health.data.observed_at).toLocaleString()}` : "No fresh cycle reported"}
          icon={<CheckCircle2 size={18} />}
          loading={health.isLoading}
        />
      </div>

      <div className="content-grid content-grid-wide">
        <Panel title="Persisted runtime activity" subtitle="Counts are grouped only from recorded asset events returned by the API.">
          {events.isError ? <p className="muted">Runtime event data is unavailable.</p> : eventCounts.length ? (
            <div className="chart-container" role="img" aria-label="Asset event counts by recorded event date">
              <ResponsiveContainer width="100%" height="100%">
                <AreaChart data={eventCounts}>
                  <defs>
                    <linearGradient id="activityFill" x1="0" y1="0" x2="0" y2="1">
                      <stop offset="0%" stopColor="#31c6aa" stopOpacity={0.28} />
                      <stop offset="100%" stopColor="#31c6aa" stopOpacity={0.01} />
                    </linearGradient>
                  </defs>
                  <CartesianGrid stroke="#25354a" strokeDasharray="3 3" />
                  <XAxis dataKey="day" stroke="#90a0b6" />
                  <YAxis allowDecimals={false} stroke="#90a0b6" />
                  <Tooltip />
                  <Area type="monotone" dataKey="count" name="Recorded events" stroke="#31c6aa" fill="url(#activityFill)" />
                </AreaChart>
              </ResponsiveContainer>
            </div>
          ) : <EmptyState title="No runtime events recorded" detail="The event source returned no records for this period." />}
        </Panel>
        <Panel title="Registry discovery types" subtitle="Classification from the registered asset records.">
          {assets.isError ? <p className="muted">Asset classification is unavailable.</p> : discoveryTypes.length ? (
            <div className="chart-container chart-container-small" role="img" aria-label="Registered assets by discovery type">
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={discoveryTypes} layout="vertical">
                  <CartesianGrid stroke="#25354a" strokeDasharray="3 3" />
                  <XAxis type="number" allowDecimals={false} stroke="#90a0b6" />
                  <YAxis type="category" dataKey="type" width={80} stroke="#90a0b6" />
                  <Tooltip />
                  <Bar dataKey="count" name="Registered assets" fill="#6c8cff" radius={[0, 5, 5, 0]} />
                </BarChart>
              </ResponsiveContainer>
            </div>
          ) : <EmptyState title="No registered assets" detail="No classification chart can be built without registry records." />}
        </Panel>
      </div>

      <div className="content-grid">
        <Panel title="Current alert conditions" subtitle="Active monitoring records; unresolved items remain visible.">
          {!alerts.data?.length ? (
            alerts.isError
              ? <p className="muted">Alert status is unavailable; this is not evidence that alerts are clear.</p>
              : <EmptyState title="No active alerts returned" detail="The authenticated monitoring endpoint reports no open or acknowledged alerts." />
          ) : (
            <div className="record-list">
              {alerts.data.slice(0, 6).map((alert) => (
                <div className="record-row" key={alert.alert_id}>
                  <div className="record-marker alert-marker" aria-hidden="true" />
                  <div className="record-main">
                    <strong>{alert.component} · {alert.condition_key}</strong>
                    <span className="muted">{alert.status} · last seen <RelativeTimestamp value={alert.last_seen_at} /></span>
                  </div>
                  <Badge tone={alert.severity}>{alert.severity}</Badge>
                </div>
              ))}
            </div>
          )}
        </Panel>
        <Panel title="Latest recorded asset events" subtitle="PostgreSQL event evidence, newest first.">
          {!events.data?.length ? (
            events.isError
              ? <p className="muted">Event history is unavailable.</p>
              : <EmptyState title="No persisted events returned" detail="No event records are available in the current API response." />
          ) : (
            <div className="record-list">
              {events.data.slice(0, 6).map((event) => (
                <div className="record-row" key={event.event_id}>
                  <div className="record-marker event-marker" aria-hidden="true" />
                  <div className="record-main">
                    <strong>{event.asset_name} · {event.runtime_status || event.event_type || "Event"}</strong>
                    <span className="muted">{event.source_dag || "DAG not recorded"} / {event.task_id || "task not recorded"}</span>
                  </div>
                  <RelativeTimestamp value={event.event_time} />
                </div>
              ))}
            </div>
          )}
        </Panel>
      </div>
      <p className="source-note">All figures are derived from the connected registry and Airflow APIs. An unavailable source is shown as unavailable, never as zero.</p>
    </>
  );
}
