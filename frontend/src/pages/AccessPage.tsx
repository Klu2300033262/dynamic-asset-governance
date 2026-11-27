import { useMemo, useState } from "react";
import { Badge, EmptyState, ErrorState, PageTitle, Panel, RelativeTimestamp, StatusText } from "../components/ui";
import { useAuth } from "../lib/auth";
import { useApiQuery } from "../lib/queries";
import type { AssetEvent, MonitoringAlert, Review, ReviewHistory } from "../lib/types";

interface ActivityItem {
  id: string;
  kind: string;
  title: string;
  detail: string;
  at?: string | null;
  status?: string;
}

export function AccessPage() {
  const { session } = useAuth();
  const [selectedReviewId, setSelectedReviewId] = useState<number | null>(null);
  const reviews = useApiQuery<Review[]>(["reviews", "audit"], "/governance/reviews?limit=100");
  const alerts = useApiQuery<MonitoringAlert[]>(["alerts-all"], "/monitoring/alerts?active_only=false&limit=100");
  const events = useApiQuery<AssetEvent[]>(["events-audit"], "/events?limit=100");
  const history = useApiQuery<ReviewHistory[]>(
    ["review-history", selectedReviewId],
    `/governance/reviews/${selectedReviewId || 0}/history`,
    selectedReviewId !== null,
  );

  const activity = useMemo(() => {
    const items: ActivityItem[] = [
      ...(events.data || []).map((event) => ({
        id: `event-${event.event_id}`,
        kind: "Runtime event",
        title: event.asset_name,
        detail: `${event.runtime_status || event.event_type || "Event"} · ${event.source_dag || "DAG not recorded"}`,
        at: event.event_time,
      })),
      ...(reviews.data || []).map((review) => ({
        id: `review-${review.review_id}`,
        kind: "Governance review",
        title: `Review #${review.review_id} · ${review.review_type}`,
        detail: `${review.status} · ${review.assigned_to || "Unassigned"}`,
        at: review.updated_at,
        status: review.status,
      })),
      ...(alerts.data || []).map((alert) => ({
        id: `alert-${alert.alert_id}`,
        kind: "Monitoring alert",
        title: `Alert #${alert.alert_id} · ${alert.condition_key}`,
        detail: `${alert.component} · ${alert.status}`,
        at: alert.last_seen_at,
        status: alert.status,
      })),
    ];
    return items.sort((left, right) => {
      const leftTime = left.at ? new Date(left.at).getTime() : 0;
      const rightTime = right.at ? new Date(right.at).getTime() : 0;
      return rightTime - leftTime;
    });
  }, [events.data, reviews.data, alerts.data]);

  return (
    <>
      <PageTitle
        eyebrow="Security / Access & audit"
        title="Access and audit trail"
        description="Review the authenticated role and recent persisted activity. Role grants remain managed by existing Airflow and registry controls."
        actions={<Badge tone={session?.role || "unknown"}>{session?.role || "Role unavailable"}</Badge>}
      />
      <div className="content-grid">
        <Panel title="Authenticated identity" subtitle="Capabilities are returned by the authenticated FastAPI session endpoint.">
          {session ? (
            <>
              <dl className="detail-grid">
                <dt>Username</dt><dd>{session.username}</dd>
                <dt>Effective role</dt><dd><StatusText value={session.role} /></dd>
                <dt>Read access</dt><dd>{session.capabilities.read ? "Allowed" : "Not granted"}</dd>
                <dt>Operator actions</dt><dd>{session.capabilities.operate ? "Allowed by API role" : "Not granted"}</dd>
                <dt>Administrative actions</dt><dd>{session.capabilities.admin ? "Allowed by API role" : "Not granted"}</dd>
              </dl>
              <div className="notice notice-info">
                Sign-in credentials are held by the same-origin server-side session only. The browser does not persist passwords or API credentials.
              </div>
            </>
          ) : <EmptyState title="No authenticated identity" detail="Sign in to load effective API capabilities." />}
        </Panel>
        <Panel title="Role boundaries" subtitle="The dashboard mirrors backend authorization; it is not an authorization authority.">
          <ul className="permission-list">
            <li><span>Viewer</span><span>Authenticated read access; no review or alert mutations.</span></li>
            <li><span>Operator</span><span>Can acknowledge active alerts and self-assign eligible reviews.</span></li>
            <li><span>Admin</span><span>Can perform supported review decisions. Approval remains restricted by review type and server evidence checks.</span></li>
          </ul>
          <div className="notice notice-warning">
            Ambiguous activation approvals and execution/repair operations remain protected. This dashboard does not expose repair execution or historical disposition mutations.
          </div>
        </Panel>
      </div>
      <Panel title="Recent persisted activity" subtitle="Timeline combines registry events, review records, and alert records. It is not a substitute for each source's immutable history endpoint.">
        {events.isError ? <ErrorState error={events.error} /> : null}
        {reviews.isError ? <ErrorState error={reviews.error} /> : null}
        {alerts.isError ? <ErrorState error={alerts.error} /> : null}
        {!activity.length ? (
          events.isError && reviews.isError && alerts.isError
            ? <p className="muted">All activity sources are unavailable.</p>
            : <EmptyState title="No activity records returned" detail="No event, review, or alert records are present in the current API responses." />
        ) : (
          <div className="table-scroll">
            <table>
              <thead><tr><th>Kind</th><th>Record</th><th>Detail</th><th>State</th><th>Recorded</th><th>History</th></tr></thead>
              <tbody>{activity.slice(0, 100).map((item) => {
                const reviewId = item.id.startsWith("review-") ? Number(item.id.slice("review-".length)) : null;
                return (
                  <tr key={item.id}>
                    <td>{item.kind}</td><td>{item.title}</td><td>{item.detail}</td>
                    <td>{item.status ? <StatusText value={item.status} /> : "—"}</td>
                    <td><RelativeTimestamp value={item.at} /></td>
                    <td>{reviewId ? <button className="table-link" onClick={() => setSelectedReviewId(reviewId)}>Review history</button> : "Source history available on its page"}</td>
                  </tr>
                );
              })}</tbody>
            </table>
          </div>
        )}
      </Panel>
      {selectedReviewId !== null ? (
        <Panel title={`Immutable review history · #${selectedReviewId}`} subtitle="Actions and evidence fingerprints are served from the review history endpoint.">
          {history.isError ? <ErrorState error={history.error} retry={() => void history.refetch()} /> : null}
          {!history.data?.length && !history.isError ? <EmptyState title="No review history returned" detail="The selected review has no history rows in the current response." /> : null}
          {history.data?.map((row) => (
            <div className="history-entry" key={row.history_id}>
              <span className="history-dot" aria-hidden="true" />
              <div><strong>{row.action} · {row.actor}</strong><span>{row.reason}</span><small><RelativeTimestamp value={row.recorded_at} /></small></div>
            </div>
          ))}
        </Panel>
      ) : null}
    </>
  );
}
