import { useMemo } from "react";
import { Boxes, FileSearch, Radio } from "lucide-react";
import { EvidenceGraph } from "../components/EvidenceGraph";
import { Badge, EmptyState, ErrorState, MetricCard, PageTitle, Panel, RelativeTimestamp, StatusText } from "../components/ui";
import { buildDiscoveryGraph } from "../lib/graphBuilders";
import { useApiQuery } from "../lib/queries";
import type { Asset, AssetEvent, StaticDiscoverySnapshot } from "../lib/types";

export function DiscoveryPage() {
  const snapshot = useApiQuery<StaticDiscoverySnapshot>(["discovery-static"], "/discovery/static");
  const assets = useApiQuery<Asset[]>(["assets"], "/assets");
  const events = useApiQuery<AssetEvent[]>(["recent-events"], "/events?limit=200");
  const graph = useMemo(
    () => buildDiscoveryGraph(snapshot.data, events.data || []),
    [snapshot.data, events.data],
  );
  const staticCount = assets.data?.filter((asset) => asset.discovery_type === "static").length;
  const runtimeCount = assets.data?.filter((asset) => asset.discovery_type === "runtime").length;
  const assetsFromDags = snapshot.data?.dags ? Object.values(snapshot.data.dags).flat() : [];
  const staticEvidence = assetsFromDags.length ? assetsFromDags : snapshot.data?.assets || [];

  return (
    <>
      <PageTitle
        eyebrow="Registry / Discovery"
        title="Asset discovery"
        description="Compare the latest static discovery evidence with runtime events persisted by the registry."
        actions={<Badge tone="neutral">Evidence-backed</Badge>}
      />
      <div className="metrics-grid metrics-grid-three">
        <MetricCard label="Static registry assets" value={staticCount ?? "—"} detail={assets.isError ? "Registry source unavailable" : "discovery_type = static"} icon={<FileSearch size={18} />} loading={assets.isLoading} />
        <MetricCard label="Runtime registry assets" value={runtimeCount ?? "—"} detail={assets.isError ? "Registry source unavailable" : "discovery_type = runtime"} icon={<Boxes size={18} />} loading={assets.isLoading} />
        <MetricCard label="Runtime event records" value={events.data?.length ?? "—"} detail={events.isError ? "PostgreSQL event API unavailable" : "Most recent records returned"} icon={<Radio size={18} />} loading={events.isLoading} />
      </div>
      {snapshot.isError ? <ErrorState error={snapshot.error} retry={() => void snapshot.refetch()} /> : null}
      {assets.isError ? <ErrorState error={assets.error} retry={() => void assets.refetch()} /> : null}
      {events.isError ? <ErrorState error={events.error} retry={() => void events.refetch()} /> : null}
      <Panel title="Discovery evidence graph" subtitle="Connections are built only from DAG/task/asset fields in the static snapshot and persisted runtime events.">
        <EvidenceGraph title="Static and runtime asset evidence graph" nodes={graph.nodes} edges={graph.edges} />
      </Panel>
      <div className="content-grid">
        <Panel title="Static discovery snapshot" subtitle={snapshot.data?.dag_id ? `Legacy view: ${snapshot.data.dag_id}` : "Current static snapshot from the discovery mount."}>
          {!staticEvidence.length ? (
            snapshot.isError
              ? <p className="muted">No static snapshot could be read; current state is unknown.</p>
              : <EmptyState title="No static assets in snapshot" detail="The source snapshot contains no declared assets." />
          ) : (
            <div className="table-scroll">
              <table>
                <thead><tr><th>Asset</th><th>Source DAG / task</th><th>Type</th><th>Discovered at</th></tr></thead>
                <tbody>{staticEvidence.map((asset, index) => (
                  <tr key={`${asset.source_dag || snapshot.data?.dag_id}-${asset.asset_name}-${index}`}>
                    <td>{asset.asset_name}</td>
                    <td>{asset.source_dag || "—"}<span className="table-subline">{asset.source_task || "—"}</span></td>
                    <td>{asset.asset_type || "Not recorded"}</td>
                    <td><RelativeTimestamp value={asset.discovery_timestamp} /></td>
                  </tr>
                ))}</tbody>
              </table>
            </div>
          )}
        </Panel>
        <Panel title="Latest runtime evidence" subtitle="Events from PostgreSQL, newest first.">
          {!events.data?.length ? (
            events.isError
              ? <p className="muted">Runtime evidence unavailable; it is not assumed to be empty.</p>
              : <EmptyState title="No runtime events returned" detail="No persisted runtime event rows are available." />
          ) : (
            <div className="record-list">
              {events.data.slice(0, 10).map((event) => (
                <div className="record-row" key={event.event_id}>
                  <div className="record-main">
                    <strong>{event.asset_name}</strong>
                    <span>{event.source_dag || "DAG not recorded"} / {event.task_id || "Task not recorded"} / {event.dag_run_id || "Run not recorded"}</span>
                  </div>
                  <div className="record-side"><StatusText value={event.runtime_status || event.event_type} /><RelativeTimestamp value={event.event_time} /></div>
                </div>
              ))}
            </div>
          )}
        </Panel>
      </div>
    </>
  );
}
