import { useMemo, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { Badge, EmptyState, ErrorState, PageTitle, Panel, RelativeTimestamp, StatusText } from "../components/ui";
import { useApiQuery } from "../lib/queries";
import type { Asset, AssetEvent } from "../lib/types";

interface VersionRecord {
  id: number;
  version: number;
  status?: string;
  event_type?: string;
  created_at?: string;
  metadata?: Record<string, unknown> | null;
}

export function AssetsPage() {
  const [params] = useSearchParams();
  const search = params.get("q")?.trim().toLowerCase() || "";
  const [selectedName, setSelectedName] = useState<string | null>(null);
  const assets = useApiQuery<Asset[]>(["assets"], "/assets");
  const selected = assets.data?.find((asset) => asset.asset_name === selectedName);
  const events = useApiQuery<AssetEvent[]>(
    ["asset-events", selectedName],
    `/assets/${encodeURIComponent(selectedName || "")}/events`,
    Boolean(selectedName),
  );
  const versions = useApiQuery<VersionRecord[]>(
    ["asset-versions", selectedName],
    `/assets/${encodeURIComponent(selectedName || "")}/versions`,
    Boolean(selectedName),
  );

  const filtered = useMemo(() => (assets.data || []).filter((asset) => (
    !search || [asset.asset_name, asset.source_dag, asset.source_task, asset.discovery_type]
      .some((value) => value?.toLowerCase().includes(search))
  )), [assets.data, search]);

  return (
    <>
      <PageTitle
        eyebrow="Registry / Assets"
        title="Asset registry"
        description="Browse registered asset metadata, immutable versions, and persisted runtime events."
        actions={<Badge tone="neutral">{assets.data?.length ?? "—"} registered records</Badge>}
      />
      {assets.isError ? <ErrorState error={assets.error} retry={() => void assets.refetch()} /> : null}
      <div className="content-grid content-grid-assets">
        <Panel title="Registered assets" subtitle={search ? `Filtered by “${search}”.` : "Select an asset to inspect its evidence."}>
          {!assets.data?.length && !assets.isError ? (
            <EmptyState title="No assets returned" detail="The registry API returned no asset records." />
          ) : filtered.length ? (
            <div className="table-scroll">
              <table>
                <thead><tr><th>Asset</th><th>Source</th><th>Discovery</th><th>Status</th><th>Version</th></tr></thead>
                <tbody>
                  {filtered.map((asset) => (
                    <tr key={asset.asset_id} className={selectedName === asset.asset_name ? "selected-row" : ""}>
                      <td><button className="table-link" onClick={() => setSelectedName(asset.asset_name)}>{asset.asset_name}</button></td>
                      <td>{asset.source_dag || "—"}<span className="table-subline">{asset.source_task || "Task not recorded"}</span></td>
                      <td><Badge tone={asset.discovery_type || "unknown"}>{asset.discovery_type || "Unspecified"}</Badge></td>
                      <td><StatusText value={asset.status} /></td>
                      <td>v{asset.version ?? "—"}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
              {filtered.length === 0 ? <EmptyState title="No matching assets" detail="Try a different search term." /> : null}
            </div>
          ) : <EmptyState title="No matching assets" detail="Try a different search term." />}
        </Panel>
        <Panel title={selected?.asset_name || "Asset evidence"} subtitle={selected ? "Current metadata and persisted history." : "Choose a registry row to inspect evidence."}>
          {!selected ? <EmptyState title="No asset selected" detail="Asset detail is loaded only after selecting a registry record." /> : (
            <div className="detail-stack">
              <dl className="detail-grid">
                <dt>Path</dt><dd>{selected.asset_path || "Not recorded"}</dd>
                <dt>Type</dt><dd>{selected.asset_type || "Not recorded"}</dd>
                <dt>Source DAG</dt><dd>{selected.source_dag || "Not recorded"}</dd>
                <dt>Source task</dt><dd>{selected.source_task || "Not recorded"}</dd>
                <dt>Created</dt><dd><RelativeTimestamp value={selected.created_at} /></dd>
                <dt>Updated</dt><dd><RelativeTimestamp value={selected.updated_at} /></dd>
              </dl>
              {events.isError ? <ErrorState error={events.error} retry={() => void events.refetch()} /> : null}
              <div>
                <h3 className="subheading">Runtime events ({events.data?.length ?? (events.isError ? "unavailable" : "…")})</h3>
                {events.data?.length ? events.data.slice(0, 5).map((event) => (
                  <div className="mini-record" key={event.event_id}>
                    <StatusText value={event.runtime_status || event.event_type} />
                    <span>{event.dag_run_id || "Run not recorded"}</span>
                    <RelativeTimestamp value={event.event_time} />
                  </div>
                )) : !events.isError ? <p className="muted">No event rows returned for this asset.</p> : null}
              </div>
              {versions.isError ? <ErrorState error={versions.error} retry={() => void versions.refetch()} /> : null}
              <div>
                <h3 className="subheading">Immutable version snapshots ({versions.data?.length ?? (versions.isError ? "unavailable" : "…")})</h3>
                {versions.data?.length ? versions.data.slice(0, 5).map((version) => (
                  <div className="mini-record" key={version.id}>
                    <strong>v{version.version}</strong>
                    <span>{version.event_type || version.status || "Snapshot"}</span>
                    <RelativeTimestamp value={version.created_at} />
                  </div>
                )) : !versions.isError ? <p className="muted">No version snapshots returned.</p> : null}
              </div>
            </div>
          )}
        </Panel>
      </div>
    </>
  );
}
