import { useMemo } from "react";
import { EvidenceGraph } from "../components/EvidenceGraph";
import { Badge, EmptyState, ErrorState, PageTitle, Panel } from "../components/ui";
import { buildLineageGraph } from "../lib/graphBuilders";
import { useApiQuery } from "../lib/queries";
import type { LineageGraphData } from "../lib/types";

export function LineagePage() {
  const query = useApiQuery<LineageGraphData>(["lineage"], "/lineage");
  const graph = useMemo(() => buildLineageGraph(query.data || { nodes: [], edges: [] }), [query.data]);
  return (
    <>
      <PageTitle
        eyebrow="Registry / Lineage"
        title="Dependency lineage"
        description="Explore registered assets and persisted dependency edges without inferring missing relationships."
        actions={<Badge tone="neutral">{query.data ? `${query.data.nodes.length} assets · ${query.data.edges.length} edges` : "Live registry graph"}</Badge>}
      />
      {query.isError ? <ErrorState error={query.error} retry={() => void query.refetch()} /> : null}
      {query.isLoading ? <div className="loading-state">Loading registry dependencies…</div> : null}
      <Panel title="Registry dependency graph" subtitle="Every edge is sourced from the dependencies table. Nodes include registry metadata.">
        {query.data && !query.data.nodes.length ? (
          <EmptyState title="No registered assets" detail="The authenticated registry graph contains no asset nodes." />
        ) : (
          <EvidenceGraph title="Asset dependency lineage" nodes={graph.nodes} edges={graph.edges} />
        )}
      </Panel>
      {query.data?.nodes.length ? (
        <Panel title="Graph evidence" subtitle="The table keeps node and edge evidence available to keyboard and screen-reader users.">
          <div className="table-scroll">
            <table>
              <thead><tr><th>Source asset</th><th>Target asset</th><th>Dependency type</th></tr></thead>
              <tbody>
                {query.data.edges.map((edge) => (
                  <tr key={edge.dependency_id}>
                    <td>{edge.source}</td><td>{edge.target}</td><td>{edge.dependency_type || "Not recorded"}</td>
                  </tr>
                ))}
                {!query.data.edges.length ? <tr><td colSpan={3}>No dependency relationships are recorded.</td></tr> : null}
              </tbody>
            </table>
          </div>
        </Panel>
      ) : null}
    </>
  );
}
