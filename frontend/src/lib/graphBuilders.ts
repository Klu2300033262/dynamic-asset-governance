import type { Edge, Node } from "@xyflow/react";
import type {
  AirflowDag,
  AirflowDagRun,
  AssetEvent,
  LineageGraphData,
  RepairRecord,
  Review,
  ReviewHistory,
  StaticDiscoverySnapshot,
  Trigger,
} from "./types";

export interface EvidenceNodeData extends Record<string, unknown> {
  label: string;
  detail: string;
}

export type EvidenceNode = Node<EvidenceNodeData>;

function arrange(
  nodeRecords: Array<{ id: string; label: string; detail: string }>,
  edgeRecords: Array<{ id: string; source: string; target: string; label?: string }>,
): { nodes: EvidenceNode[]; edges: Edge[] } {
  const nodes = nodeRecords.map((record, index) => ({
    id: record.id,
    type: "evidence",
    position: { x: (index % 3) * 260, y: Math.floor(index / 3) * 150 },
    data: { label: record.label, detail: record.detail },
  }));
  const nodeIds = new Set(nodes.map((node) => node.id));
  const edges = edgeRecords
    .filter((edge) => nodeIds.has(edge.source) && nodeIds.has(edge.target))
    .map((edge) => ({
      id: edge.id,
      source: edge.source,
      target: edge.target,
      label: edge.label,
      type: "smoothstep",
    }));
  return { nodes, edges };
}

export function buildLineageGraph(data: LineageGraphData) {
  return arrange(
    data.nodes.map((asset) => ({
      id: `asset-${asset.asset_id}`,
      label: asset.asset_name,
      detail: [asset.source_dag, asset.source_task, asset.status].filter(Boolean).join(" / "),
    })),
    data.edges.map((edge) => ({
      id: `dependency-${edge.dependency_id}`,
      source: `asset-${data.nodes.find((node) => node.asset_name === edge.source)?.asset_id}`,
      target: `asset-${data.nodes.find((node) => node.asset_name === edge.target)?.asset_id}`,
      label: edge.dependency_type || undefined,
    })),
  );
}

export function buildDiscoveryGraph(
  snapshot: StaticDiscoverySnapshot | undefined,
  events: AssetEvent[],
) {
  const nodes = new Map<string, { id: string; label: string; detail: string }>();
  const edges = new Map<string, { id: string; source: string; target: string }>();
  const addNode = (id: string, label: string, detail: string) => nodes.set(id, { id, label, detail });
  const addEdge = (id: string, source: string, target: string) => edges.set(id, { id, source, target });

  const dags = snapshot?.dags ? Object.values(snapshot.dags).flat() : [];
  const staticAssets = dags.length ? dags : snapshot?.assets || [];
  for (const asset of staticAssets) {
    const dagId = asset.source_dag;
    const taskId = asset.source_task;
    const assetId = `asset-name:${asset.asset_name}`;
    if (dagId) addNode(`dag:${dagId}`, dagId, "Static discovery source DAG");
    if (taskId && dagId) {
      addNode(`task:${dagId}:${taskId}`, taskId, `Declared task in ${dagId}`);
      addEdge(`declares-task:${dagId}:${taskId}`, `dag:${dagId}`, `task:${dagId}:${taskId}`);
    }
    addNode(assetId, asset.asset_name, `Static registry evidence${asset.discovery_timestamp ? ` · ${asset.discovery_timestamp}` : ""}`);
    if (dagId && taskId) addEdge(`declares-asset:${dagId}:${taskId}:${asset.asset_name}`, `task:${dagId}:${taskId}`, assetId);
  }

  for (const event of events) {
    const assetId = `asset-name:${event.asset_name}`;
    const runId = event.dag_run_id ? `run:${event.source_dag || "unknown"}:${event.dag_run_id}` : undefined;
    if (!nodes.has(assetId)) addNode(assetId, event.asset_name, "Asset from a persisted runtime event");
    if (runId && event.source_dag) {
      addNode(`dag:${event.source_dag}`, event.source_dag, "DAG in persisted runtime event");
      addNode(runId, event.dag_run_id || "Run", `${event.runtime_status || "Runtime event"}${event.event_time ? ` · ${event.event_time}` : ""}`);
      addEdge(`dag-run:${event.source_dag}:${event.dag_run_id}`, `dag:${event.source_dag}`, runId);
      if (event.task_id) {
        const taskId = `task:${event.source_dag}:${event.task_id}`;
        addNode(taskId, event.task_id, `Task in ${event.source_dag}`);
        addEdge(`run-task:${event.source_dag}:${event.dag_run_id}:${event.task_id}`, runId, taskId);
        addEdge(`task-asset:${event.event_id}`, taskId, assetId);
      } else {
        addEdge(`run-asset:${event.event_id}`, runId, assetId);
      }
    }
  }
  return arrange([...nodes.values()], [...edges.values()]);
}

export function buildExecutionGraph(dag: AirflowDag | undefined, runs: AirflowDagRun[]) {
  if (!dag) return arrange([], []);
  const dagNode = `dag:${dag.dag_id}`;
  const nodes = [{
    id: dagNode,
    label: dag.dag_id,
    detail: dag.is_paused ? "Paused in Airflow" : "Airflow DAG",
  }];
  const edges: Array<{ id: string; source: string; target: string }> = [];
  for (const run of runs) {
    const runNode = `run:${dag.dag_id}:${run.dag_run_id}`;
    nodes.push({
      id: runNode,
      label: run.dag_run_id,
      detail: [run.state, run.run_type, run.start_date].filter(Boolean).join(" · "),
    });
    edges.push({ id: `dag-run:${run.dag_run_id}`, source: dagNode, target: runNode });
  }
  return arrange(nodes, edges);
}

export function buildActivationRepairGraph(triggers: Trigger[], repairs: RepairRecord[]) {
  const nodes = new Map<string, { id: string; label: string; detail: string }>();
  const edges = new Map<string, { id: string; source: string; target: string }>();
  const addNode = (id: string, label: string, detail: string) => nodes.set(id, { id, label, detail });
  const addEdge = (id: string, source: string, target: string) => edges.set(id, { id, source, target });

  for (const trigger of triggers) {
    const triggerNode = `trigger:${trigger.trigger_id}`;
    const assetNode = `asset-name:${trigger.asset_name}`;
    addNode(assetNode, trigger.asset_name, "Registered trigger source asset");
    addNode(triggerNode, `Trigger ${trigger.trigger_id}`, [trigger.trigger_status, trigger.target_state].filter(Boolean).join(" · "));
    addEdge(`asset-trigger:${trigger.trigger_id}`, assetNode, triggerNode);
    if (trigger.source_run_id && trigger.source_dag) {
      const sourceRun = `source-run:${trigger.source_dag}:${trigger.source_run_id}`;
      addNode(sourceRun, trigger.source_run_id, `Source run · ${trigger.source_dag}`);
      addEdge(`source-trigger:${trigger.trigger_id}`, sourceRun, triggerNode);
    }
    if (trigger.target_dag_id) {
      const targetDag = `target-dag:${trigger.target_dag_id}`;
      addNode(targetDag, trigger.target_dag_id, "Recorded target DAG");
      addEdge(`trigger-target:${trigger.trigger_id}`, triggerNode, targetDag);
      if (trigger.target_run_id) {
        const targetRun = `target-run:${trigger.target_dag_id}:${trigger.target_run_id}`;
        addNode(targetRun, trigger.target_run_id, `Target run · ${trigger.target_state || "state unverified"}`);
        addEdge(`target-run-edge:${trigger.trigger_id}`, targetDag, targetRun);
      }
    }
  }
  for (const repair of repairs) {
    if (!repair.repair_id) continue;
    const repairNode = `repair:${repair.repair_id}`;
    addNode(repairNode, `Repair ${repair.repair_id}`, [repair.repair_status || repair.status, repair.target_state].filter(Boolean).join(" · "));
    if (repair.trigger_id) addEdge(`trigger-repair:${repair.repair_id}`, `trigger:${repair.trigger_id}`, repairNode);
    if (repair.target_dag_id && repair.target_run_id) {
      const targetRun = `target-run:${repair.target_dag_id}:${repair.target_run_id}`;
      if (!nodes.has(targetRun)) {
        addNode(targetRun, repair.target_run_id, `Repair target run · ${repair.target_state || "state unverified"}`);
      }
      addEdge(`repair-target:${repair.repair_id}`, repairNode, targetRun);
    }
  }
  return arrange([...nodes.values()], [...edges.values()]);
}

export function buildReviewHistoryGraph(review: Review | undefined, history: ReviewHistory[]) {
  if (!review) return arrange([], []);
  const sourceId = `source:${review.review_type}:${review.source_id}`;
  const reviewId = `review:${review.review_id}`;
  const nodes = [
    { id: sourceId, label: `${review.review_type} #${review.source_id}`, detail: "Server-owned evidence source" },
    { id: reviewId, label: `Review #${review.review_id}`, detail: `${review.status} · ${review.severity}` },
  ];
  const edges = [{ id: `source-review:${review.review_id}`, source: sourceId, target: reviewId }];
  let previous = reviewId;
  for (const item of history) {
    const id = `history:${item.history_id}`;
    nodes.push({
      id,
      label: item.action,
      detail: `${item.actor} · ${item.recorded_at}`,
    });
    edges.push({ id: `history-edge:${item.history_id}`, source: previous, target: id });
    previous = id;
  }
  return arrange(nodes, edges);
}
