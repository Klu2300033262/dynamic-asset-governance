import { describe, expect, it } from "vitest";
import {
  buildActivationRepairGraph,
  buildDiscoveryGraph,
  buildExecutionGraph,
  buildLineageGraph,
  buildReviewHistoryGraph,
} from "./graphBuilders";

describe("evidence graph builders", () => {
  it("builds lineage edges only for returned dependency records", () => {
    const graph = buildLineageGraph({
      nodes: [
        { asset_id: 1, asset_name: "input.csv" },
        { asset_id: 2, asset_name: "output.csv" },
      ],
      edges: [{ dependency_id: 9, source: "input.csv", target: "output.csv", dependency_type: "produces" }],
    });
    expect(graph.nodes).toHaveLength(2);
    expect(graph.edges).toEqual([expect.objectContaining({ source: "asset-1", target: "asset-2" })]);
  });

  it("builds discovery relationships from static and persisted runtime evidence", () => {
    const graph = buildDiscoveryGraph(
      { assets: [{ asset_name: "input.csv", source_dag: "producer", source_task: "write" }], dags: {} },
      [{
        event_id: 11,
        asset_name: "input.csv",
        source_dag: "producer",
        task_id: "write",
        dag_run_id: "scheduled__one",
        runtime_status: "produced",
      }],
    );
    expect(graph.nodes.some((node) => node.id === "run:producer:scheduled__one")).toBe(true);
    expect(graph.edges.some((edge) => edge.id === "task-asset:11")).toBe(true);
  });

  it("creates execution and trigger/repair edges only when the corresponding records exist", () => {
    const execution = buildExecutionGraph(
      { dag_id: "consumer" },
      [{ dag_run_id: "run-1", state: "success" }],
    );
    expect(execution.edges).toEqual([expect.objectContaining({ source: "dag:consumer", target: "run:consumer:run-1" })]);
    const activation = buildActivationRepairGraph(
      [{ trigger_id: 3, asset_name: "input.csv", target_dag_id: "consumer", source_run_id: "source-1", source_dag: "producer" }],
      [{ repair_id: 5, trigger_id: 3, target_dag_id: "consumer", target_run_id: "repair-run", repair_status: "REPAIRED" }],
    );
    expect(activation.edges.some((edge) => edge.id === "trigger-repair:5")).toBe(true);
    expect(activation.edges.some((edge) => edge.id === "repair-target:5")).toBe(true);
  });

  it("builds review history from returned audit rows", () => {
    const graph = buildReviewHistoryGraph(
      {
        review_id: 2,
        review_type: "AMBIGUOUS_ACTIVATION",
        source_id: 19,
        status: "OPEN",
        severity: "CRITICAL",
        evidence: {},
        evidence_fingerprint: "fingerprint",
        created_by: "system",
        created_at: "2026-01-01T00:00:00Z",
        updated_at: "2026-01-01T00:00:00Z",
      },
      [{
        history_id: 4,
        review_id: 2,
        action: "OPEN",
        actor: "system",
        reason: "finding detected",
        evidence_fingerprint: "fingerprint",
        recorded_at: "2026-01-01T00:00:00Z",
      }],
    );
    expect(graph.edges).toHaveLength(2);
    expect(graph.nodes.at(-1)?.data.label).toBe("OPEN");
  });
});
