import { Background, Controls, Handle, MiniMap, Position, ReactFlow } from "@xyflow/react";
import type { Edge, NodeProps } from "@xyflow/react";
import type { EvidenceNode } from "../lib/graphBuilders";
import { EmptyState } from "./ui";

function EvidenceFlowNode({ data }: NodeProps<EvidenceNode>) {
  return (
    <div className="evidence-flow-node">
      <Handle type="target" position={Position.Top} />
      <strong>{data.label}</strong>
      {data.detail ? <small>{data.detail}</small> : null}
      <Handle type="source" position={Position.Bottom} />
    </div>
  );
}

const nodeTypes = { evidence: EvidenceFlowNode };

export function EvidenceGraph({
  title,
  nodes,
  edges,
}: {
  title: string;
  nodes: EvidenceNode[];
  edges: Edge[];
}) {
  if (!nodes.length) {
    return <EmptyState title="No diagram evidence available" detail="The connected API returned no records for this view." />;
  }
  return (
    <div className="evidence-graph">
      <div className="graph-canvas" role="group" aria-label={title}>
        <ReactFlow
          nodes={nodes}
          edges={edges}
          nodeTypes={nodeTypes}
          fitView
          minZoom={0.25}
          maxZoom={1.5}
          nodesDraggable
          nodesConnectable={false}
          elementsSelectable
          proOptions={{ hideAttribution: true }}
        >
          <Background color="#26364a" gap={22} />
          <Controls />
          <MiniMap pannable zoomable nodeColor="#31c6aa" />
        </ReactFlow>
      </div>
      <details className="graph-evidence">
        <summary>Diagram records ({nodes.length} nodes, {edges.length} relationships)</summary>
        <ul>
          {nodes.map((node) => (
            <li key={node.id}><strong>{String(node.data.label)}</strong>: {String(node.data.detail)}</li>
          ))}
        </ul>
      </details>
    </div>
  );
}
