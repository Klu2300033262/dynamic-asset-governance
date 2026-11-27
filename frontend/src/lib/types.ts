export type Role = "Admin" | "Operator" | "Viewer";

export interface Session {
  username: string;
  role: Role;
  capabilities: {
    read: boolean;
    operate: boolean;
    admin: boolean;
  };
  expires_in_seconds: number;
}

export interface Asset {
  asset_id: number;
  asset_name: string;
  asset_path?: string | null;
  asset_type?: string | null;
  source_dag?: string | null;
  source_task?: string | null;
  discovery_type?: "static" | "runtime" | string | null;
  status?: string | null;
  version?: number | null;
  created_at?: string | null;
  updated_at?: string | null;
}

export interface AssetEvent {
  event_id: number;
  asset_name: string;
  source_dag?: string | null;
  dag_run_id?: string | null;
  task_id?: string | null;
  event_type?: string | null;
  runtime_status?: string | null;
  event_time?: string | null;
}

export interface StaticAssetEvidence {
  asset_name: string;
  asset_path?: string;
  asset_type?: string;
  source_dag?: string;
  source_task?: string;
  discovery_type?: string;
  discovery_timestamp?: string;
}

export interface StaticDiscoverySnapshot {
  dag_id?: string;
  discovery_type?: string;
  assets: StaticAssetEvidence[];
  dags?: Record<string, StaticAssetEvidence[]>;
}

export interface LineageNode {
  asset_id: number;
  asset_name: string;
  source_dag?: string | null;
  source_task?: string | null;
  discovery_type?: string | null;
  status?: string | null;
  version?: number | null;
  created_at?: string | null;
  updated_at?: string | null;
}

export interface LineageEdge {
  dependency_id: number;
  source: string;
  target: string;
  dependency_type?: string | null;
}

export interface LineageGraphData {
  nodes: LineageNode[];
  edges: LineageEdge[];
}

export interface AirflowDag {
  dag_id: string;
  description?: string | null;
  is_paused?: boolean;
  is_active?: boolean;
  owners?: string[];
  tags?: Array<{ name: string }>;
  next_dagrun?: string | null;
  next_dagrun_create_after?: string | null;
  timetable_description?: string | null;
}

export interface AirflowDagRun {
  dag_id?: string;
  dag_run_id: string;
  state?: string | null;
  start_date?: string | null;
  end_date?: string | null;
  logical_date?: string | null;
  execution_date?: string | null;
  run_type?: string | null;
  data_interval_start?: string | null;
  data_interval_end?: string | null;
}

export interface Page<T> {
  total_entries: number;
  limit: number;
  offset: number;
  dags?: T[];
  dag_runs?: T[];
}

export interface MonitoringHealth {
  status: "HEALTHY" | "WARNING" | "CRITICAL" | "UNKNOWN" | string;
  reason?: string;
  cycle_id?: string;
  observed_at?: string;
  components: Array<{
    component: string;
    condition_key: string;
    severity: string;
    is_active: boolean;
    details: Record<string, unknown>;
    observed_at: string;
    stale: boolean;
  }>;
}

export interface MonitoringAlert {
  alert_id: number;
  condition_key: string;
  component: string;
  severity: string;
  status: "OPEN" | "ACKNOWLEDGED" | "RESOLVED" | string;
  details: Record<string, unknown>;
  opened_at: string;
  last_seen_at: string;
  resolved_at?: string | null;
  acknowledged_by?: string | null;
  acknowledged_at?: string | null;
}

export interface MonitoringObservation {
  observation_id: number;
  cycle_id: string;
  component: string;
  condition_key: string;
  severity: string;
  is_active: boolean;
  details: Record<string, unknown>;
  observed_at: string;
}

export interface Review {
  review_id: number;
  review_type: string;
  source_id: number;
  status: string;
  severity: string;
  asset_name?: string | null;
  dag_id?: string | null;
  evidence: Record<string, unknown>;
  evidence_fingerprint: string;
  created_by: string;
  assigned_to?: string | null;
  created_at: string;
  updated_at: string;
}

export interface ReviewHistory {
  history_id: number;
  review_id: number;
  action: string;
  actor: string;
  reason: string;
  assigned_to?: string | null;
  evidence_fingerprint: string;
  recorded_at: string;
}

export interface Trigger {
  trigger_id: number;
  asset_name: string;
  source_dag?: string | null;
  target_dag_id?: string | null;
  source_run_id?: string | null;
  trigger_status?: string | null;
  target_run_id?: string | null;
  error_message?: string | null;
  triggered_at?: string | null;
  target_state?: string | null;
  state_checked_at?: string | null;
  group_trigger_id?: number | null;
}

export interface RepairRecord {
  repair_id?: number;
  trigger_id?: number | null;
  asset_name?: string | null;
  target_dag_id?: string | null;
  source_run_id?: string | null;
  repair_status?: string | null;
  original_trigger_status?: string | null;
  repair_attempt?: number;
  target_run_id?: string | null;
  error_message?: string | null;
  repaired_at?: string | null;
  requested_by?: string | null;
  target_state?: string | null;
  state_checked_at?: string | null;
  status?: string | null;
}

export interface RepairsResponse {
  history: RepairRecord[];
  candidates: RepairRecord[];
  unverified_candidates?: RepairRecord[];
  verification_required: boolean;
  verification_required_activations?: Array<Record<string, unknown>>;
}

export interface RegistryReconciliation {
  reconciliation_id: number;
  dag_id: string;
  dag_run_id: string;
  fingerprint: string;
  result: Record<string, unknown>;
  created_at: string;
}

export interface SchedulerFinding {
  finding_id: number;
  asset_name: string;
  target_dag_id: string;
  source_run_id: string;
  fingerprint: string;
  result: Record<string, unknown> & { state?: string };
  observed_at: string;
}

export interface AlertHistory {
  history_id: number;
  alert_id: number;
  status: string;
  actor: string;
  recorded_at: string;
}
