import json
import logging

from asset_registry.database import get_db_connection
from repair.activation_repair import get_repair_candidates
from repair.reconciliation_core import (
    build_reconciliation, filter_reviewed_historical_runs, get_group_reference, local_dag_runs,
)
from repair.reconciliation_history import record_finding


def reconcile_periodically():
    candidates = get_repair_candidates()
    pairs = {
        (item["asset_name"], item["target_dag_id"], item["source_run_id"]):
            ("REPAIR_REQUIRED", "", None)
        for item in candidates
    }
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT a.asset_name, te.target_dag_id, te.source_run_id, 'trigger' AS evidence,
                       te.trigger_status AS status, te.target_run_id, te.target_state
                FROM trigger_events te JOIN assets a ON a.asset_id = te.source_asset_id
                WHERE te.target_dag_id IS NOT NULL AND te.source_run_id IS NOT NULL
                UNION
                SELECT a.asset_name, re.target_dag_id, re.source_run_id, 'repair' AS evidence,
                       re.repair_status AS status, re.target_run_id, NULL::VARCHAR AS target_state
                FROM repair_events re JOIN assets a ON a.asset_id = re.source_asset_id
                WHERE re.target_dag_id IS NOT NULL AND re.source_run_id IS NOT NULL
            """)
            for row in cur.fetchall():
                key = (row["asset_name"], row["target_dag_id"], row["source_run_id"])
                prior = pairs.get(key)
                if prior and prior[2] and prior[2]["evidence"] != row["evidence"]:
                    pairs[key] = ("NOT_ELIGIBLE", "Conflicting trigger and repair records",
                                  {"status": "CONFLICT", "evidence": "conflict"})
                    continue
                if row["evidence"] == "repair":
                    status = ("ALREADY_REPAIRED", "", dict(row))
                else:
                    status = ("NOT_ELIGIBLE", "A trigger event already exists", dict(row))
                pairs[key] = status
    finally:
        conn.close()
    runs_by_dag = {}
    counts = {}
    for (asset, dag, source), (eligibility, reason, registry_record) in sorted(pairs.items()):
        if dag not in runs_by_dag:
            runs_by_dag[dag] = local_dag_runs(dag)
        reference = get_group_reference(asset, dag, source) if "trigger event already exists" in reason else None
        runs = filter_reviewed_historical_runs(asset, dag, source, runs_by_dag[dag])
        result = build_reconciliation(asset, dag, source, runs, eligibility, reason, reference, registry_record,
                                      registry_checked=True)
        if result["state"] in ("ACTIVATED", "PENDING", "MISSED"):
            from repair.reconciliation_requests import local_reconciliation
            result = local_reconciliation(asset, dag, source)
        record_finding(result)
        counts[result["state"]] = counts.get(result["state"], 0) + 1
        logging.info("SCHEDULER_RECONCILIATION %s", json.dumps(result, default=str, sort_keys=True))
    logging.info("SCHEDULER_RECONCILIATION_SUMMARY %s", json.dumps(counts, sort_keys=True))
    return counts
