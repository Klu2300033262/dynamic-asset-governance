import hashlib
import json
import logging

from asset_registry.database import get_db_connection
from repair.reconciliation_core import filter_reviewed_historical_runs, local_dag_runs, partition_runs
from scheduling.dataset_trigger import (
    _lock_activation_group, activation_group_has_existing_work, find_downstream_dags,
    trigger_downstream_dag,
)


class RepairConflict(ValueError):
    pass


def _target_run_id(asset, target, source):
    identity = json.dumps([asset, target, source], separators=(",", ":"))
    return "repair__" + hashlib.sha256(identity.encode("utf-8")).hexdigest()


def request_repair(asset_name, target_dag, source_run, requested_by):
    if target_dag not in find_downstream_dags(asset_name):
        raise RepairConflict("Target DAG is not configured as a downstream dependency.")
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT asset_id, asset_name, asset_path, asset_type, source_dag FROM assets
                    WHERE asset_name = %s FOR NO KEY UPDATE
                """, (asset_name,))
                asset = cur.fetchone()
                if not asset:
                    raise RepairConflict("Asset not found.")
                _lock_activation_group(cur, target_dag, source_run)
                cur.execute("""
                    SELECT repair_id, repair_status, target_run_id, target_state, requested_by, state_checked_at
                    FROM repair_events
                    WHERE source_asset_id = %s AND target_dag_id = %s AND source_run_id = %s
                """, (asset["asset_id"], target_dag, source_run))
                existing = cur.fetchone()
                if existing:
                    if existing.get("requested_by"):
                        from asset_registry.operator_reviews import create_review_in_transaction
                        create_review_in_transaction(
                            cur, "REPAIR_APPROVAL", existing["repair_id"], "WARNING", requested_by,
                            "Automatically opened to audit an activation repair request."
                        )
                    return dict(existing)
                cur.execute("""
                    SELECT source_dag, runtime_status FROM asset_events
                    WHERE asset_id = %s AND dag_run_id = %s ORDER BY event_id DESC LIMIT 1
                """, (asset["asset_id"], source_run))
                event = cur.fetchone()
                if (not event or event["runtime_status"] != "produced" or not event["source_dag"]
                        or event["source_dag"] != asset["source_dag"]):
                    raise RepairConflict("A verified produced source event is required.")
                cur.execute("""
                    SELECT 1 FROM trigger_events
                    WHERE target_dag_id = %s AND source_run_id = %s LIMIT 1
                """, (target_dag, source_run))
                if cur.fetchone():
                    raise RepairConflict("This activation group already has a trigger record.")
                if activation_group_has_existing_work(cur, target_dag, source_run, event["source_dag"]):
                    raise RepairConflict("This activation group already has trigger or repair work.")
                metadata = {"asset_name": asset["asset_name"], "asset_path": asset["asset_path"],
                            "asset_type": asset["asset_type"]}
                cur.execute("""
                    INSERT INTO repair_events
                        (source_asset_id, target_dag_id, source_run_id, source_dag, requested_by,
                         asset_metadata, repair_status, original_trigger_status, target_run_id)
                    VALUES (%s, %s, %s, %s, %s, %s::jsonb, 'REQUESTED', 'MISSED', %s)
                    RETURNING repair_id, repair_status, target_run_id, target_state, requested_by, state_checked_at
                """, (asset["asset_id"], target_dag, source_run, event["source_dag"], requested_by,
                      json.dumps(metadata), _target_run_id(asset_name, target_dag, source_run)))
                result = dict(cur.fetchone())
                cur.execute("""
                    INSERT INTO repair_event_history (repair_id, repair_status)
                    VALUES (%s, 'REQUESTED')
                """, (result["repair_id"],))
                from asset_registry.operator_reviews import create_review_in_transaction
                create_review_in_transaction(
                    cur, "REPAIR_APPROVAL", result["repair_id"], "WARNING", requested_by,
                    "Automatically opened to audit an activation repair request."
                )
                return result
    finally:
        conn.close()


def _set_status(repair_id, status, target_state=None, detail=None):
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE repair_events SET repair_status = %s, target_state = %s,
                        state_checked_at = clock_timestamp(), error_message = %s
                    WHERE repair_id = %s
                    RETURNING repair_id
                """, (status, target_state, detail, repair_id))
                if not cur.fetchone():
                    raise RuntimeError("Repair record disappeared")
                cur.execute("""
                    INSERT INTO repair_event_history (repair_id, repair_status, target_state, detail)
                    VALUES (%s, %s, %s, %s)
                """, (repair_id, status, target_state, detail))
    finally:
        conn.close()


def _process_repair(repair_id):
    from airflow.models import DagRun
    from scheduling.validation import validate_activation

    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT a.asset_name FROM repair_events r
                    JOIN assets a ON a.asset_id = r.source_asset_id WHERE r.repair_id = %s
                """, (repair_id,))
                item = cur.fetchone()
                if not item:
                    raise RuntimeError("Repair record disappeared")
                cur.execute("SELECT asset_id FROM assets WHERE asset_name = %s FOR NO KEY UPDATE",
                            (item["asset_name"],))
                cur.execute("""
                    SELECT r.*, a.asset_name FROM repair_events r JOIN assets a ON a.asset_id = r.source_asset_id
                    WHERE r.repair_id = %s
                """, (repair_id,))
                repair = cur.fetchone()
                _lock_activation_group(cur, repair["target_dag_id"], repair["source_run_id"])
                cur.execute("SELECT repair_status FROM repair_events WHERE repair_id = %s", (repair_id,))
                status = cur.fetchone()["repair_status"]
                if status not in ("REQUESTED", "VALIDATING", "EXECUTING", "REPAIR_SUBMITTED"):
                    return
                asset, target, source = repair["asset_name"], repair["target_dag_id"], repair["source_run_id"]
                expected_conf = {"source_asset": asset, "source_run_id": source,
                                 "asset_metadata": repair["asset_metadata"]}
                if status == "REPAIR_SUBMITTED":
                    existing = DagRun.find(dag_id=target, run_id=repair["target_run_id"])
                    if len(existing) != 1 or existing[0].conf != expected_conf:
                        _set_status(repair_id, "VERIFICATION_REQUIRED", detail="Submitted DagRun is missing or changed.")
                    elif existing[0].state == "success":
                        _set_status(repair_id, "REPAIRED", "success")
                    elif existing[0].state == "failed":
                        _set_status(repair_id, "FAILED", "failed", "Downstream DagRun failed.")
                    return
                if status == "REQUESTED":
                    _set_status(repair_id, "VALIDATING")
                cur.execute("""
                    SELECT e.source_dag, e.runtime_status, a.source_dag AS asset_source_dag
                    FROM assets a JOIN LATERAL (
                        SELECT source_dag, runtime_status FROM asset_events
                        WHERE asset_id = a.asset_id AND dag_run_id = %s ORDER BY event_id DESC LIMIT 1
                    ) e ON TRUE WHERE a.asset_name = %s
                """, (source, asset))
                event = cur.fetchone()
                source_runs = DagRun.find(dag_id=repair["source_dag"], run_id=source)
                if (not event or event["runtime_status"] != "produced"
                        or event["source_dag"] != repair["source_dag"]
                        or event["asset_source_dag"] != repair["source_dag"]
                        or len(source_runs) != 1 or source_runs[0].state != "success"):
                    _set_status(repair_id, "VERIFICATION_REQUIRED", detail="Source identity or success is unverified.")
                    return
                valid, reason = validate_activation(asset, target, source)
                if not valid:
                    if reason == "INVALID":
                        raise RuntimeError("Activation validation unavailable")
                    _set_status(repair_id, "VERIFICATION_REQUIRED", detail="Activation validation: " + reason)
                    return
                if target not in find_downstream_dags(asset):
                    _set_status(repair_id, "VERIFICATION_REQUIRED", detail="Downstream dependency not found.")
                    return
                cur.execute("""
                    SELECT 1 FROM trigger_events
                    WHERE target_dag_id = %s AND source_run_id = %s
                    UNION ALL
                    SELECT 1 FROM repair_events WHERE target_dag_id = %s AND source_run_id = %s
                      AND repair_id <> %s LIMIT 1
                """, (target, source, target, source, repair_id))
                if cur.fetchone():
                    _set_status(repair_id, "VERIFICATION_REQUIRED", detail="Other activation-group work exists.")
                    return
                runs = filter_reviewed_historical_runs(asset, target, source, local_dag_runs(target), cur)
                matched, ambiguous = partition_runs(runs, asset, source)
                if ambiguous or len(matched) > 1:
                    _set_status(repair_id, "VERIFICATION_REQUIRED", detail="Downstream DagRuns are ambiguous.")
                    return
                if matched:
                    run = matched[0]
                    if (status not in ("EXECUTING",) or run["dag_run_id"] != repair["target_run_id"]
                            or run.get("conf") != expected_conf):
                        _set_status(repair_id, "VERIFICATION_REQUIRED", detail="A downstream DagRun already exists.")
                        return
                elif status != "EXECUTING":
                    _set_status(repair_id, "EXECUTING")
                if not matched:
                    actual, error = trigger_downstream_dag(
                        target, asset, source, repair["asset_metadata"], target_run_id=repair["target_run_id"]
                    )
                    if error or actual != repair["target_run_id"]:
                        if error and error.startswith("VERIFICATION_REQUIRED"):
                            _set_status(repair_id, "VERIFICATION_REQUIRED", detail=error)
                            return
                        raise RuntimeError("Airflow trigger outcome requires retry")
                _set_status(repair_id, "REPAIR_SUBMITTED")
    finally:
        conn.close()


def process_repairs():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT repair_id FROM repair_events
                WHERE requested_by IS NOT NULL AND repair_status IN
                    ('REQUESTED', 'VALIDATING', 'EXECUTING', 'REPAIR_SUBMITTED')
                ORDER BY repair_id
            """)
            repair_ids = [row["repair_id"] for row in cur.fetchall()]
    finally:
        conn.close()
    failures = 0
    for repair_id in repair_ids:
        try:
            _process_repair(repair_id)
        except Exception:
            failures += 1
            logging.exception("Repair %s requires recovery", repair_id)
    if failures:
        raise RuntimeError(f"{failures} repair(s) require recovery; see task logs")
    return len(repair_ids)
