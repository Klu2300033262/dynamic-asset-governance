import logging

from asset_registry.database import get_db_connection
from repair.reconciliation_core import (
    build_reconciliation, filter_reviewed_historical_runs, get_group_reference, local_dag_runs,
)
from repair.reconciliation_history import record_finding


def create_request(asset_name, target_dag_id, source_run_id, requested_by):
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO scheduler_reconciliation_requests
                        (asset_name, target_dag_id, source_run_id, requested_by)
                    VALUES (%s, %s, %s, %s)
                    RETURNING request_id, status, requested_at
                """, (asset_name, target_dag_id, source_run_id, requested_by))
                return dict(cur.fetchone())
    finally:
        conn.close()


def get_request(request_id):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT r.request_id, r.asset_name, r.target_dag_id, r.source_run_id,
                       r.requested_by, r.requested_at, r.status, r.completed_at,
                       r.finding_id, r.error_message, f.result
                FROM scheduler_reconciliation_requests r
                LEFT JOIN scheduler_reconciliation_findings f ON f.finding_id = r.finding_id
                WHERE r.request_id = %s
            """, (request_id,))
            row = cur.fetchone()
            return dict(row) if row else None
    finally:
        conn.close()


def local_reconciliation(asset_name, target_dag_id, source_run_id):
    from airflow.models import DagRun
    from repair.activation_repair import check_repair_eligibility
    from scheduling.validation import validate_activation

    eligibility, reason = check_repair_eligibility(asset_name, target_dag_id, source_run_id)
    if eligibility == "ERROR":
        raise RuntimeError("Registry eligibility lookup failed")
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT t.trigger_status AS status, t.target_run_id, 'trigger' AS evidence, t.target_state
                FROM trigger_events t JOIN assets a ON a.asset_id = t.source_asset_id
                WHERE a.asset_name = %s AND t.target_dag_id = %s AND t.source_run_id = %s
                UNION ALL
                SELECT r.repair_status AS status, r.target_run_id, 'repair' AS evidence, NULL::VARCHAR AS target_state
                FROM repair_events r JOIN assets a ON a.asset_id = r.source_asset_id
                WHERE a.asset_name = %s AND r.target_dag_id = %s AND r.source_run_id = %s
            """, (asset_name, target_dag_id, source_run_id, asset_name, target_dag_id, source_run_id))
            records = cur.fetchall()
            cur.execute("""
                SELECT a.source_dag AS asset_source_dag, e.source_dag, e.runtime_status
                FROM assets a JOIN LATERAL (
                    SELECT source_dag, runtime_status FROM asset_events
                    WHERE asset_id = a.asset_id AND dag_run_id = %s
                    ORDER BY event_id DESC LIMIT 1
                ) e ON TRUE WHERE a.asset_name = %s
            """, (source_run_id, asset_name))
            event = cur.fetchone()
    finally:
        conn.close()
    record = dict(records[0]) if len(records) == 1 else (
        {"status": "CONFLICT"} if len(records) > 1 else None
    )
    reference = get_group_reference(asset_name, target_dag_id, source_run_id) if (
        record and record.get("evidence") == "trigger"
    ) else None
    runs = local_dag_runs(target_dag_id)
    runs = filter_reviewed_historical_runs(asset_name, target_dag_id, source_run_id, runs)
    result = build_reconciliation(asset_name, target_dag_id, source_run_id, runs, eligibility, reason,
                                  reference, record, registry_checked=True)
    if result["state"] in ("ACTIVATED", "PENDING", "MISSED"):
        if (not event or not event["source_dag"] or event["source_dag"] != event["asset_source_dag"]
                or event["runtime_status"] != "produced"):
            result.update(state="VERIFICATION_REQUIRED", repair_eligible=False)
            return result
        source_runs = DagRun.find(dag_id=event["source_dag"], run_id=source_run_id)
        if len(source_runs) != 1:
            result.update(state="VERIFICATION_REQUIRED", repair_eligible=False)
            return result
    if result["repair_eligible"]:
        if source_runs[0].state != "success":
            result.update(state="PENDING" if source_runs[0].state in ("queued", "running") else "NOT_ELIGIBLE",
                          repair_eligible=False)
            return result
        valid, validation = validate_activation(asset_name, target_dag_id, source_run_id)
        if not valid:
            if validation == "INVALID":
                raise RuntimeError("Activation validation could not be completed")
            result["state"] = "VERIFICATION_REQUIRED" if validation == "VERIFICATION_REQUIRED" else "NOT_ELIGIBLE"
            result["repair_eligible"] = False
            result["validation_status"] = validation
    return result


def process_requests(batch_size=50):
    failures = 0
    processed = 0
    for _ in range(batch_size):
        conn = get_db_connection()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT request_id, asset_name, target_dag_id, source_run_id
                        FROM scheduler_reconciliation_requests WHERE status = 'PENDING'
                        ORDER BY request_id FOR UPDATE SKIP LOCKED LIMIT 1
                    """)
                    request = cur.fetchone()
                    if not request:
                        break
                    try:
                        result = local_reconciliation(request["asset_name"], request["target_dag_id"],
                                                      request["source_run_id"])
                        finding_id = record_finding(result)
                    except Exception:
                        logging.exception("Scheduler reconciliation request %s failed", request["request_id"])
                        cur.execute("""
                            UPDATE scheduler_reconciliation_requests
                            SET status = 'FAILED', error_message = 'Reconciliation failed; see Airflow task logs.',
                                completed_at = clock_timestamp() WHERE request_id = %s
                        """, (request["request_id"],))
                        failures += 1
                    else:
                        cur.execute("""
                            UPDATE scheduler_reconciliation_requests
                            SET status = 'COMPLETED', finding_id = %s, completed_at = clock_timestamp()
                            WHERE request_id = %s
                        """, (finding_id, request["request_id"]))
                    processed += 1
        finally:
            conn.close()
    if failures:
        raise RuntimeError(f"{failures} scheduler reconciliation request(s) failed; see task logs")
    logging.info("Processed %s scheduler reconciliation request(s)", processed)
    return processed
