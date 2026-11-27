import hashlib
import json

from asset_registry.database import get_db_connection


def record_finding(result):
    payload = json.dumps(result, sort_keys=True, separators=(",", ":"), default=str)
    fingerprint = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    scope = [result["asset_name"], result["target_dag_id"], result["source_run_id"]]
    lock_key = json.dumps(scope, separators=(",", ":"))
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 12))", (lock_key,))
                cur.execute("""
                    SELECT finding_id, fingerprint FROM scheduler_reconciliation_findings
                    WHERE asset_name = %s AND target_dag_id = %s AND source_run_id = %s
                    ORDER BY finding_id DESC LIMIT 1
                """, scope)
                previous = cur.fetchone()
                if previous and previous["fingerprint"] == fingerprint:
                    finding_id = previous["finding_id"]
                else:
                    cur.execute("""
                        INSERT INTO scheduler_reconciliation_findings
                            (asset_name, target_dag_id, source_run_id, fingerprint, result)
                        VALUES (%s, %s, %s, %s, %s::jsonb) RETURNING finding_id
                    """, (*scope, fingerprint, payload))
                    finding_id = cur.fetchone()["finding_id"]
                cur.execute("""
                    INSERT INTO scheduler_reconciliation_checks
                        (asset_name, target_dag_id, source_run_id, finding_id)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (asset_name, target_dag_id, source_run_id)
                    DO UPDATE SET finding_id = EXCLUDED.finding_id, checked_at = clock_timestamp()
                """, (*scope, finding_id))
                state = result.get("state")
                if state == "DOWNSTREAM_FAILED":
                    review_type = "DEPENDENCY_FAILURE"
                elif result.get("ambiguous_dag_runs"):
                    review_type = "AMBIGUOUS_ACTIVATION"
                elif state in ("MISSED", "VERIFICATION_REQUIRED", "REGISTRY_AIRFLOW_MISMATCH",
                               "STALE_ACTIVATION_RECORD", "DUPLICATE_DOWNSTREAM_RUNS"):
                    review_type = "RECONCILIATION"
                else:
                    review_type = None
                if review_type:
                    from asset_registry.operator_reviews import create_review_in_transaction
                    create_review_in_transaction(
                        cur, review_type, finding_id, "WARNING", "monitor",
                        "Automatically opened from a scheduler reconciliation finding."
                    )
                return finding_id
    finally:
        conn.close()


def list_findings(asset_name, target_dag_id, source_run_id, limit):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT finding_id, result, observed_at FROM scheduler_reconciliation_findings
                WHERE asset_name = %s AND target_dag_id = %s AND source_run_id = %s
                ORDER BY finding_id DESC LIMIT %s
            """, (asset_name, target_dag_id, source_run_id, limit))
            return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()
