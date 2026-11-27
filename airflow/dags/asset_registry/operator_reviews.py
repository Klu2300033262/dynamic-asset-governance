import hashlib
import json

from psycopg2.extras import Json

from asset_registry.database import get_db_connection


FINDING_TYPES = {"AMBIGUOUS_ACTIVATION", "DEPENDENCY_FAILURE", "RECONCILIATION"}
REGISTRY_TYPES = {"REGISTRATION_CONFLICT"}
REVIEW_TYPES = FINDING_TYPES | REGISTRY_TYPES | {"HISTORICAL_RUN", "REPAIR_APPROVAL", "ALERT"}
RECONCILIATION_REVIEW_STATES = {
    "MISSED", "VERIFICATION_REQUIRED", "REGISTRY_AIRFLOW_MISMATCH",
    "STALE_ACTIVATION_RECORD", "DUPLICATE_DOWNSTREAM_RUNS",
}


def _fingerprint(evidence):
    payload = json.dumps(evidence, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _source(cur, review_type, source_id):
    """Read server-owned evidence; reconciliation writers share the scope lock."""
    if review_type in FINDING_TYPES:
        cur.execute("""
            SELECT asset_name, target_dag_id, source_run_id
            FROM scheduler_reconciliation_findings WHERE finding_id = %s
        """, (source_id,))
        scope = cur.fetchone()
        if not scope:
            raise LookupError("Reconciliation finding not found.")
        values = [scope["asset_name"], scope["target_dag_id"], scope["source_run_id"]]
        cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 12))",
                    (json.dumps(values, separators=(",", ":")),))
        cur.execute("""
            SELECT f.finding_id, f.result, c.checked_at,
                   c.checked_at >= clock_timestamp() - (%s * interval '1 minute')
                       AND c.checked_at <= clock_timestamp() AS fresh
            FROM scheduler_reconciliation_findings f
            LEFT JOIN scheduler_reconciliation_checks c
                ON c.asset_name = f.asset_name AND c.target_dag_id = f.target_dag_id
                AND c.source_run_id = f.source_run_id AND c.finding_id = f.finding_id
            WHERE f.asset_name = %s AND f.target_dag_id = %s AND f.source_run_id = %s
            ORDER BY f.finding_id DESC LIMIT 1
        """, (_freshness_minutes(), *values))
        row = cur.fetchone()
        finding_result = row["result"]
        if not isinstance(finding_result, dict):
            raise ValueError("Reconciliation finding evidence is malformed.")
        if (review_type == "RECONCILIATION"
                and finding_result.get("state") not in RECONCILIATION_REVIEW_STATES):
            raise ValueError("Finding is not an actionable reconciliation exception.")
        if review_type == "DEPENDENCY_FAILURE" and finding_result.get("state") != "DOWNSTREAM_FAILED":
            raise ValueError("Finding is not a confirmed dependency failure.")
        if review_type == "AMBIGUOUS_ACTIVATION" and not finding_result.get("ambiguous_dag_runs"):
            raise ValueError("Finding has no ambiguous activation evidence.")
        evidence = {"source_id": source_id, "latest_finding_id": row["finding_id"],
                    "result": finding_result, "fresh": bool(row["fresh"])}
        return evidence, scope["asset_name"], scope["target_dag_id"]
    if review_type == "HISTORICAL_RUN":
        cur.execute("""
            SELECT disposition_id, target_dag_id, target_run_id, source_dag_id,
                   decision, evidence, reviewed_by, reviewed_at, run_snapshot
            FROM historical_run_dispositions WHERE disposition_id = %s FOR SHARE
        """, (source_id,))
        row = cur.fetchone()
        if not row:
            raise LookupError("Historical run disposition not found.")
        return dict(row), None, row["target_dag_id"]
    if review_type in REGISTRY_TYPES:
        cur.execute("""
            SELECT r.reconciliation_id, r.dag_id, r.dag_run_id,
                   r.result, (SELECT max(r2.reconciliation_id) FROM registry_reconciliations r2
                              WHERE r2.dag_id = r.dag_id AND r2.dag_run_id = r.dag_run_id) AS latest_id
            FROM registry_reconciliations r WHERE r.reconciliation_id = %s
            FOR SHARE OF r
        """, (source_id,))
        row = cur.fetchone()
        if not row:
            raise LookupError("Registry reconciliation not found.")
        if row["latest_id"] != source_id:
            raise ValueError("Registry reconciliation evidence is no longer current.")
        findings = (row["result"].get("result") or {}).get("findings")
        if not isinstance(findings, list) or not findings:
            raise ValueError("Registry reconciliation has no reviewable conflict.")
        return dict(row), None, row["dag_id"]
    if review_type == "ALERT":
        cur.execute("""
            SELECT alert_id, condition_key, component, severity, status, details
            FROM monitoring_alerts WHERE alert_id = %s FOR UPDATE
        """, (source_id,))
        row = cur.fetchone()
        if not row:
            raise LookupError("Alert not found.")
        details = row["details"]
        cur.execute("""
            SELECT observation_id, is_active, observed_at,
                   observed_at >= clock_timestamp() - (%s * interval '1 minute') AS fresh
            FROM monitoring_observations
            WHERE condition_key = %s ORDER BY observation_id DESC LIMIT 1
        """, (_freshness_minutes(), row["condition_key"]))
        observation = cur.fetchone()
        evidence = dict(row)
        evidence["current_observation"] = dict(observation) if observation else None
        return (evidence, details.get("asset_name"),
                details.get("target_dag_id") or details.get("source_dag_id"))
    if review_type == "REPAIR_APPROVAL":
        cur.execute("""
            SELECT r.repair_id, r.repair_status, r.target_dag_id, r.source_run_id,
                   r.target_run_id, r.target_state, r.requested_by, a.asset_name
            FROM repair_events r LEFT JOIN assets a ON a.asset_id = r.source_asset_id
            WHERE r.repair_id = %s FOR UPDATE OF r
        """, (source_id,))
        row = cur.fetchone()
        if not row:
            raise LookupError("Repair not found.")
        return dict(row), row["asset_name"], row["target_dag_id"]
    raise ValueError("Unsupported review type.")


def _freshness_minutes():
    import os
    value = int(os.environ.get("ASSET_MONITOR_STALE_MINUTES", "15"))
    if value < 1:
        raise ValueError("Invalid reconciliation freshness threshold.")
    return value


def _assert_current(review_type, source_id, evidence):
    if review_type in REGISTRY_TYPES | {"HISTORICAL_RUN", "REPAIR_APPROVAL", "DEPENDENCY_FAILURE"}:
        raise ValueError(
            "Approval is unavailable until this review type has authoritative live evidence. "
            "Use the existing disposition or repair workflow separately."
        )
    if review_type in FINDING_TYPES:
        if evidence["latest_finding_id"] != source_id or not evidence["fresh"]:
            raise ValueError("Reconciliation evidence is stale; request a fresh verification.")
        state = (evidence["result"] or {}).get("state")
        if review_type == "DEPENDENCY_FAILURE" and state != "DOWNSTREAM_FAILED":
            raise ValueError("The dependency failure is no longer confirmed.")
    if review_type == "ALERT":
        raise ValueError(
            "Alert approval is disabled: monitoring observations do not independently "
            "re-verify every alert source at decision time."
        )


def create_review_in_transaction(cur, review_type, source_id, severity, actor, reason):
    evidence, asset_name, dag_id = _source(cur, review_type, source_id)
    cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 15))",
                (f"{review_type}:{source_id}",))
    cur.execute("""
        SELECT * FROM operator_reviews
        WHERE review_type = %s AND source_id = %s
        ORDER BY review_id DESC LIMIT 1 FOR UPDATE
    """, (review_type, source_id))
    previous = cur.fetchone()
    if previous:
        return dict(previous)
    fingerprint = _fingerprint(evidence)
    cur.execute("""
        INSERT INTO operator_reviews
            (review_type, source_id, status, severity, asset_name, dag_id,
             evidence, evidence_fingerprint, created_by)
        VALUES (%s, %s, 'OPEN', %s, %s, %s, %s, %s, %s) RETURNING *
    """, (review_type, source_id, severity, asset_name, dag_id,
          Json(evidence, dumps=lambda value: json.dumps(value, default=str)), fingerprint, actor))
    row = dict(cur.fetchone())
    _history(cur, row, "OPEN", actor, reason)
    return row


def create_review(review_type, source_id, severity, actor, reason):
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                return create_review_in_transaction(
                    cur, review_type, source_id, severity, actor, reason
                )
    finally:
        conn.close()


def _history(cur, row, action, actor, reason):
    cur.execute("""
        INSERT INTO operator_review_history
            (review_id, action, actor, reason, assigned_to, evidence_fingerprint)
        VALUES (%s, %s, %s, %s, %s, %s)
    """, (row["review_id"], action, actor, reason, row["assigned_to"],
          row["evidence_fingerprint"]))


def assign_review(review_id, assigned_to, actor, reason):
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM operator_reviews WHERE review_id = %s FOR UPDATE", (review_id,))
                row = cur.fetchone()
                if not row:
                    raise LookupError("Review not found.")
                if row["status"] not in ("OPEN", "IN_REVIEW"):
                    raise ValueError("A closed review cannot be assigned.")
                if row["status"] == "IN_REVIEW" and row["assigned_to"] == assigned_to:
                    return dict(row)
                cur.execute("""
                    UPDATE operator_reviews SET status = 'IN_REVIEW', assigned_to = %s,
                        updated_at = clock_timestamp() WHERE review_id = %s RETURNING *
                """, (assigned_to, review_id))
                row = dict(cur.fetchone())
                _history(cur, row, "IN_REVIEW", actor, reason)
                return row
    finally:
        conn.close()


def decide_review(review_id, decision, actor, reason):
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT review_type, source_id, status FROM operator_reviews WHERE review_id = %s",
                            (review_id,))
                candidate = cur.fetchone()
                if not candidate:
                    raise LookupError("Review not found.")
                evidence = None
                if decision == "APPROVED" and candidate["status"] in ("OPEN", "IN_REVIEW"):
                    evidence, _, _ = _source(cur, candidate["review_type"], candidate["source_id"])
                cur.execute("SELECT * FROM operator_reviews WHERE review_id = %s FOR UPDATE", (review_id,))
                row = cur.fetchone()
                if row["status"] == decision:
                    cur.execute("""
                        SELECT actor, reason FROM operator_review_history WHERE review_id = %s
                        ORDER BY history_id DESC LIMIT 1
                    """, (review_id,))
                    previous = cur.fetchone()
                    if previous["actor"] == actor and previous["reason"] == reason:
                        return dict(row)
                    raise ValueError("Review already decided with different decision evidence.")
                if row["status"] not in ("OPEN", "IN_REVIEW"):
                    raise ValueError("Review already has a conflicting decision.")
                if decision == "APPROVED":
                    _assert_current(row["review_type"], row["source_id"], evidence)
                    if _fingerprint(evidence) != row["evidence_fingerprint"]:
                        raise ValueError("Review evidence changed; create a new review.")
                cur.execute("""
                    UPDATE operator_reviews SET status = %s, updated_at = clock_timestamp()
                    WHERE review_id = %s RETURNING *
                """, (decision, review_id))
                row = dict(cur.fetchone())
                _history(cur, row, decision, actor, reason)
                return row
    finally:
        conn.close()


def get_reviews(review_id=None, asset_name=None, dag_id=None, severity=None, status=None, limit=100):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT * FROM operator_reviews
                WHERE (%s::bigint IS NULL OR review_id = %s)
                  AND (%s::text IS NULL OR asset_name = %s)
                  AND (%s::text IS NULL OR dag_id = %s)
                  AND (%s::text IS NULL OR severity = %s)
                  AND (%s::text IS NULL OR status = %s)
                ORDER BY review_id DESC LIMIT %s
            """, (review_id, review_id, asset_name, asset_name, dag_id, dag_id,
                  severity, severity, status, status, limit))
            return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()


def review_history(review_id):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM operator_reviews WHERE review_id = %s", (review_id,))
            if not cur.fetchone():
                raise LookupError("Review not found.")
            cur.execute("SELECT * FROM operator_review_history WHERE review_id = %s ORDER BY history_id",
                        (review_id,))
            return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()
