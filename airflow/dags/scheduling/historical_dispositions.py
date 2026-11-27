import json
from datetime import datetime, timezone

from asset_registry.database import get_db_connection


def _utc(value):
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        raise ValueError("Airflow run timestamp has no timezone")
    return value.astimezone(timezone.utc).isoformat()


def run_snapshot(run):
    return {
        "dag_id": run["dag_id"],
        "dag_run_id": run["dag_run_id"],
        "state": run["state"],
        "execution_date": _utc(run["execution_date"]),
        "start_date": _utc(run.get("start_date")),
        "end_date": _utc(run.get("end_date")),
        "conf": run.get("conf"),
    }


def local_snapshot(run):
    return run_snapshot({
        "dag_id": run.dag_id, "dag_run_id": run.run_id, "state": run.state,
        "execution_date": run.execution_date, "start_date": run.start_date,
        "end_date": run.end_date, "conf": run.conf,
    })


def lock_dispositions(cur, target_dag):
    cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 11))", (target_dag,))


def record_disposition(target_dag, target_run, source_dag, decision, evidence, reviewer, snapshot):
    if decision == "APPROVE_FUTURE":
        conf = snapshot["conf"]
        if (snapshot["state"] not in ("success", "failed")
                or not snapshot["start_date"] or not snapshot["end_date"]):
            raise ValueError("Only completed historical runs may be approved.")
        if isinstance(conf, dict) and isinstance(conf.get("source_run_id"), str) and conf["source_run_id"]:
            raise ValueError("The run has source-run metadata and is not eligible for this disposition.")
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                lock_dispositions(cur, target_dag)
                cur.execute("""
                    SELECT * FROM historical_run_dispositions
                    WHERE target_dag_id = %s AND target_run_id = %s AND source_dag_id = %s
                    ORDER BY disposition_id DESC LIMIT 1
                """, (target_dag, target_run, source_dag))
                prior = cur.fetchone()
                if prior and prior["decision"] == decision:
                    if (prior["run_snapshot"] == snapshot and prior["evidence"] == evidence
                            and prior["reviewed_by"] == reviewer):
                        if decision == "APPROVE_FUTURE":
                            from asset_registry.operator_reviews import create_review_in_transaction
                            create_review_in_transaction(
                                cur, "HISTORICAL_RUN", prior["disposition_id"], "WARNING", reviewer,
                                "Automatically opened to audit a historical-run disposition."
                            )
                        return dict(prior)
                    raise ValueError("An identical decision already exists; revoke it before changing it.")
                if decision == "REVOKE" and (not prior or prior["decision"] != "APPROVE_FUTURE"):
                    raise ValueError("There is no active approval to revoke.")
                cur.execute("""
                    INSERT INTO historical_run_dispositions
                        (target_dag_id, target_run_id, source_dag_id, decision, evidence, reviewed_by, run_snapshot)
                    VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb) RETURNING *
                """, (target_dag, target_run, source_dag, decision, evidence, reviewer, json.dumps(snapshot)))
                disposition = dict(cur.fetchone())
                if decision == "APPROVE_FUTURE":
                    from asset_registry.operator_reviews import create_review_in_transaction
                    create_review_in_transaction(
                        cur, "HISTORICAL_RUN", disposition["disposition_id"], "WARNING", reviewer,
                        "Automatically opened to audit a historical-run disposition."
                    )
                return disposition
    finally:
        conn.close()


def list_dispositions(target_dag, target_run, source_dag):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT * FROM historical_run_dispositions
                WHERE target_dag_id = %s AND target_run_id = %s AND source_dag_id = %s
                ORDER BY disposition_id DESC
            """, (target_dag, target_run, source_dag))
            return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()


def approved_for_future_source(cur, target_run, source_dag, source_run_id):
    from airflow.models import DagRun

    cur.execute("""
        SELECT decision, reviewed_at, run_snapshot FROM historical_run_dispositions
        WHERE target_dag_id = %s AND target_run_id = %s AND source_dag_id = %s
        ORDER BY disposition_id DESC LIMIT 1
    """, (target_run.dag_id, target_run.run_id, source_dag))
    approval = cur.fetchone()
    if not approval or approval["decision"] != "APPROVE_FUTURE":
        return False
    try:
        if local_snapshot(target_run) != approval["run_snapshot"]:
            return False
        source_runs = DagRun.find(dag_id=source_dag, run_id=source_run_id)
        if len(source_runs) != 1:
            return False
        source = source_runs[0]
        return bool(
            source.id is not None and target_run.id is not None and source.id > target_run.id
            and source.start_date is not None and source.queued_at is not None
            and source.start_date > approval["reviewed_at"]
            and source.queued_at > approval["reviewed_at"]
            and source.execution_date > approval["reviewed_at"]
        )
    except (ValueError, TypeError, KeyError):
        return False
