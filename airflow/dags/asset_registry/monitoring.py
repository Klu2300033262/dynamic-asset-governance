import json
import hashlib
import logging
import os
import sqlite3
import time
import uuid
from datetime import datetime, timedelta, timezone
from urllib.error import URLError
from urllib.request import urlopen

import psycopg2

from asset_registry.database import get_db_connection

RECONCILIATION_ALERT_STATES = (
    "MISSED", "DOWNSTREAM_FAILED", "VERIFICATION_REQUIRED", "REGISTRY_AIRFLOW_MISMATCH",
    "STALE_ACTIVATION_RECORD", "DUPLICATE_DOWNSTREAM_RUNS",
)


def _positive_int(name, default):
    value = int(os.environ.get(name, str(default)))
    if value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _outbox_observation(path):
    if not os.path.isfile(path):
        return "runtime_outbox_pending", "runtime_outbox", "WARNING", True, {"reason": "outbox_not_found"}
    conn = sqlite3.connect("file:" + path + "?mode=ro", uri=True, timeout=5)
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(runtime_outbox)")}
        timestamp = "enqueued_at" if "enqueued_at" in columns else "NULL"
        pending, retried, stale, unknown = conn.execute(
            "SELECT count(*), coalesce(sum(CASE WHEN attempts >= ? THEN 1 ELSE 0 END), 0), "
            f"coalesce(sum(CASE WHEN {timestamp} < ? THEN 1 ELSE 0 END), 0), "
            f"coalesce(sum(CASE WHEN {timestamp} IS NULL THEN 1 ELSE 0 END), 0) "
            "FROM runtime_outbox WHERE completed = 0",
            (_positive_int("ASSET_MONITOR_REPLAY_ATTEMPTS", 3),
             time.time() - 60 * _positive_int("ASSET_MONITOR_OUTBOX_STALE_MINUTES", 15)),
        ).fetchone()
    finally:
        conn.close()
    return ("runtime_outbox_pending", "runtime_outbox", "WARNING", pending > 0,
            {"pending": pending, "repeated_failures": retried,
             "stale": stale, "age_unknown": unknown})


def _outbox_event_observations(path, active_keys):
    if not os.path.isfile(path):
        return []
    conn = sqlite3.connect("file:" + path + "?mode=ro", uri=True, timeout=5)
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(runtime_outbox)")}
        timestamp = "enqueued_at" if "enqueued_at" in columns else "NULL"
        rows = conn.execute(
            f"SELECT event_key, payload, completed, attempts, {timestamp} FROM runtime_outbox"
        )
        observations = []
        cutoff = time.time() - 60 * _positive_int("ASSET_MONITOR_OUTBOX_STALE_MINUTES", 15)
        failure_threshold = _positive_int("ASSET_MONITOR_REPLAY_ATTEMPTS", 3)
        for event_key, payload, completed, attempts, enqueued_at in rows:
            key = "runtime_outbox_event_" + hashlib.sha256(event_key.encode("utf-8")).hexdigest()
            if completed and key not in active_keys:
                continue
            try:
                event = json.loads(payload)
                asset = event["event"]["asset_name"]
                dag_id = event["dag_id"]
                source_run_id = event["dag_run_id"]
                if not all(isinstance(value, str) for value in (asset, dag_id, source_run_id)):
                    raise ValueError("Invalid event references")
            except (ValueError, KeyError, TypeError):
                logging.warning("Invalid runtime outbox event references: %s", event_key)
                asset = dag_id = source_run_id = None
            observations.append((key, "runtime_outbox", "WARNING", not completed,
                                 {"event_key": event_key, "asset_name": asset,
                                  "source_dag_id": dag_id, "source_run_id": source_run_id,
                                  "attempts": attempts, "enqueued_at": enqueued_at,
                                  "stale": enqueued_at is not None and enqueued_at < cutoff,
                                  "repeated_failure": attempts >= failure_threshold,
                                  "age_unknown": enqueued_at is None}))
        return observations
    finally:
        conn.close()


def _airflow_observations():
    from airflow.jobs.job import Job
    from airflow.models import ImportError, TaskInstance
    from airflow.settings import Session

    now = datetime.now(timezone.utc)
    stale_minutes = _positive_int("ASSET_MONITOR_PROGRESS_MINUTES", 45)
    cutoff = now - timedelta(minutes=stale_minutes)
    session = Session()
    try:
        heartbeat = session.query(Job.latest_heartbeat).filter(
            Job.job_type == "SchedulerJob", Job.state == "running",
        ).order_by(Job.latest_heartbeat.desc()).first()
        last_heartbeat = heartbeat[0] if heartbeat else None
        checks = [("scheduler_heartbeat", "airflow_scheduler", "CRITICAL",
                   not last_heartbeat or last_heartbeat < now - timedelta(minutes=5),
                   {"last_heartbeat": last_heartbeat.isoformat() if last_heartbeat else None})]
        errors = session.query(ImportError).count()
        checks.append(("dag_import_errors", "airflow_dag_parser", "WARNING",
                       errors > 0, {"count": errors}))
        tasks = (
            ("runtime_event_replay", "replay_pending_runtime_events", "runtime_replay"),
            ("runtime_event_replay", "recover_trigger_intents", "dataset_scheduling"),
            ("runtime_event_replay", "process_authorized_repairs", "repair_worker"),
            ("scheduler_reconciliation_requests", "process_requests", "reconciliation_requests"),
            ("scheduler_state_reconciliation", "reconcile_scheduler_state", "scheduler_reconciliation"),
        )
        for dag_id, task_id, component in tasks:
            row = session.query(TaskInstance.end_date).filter(
                TaskInstance.dag_id == dag_id, TaskInstance.task_id == task_id,
                TaskInstance.state == "success",
            ).order_by(TaskInstance.end_date.desc()).first()
            last_success = row[0] if row else None
            checks.append((component + "_progress", component, "WARNING",
                           not last_success or last_success < cutoff,
                           {"last_success": last_success.isoformat() if last_success else None,
                            "threshold_minutes": stale_minutes}))
        return checks
    finally:
        session.close()


def _registry_reconciliation_observations(cur, threshold_minutes):
    cur.execute("""
        WITH latest_by_dag AS (
            SELECT DISTINCT ON (dag_id) dag_id, dag_run_id
            FROM registry_reconciliations
            ORDER BY dag_id, reconciliation_id DESC
        ), scopes AS (
            SELECT dag_id, dag_run_id FROM latest_by_dag
            UNION
            SELECT details->>'dag_id', details->>'dag_run_id'
            FROM monitoring_alerts
            WHERE component = 'registry_reconciliation'
              AND status IN ('OPEN', 'ACKNOWLEDGED')
              AND details ? 'dag_id' AND details ? 'dag_run_id'
        )
        SELECT DISTINCT ON (r.dag_id, r.dag_run_id)
               r.reconciliation_id, r.dag_id, r.dag_run_id, r.result,
               c.checked_at,
               c.checked_at >= clock_timestamp() - (%s * interval '1 minute')
                   AND c.checked_at <= clock_timestamp() AS fresh
        FROM scopes s
        JOIN registry_reconciliations r
          ON r.dag_id = s.dag_id AND r.dag_run_id = s.dag_run_id
        LEFT JOIN registry_reconciliation_checks c
          ON c.dag_id = r.dag_id AND c.dag_run_id = r.dag_run_id
         AND c.reconciliation_id = r.reconciliation_id
        ORDER BY r.dag_id, r.dag_run_id, r.reconciliation_id DESC
    """, (threshold_minutes,))
    records = cur.fetchall()
    cur.execute("""
        SELECT condition_key, details FROM monitoring_alerts
        WHERE component = 'registry_reconciliation' AND status IN ('OPEN', 'ACKNOWLEDGED')
    """)
    active_alerts = cur.fetchall()

    observations = []
    checked_scopes = {}
    for row in records:
        evidence = row["result"]
        if not isinstance(evidence, dict) or not isinstance(evidence.get("result"), dict):
            raise ValueError("Registry reconciliation evidence is malformed.")
        findings = evidence["result"].get("findings")
        if not isinstance(findings, list):
            raise ValueError("Registry reconciliation findings are unavailable.")
        declarations = evidence.get("declarations")
        runtime = evidence.get("observations")
        if not isinstance(declarations, list) or (runtime is not None and not isinstance(runtime, list)):
            raise ValueError("Registry reconciliation asset evidence is malformed.")
        by_asset = {}
        names = set()
        for item in declarations + (runtime or []):
            if not isinstance(item, dict) or not isinstance(item.get("asset_name"), str):
                raise ValueError("Registry reconciliation asset identity is malformed.")
            names.add(item["asset_name"])
        for finding in findings:
            if not isinstance(finding, dict) or not isinstance(finding.get("kind"), str):
                raise ValueError("Registry reconciliation finding is malformed.")
            name = finding.get("asset_name")
            if isinstance(name, str) and name:
                names.add(name)
                by_asset.setdefault(name, []).append(finding)
            else:
                names.add("__unscoped__")
                by_asset.setdefault("__unscoped__", []).append(finding)
        if not names:
            names.add("__unscoped__")

        fresh = bool(row["fresh"])
        checked_at = row["checked_at"]
        scope = (row["dag_id"], row["dag_run_id"])
        checked_scopes[scope] = fresh
        for name in sorted(names):
            asset_findings = by_asset.get(name, [])
            active = not fresh or bool(asset_findings)
            identity = hashlib.sha256(json.dumps(
                [row["dag_id"], row["dag_run_id"], name], separators=(",", ":")
            ).encode("utf-8")).hexdigest()
            observations.append((
                "registry_reconciliation_asset_" + identity, "registry_reconciliation", "WARNING",
                active,
                {"dag_id": row["dag_id"], "dag_run_id": row["dag_run_id"],
                 "asset_name": None if name == "__unscoped__" else name,
                 "reconciliation_id": row["reconciliation_id"],
                 "checked_at": checked_at.isoformat() if checked_at else None,
                 "fresh": fresh, "finding_count": len(asset_findings),
                 "findings": asset_findings},
            ))

    for alert in active_alerts:
        details = alert["details"]
        scope = (details.get("dag_id"), details.get("dag_run_id"))
        if checked_scopes.get(scope) is True and not any(
                item[0] == alert["condition_key"] for item in observations):
            observations.append((alert["condition_key"], "registry_reconciliation", "WARNING",
                                 False, details))
    return observations


def collect_observations():
    from asset_discovery.runtime_discovery import get_data_dir

    observations = []
    path = os.path.join(get_data_dir(), "discovery", "runtime_outbox.sqlite3")
    try:
        observations.append(_outbox_observation(path))
    except sqlite3.Error:
        logging.exception("Runtime outbox monitoring failed")
        raise
    observations.extend(_airflow_observations())
    try:
        with urlopen("http://api:8000/openapi.json", timeout=5) as response:
            api_ok = response.status == 200
    except (URLError, TimeoutError, OSError):
        api_ok = False
    observations.append(("api_liveness", "fastapi", "WARNING", not api_ok, {}))
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
            observations.append(("postgres_connectivity", "postgres", "CRITICAL", False, {}))
            cur.execute("""
                SELECT condition_key FROM monitoring_alerts
                WHERE component = 'runtime_outbox' AND status IN ('OPEN', 'ACKNOWLEDGED')
                  AND condition_key LIKE 'runtime_outbox_event_%%'
            """)
            active_outbox_keys = {row["condition_key"] for row in cur.fetchall()}
            observations.extend(_outbox_event_observations(path, active_outbox_keys))
            threshold = _positive_int("ASSET_MONITOR_STALE_MINUTES", 15)
            cur.execute("""
                SELECT count(*) AS count FROM scheduler_reconciliation_requests
                WHERE status = 'PENDING' AND requested_at < clock_timestamp() - (%s * interval '1 minute')
            """, (threshold,))
            count = cur.fetchone()["count"]
            observations.append(("reconciliation_requests_stale", "scheduler_reconciliation", "WARNING",
                                 count > 0, {"count": count, "threshold_minutes": threshold}))
            cur.execute("""
                SELECT count(*) AS count FROM repair_events
                WHERE repair_status = 'EXECUTING'
                  AND coalesce(state_checked_at, repaired_at) < clock_timestamp() - (%s * interval '1 minute')
            """, (threshold,))
            count = cur.fetchone()["count"]
            observations.append(("repairs_stuck_executing", "repair_worker", "CRITICAL",
                                 count > 0, {"count": count, "threshold_minutes": threshold}))
            cur.execute("""
                SELECT r.repair_id, r.repair_status, r.target_dag_id, r.source_run_id,
                       a.asset_name, coalesce(r.state_checked_at, r.repaired_at) AS last_checked,
                       r.repair_status = 'EXECUTING'
                           AND coalesce(r.state_checked_at, r.repaired_at) <
                               clock_timestamp() - (%s * interval '1 minute') AS stuck
                FROM repair_events r JOIN assets a ON a.asset_id = r.source_asset_id
                WHERE r.requested_by IS NOT NULL
            """, (threshold,))
            for repair in cur.fetchall():
                observations.append(("repair_stuck_" + str(repair["repair_id"]), "repair_worker",
                                     "CRITICAL", bool(repair["stuck"]),
                                     {"repair_id": repair["repair_id"], "asset_name": repair["asset_name"],
                                      "target_dag_id": repair["target_dag_id"],
                                      "source_run_id": repair["source_run_id"],
                                      "repair_status": repair["repair_status"],
                                      "last_checked": repair["last_checked"].isoformat()
                                      if repair["last_checked"] else None}))
            observations.extend(_registry_reconciliation_observations(cur, threshold))
            cur.execute("""
                SELECT f.finding_id, f.asset_name, f.target_dag_id, f.source_run_id,
                       f.result->>'state' AS state, c.checked_at,
                       (c.checked_at IS NULL OR c.checked_at <
                           clock_timestamp() - (%s * interval '1 minute')
                           OR c.checked_at > clock_timestamp()) AS stale
                FROM (
                    SELECT DISTINCT ON (asset_name, target_dag_id, source_run_id) *
                    FROM scheduler_reconciliation_findings
                    ORDER BY asset_name, target_dag_id, source_run_id, finding_id DESC
                ) f
                LEFT JOIN scheduler_reconciliation_checks c
                    ON c.asset_name = f.asset_name AND c.target_dag_id = f.target_dag_id
                    AND c.source_run_id = f.source_run_id AND c.finding_id = f.finding_id
            """, (threshold,))
            findings = cur.fetchall()
            states = {}
            for row in findings:
                scope = [row["asset_name"], row["target_dag_id"], row["source_run_id"]]
                identity = hashlib.sha256(json.dumps(scope, separators=(",", ":")).encode()).hexdigest()
                details = {"asset_name": row["asset_name"], "target_dag_id": row["target_dag_id"],
                           "source_run_id": row["source_run_id"], "finding_id": row["finding_id"],
                           "state": row["state"],
                           "checked_at": row["checked_at"].isoformat() if row["checked_at"] else None}
                observations.append(("reconciliation_stale_" + identity, "scheduler_reconciliation",
                                     "WARNING", row["stale"], details))
                if not row["stale"] and row["state"] in RECONCILIATION_ALERT_STATES:
                    states[row["state"]] = states.get(row["state"], 0) + 1
                for state in RECONCILIATION_ALERT_STATES:
                    observations.append(("reconciliation_" + state.lower() + "_" + identity,
                                         "scheduler_reconciliation", "WARNING",
                                         row["state"] == state, details))
            cur.execute("""
                SELECT t.trigger_id, t.trigger_status, a.asset_name, t.target_dag_id, t.source_run_id
                FROM trigger_events t JOIN assets a ON a.asset_id = t.source_asset_id
                WHERE t.trigger_status IN ('FAILED', 'TRIGGERED', 'ALREADY_TRIGGERED')
            """)
            triggers = cur.fetchall()
            by_scope = {(r["asset_name"], r["target_dag_id"], r["source_run_id"]): r for r in findings}
            failed_count = 0
            trigger_unknown = 0
            for trigger in triggers:
                scope = (trigger["asset_name"], trigger["target_dag_id"], trigger["source_run_id"])
                finding = by_scope.get(scope)
                if not finding or finding["stale"]:
                    if trigger["trigger_status"] == "FAILED":
                        trigger_unknown += 1
                    continue
                active = trigger["trigger_status"] == "FAILED" and finding["state"] != "ACTIVATED"
                failed_count += int(active)
                observations.append(("trigger_failure_" + str(trigger["trigger_id"]),
                                     "dataset_scheduling", "WARNING", active,
                                     {"trigger_id": trigger["trigger_id"], "asset_name": scope[0],
                                      "target_dag_id": scope[1], "source_run_id": scope[2],
                                      "finding_id": finding["finding_id"], "state": finding["state"]}))
            observations.append(("trigger_failures", "dataset_scheduling", "WARNING",
                                 failed_count > 0, {"count": failed_count, "unverified": trigger_unknown}))
            observations.append(("trigger_failures_unverified", "dataset_scheduling", "WARNING",
                                 trigger_unknown > 0, {"count": trigger_unknown}))
            fresh_findings = sum(not bool(row["stale"]) for row in findings)
            stale_findings = sum(bool(row["stale"]) for row in findings)
            for state in RECONCILIATION_ALERT_STATES:
                count = states.get(state, 0)
                observations.append(("reconciliation_" + state.lower(), "scheduler_reconciliation",
                                     "WARNING", count > 0, {"count": count, "state": state,
                                                            "fresh_findings": fresh_findings,
                                                            "stale_findings": stale_findings}))
    finally:
        conn.close()
    return observations


def _outage_spool():
    from asset_discovery.runtime_discovery import get_data_dir

    directory = os.path.join(get_data_dir(), "discovery")
    os.makedirs(directory, exist_ok=True)
    conn = sqlite3.connect(os.path.join(directory, "monitoring_outages.sqlite3"), timeout=30)
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS outages (
            incident_id TEXT PRIMARY KEY, detected_at TEXT NOT NULL
        )
    """)
    return conn


def _record_outage():
    conn = _outage_spool()
    try:
        with conn:
            conn.execute("INSERT INTO outages (incident_id, detected_at) VALUES (?, ?)",
                         (str(uuid.uuid4()), datetime.now(timezone.utc).isoformat()))
    finally:
        conn.close()
    logging.error("PostgreSQL monitoring unavailable; outage persisted locally for replay")


def record_cycle(observations, outages=()):
    cycle_id = str(uuid.uuid4())
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 14))", ("monitoring_cycle",))
                for incident_id, detected_at in outages:
                    cur.execute("""
                        INSERT INTO monitoring_outage_receipts (incident_id, detected_at)
                        VALUES (%s, %s) ON CONFLICT DO NOTHING RETURNING incident_id
                    """, (incident_id, detected_at))
                    if cur.fetchone():
                        cur.execute("""
                            INSERT INTO monitoring_observations
                            (cycle_id, component, condition_key, severity, is_active, details, observed_at)
                            VALUES (%s, 'postgres', 'postgres_connectivity', 'CRITICAL', TRUE,
                                    %s::jsonb, %s)
                        """, (incident_id, json.dumps({"incident_id": incident_id}), detected_at))
                        cur.execute("""
                            SELECT alert_id FROM monitoring_alerts
                            WHERE condition_key = 'postgres_connectivity'
                              AND status IN ('OPEN', 'ACKNOWLEDGED') FOR UPDATE
                        """)
                        if not cur.fetchone():
                            cur.execute("""
                                INSERT INTO monitoring_alerts
                                    (condition_key, component, severity, status, details, opened_at)
                                VALUES ('postgres_connectivity', 'postgres', 'CRITICAL', 'OPEN', %s::jsonb, %s)
                                RETURNING alert_id
                            """, (json.dumps({"incident_id": incident_id}), detected_at))
                            alert_id = cur.fetchone()["alert_id"]
                            cur.execute("""
                                INSERT INTO monitoring_alert_history (alert_id, status, actor, recorded_at)
                                VALUES (%s, 'OPEN', 'monitor', %s)
                            """, (alert_id, detected_at))
                            from asset_registry.operator_reviews import create_review_in_transaction
                            create_review_in_transaction(
                                cur, "ALERT", alert_id, "CRITICAL", "monitor",
                                "Automatically opened from a persisted PostgreSQL monitoring outage."
                            )
                for key, component, severity, active, details in observations:
                    payload = json.dumps(details, sort_keys=True, separators=(",", ":"))
                    cur.execute("""
                        INSERT INTO monitoring_observations
                        (cycle_id, component, condition_key, severity, is_active, details)
                        VALUES (%s, %s, %s, %s, %s, %s::jsonb)
                    """, (cycle_id, component, key, severity if active else "INFO", active, payload))
                    cur.execute("""
                        SELECT alert_id, status FROM monitoring_alerts
                        WHERE condition_key = %s AND status IN ('OPEN', 'ACKNOWLEDGED') FOR UPDATE
                    """, (key,))
                    existing = cur.fetchone()
                    if active and not existing:
                        cur.execute("""
                            INSERT INTO monitoring_alerts (condition_key, component, severity, status, details)
                            VALUES (%s, %s, %s, 'OPEN', %s::jsonb) RETURNING alert_id
                        """, (key, component, severity, payload))
                        alert_id = cur.fetchone()["alert_id"]
                        cur.execute("""
                            INSERT INTO monitoring_alert_history (alert_id, status, actor)
                            VALUES (%s, 'OPEN', 'monitor')
                        """, (alert_id,))
                    elif active:
                        cur.execute("""
                            UPDATE monitoring_alerts SET severity = %s, details = %s::jsonb,
                                last_seen_at = clock_timestamp() WHERE alert_id = %s
                        """, (severity, payload, existing["alert_id"]))
                    elif existing:
                        cur.execute("""
                            UPDATE monitoring_alerts SET status = 'RESOLVED',
                                resolved_at = clock_timestamp() WHERE alert_id = %s
                        """, (existing["alert_id"],))
                        cur.execute("""
                            INSERT INTO monitoring_alert_history (alert_id, status, actor)
                            VALUES (%s, 'RESOLVED', 'monitor')
                        """, (existing["alert_id"],))
                    if active:
                        cur.execute("""
                            SELECT alert_id FROM monitoring_alerts
                            WHERE condition_key = %s AND status IN ('OPEN', 'ACKNOWLEDGED')
                        """, (key,))
                        alert = cur.fetchone()
                        if alert:
                            from asset_registry.operator_reviews import create_review_in_transaction
                            create_review_in_transaction(
                                cur, "ALERT", alert["alert_id"], severity, "monitor",
                                "Automatically opened from an active monitoring alert."
                            )
        logging.info("monitoring_cycle %s", json.dumps({"cycle_id": cycle_id, "checks": len(observations)}))
        return cycle_id
    finally:
        conn.close()


def run_monitoring():
    try:
        observations = collect_observations()
        spool = _outage_spool()
        try:
            outages = spool.execute("SELECT incident_id, detected_at FROM outages ORDER BY detected_at").fetchall()
            cycle_id = record_cycle(observations, outages)
            with spool:
                spool.executemany("DELETE FROM outages WHERE incident_id = ?", [(row[0],) for row in outages])
            return cycle_id
        finally:
            spool.close()
    except psycopg2.OperationalError:
        _record_outage()
        raise
