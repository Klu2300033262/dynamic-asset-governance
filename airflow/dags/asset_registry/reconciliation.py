import hashlib
import json
import os

from psycopg2.extras import Json

from asset_discovery.reconciliation import load_runtime_events, load_static_assets
from asset_registry.database import get_db_connection
from asset_registry.operator_reviews import create_review_in_transaction


class DiscoveryNotFound(ValueError):
    pass


def _read_discoveries(dag_id, run_id):
    base = os.environ.get("ASSET_DISCOVERY_DIR", "/opt/airflow/data/discovery")
    static_file = os.path.join(base, "static_assets.json")
    runtime_file = os.path.join(base, "runtime_assets.json")
    if not os.path.isfile(static_file):
        raise DiscoveryNotFound("Static discovery history is unavailable")
    try:
        declarations = load_static_assets(static_file, dag_id)
    except ValueError as exc:
        raise DiscoveryNotFound(str(exc)) from exc
    runs = load_runtime_events(runtime_file)
    matches = [run for run in runs if run.get("dag_id") == dag_id and run.get("dag_run_id") == run_id]
    if len(matches) > 1:
        raise ValueError("Duplicate runtime history for DAG run")
    return declarations, matches[0]["assets"] if matches else None


def _index_assets(items):
    result = {}
    for item in items:
        key = (item["asset_name"], item["source_task"])
        if key in result:
            raise ValueError("Duplicate asset and task in discovery history")
        result[key] = item
    return result


def compare_registry(dag_id, run_id, declarations, observations, registry_assets, registry_events):
    expected = _index_assets(declarations)
    observed = _index_assets(observations or [])
    assets = {asset["asset_name"]: asset for asset in registry_assets}
    events = {}
    legacy = {}
    for event in registry_events:
        key = (event["asset_name"], event["task_id"])
        if event["source_dag"] is None:
            legacy.setdefault(key, event["event_id"])
        elif event["source_dag"] == dag_id and key not in events:
            events[key] = event
    findings = []

    def add(kind, key, reason):
        findings.append({"kind": kind, "asset_name": key[0], "source_task": key[1], "reason": reason})

    if observations is None:
        add("VERIFICATION_REQUIRED", ("", ""), "No runtime discovery record exists for this DAG run.")
    for key, declaration in expected.items():
        asset = assets.get(key[0])
        if not asset:
            add("MISSING", key, "Declared asset is absent from the registry.")
        elif any(asset.get(field) != declaration.get(field)
                 for field in ("asset_path", "asset_type", "source_dag", "source_task")):
            add("INCONSISTENT", key, "Registry metadata differs from the static declaration.")
        if observations is not None and key not in observed:
            add("MISSING", key, "Declared asset has no runtime discovery for this run.")
    for key, observation in observed.items():
        if key not in expected:
            add("UNEXPECTED", key, "Runtime asset is not declared for this DAG.")
        if observation.get("runtime_status") != "produced":
            add("INCONSISTENT", key, "Runtime asset was not successfully produced.")
        if any(observation.get(field) != expected[key].get(field)
               for field in ("asset_path", "asset_type", "source_dag") if key in expected):
            add("INCONSISTENT", key, "Runtime metadata differs from the static declaration.")
        event = events.get(key)
        if key in legacy and (not event or legacy[key] > event["event_id"]):
            add("VERIFICATION_REQUIRED", key, "Registry event lacks source DAG metadata.")
        elif not event:
            add("MISSING", key, "Runtime discovery has no matching registry event.")
        elif event["runtime_status"] != observation.get("runtime_status"):
            add("INCONSISTENT", key, "Runtime status differs from the latest registry event.")
    declared_names = {key[0] for key in expected}
    for asset in registry_assets:
        if (asset.get("source_dag") == dag_id and asset.get("discovery_type") == "static"
                and asset["asset_name"] not in declared_names):
            add("STALE", (asset["asset_name"], asset.get("source_task") or ""),
                "Registered static asset is absent from the latest declarations.")
    for key in events:
        if observations is not None and key not in observed:
            add("INCONSISTENT", key, "Registry event has no corresponding runtime discovery.")
    findings.sort(key=lambda item: (item["kind"], item["asset_name"], item["source_task"], item["reason"]))
    return {
        "dag_id": dag_id,
        "dag_run_id": run_id,
        "status": "INCONSISTENT" if findings else "CONSISTENT",
        "runtime_history_present": observations is not None,
        "findings": findings,
    }


def reconcile_registry(dag_id, run_id):
    declarations, observations = _read_discoveries(dag_id, run_id)
    names = sorted({item["asset_name"] for item in declarations + (observations or [])})
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                        (json.dumps([dag_id, run_id]),))
            cur.execute("""
                SELECT
                  (SELECT COALESCE(json_agg(row_to_json(a)), '[]'::json) FROM (
                    SELECT asset_name, asset_path, asset_type, source_dag, source_task, discovery_type
                    FROM assets WHERE source_dag = %s OR asset_name = ANY(%s)
                    ORDER BY asset_name
                  ) a) AS assets,
                  (SELECT COALESCE(json_agg(row_to_json(e)), '[]'::json) FROM (
                    SELECT a.asset_name, ae.task_id, ae.runtime_status, ae.source_dag, ae.event_id
                    FROM asset_events ae JOIN assets a ON a.asset_id = ae.asset_id
                    WHERE ae.dag_run_id = %s AND (ae.source_dag = %s OR ae.source_dag IS NULL)
                    ORDER BY ae.event_id DESC
                  ) e) AS events
            """, (dag_id, names, run_id, dag_id))
            registry = cur.fetchone()
            assets, events = registry["assets"], registry["events"]
            result = compare_registry(dag_id, run_id, declarations, observations, assets, events)
            evidence = {"result": result, "declarations": declarations, "observations": observations,
                        "registry_assets": assets, "registry_events": events}
            encoded = json.dumps(evidence, sort_keys=True, separators=(",", ":"), default=str)
            fingerprint = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
            cur.execute("""
                SELECT reconciliation_id, fingerprint, result, created_at
                FROM registry_reconciliations WHERE dag_id = %s AND dag_run_id = %s
                ORDER BY reconciliation_id DESC LIMIT 1
            """, (dag_id, run_id))
            latest = cur.fetchone()
            if latest and latest["fingerprint"] == fingerprint:
                row = dict(latest)
            else:
                cur.execute("""
                    INSERT INTO registry_reconciliations (dag_id, dag_run_id, fingerprint, result)
                    VALUES (%s, %s, %s, %s)
                    RETURNING reconciliation_id, fingerprint, result, created_at
                """, (dag_id, run_id, fingerprint, Json(evidence)))
                row = dict(cur.fetchone())
            cur.execute("""
                INSERT INTO registry_reconciliation_checks (dag_id, dag_run_id, reconciliation_id)
                VALUES (%s, %s, %s)
                ON CONFLICT (dag_id, dag_run_id) DO UPDATE SET
                    reconciliation_id = EXCLUDED.reconciliation_id,
                    checked_at = clock_timestamp()
            """, (dag_id, run_id, row["reconciliation_id"]))
            if result["findings"]:
                create_review_in_transaction(
                    cur, "REGISTRATION_CONFLICT", row["reconciliation_id"], "WARNING", "monitor",
                    "Automatically opened from registry reconciliation findings."
                )
            conn.commit()
            return row
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def get_reconciliation_history(dag_id, run_id, limit=50):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT reconciliation_id, fingerprint, result, created_at
                FROM registry_reconciliations WHERE dag_id = %s AND dag_run_id = %s
                ORDER BY reconciliation_id DESC LIMIT %s
            """, (dag_id, run_id, limit))
            return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()
