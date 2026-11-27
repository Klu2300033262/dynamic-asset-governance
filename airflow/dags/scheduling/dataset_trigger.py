import argparse
import hashlib
import json
import logging
import uuid
import sys
import os
from contextlib import contextmanager

# Add airflow parent directory to path so imports work correctly
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from airflow.configuration import conf
from airflow.models import DagBag
from asset_registry.database import get_db_connection

logging.basicConfig(level=logging.INFO)

DEFERRED_VALIDATION_ERRORS = (
    "Validation failed: MISSING_RUN_EVENT",
    "Validation failed: MISSING_UPSTREAM",
    "Validation failed: UPSTREAM_NOT_READY",
)


class VerificationRequired(RuntimeError):
    pass

@contextmanager
def locked_asset(asset_name):
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT asset_id FROM assets WHERE asset_name = %s FOR NO KEY UPDATE",
                    (asset_name,),
                )
                yield cur
    finally:
        conn.close()

def find_downstream_dags(asset_name: str, dagbag=None):
    """
    Find dependent DAGs from registered asset dependencies and DAG declarations.
    """
    downstream_dags = []
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT DISTINCT t.source_dag 
                    FROM dependencies d
                    JOIN assets s ON d.source_asset_id = s.asset_id
                    JOIN assets t ON d.target_asset_id = t.asset_id
                    WHERE s.asset_name = %s
                      AND t.source_dag IS NOT NULL
                      AND t.source_dag != s.source_dag
                """, (asset_name,))
                results = cur.fetchall()
                downstream_dags.extend(row['source_dag'] for row in results)
    except Exception as e:
        logging.error(f"Error finding downstream DAGs for {asset_name}: {e}")
        raise

    try:
        if dagbag is None:
            dagbag = DagBag(dag_folder=conf.get('core', 'dags_folder'))
        for dag_id, dag in dagbag.dags.items():
            if asset_name in getattr(dag, 'consumes_assets', []):
                downstream_dags.append(dag_id)
    except Exception as e:
        logging.error(f"Error loading DAG asset declarations: {e}")
        raise

    return list(dict.fromkeys(downstream_dags))

def is_asset_ready(asset_name: str, run_id: str) -> bool:
    """
    Verifies that the runtime status of the asset event was PRODUCED.
    """
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT runtime_status FROM asset_events ae
                    JOIN assets a ON a.asset_id = ae.asset_id
                    WHERE a.asset_name = %s AND ae.dag_run_id = %s
                    ORDER BY ae.event_id DESC LIMIT 1
                """, (asset_name, run_id))
                result = cur.fetchone()
                if result and result['runtime_status'] == 'produced':
                    return True
        return False
    except Exception as e:
        logging.error(f"Error checking if asset {asset_name} is ready: {e}")
        raise

def record_trigger_event(asset_name: str, target_dag_id: str, source_run_id: str, status: str, target_run_id: str = None, error_message: str = None):
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT asset_id FROM assets WHERE asset_name = %s", (asset_name,))
                result = cur.fetchone()
                if not result:
                    raise ValueError(f"Cannot record trigger event: asset {asset_name} not found")
                asset_id = result['asset_id']
                
                cur.execute("""
                    INSERT INTO trigger_events 
                    (source_asset_id, target_dag_id, source_run_id, trigger_status, target_run_id, error_message)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (source_asset_id, target_dag_id, source_run_id) 
                    DO NOTHING
                """, (asset_id, target_dag_id, source_run_id, status, target_run_id, error_message))
                
                conn.commit()
    except Exception as e:
        logging.error(f"Error recording trigger event: {e}")
        raise

def get_trigger_status(asset_name: str, target_dag_id: str, source_run_id: str):
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT te.trigger_status 
                    FROM trigger_events te
                    JOIN assets a ON a.asset_id = te.source_asset_id
                    WHERE a.asset_name = %s AND te.target_dag_id = %s AND te.source_run_id = %s
                """, (asset_name, target_dag_id, source_run_id))
                result = cur.fetchone()
                if result:
                    return result['trigger_status']
    except Exception as e:
        logging.error(f"Error getting trigger status: {e}")
        raise
    return None

def trigger_downstream_dag(
    dag_id: str,
    source_asset: str,
    run_id: str,
    asset_metadata: dict = None,
    target_run_id: str = None,
):
    """
    Actually executes an Airflow DAG trigger using Airflow's native API.
    """
    try:
        from airflow.api.common.trigger_dag import trigger_dag
        new_run_id = target_run_id or f"dataset_trigger__{source_asset}__{uuid.uuid4().hex[:8]}"
        
        dag_run = trigger_dag(
            dag_id=dag_id,
            run_id=new_run_id,
            conf={
                "source_asset": source_asset,
                "source_run_id": run_id,
                "asset_metadata": asset_metadata or {},
            }
        )
        return dag_run.run_id, None
    except Exception as e:
        if target_run_id:
            from airflow.models import DagRun
            matches = DagRun.find(dag_id=dag_id, run_id=target_run_id)
            if matches:
                expected = {
                    "source_asset": source_asset,
                    "source_run_id": run_id,
                    "asset_metadata": asset_metadata or {},
                }
                if len(matches) == 1 and matches[0].conf == expected:
                    return matches[0].run_id, None
                return None, "VERIFICATION_REQUIRED: existing DagRun metadata does not match trigger intent"
        return None, str(e)


def _source_dag_for_event(cur, asset_name, run_id):
    cur.execute("""
        SELECT e.source_dag FROM asset_events e
        JOIN assets a ON a.asset_id = e.asset_id
        WHERE a.asset_name = %s AND e.dag_run_id = %s
        ORDER BY e.event_id DESC LIMIT 1
    """, (asset_name, run_id))
    row = cur.fetchone()
    if not row or not row["source_dag"]:
        raise RuntimeError("VERIFICATION_REQUIRED: source event has no identifiable DAG")
    return row["source_dag"]


def _lock_activation_group(cur, target_dag, run_id):
    identity = json.dumps([target_dag, run_id], separators=(",", ":"))
    cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 3))", (identity,))


def activation_group_has_existing_work(cur, target_dag, run_id, source_dag):
    cur.execute("""
        SELECT 1 FROM trigger_events
        WHERE target_dag_id = %s AND source_run_id = %s
          AND trigger_status IN ('REQUESTED', 'TRIGGERED', 'FAILED', 'VERIFICATION_REQUIRED')
          AND (source_dag IS NULL OR %s IS NULL OR source_dag = %s)
        UNION ALL
        SELECT 1 FROM repair_events WHERE target_dag_id = %s AND source_run_id = %s
        LIMIT 1
    """, (target_dag, run_id, source_dag, source_dag, target_dag, run_id))
    return bool(cur.fetchone())


def _group_already_activated(cur, asset_name, source_dag, target_dag, run_id):
    cur.execute("""
        SELECT a.asset_name, t.source_dag, t.trigger_status, t.trigger_id,
               t.target_run_id, t.group_trigger_id
        FROM trigger_events t
        JOIN assets a ON a.asset_id = t.source_asset_id
        WHERE t.target_dag_id = %s AND t.source_run_id = %s
          AND t.trigger_status IN ('REQUESTED', 'TRIGGERED', 'FAILED', 'VERIFICATION_REQUIRED')
    """, (target_dag, run_id))
    for row in cur.fetchall():
        if row["source_dag"] is None:
            if row["asset_name"] == asset_name and row["trigger_status"] != "REQUESTED":
                return True
            raise RuntimeError("VERIFICATION_REQUIRED: legacy trigger has no source DAG")
        if row["source_dag"] != source_dag:
            continue
        if row["trigger_status"] == "TRIGGERED":
            return row
        if row["trigger_status"] in ("FAILED", "VERIFICATION_REQUIRED"):
            raise RuntimeError("VERIFICATION_REQUIRED: previous trigger outcome is unknown")
        if row["asset_name"] != asset_name:
            raise RuntimeError("A trigger intent for this activation is awaiting recovery")
    cur.execute("""
        SELECT re.repair_id FROM repair_events re
        WHERE re.target_dag_id = %s AND re.source_run_id = %s
    """, (target_dag, run_id))
    if cur.fetchone():
        raise RuntimeError("VERIFICATION_REQUIRED: a repair exists for this target and source run")
    return False


def _create_or_load_intent(asset_name, source_dag, target_dag, run_id, asset_metadata):
    target_run_id = _activation_run_id(source_dag, target_dag, run_id)
    metadata = asset_metadata or {}
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO trigger_events
                    (source_asset_id, source_dag, target_dag_id, source_run_id,
                     trigger_status, target_run_id, asset_metadata)
                SELECT asset_id, %s, %s, %s, 'REQUESTED', %s, %s::jsonb
                FROM assets WHERE asset_name = %s
                ON CONFLICT (source_asset_id, target_dag_id, source_run_id) DO NOTHING
            """, (source_dag, target_dag, run_id, target_run_id, json.dumps(metadata), asset_name))
            cur.execute("""
                SELECT t.source_dag, t.trigger_status, t.target_run_id, t.asset_metadata
                FROM trigger_events t JOIN assets a ON a.asset_id = t.source_asset_id
                WHERE a.asset_name = %s AND t.target_dag_id = %s AND t.source_run_id = %s
            """, (asset_name, target_dag, run_id))
            row = cur.fetchone()
            if (not row or row["trigger_status"] != "REQUESTED"
                    or row["source_dag"] != source_dag or row["target_run_id"] != target_run_id
                    or row["asset_metadata"] != metadata):
                raise RuntimeError("VERIFICATION_REQUIRED: conflicting trigger intent")
    return target_run_id


def _activation_run_id(source_dag, target_dag, run_id):
    identity = json.dumps([source_dag, run_id, target_dag], separators=(",", ":"))
    return "dataset_trigger__" + hashlib.sha256(identity.encode("utf-8")).hexdigest()


def _check_unrecorded_airflow_runs(cur, asset_name, source_dag, target_dag, run_id):
    from airflow.models import DagRun
    from scheduling.historical_dispositions import approved_for_future_source, lock_dispositions

    lock_dispositions(cur, target_dag)
    expected_id = _activation_run_id(source_dag, target_dag, run_id)
    for existing in DagRun.find(dag_id=target_dag):
        run_conf = existing.conf
        if not isinstance(run_conf, dict) or not isinstance(run_conf.get("source_run_id"), str) or not run_conf["source_run_id"]:
            if approved_for_future_source(cur, existing, source_dag, run_id):
                continue
            raise VerificationRequired(
                f"VERIFICATION_REQUIRED: downstream run {existing.run_id} has no source-run metadata"
            )
        if run_conf["source_run_id"] != run_id:
            continue
        existing_asset = run_conf.get("source_asset")
        if not isinstance(existing_asset, str) or not existing_asset:
            raise VerificationRequired("VERIFICATION_REQUIRED: a downstream run lacks source asset metadata")
        if existing.run_id == expected_id and existing_asset == asset_name:
            continue
        cur.execute("""
            SELECT e.source_dag FROM asset_events e
            JOIN assets a ON a.asset_id = e.asset_id
            WHERE a.asset_name = %s AND e.dag_run_id = %s
            ORDER BY e.event_id DESC LIMIT 1
        """, (existing_asset, run_id))
        event = cur.fetchone()
        if not event or not event["source_dag"] or event["source_dag"] == source_dag:
            raise VerificationRequired("VERIFICATION_REQUIRED: an unrecorded downstream run may match this activation")


def _update_intent(asset_name, target_dag, run_id, status, error=None):
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE trigger_events t SET trigger_status = %s, error_message = %s
                FROM assets a
                WHERE t.source_asset_id = a.asset_id AND a.asset_name = %s
                  AND t.target_dag_id = %s AND t.source_run_id = %s
                  AND t.trigger_status = 'REQUESTED'
            """, (status, error, asset_name, target_dag, run_id))
            if cur.rowcount != 1:
                raise RuntimeError("Trigger intent could not be updated")


def _link_group_member(cur, asset_name, source_dag, target_dag, run_id, group_owner):
    from airflow.models import DagRun

    owner_id = group_owner.get("group_trigger_id") or group_owner["trigger_id"]
    cur.execute("""
        SELECT t.trigger_id, t.target_run_id, t.source_run_id,
               COALESCE(t.source_dag, (
                   SELECT e.source_dag FROM asset_events e
                   WHERE e.asset_id = t.source_asset_id AND e.dag_run_id = t.source_run_id
                   ORDER BY e.event_id DESC LIMIT 1
               )) AS source_dag,
               a.asset_name
        FROM trigger_events t JOIN assets a ON a.asset_id = t.source_asset_id
        WHERE t.trigger_id = %s AND t.trigger_status = 'TRIGGERED'
    """, (owner_id,))
    owner = cur.fetchone()
    if not owner or owner["source_run_id"] != run_id or owner["source_dag"] != source_dag:
        raise VerificationRequired("VERIFICATION_REQUIRED: activation group owner is ambiguous")
    runs = DagRun.find(dag_id=target_dag, run_id=owner["target_run_id"])
    if (len(runs) != 1 or not isinstance(runs[0].conf, dict)
            or runs[0].conf.get("source_asset") != owner["asset_name"]
            or runs[0].conf.get("source_run_id") != run_id):
        raise VerificationRequired("VERIFICATION_REQUIRED: activation group DagRun is unverified")
    cur.execute("""
        SELECT a.asset_id, e.source_dag, e.runtime_status
        FROM assets a JOIN LATERAL (
            SELECT source_dag, runtime_status FROM asset_events
            WHERE asset_id = a.asset_id AND dag_run_id = %s
            ORDER BY event_id DESC LIMIT 1
        ) e ON TRUE WHERE a.asset_name = %s
    """, (run_id, asset_name))
    event = cur.fetchone()
    if not event or event["source_dag"] != source_dag or event["runtime_status"] != "produced":
        raise VerificationRequired("VERIFICATION_REQUIRED: group member source event is unverified")
    cur.execute("""
        SELECT trigger_id, trigger_status, error_message, group_trigger_id
        FROM trigger_events WHERE source_asset_id = %s AND target_dag_id = %s AND source_run_id = %s
        FOR UPDATE
    """, (event["asset_id"], target_dag, run_id))
    member = cur.fetchone()
    if member and member["group_trigger_id"] == owner_id:
        return
    if member and (member["trigger_status"] != "NOT_TRIGGERED"
                   or member["error_message"] not in DEFERRED_VALIDATION_ERRORS):
        raise VerificationRequired("VERIFICATION_REQUIRED: existing group member cannot be safely linked")
    if member:
        member_id = member["trigger_id"]
    else:
        cur.execute("""
            INSERT INTO trigger_events
                (source_asset_id, source_dag, target_dag_id, source_run_id, trigger_status)
            VALUES (%s, %s, %s, %s, 'NOT_TRIGGERED') RETURNING trigger_id
        """, (event["asset_id"], source_dag, target_dag, run_id))
        member_id = cur.fetchone()["trigger_id"]
    cur.execute("""
        INSERT INTO trigger_group_links (member_trigger_id, owner_trigger_id, previous_status, previous_error)
        VALUES (%s, %s, %s, %s)
    """, (member_id, owner_id, member["trigger_status"] if member else None,
          member["error_message"] if member else None))
    cur.execute("""
        UPDATE trigger_events SET source_dag = %s, trigger_status = 'TRIGGERED',
            target_run_id = %s, target_state = %s, state_checked_at = NOW(),
            group_trigger_id = %s, error_message = NULL WHERE trigger_id = %s
    """, (source_dag, owner["target_run_id"], runs[0].state or "unknown", owner_id, member_id))


def reconcile_trigger_groups():
    """Link only previously deferred members with independently verified source events."""
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT a.asset_name, t.target_dag_id, t.source_run_id
                FROM trigger_events t JOIN assets a ON a.asset_id = t.source_asset_id
                WHERE t.trigger_status = 'NOT_TRIGGERED'
                  AND t.error_message = ANY(%s)
                ORDER BY t.trigger_id
            """, (list(DEFERRED_VALIDATION_ERRORS),))
            candidates = cur.fetchall()
    linked = 0
    for candidate in candidates:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                _lock_activation_group(cur, candidate["target_dag_id"], candidate["source_run_id"])
                cur.execute("""
                    SELECT e.source_dag, e.runtime_status FROM asset_events e
                    JOIN assets a ON a.asset_id = e.asset_id
                    WHERE a.asset_name = %s AND e.dag_run_id = %s
                    ORDER BY e.event_id DESC LIMIT 1
                """, (candidate["asset_name"], candidate["source_run_id"]))
                event = cur.fetchone()
                if not event or not event["source_dag"] or event["runtime_status"] != "produced":
                    continue
                cur.execute("""
                    SELECT t.trigger_id, t.group_trigger_id
                    FROM trigger_events t
                    WHERE t.target_dag_id = %s AND t.source_run_id = %s
                      AND t.trigger_status = 'TRIGGERED' AND t.group_trigger_id IS NULL
                      AND COALESCE(t.source_dag, (
                          SELECT e.source_dag FROM asset_events e
                          WHERE e.asset_id = t.source_asset_id AND e.dag_run_id = t.source_run_id
                          ORDER BY e.event_id DESC LIMIT 1
                      )) = %s
                """, (candidate["target_dag_id"], candidate["source_run_id"], event["source_dag"]))
                owners = cur.fetchall()
                if len(owners) > 1:
                    logging.warning("VERIFICATION_REQUIRED: multiple group owners for %s / %s",
                                    candidate["target_dag_id"], candidate["source_run_id"])
                    continue
                if not owners:
                    continue
                from scheduling.validation import validate_activation
                valid, reason = validate_activation(candidate["asset_name"], candidate["target_dag_id"],
                                                    candidate["source_run_id"])
                if not valid:
                    logging.warning("Group member remains deferred: %s / %s / %s: %s",
                                    candidate["asset_name"], candidate["target_dag_id"],
                                    candidate["source_run_id"], reason)
                    continue
                _link_group_member(cur, candidate["asset_name"], event["source_dag"],
                                   candidate["target_dag_id"], candidate["source_run_id"], owners[0])
                linked += 1
    logging.info("Linked %d verified deferred group member(s)", linked)
    return linked


def refresh_trigger_states():
    """Record observed Airflow states without changing trigger creation status."""
    from airflow.models import DagRun

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT t.trigger_id, t.target_dag_id, t.target_run_id, t.source_run_id,
                       t.group_trigger_id, owner.target_run_id AS owner_run_id,
                       owner.target_dag_id AS owner_dag_id, owner.source_run_id AS owner_source_run_id,
                       owner.trigger_status AS owner_status,
                       COALESCE(owner_asset.asset_name, a.asset_name) AS asset_name
                FROM trigger_events t JOIN assets a ON a.asset_id = t.source_asset_id
                LEFT JOIN trigger_events owner ON owner.trigger_id = t.group_trigger_id
                LEFT JOIN assets owner_asset ON owner_asset.asset_id = owner.source_asset_id
                WHERE t.trigger_status = 'TRIGGERED' AND t.target_run_id IS NOT NULL
            """)
            triggers = cur.fetchall()
            for trigger in triggers:
                runs = DagRun.find(dag_id=trigger["target_dag_id"], run_id=trigger["target_run_id"])
                if (trigger.get("group_trigger_id") and
                    (trigger["owner_run_id"] != trigger["target_run_id"]
                     or trigger["owner_dag_id"] != trigger["target_dag_id"]
                     or trigger["owner_source_run_id"] != trigger["source_run_id"]
                     or trigger["owner_status"] != "TRIGGERED")):
                    state = "verification_required"
                elif not runs:
                    state = "not_found"
                elif (len(runs) != 1 or not isinstance(runs[0].conf, dict)
                      or runs[0].conf.get("source_asset") != trigger["asset_name"]
                      or runs[0].conf.get("source_run_id") != trigger["source_run_id"]):
                    state = "verification_required"
                else:
                    state = runs[0].state or "unknown"
                cur.execute("""
                    UPDATE trigger_events SET target_state = %s, state_checked_at = NOW()
                    WHERE trigger_id = %s
                """, (state, trigger["trigger_id"]))
    logging.info("Refreshed Airflow state for %d trigger(s)", len(triggers))
    return len(triggers)


def process_asset_trigger(
    asset_name: str,
    run_id: str,
    runtime_status: str,
    asset_metadata: dict = None
):
    """
    Evaluates dataset trigger logic according to Stage 7 rules.
    """
    target_dags = find_downstream_dags(asset_name)
    if not target_dags:
        return
        
    for target_dag in target_dags:
        _process_locked_target(asset_name, target_dag, run_id, runtime_status, asset_metadata)


def _process_locked_target(asset_name, target_dag, run_id, runtime_status, asset_metadata):
    with locked_asset(asset_name) as cur:
        cur.execute("""
            SELECT re.repair_id FROM repair_events re
            JOIN assets a ON a.asset_id = re.source_asset_id
            WHERE a.asset_name = %s AND re.target_dag_id = %s AND re.source_run_id = %s
        """, (asset_name, target_dag, run_id))
        if cur.fetchone():
            logging.info("Repair already recorded for asset %s, DAG %s, run %s.", asset_name, target_dag, run_id)
            return
        _process_asset_target(asset_name, target_dag, run_id, runtime_status, asset_metadata, cur)


def recover_trigger_intents():
    """Retry durable new-format intents even if no runtime outbox event exists."""
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT a.asset_name, t.target_dag_id, t.source_run_id,
                       t.source_dag, t.asset_metadata
                FROM trigger_events t JOIN assets a ON a.asset_id = t.source_asset_id
                WHERE t.trigger_status = 'REQUESTED'
                ORDER BY t.trigger_id
            """)
            intents = cur.fetchall()
    failures = 0
    for intent in intents:
        try:
            if not intent["source_dag"] or not isinstance(intent["asset_metadata"], dict):
                raise RuntimeError("VERIFICATION_REQUIRED: trigger intent has insufficient metadata")
            _process_locked_target(intent["asset_name"], intent["target_dag_id"],
                                   intent["source_run_id"], "produced", intent["asset_metadata"])
            if get_trigger_status(intent["asset_name"], intent["target_dag_id"],
                                  intent["source_run_id"]) == "REQUESTED":
                raise RuntimeError("Trigger intent remains unresolved")
        except Exception:
            failures += 1
            logging.exception("Could not recover trigger intent for %s / %s / %s",
                              intent["asset_name"], intent["target_dag_id"], intent["source_run_id"])
    if failures:
        raise RuntimeError(f"{failures} trigger intent(s) remain unresolved; see task logs")
    logging.info("Trigger intent recovery completed: %d intent(s)", len(intents))
    return len(intents)


def _process_asset_target(asset_name, target_dag, run_id, runtime_status, asset_metadata, cur):
    existing_status = get_trigger_status(asset_name, target_dag, run_id)
    if existing_status in ["TRIGGERED", "ALREADY_TRIGGERED", "NOT_TRIGGERED", "FAILED", "VERIFICATION_REQUIRED"]:
        logging.info(f"DAG '{target_dag}' ALREADY_TRIGGERED or processed for asset '{asset_name}' (run {run_id}). Skipping.")
        return

    if runtime_status.lower() != 'produced':
        logging.info(f"Asset '{asset_name}' failed to produce (run {run_id}). NOT_TRIGGERED.")
        record_trigger_event(asset_name, target_dag, run_id, "NOT_TRIGGERED", error_message="Upstream asset was not successfully produced.")
        return

    from scheduling.validation import validate_activation
    is_valid, validation_status = validate_activation(asset_name, target_dag, run_id)
    if not is_valid:
        if existing_status == "REQUESTED" or validation_status == "INVALID":
            raise RuntimeError(f"Pending trigger requires verification: {validation_status}")
        logging.info(f"Activation validation failed for '{target_dag}': {validation_status}. NOT_TRIGGERED.")
        record_trigger_event(asset_name, target_dag, run_id, "NOT_TRIGGERED", error_message=f"Validation failed: {validation_status}")
        return

    source_dag = _source_dag_for_event(cur, asset_name, run_id)
    _lock_activation_group(cur, target_dag, run_id)
    group_owner = _group_already_activated(cur, asset_name, source_dag, target_dag, run_id)
    if group_owner:
        _link_group_member(cur, asset_name, source_dag, target_dag, run_id, group_owner)
        return
    try:
        _check_unrecorded_airflow_runs(cur, asset_name, source_dag, target_dag, run_id)
    except VerificationRequired as exc:
        logging.warning("%s", exc)
        if existing_status == "REQUESTED":
            _update_intent(asset_name, target_dag, run_id, "VERIFICATION_REQUIRED", str(exc))
        else:
            record_trigger_event(asset_name, target_dag, run_id, "VERIFICATION_REQUIRED",
                                 error_message=str(exc))
        return
    intended_run_id = _create_or_load_intent(asset_name, source_dag, target_dag, run_id, asset_metadata)
    logging.info(f"Asset '{asset_name}' PRODUCED successfully. Attempting to trigger '{target_dag}'.")
    target_run_id, error = trigger_downstream_dag(
        target_dag, asset_name, run_id, asset_metadata, target_run_id=intended_run_id
    )
    if error:
        logging.error(f"Failed to trigger '{target_dag}': {error}")
        _update_intent(asset_name, target_dag, run_id, "REQUESTED", error)
        raise RuntimeError(f"Trigger request requires recovery for {target_dag}")
    else:
        if target_run_id != intended_run_id:
            raise RuntimeError("Airflow returned an unexpected DagRun ID")
        logging.info(f"Successfully triggered '{target_dag}' with run ID '{target_run_id}'.")
        _update_intent(asset_name, target_dag, run_id, "TRIGGERED")

def main():
    parser = argparse.ArgumentParser(description="Dataset Trigger CLI")
    parser.add_argument('--asset', required=True, help="Asset Name")
    parser.add_argument('--run_id', help="Run ID of the source event")
    parser.add_argument('--status', default='produced', help="Simulate a specific runtime status")
    
    args = parser.parse_args()
    
    run_id = args.run_id or f"manual__{uuid.uuid4().hex[:8]}"
    
    print("\nDATASET TRIGGER")
    print("===============")
    print(f"\nAsset:\n{args.asset}")
    print(f"\nRuntime Status:\n{args.status}")
    
    target_dags = find_downstream_dags(args.asset)
    if not target_dags:
        print(f"\nDependent DAG:\n(None configured)")
        return
        
    process_asset_trigger(args.asset, run_id, args.status)
    for target_dag in target_dags:
        print(f"\nDependent DAG:\n{target_dag}")
        print(f"\nTrigger Status:\n{get_trigger_status(args.asset, target_dag, run_id) or 'NO_NEW_TRIGGER_RECORDED'}")

if __name__ == '__main__':
    main()
