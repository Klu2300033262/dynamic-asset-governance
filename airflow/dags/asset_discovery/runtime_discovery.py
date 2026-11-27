import os
import json
import logging
import hashlib
import sqlite3
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime

import psycopg2


@contextmanager
def locked_runtime_file(path):
    with open(path + '.lock', 'a+b') as lock:
        if os.name == 'nt':
            import msvcrt
            if os.fstat(lock.fileno()).st_size == 0:
                lock.write(b'0')
                lock.flush()
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            if os.name == 'nt':
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def get_data_dir():
    base_data_dir = '/opt/airflow/data'
    if not os.path.exists(base_data_dir):
        base_data_dir = './data'
    return base_data_dir


@contextmanager
def _outbox_connection(output_dir):
    os.makedirs(output_dir, exist_ok=True)
    conn = sqlite3.connect(os.path.join(output_dir, 'runtime_outbox.sqlite3'), timeout=30)
    try:
        conn.execute("PRAGMA synchronous=FULL")
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS runtime_outbox (
                    event_key TEXT PRIMARY KEY,
                    payload TEXT NOT NULL,
                    completed INTEGER NOT NULL DEFAULT 0,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT
                )
            """)
            columns = {row[1] for row in conn.execute("PRAGMA table_info(runtime_outbox)")}
            if "enqueued_at" not in columns:
                conn.execute("ALTER TABLE runtime_outbox ADD COLUMN enqueued_at REAL")
            yield conn
    finally:
        conn.close()


def _deliver_outbox_event(output_dir, event_key):
    output_file = os.path.join(output_dir, 'runtime_assets.json')
    with locked_runtime_file(os.path.join(output_dir, 'runtime_outbox')):
        with _outbox_connection(output_dir) as conn:
            row = conn.execute(
                "SELECT rowid, payload, completed FROM runtime_outbox WHERE event_key = ?", (event_key,)
            ).fetchone()
            earlier = conn.execute(
                "SELECT payload FROM runtime_outbox WHERE completed = 0 AND rowid < ? ORDER BY rowid",
                (row[0],),
            ).fetchall() if row else []
        if not row:
            raise RuntimeError("Runtime outbox event is missing")
        if row[2]:
            return
        payload = json.loads(row[1])
        try:
            identity = (payload['dag_id'], payload['dag_run_id'], payload['task_id'],
                        payload['event']['asset_name'])
            for previous, in earlier:
                previous = json.loads(previous)
                previous_identity = (previous['dag_id'], previous['dag_run_id'], previous['task_id'],
                                     previous['event']['asset_name'])
                if previous_identity == identity:
                    raise RuntimeError("An earlier event for this asset and task is still pending")
            with locked_runtime_file(output_file):
                _write_runtime_asset(
                    output_file, payload['dag_id'], payload['dag_run_id'], payload['task_id'],
                    payload['asset_meta'], payload['status'], payload['execution_timestamp']
                )
            from asset_registry.registry import register_runtime_event
            payload['event']['source_dag'] = payload['dag_id']
            for attempt_index in range(3):
                try:
                    register_runtime_event(payload['event'])
                    break
                except psycopg2.OperationalError:
                    if attempt_index == 2:
                        raise
                    time.sleep(2 ** attempt_index)
            from scheduling.dataset_trigger import process_asset_trigger
            process_asset_trigger(
                payload['event']['asset_name'], payload['dag_run_id'],
                payload['status'], payload['asset_meta']
            )
        except Exception as exc:
            with _outbox_connection(output_dir) as conn:
                conn.execute(
                    "UPDATE runtime_outbox SET attempts = attempts + 1, last_error = ? WHERE event_key = ?",
                    (type(exc).__name__, event_key),
                )
            logging.exception("Runtime outbox delivery failed for event %s; it remains pending", event_key)
            raise
        with _outbox_connection(output_dir) as conn:
            conn.execute(
                "UPDATE runtime_outbox SET completed = 1, attempts = attempts + 1, last_error = NULL WHERE event_key = ?",
                (event_key,),
            )


def replay_runtime_events():
    output_dir = os.path.join(get_data_dir(), 'discovery')
    with _outbox_connection(output_dir) as conn:
        keys = [row[0] for row in conn.execute(
            "SELECT event_key FROM runtime_outbox WHERE completed = 0 ORDER BY rowid"
        )]
    failures = 0
    for event_key in keys:
        try:
            _deliver_outbox_event(output_dir, event_key)
        except Exception:
            failures += 1
    if failures:
        raise RuntimeError(f"{failures} runtime outbox event(s) remain pending; see task logs")
    logging.info("Runtime outbox replay completed: %d event(s)", len(keys))
    return len(keys)


def record_runtime_asset(dag_id, dag_run_id, task_id, asset_meta, status, execution_timestamp, attempt=1):
    data_dir = get_data_dir()
    output_dir = os.path.join(data_dir, 'discovery')
    os.makedirs(output_dir, exist_ok=True)
    asset_name = asset_meta['asset_name']
    identity = json.dumps([dag_id, dag_run_id, task_id, asset_name, status, attempt], separators=(',', ':'))
    event = {
        "asset_name": asset_name,
        "dag_run_id": dag_run_id,
        "task_id": task_id,
        "event_type": "runtime",
        "runtime_status": status,
        "event_time": execution_timestamp,
        "event_key": hashlib.sha256(identity.encode('utf-8')).hexdigest(),
    }
    payload = {
        "dag_id": dag_id, "dag_run_id": dag_run_id, "task_id": task_id,
        "asset_meta": asset_meta, "status": status, "execution_timestamp": execution_timestamp,
        "event": event,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(',', ':'))
    with _outbox_connection(output_dir) as conn:
        conn.execute(
            "INSERT INTO runtime_outbox (event_key, payload, enqueued_at) VALUES (?, ?, ?) "
            "ON CONFLICT(event_key) DO NOTHING",
            (event['event_key'], encoded, time.time()),
        )
        stored = conn.execute(
            "SELECT payload FROM runtime_outbox WHERE event_key = ?", (event['event_key'],)
        ).fetchone()[0]
        if stored != encoded:
            raise ValueError("Conflicting runtime event payload for the same event key")
    _deliver_outbox_event(output_dir, event['event_key'])


def _write_runtime_asset(output_file, dag_id, dag_run_id, task_id, asset_meta, status, execution_timestamp):
    runs = []
    if os.path.exists(output_file):
        with open(output_file, 'r', encoding='utf-8') as f:
            content = f.read().strip()
            if content:
                runs = json.loads(content)
                if isinstance(runs, dict):
                    runs = [runs]
                elif not isinstance(runs, list):
                    raise ValueError("Invalid runtime asset history")
            
    run_record = None
    for run in runs:
        if run.get('dag_run_id') == dag_run_id and run.get('dag_id') == dag_id:
            run_record = run
            break
            
    if not run_record:
        run_record = {
            "dag_id": dag_id,
            "discovery_type": "runtime",
            "dag_run_id": dag_run_id,
            "assets": []
        }
        runs.append(run_record)
        
    asset_name = asset_meta['asset_name']
    existing_asset = None
    for asset in run_record['assets']:
        if asset.get('asset_name') == asset_name and asset.get('source_task') == task_id:
            existing_asset = asset
            break
            
    asset_record = {
        "asset_name": asset_name,
        "asset_path": asset_meta['asset_path'],
        "asset_type": asset_meta['asset_type'],
        "source_dag": dag_id,
        "source_task": task_id,
        "dag_run_id": dag_run_id,
        "execution_timestamp": execution_timestamp,
        "runtime_status": status,
        "discovery_type": "runtime"
    }
    
    if existing_asset:
        existing_asset.update(asset_record)
    else:
        run_record['assets'].append(asset_record)
        
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=os.path.dirname(output_file),
                                         delete=False) as f:
            temp_path = f.name
            json.dump(runs, f, indent=4)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp_path, output_file)
    finally:
        if temp_path and os.path.exists(temp_path):
            os.remove(temp_path)
        
    logging.info(f"Recorded runtime asset '{asset_name}' with status '{status}' for run {dag_run_id}")

def _record_task_assets(context, status):
    ti = context['task_instance']
    task = ti.task
    dag_id = ti.dag_id
    dag_run_id = ti.run_id
    task_id = ti.task_id
    execution_timestamp = context['logical_date'].isoformat()
    
    failures = 0
    for asset_meta in getattr(task, 'static_assets', []):
        try:
            record_runtime_asset(dag_id, dag_run_id, task_id, asset_meta, status, execution_timestamp, ti.try_number)
        except Exception:
            failures += 1
            logging.exception("Could not record runtime asset %s", asset_meta.get('asset_name'))
    if failures:
        raise RuntimeError(f"Failed to record {failures} runtime asset(s); see callback logs")


def on_task_success(context):
    _record_task_assets(context, "produced")


def on_task_failure(context):
    _record_task_assets(context, "failed")

def print_comparison_report():
    data_dir = get_data_dir()
    static_file = os.path.join(data_dir, 'discovery', 'static_assets.json')
    runtime_file = os.path.join(data_dir, 'discovery', 'runtime_assets.json')
    
    static_assets = []
    if os.path.exists(static_file):
        with open(static_file, 'r', encoding='utf-8') as f:
            data = json.load(f)
            static_assets = [a['asset_name'] for a in data.get('assets', [])]
            
    print("STATIC EXPECTED ASSETS")
    print("----------------------")
    for asset in static_assets:
        print(asset)
    print()
    
    print("RUNTIME OBSERVED ASSETS")
    print("-----------------------")
    if os.path.exists(runtime_file):
        with open(runtime_file, 'r', encoding='utf-8') as f:
            runs = json.load(f)
            if isinstance(runs, dict):
                runs = [runs]
            for run in runs:
                print(f"Run ID: {run.get('dag_run_id')}")
                for asset in run.get('assets', []):
                    status_symbol = "✅" if asset.get('runtime_status') == 'produced' else "❌"
                    print(f"  {status_symbol} {asset.get('asset_name')} ({asset.get('runtime_status')})")
    else:
        print("(No runtime executions logged yet)")
