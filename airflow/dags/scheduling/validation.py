import logging
import os
import sys

# Add airflow parent directory to path so imports work correctly
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from asset_registry.database import get_db_connection
from airflow.configuration import conf
from airflow.models import DagBag

logging.basicConfig(level=logging.INFO)

def validate_activation(upstream_asset_name: str, target_dag_id: str, source_run_id: str = None):
    """
    Validates if an upstream asset can trigger a downstream DAG.
    Checks:
    1. Upstream asset exists.
    2. Upstream asset has PRODUCED status.
    3. Target DAG exists in Airflow.
    
    Returns: (is_valid: bool, validation_status: str)
    """
    # 1. Check if asset exists and its status
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT status FROM assets WHERE asset_name = %s", (upstream_asset_name,))
                result = cur.fetchone()
                
                if not result:
                    return False, "MISSING_UPSTREAM"
                    
                status = result['status']
                if source_run_id is None and status != 'PRODUCED':
                    return False, "UPSTREAM_NOT_READY"
    except Exception as e:
        logging.error(f"Database error during validation: {e}")
        return False, "INVALID"

    # 2. Check if target DAG exists
    try:
        dags_folder = conf.get('core', 'dags_folder')
        dagbag = DagBag(dag_folder=dags_folder)
        if target_dag_id not in dagbag.dags:
            return False, "TARGET_DAG_NOT_FOUND"
    except Exception as e:
        logging.error(f"Airflow error checking DAG existence: {e}")
        return False, "INVALID"

    if source_run_id is None:
        return True, "VALID"

    dag = dagbag.dags[target_dag_id]
    declared = getattr(dag, "consumes_assets", [])
    if not isinstance(declared, (list, tuple, set)) or any(not isinstance(item, str) or not item for item in declared):
        logging.error("Invalid asset declarations for DAG %s", target_dag_id)
        return False, "INVALID_DEPENDENCY_DECLARATION"
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT DISTINCT source.asset_name
                    FROM dependencies d
                    JOIN assets source ON source.asset_id = d.source_asset_id
                    JOIN assets target ON target.asset_id = d.target_asset_id
                    WHERE target.source_dag = %s AND source.source_dag IS DISTINCT FROM %s
                """, (target_dag_id, target_dag_id))
                required = sorted(set(declared) | {upstream_asset_name} |
                                  {row["asset_name"] for row in cur.fetchall()})
                cur.execute("""
                    SELECT asset_name, source_dag FROM assets WHERE asset_name = ANY(%s)
                """, (required,))
                assets = {row["asset_name"]: row for row in cur.fetchall()}
                if any(name not in assets for name in required):
                    return False, "MISSING_UPSTREAM"
                cur.execute("""
                    SELECT a.asset_name, e.source_dag, e.runtime_status, e.event_id
                    FROM asset_events e JOIN assets a ON a.asset_id = e.asset_id
                    WHERE e.dag_run_id = %s AND a.asset_name = ANY(%s)
                    ORDER BY e.event_id DESC
                """, (source_run_id, required))
                latest = {}
                for event in cur.fetchall():
                    latest.setdefault(event["asset_name"], event)
                if upstream_asset_name not in latest:
                    return False, "MISSING_RUN_EVENT"
                source_dag = latest[upstream_asset_name]["source_dag"]
                if not source_dag or assets[upstream_asset_name]["source_dag"] != source_dag:
                    return False, "VERIFICATION_REQUIRED"
                for name in required:
                    if assets[name]["source_dag"] != source_dag:
                        return False, "VERIFICATION_REQUIRED"
                    event = latest.get(name)
                    if not event:
                        return False, "MISSING_RUN_EVENT"
                    if event["source_dag"] != source_dag:
                        return False, "VERIFICATION_REQUIRED"
                    if event["runtime_status"] != "produced":
                        return False, "UPSTREAM_NOT_READY"
    except Exception:
        logging.exception("Database error during per-run activation validation")
        return False, "INVALID"
    return True, "VALID"
