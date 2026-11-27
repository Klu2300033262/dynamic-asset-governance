import argparse
import logging
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from asset_registry.database import get_db_connection
from airflow.configuration import conf
from airflow.models import DagBag
from scheduling.dataset_trigger import find_downstream_dags

logging.basicConfig(level=logging.INFO)

def find_failed_activations():
    """Find triggers that failed despite the asset being successfully produced."""
    failed = []
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT te.trigger_id, a.asset_name, te.target_dag_id, te.source_run_id, te.trigger_status, ae.runtime_status
                    FROM trigger_events te
                    JOIN assets a ON a.asset_id = te.source_asset_id
                    JOIN asset_events ae ON a.asset_id = ae.asset_id AND te.source_run_id = ae.dag_run_id
                    WHERE te.trigger_status = 'FAILED' AND ae.runtime_status = 'produced'
                """)
                for row in cur.fetchall():
                    failed.append({
                        "trigger_id": row['trigger_id'],
                        "asset_name": row['asset_name'],
                        "target_dag_id": row['target_dag_id'],
                        "source_run_id": row['source_run_id'],
                        "issue": "FAILED",
                        "status": "REPAIR_REQUIRED"
                    })
    except Exception as e:
        logging.error(f"Error finding failed activations: {e}")
        raise
    return failed

def find_missed_activations():
    """Find assets produced but missing a successful trigger event."""
    missed = []
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                # Get all produced assets
                cur.execute("""
                    SELECT a.asset_id, a.asset_name, ae.dag_run_id, ae.runtime_status
                    FROM asset_events ae
                    JOIN assets a ON a.asset_id = ae.asset_id
                    WHERE ae.runtime_status = 'produced'
                    AND ae.event_id = (
                        SELECT latest.event_id FROM asset_events latest
                        WHERE latest.asset_id = ae.asset_id AND latest.dag_run_id = ae.dag_run_id
                        ORDER BY latest.event_time DESC, latest.event_id DESC LIMIT 1
                    )
                """)
                produced_events = cur.fetchall()

                targets_by_asset = {}
                dagbag = DagBag(dag_folder=conf.get('core', 'dags_folder')) if produced_events else None
                for event in produced_events:
                    asset_id = event['asset_id']
                    asset_name = event['asset_name']
                    source_run_id = event['dag_run_id']
                    
                    if asset_name not in targets_by_asset:
                        targets_by_asset[asset_name] = find_downstream_dags(asset_name, dagbag=dagbag)
                    target_dags = targets_by_asset[asset_name]
                    for target_dag in target_dags:
                        cur.execute("""
                            SELECT trigger_status FROM trigger_events 
                            WHERE source_asset_id = %s AND target_dag_id = %s AND source_run_id = %s
                        """, (asset_id, target_dag, source_run_id))
                        trigger = cur.fetchone()
                        
                        if not trigger or trigger['trigger_status'] not in ('TRIGGERED', 'ALREADY_TRIGGERED'):
                            # It's a missed activation if there's no trigger or it's not a success status
                            # But wait, if it's FAILED, it's covered by find_failed_activations, so let's only 
                            # consider cases where there is NO trigger record at all.
                            if not trigger:
                                cur.execute("""
                                    SELECT repair_id FROM repair_events
                                    WHERE source_asset_id = %s AND target_dag_id = %s AND source_run_id = %s
                                """, (asset_id, target_dag, source_run_id))
                                if cur.fetchone():
                                    continue
                                missed.append({
                                    "trigger_id": None,
                                    "asset_name": asset_name,
                                    "target_dag_id": target_dag,
                                    "source_run_id": source_run_id,
                                    "issue": "MISSED",
                                    "status": "REPAIR_REQUIRED"
                                })
    except Exception as e:
        logging.error(f"Error finding missed activations: {e}")
        raise
    return missed

def get_repair_candidates():
    """Return only missed activations eligible for repair."""
    return find_missed_activations()

def check_repair_eligibility(asset_name, target_dag_id, source_run_id):
    """
    Check if a repair is eligible:
    1. Asset exists & is PRODUCED
    2. Target DAG is configured
    3. No successful repair already exists
    """
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                # 1. Check if asset exists and was produced
                cur.execute("""
                    SELECT a.asset_id, ae.runtime_status 
                    FROM asset_events ae
                    JOIN assets a ON a.asset_id = ae.asset_id
                    WHERE a.asset_name = %s AND ae.dag_run_id = %s
                    ORDER BY ae.event_time DESC, ae.event_id DESC LIMIT 1
                """, (asset_name, source_run_id))
                asset_event = cur.fetchone()
                
                if not asset_event:
                    return "NOT_ELIGIBLE", "Asset event not found."
                
                if asset_event['runtime_status'].lower() != 'produced':
                    return "NOT_ELIGIBLE", "Upstream asset was not successfully produced."
                    
                asset_id = asset_event['asset_id']
                
                # 2. Check dependency/DAG
                target_dags = find_downstream_dags(asset_name)
                if target_dag_id not in target_dags:
                    return "NOT_ELIGIBLE", "Target DAG is not configured as a downstream dependency."
                
                # 3. Check if already repaired successfully
                cur.execute("""
                    SELECT repair_status FROM repair_events
                    WHERE source_asset_id = %s AND target_dag_id = %s AND source_run_id = %s
                """, (asset_id, target_dag_id, source_run_id))
                repair_record = cur.fetchone()
                
                if repair_record:
                    if repair_record['repair_status'] == 'REPAIRED':
                        return "ALREADY_REPAIRED", "This activation has already been successfully repaired."
                    # If it failed to repair, we might allow another attempt, but the requirements
                    # state "A source asset + target DAG + source run should not be repaired multiple times"
                    # and we enforce this with a UNIQUE constraint, so we block it if it exists at all.
                    return "ALREADY_REPAIRED", "A repair attempt has already been made for this activation."
                    
                # 4. Check trigger status
                cur.execute("""
                    SELECT trigger_id, trigger_status FROM trigger_events
                    WHERE source_asset_id = %s AND target_dag_id = %s AND source_run_id = %s
                """, (asset_id, target_dag_id, source_run_id))
                trigger = cur.fetchone()
                
                if trigger:
                    return "NOT_ELIGIBLE", "A trigger event already exists; only missed activations can be repaired."
                    
                return "REPAIR_REQUIRED", ""
    except Exception as e:
        logging.error(f"Error checking eligibility: {e}")
        return "ERROR", str(e)

def record_repair_event(trigger_id, asset_name, target_dag_id, source_run_id, repair_status, original_trigger_status, target_run_id, error_message):
    raise RuntimeError("Direct repair history writes are disabled; use the authenticated repair API.")

def repair_activation(asset_name, target_dag_id, source_run_id, trigger_id=None, original_issue="MISSED"):
    raise RuntimeError("Direct repair execution is disabled; use the authenticated Admin POST /repairs/execute API.")

def describe_repair(record):
    result = dict(record)
    result["execution_verified"] = bool(
        result.get("requested_by") and result.get("repair_status") == "REPAIRED"
        and result.get("target_state") == "success" and result.get("state_checked_at")
    )
    result["legacy_submission_only"] = (
        not result.get("requested_by") and result.get("repair_status") == "REPAIRED"
    )
    return result

def get_repair_history():
    history = []
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT re.repair_id, re.trigger_id, a.asset_name, re.target_dag_id, re.source_run_id,
                           re.repair_status, re.original_trigger_status, re.repair_attempt,
                           re.target_run_id, re.error_message, re.repaired_at, re.requested_by,
                           re.source_dag, re.target_state, re.state_checked_at
                    FROM repair_events re
                    JOIN assets a ON a.asset_id = re.source_asset_id
                    ORDER BY re.repaired_at DESC
                """)
                for row in cur.fetchall():
                    history.append(describe_repair(row))
    except Exception as e:
        logging.error(f"Error fetching repair history: {e}")
        raise
    return history

def print_repair_report():
    from repair.reconciliation_core import build_reconciliation, local_dag_runs

    candidates = get_repair_candidates()
    print("\nACTIVATION REPAIR CANDIDATES")
    print("============================")
    if not candidates:
        print("\nNo candidates found.")
    for idx, c in enumerate(candidates):
        state = build_reconciliation(
            c["asset_name"], c["target_dag_id"], c["source_run_id"],
            local_dag_runs(c["target_dag_id"]), "REPAIR_REQUIRED", "",
        )
        print(f"\nAsset:\n{c['asset_name']}")
        print(f"\nTarget DAG:\n{c['target_dag_id']}")
        print(f"\nSource Run:\n{c['source_run_id']}")
        print(f"\nIssue:\n{c['issue']}")
        print(f"\nStatus:\n{state['state']}")
        if idx < len(candidates) - 1:
            print("-" * 20)

def main():
    parser = argparse.ArgumentParser(description="Activation Repair CLI")
    parser.add_argument('--list', action='store_true', help="List repair candidates")
    parser.add_argument('--repair', metavar='REPAIR_ID', help="Execute repair for a candidate (by providing asset_name:target_dag_id:source_run_id or similar)")
    parser.add_argument('--asset', help="Asset Name for repair")
    parser.add_argument('--target_dag', help="Target DAG ID for repair")
    parser.add_argument('--source_run', help="Source Run ID for repair")
    parser.add_argument('--issue', default="MISSED", help="Original issue (FAILED or MISSED)")
    
    args = parser.parse_args()
    
    if args.list:
        print_repair_report()
    elif args.repair or (args.asset and args.target_dag and args.source_run):
        # We can either use a composite string or individual arguments. The prompt example just says --repair <repair_id>
        # but in our system candidates don't have a repair_id until they are repaired.
        # Let's assume the user passes individual args for a candidate if they want to repair it,
        # or we could parse a composite string.
        asset = args.asset
        target_dag = args.target_dag
        source_run = args.source_run
        
        if args.repair and ':' in args.repair:
            parts = args.repair.split(':')
            if len(parts) == 3:
                asset, target_dag, source_run = parts
                
        if not (asset and target_dag and source_run):
            print("Please provide --asset, --target_dag, and --source_run to repair.")
            return
            
        repair_activation(asset, target_dag, source_run, original_issue=args.issue)
    else:
        parser.print_help()

if __name__ == '__main__':
    main()
