import os
import json
import argparse
from datetime import datetime

def get_data_dir():
    base_data_dir = '/opt/airflow/data'
    if not os.path.exists(base_data_dir):
        base_data_dir = './data'
    return base_data_dir

def load_static_assets(filepath, dag_id=None):
    if not os.path.exists(filepath):
        raise FileNotFoundError(f"Static assets file not found at {filepath}")
    with open(filepath, 'r', encoding='utf-8') as f:
        data = json.load(f)
        if dag_id and 'dags' in data:
            if dag_id not in data['dags']:
                raise ValueError(f"No static assets recorded for DAG '{dag_id}'")
            return data['dags'][dag_id]
        if dag_id and data.get('dag_id') != dag_id:
            raise ValueError(f"No static assets recorded for DAG '{dag_id}'")
        return data.get('assets', [])

def load_runtime_events(filepath):
    if not os.path.exists(filepath):
        return []
    with open(filepath, 'r', encoding='utf-8') as f:
        content = f.read().strip()
        if not content:
            return []
        data = json.loads(content)
        if isinstance(data, dict):
            return [data]
        return data

def reconcile_assets(static_assets, runtime_events, dag_run_id):
    # Find the runtime record for the specified dag_run_id
    selected_run = None
    for run in runtime_events:
        if run.get('dag_run_id') == dag_run_id:
            selected_run = run
            break

    dag_id = "dynamic_asset_demo_pipeline"
    if selected_run:
        dag_id = selected_run.get('dag_id', dag_id)

    # Map observed runtime assets by (asset_name, source_task)
    observed_map = {}
    if selected_run:
        for asset in selected_run.get('assets', []):
            key = (asset.get('asset_name'), asset.get('source_task'))
            observed_map[key] = asset

    reconciled_assets_list = []
    has_inconsistency = False

    for expected in static_assets:
        asset_name = expected['asset_name']
        source_task = expected['source_task']
        asset_path = expected['asset_path']
        key = (asset_name, source_task)

        observed = observed_map.get(key)
        
        if observed:
            runtime_status = observed.get('runtime_status')
            if runtime_status == 'produced':
                reconciliation_status = 'CONSISTENT'
            elif runtime_status == 'failed':
                reconciliation_status = 'FAILED'
                has_inconsistency = True
            else:
                reconciliation_status = 'INCONSISTENT'
                has_inconsistency = True
        else:
            runtime_status = 'no event'
            reconciliation_status = 'MISSING'
            has_inconsistency = True

        reconciled_assets_list.append({
            "asset_name": asset_name,
            "asset_path": asset_path,
            "source_task": source_task,
            "expected": True,
            "runtime_status": runtime_status,
            "reconciliation_status": reconciliation_status
        })

    overall_status = "INCONSISTENT" if has_inconsistency else "CONSISTENT"

    return {
        "dag_id": dag_id,
        "dag_run_id": dag_run_id,
        "reconciliation_timestamp": datetime.utcnow().isoformat() + "Z",
        "overall_status": overall_status,
        "assets": reconciled_assets_list
    }

def save_reconciliation_result(result, filepath):
    os.makedirs(os.path.dirname(filepath), exist_ok=True)
    with open(filepath, 'w', encoding='utf-8') as f:
        json.dump(result, f, indent=4)

def print_reconciliation_report(result):
    print("ASSET RECONCILIATION")
    print("====================")
    print()
    print("DAG Run:")
    print(result.get('dag_run_id'))
    print()

    for asset in result.get('assets', []):
        print(asset.get('asset_name'))
        print("Expected: YES")
        print(f"Runtime: {asset.get('runtime_status')}")
        print(f"Status: {asset.get('reconciliation_status')}")
        print()

    print(f"Overall Status: {result.get('overall_status')}")

def main():
    parser = argparse.ArgumentParser(description="Reconcile static expectations against runtime events.")
    parser.add_argument('--run-id', required=True, help="The DAG run ID to reconcile.")
    args = parser.parse_args()

    data_dir = get_data_dir()
    static_file = os.path.join(data_dir, 'discovery', 'static_assets.json')
    runtime_file = os.path.join(data_dir, 'discovery', 'runtime_assets.json')
    output_file = os.path.join(data_dir, 'discovery', 'reconciliation_results.json')

    try:
        runtime_events = load_runtime_events(runtime_file)
        selected = next((run for run in runtime_events if run.get('dag_run_id') == args.run_id), None)
        static_assets = load_static_assets(static_file, selected.get('dag_id') if selected else None)
        
        result = reconcile_assets(static_assets, runtime_events, args.run_id)
        save_reconciliation_result(result, output_file)
        print_reconciliation_report(result)
    except Exception as e:
        print(f"Error running reconciliation: {e}")

if __name__ == '__main__':
    main()
