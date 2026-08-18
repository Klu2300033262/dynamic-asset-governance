import os
import json
from datetime import datetime
from airflow.models import DagBag

def run_discovery():
    # Load DAGs using DagBag
    dag_folder = os.environ.get('AIRFLOW__CORE__DAGS_FOLDER', '/opt/airflow/dags')
    dagbag = DagBag(dag_folder=dag_folder, include_examples=False)
    
    dag_id = 'dynamic_asset_demo_pipeline'
    dag = dagbag.get_dag(dag_id)
    if not dag:
        print(f"Error: DAG '{dag_id}' not found in folder '{dag_folder}'")
        return []
        
    discovered_assets = []
    timestamp = datetime.utcnow().isoformat() + "Z"
    
    # Process tasks sorted by task_id to ensure deterministic order in outputs/tests
    for task in sorted(dag.tasks, key=lambda t: t.task_id):
        if hasattr(task, 'static_assets'):
            for asset_meta in task.static_assets:
                asset = {
                    "asset_name": asset_meta["asset_name"],
                    "asset_path": asset_meta["asset_path"],
                    "asset_type": asset_meta["asset_type"],
                    "source_dag": dag_id,
                    "source_task": task.task_id,
                    "discovery_type": "static",
                    "discovery_timestamp": timestamp
                }
                discovered_assets.append(asset)
                
    # Print formatted output
    print("STATIC ASSET DISCOVERY")
    print("======================")
    print(f"\nDAG: {dag_id}\n")
    
    for idx, asset in enumerate(discovered_assets, 1):
        print(f"{idx}.")
        print(f"Asset: {asset['asset_name']}")
        print(f"Type: {asset['asset_type'].upper()}")
        print(f"Path: {asset['asset_path']}")
        print(f"Source Task: {asset['source_task']}")
        print(f"Discovery Type: {asset['discovery_type']}")
        print()
        
    print(f"Total Static Assets Discovered: {len(discovered_assets)}")
    
    # Save to JSON
    # Try /opt/airflow/data first, fallback to ./data
    base_data_dir = '/opt/airflow/data'
    if not os.path.exists(base_data_dir):
        base_data_dir = './data'
        
    output_dir = os.path.join(base_data_dir, 'discovery')
    os.makedirs(output_dir, exist_ok=True)
    output_file = os.path.join(output_dir, 'static_assets.json')
    
    output_data = {
        "dag_id": dag_id,
        "discovery_type": "static",
        "assets": discovered_assets
    }
    
    with open(output_file, 'w', encoding='utf-8') as f:
        json.dump(output_data, f, indent=4)
        
    print(f"Saved structured output to: {output_file}")
    return discovered_assets

if __name__ == '__main__':
    run_discovery()
