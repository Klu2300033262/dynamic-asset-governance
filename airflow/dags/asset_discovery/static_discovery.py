import os
import json
import argparse
import tempfile
from datetime import datetime
from airflow.configuration import conf
from airflow.models import DagBag
from asset_discovery.runtime_discovery import get_data_dir, locked_runtime_file


def save_static_assets(output_file, dag_id, discovered_assets):
    with locked_runtime_file(output_file):
        dags = {}
        if os.path.exists(output_file):
            with open(output_file, 'r', encoding='utf-8') as source:
                previous = json.load(source)
            if not isinstance(previous, dict):
                raise ValueError("Invalid static discovery history")
            dags = previous.get('dags', {})
            if not isinstance(dags, dict):
                raise ValueError("Invalid static DAG discovery history")
            if previous.get('dag_id') and previous['dag_id'] not in dags:
                dags[previous['dag_id']] = previous.get('assets', [])
        dags[dag_id] = discovered_assets
        legacy_dag = 'dynamic_asset_demo_pipeline' if 'dynamic_asset_demo_pipeline' in dags else dag_id
        output_data = {
            "dag_id": legacy_dag,
            "discovery_type": "static",
            "assets": dags[legacy_dag],
            "dags": dags,
        }
        temp_path = None
        try:
            with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8',
                                             dir=os.path.dirname(output_file), delete=False) as target:
                temp_path = target.name
                json.dump(output_data, target, indent=4)
                target.flush()
                os.fsync(target.fileno())
            os.replace(temp_path, output_file)
        finally:
            if temp_path and os.path.exists(temp_path):
                os.remove(temp_path)

def run_discovery(dag_id='dynamic_asset_demo_pipeline'):
    # Load DAGs using DagBag
    dag_folder = conf.get('core', 'dags_folder')
    dagbag = DagBag(dag_folder=dag_folder, include_examples=False)
    if dagbag.import_errors:
        raise RuntimeError(f"DAG import errors: {', '.join(sorted(dagbag.import_errors))}")
    dag = dagbag.get_dag(dag_id)
    if not dag:
        raise ValueError(f"DAG '{dag_id}' not found in folder '{dag_folder}'")
        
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
    base_data_dir = get_data_dir()
        
    output_dir = os.path.join(base_data_dir, 'discovery')
    os.makedirs(output_dir, exist_ok=True)
    output_file = os.path.join(output_dir, 'static_assets.json')
    
    save_static_assets(output_file, dag_id, discovered_assets)
        
    print(f"Saved structured output to: {output_file}")

    # Register assets in PostgreSQL database
    try:
        from asset_registry.registry import register_asset
        for asset in discovered_assets:
            register_asset(asset, enforce_source_ownership=True)
        print("Successfully registered discovered assets to database.")

        # Register the static lineage dependency for the demo pipeline
        import sys
        sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        from lineage.lineage import register_asset_dependency

        if dag_id == 'dynamic_asset_demo_pipeline':
            dep_id = register_asset_dependency('iris.csv', 'processed_iris.csv')
            if dep_id:
                print("Successfully registered asset dependency: iris.csv -> processed_iris.csv")

    except Exception:
        import logging
        logging.exception("Could not register discovered assets or dependencies")
        raise

    return discovered_assets

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description="Discover declared assets in an Airflow DAG.")
    parser.add_argument("--dag-id", default="dynamic_asset_demo_pipeline")
    run_discovery(parser.parse_args().dag_id)
