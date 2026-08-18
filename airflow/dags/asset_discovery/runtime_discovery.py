import os
import json
import logging
from datetime import datetime

def get_data_dir():
    base_data_dir = '/opt/airflow/data'
    if not os.path.exists(base_data_dir):
        base_data_dir = './data'
    return base_data_dir

def record_runtime_asset(dag_id, dag_run_id, task_id, asset_meta, status, execution_timestamp):
    data_dir = get_data_dir()
    output_dir = os.path.join(data_dir, 'discovery')
    os.makedirs(output_dir, exist_ok=True)
    output_file = os.path.join(output_dir, 'runtime_assets.json')
    
    runs = []
    if os.path.exists(output_file):
        try:
            with open(output_file, 'r', encoding='utf-8') as f:
                content = f.read().strip()
                if content:
                    runs = json.loads(content)
                    if not isinstance(runs, list):
                        runs = [runs]
        except Exception as e:
            logging.error(f"Error loading runtime assets file: {e}")
            runs = []
            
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
        
    with open(output_file, 'w', encoding='utf-8') as f:
        json.dump(runs, f, indent=4)
        
    logging.info(f"Recorded runtime asset '{asset_name}' with status '{status}' for run {dag_run_id}")

def on_task_success(context):
    ti = context['task_instance']
    task = ti.task
    dag_id = ti.dag_id
    dag_run_id = ti.run_id
    task_id = ti.task_id
    execution_timestamp = context['logical_date'].isoformat()
    
    if hasattr(task, 'static_assets'):
        for asset_meta in task.static_assets:
            record_runtime_asset(dag_id, dag_run_id, task_id, asset_meta, "produced", execution_timestamp)

def on_task_failure(context):
    ti = context['task_instance']
    task = ti.task
    dag_id = ti.dag_id
    dag_run_id = ti.run_id
    task_id = ti.task_id
    execution_timestamp = context['logical_date'].isoformat()
    
    if hasattr(task, 'static_assets'):
        for asset_meta in task.static_assets:
            record_runtime_asset(dag_id, dag_run_id, task_id, asset_meta, "failed", execution_timestamp)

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
