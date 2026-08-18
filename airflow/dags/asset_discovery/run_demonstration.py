import os
import json
import copy
from asset_discovery.reconciliation import (
    load_static_assets, 
    load_runtime_events, 
    reconcile_assets, 
    print_reconciliation_report,
    get_data_dir
)

def run_demo():
    data_dir = get_data_dir()
    static_file = os.path.join(data_dir, 'discovery', 'static_assets.json')
    runtime_file = os.path.join(data_dir, 'discovery', 'runtime_assets.json')

    static_assets = load_static_assets(static_file)
    runtime_events = load_runtime_events(runtime_file)

    # ----------------------------------------------------
    # CASE A - CONSISTENT
    # ----------------------------------------------------
    print("\n==================================================")
    print("DEMONSTRATION CASE A: CONSISTENT RUN")
    print("==================================================")
    run_id_a = "manual__2026-08-18T02:47:00+00:00"
    result_a = reconcile_assets(static_assets, runtime_events, run_id_a)
    print_reconciliation_report(result_a)

    # ----------------------------------------------------
    # CASE B - FAILED
    # ----------------------------------------------------
    print("\n==================================================")
    print("DEMONSTRATION CASE B: FAILED RUN")
    print("==================================================")
    run_id_b = "manual__2026-08-18T02:48:47+00:00"
    result_b = reconcile_assets(static_assets, runtime_events, run_id_b)
    print_reconciliation_report(result_b)

    # ----------------------------------------------------
    # CASE C - MISSING
    # ----------------------------------------------------
    print("\n==================================================")
    print("DEMONSTRATION CASE C: MISSING ASSET")
    print("==================================================")
    # We take the consistent run, but filter out 'processed_customer_data.csv' to mock a missing case
    run_id_c = "manual__2026-08-18T02:47:00+00:00"
    mock_events = copy.deepcopy(runtime_events)
    
    # Filter the asset out for the selected run
    for run in mock_events:
        if run.get('dag_run_id') == run_id_c:
            run['assets'] = [a for a in run['assets'] if a['asset_name'] != 'processed_customer_data.csv']
            break

    result_c = reconcile_assets(static_assets, mock_events, run_id_c)
    print_reconciliation_report(result_c)

if __name__ == '__main__':
    run_demo()
