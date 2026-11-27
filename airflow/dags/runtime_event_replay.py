import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from asset_discovery.runtime_discovery import replay_runtime_events
from scheduling.dataset_trigger import recover_trigger_intents, reconcile_trigger_groups, refresh_trigger_states
from repair.managed_repair import process_repairs


interval_minutes = int(os.environ.get("ASSET_RUNTIME_REPLAY_INTERVAL_MINUTES", "1"))
if interval_minutes < 1:
    raise ValueError("ASSET_RUNTIME_REPLAY_INTERVAL_MINUTES must be a positive integer")

with DAG(
    dag_id="runtime_event_replay",
    schedule=timedelta(minutes=interval_minutes),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["asset-discovery"],
) as dag:
    PythonOperator(
        task_id="replay_pending_runtime_events",
        python_callable=replay_runtime_events,
        retries=0,
    )
    PythonOperator(
        task_id="refresh_trigger_states",
        python_callable=refresh_trigger_states,
        retries=0,
    )
    PythonOperator(
        task_id="recover_trigger_intents",
        python_callable=recover_trigger_intents,
        retries=0,
    )
    PythonOperator(
        task_id="reconcile_trigger_groups",
        python_callable=reconcile_trigger_groups,
        retries=0,
    )
    PythonOperator(
        task_id="process_authorized_repairs",
        python_callable=process_repairs,
        retries=1,
    )
