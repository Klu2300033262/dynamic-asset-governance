import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from asset_registry.monitoring import run_monitoring


interval = int(os.environ.get("ASSET_MONITOR_INTERVAL_MINUTES", "5"))
if interval < 1:
    raise ValueError("ASSET_MONITOR_INTERVAL_MINUTES must be a positive integer")

with DAG(
    dag_id="operational_monitoring",
    schedule=timedelta(minutes=interval),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["monitoring"],
) as dag:
    PythonOperator(task_id="collect_observations", python_callable=run_monitoring, retries=1)
