import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from repair.reconciliation_requests import process_requests


interval_minutes = int(os.environ.get("ASSET_RECONCILIATION_REQUEST_INTERVAL_MINUTES", "1"))
if interval_minutes < 1:
    raise ValueError("ASSET_RECONCILIATION_REQUEST_INTERVAL_MINUTES must be positive")

with DAG(
    dag_id="scheduler_reconciliation_requests",
    schedule=timedelta(minutes=interval_minutes),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["reconciliation"],
) as dag:
    PythonOperator(task_id="process_requests", python_callable=process_requests, retries=1)
