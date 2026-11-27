import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from repair.periodic_reconciliation import reconcile_periodically


interval_minutes = int(os.environ.get("ASSET_RECONCILIATION_INTERVAL_MINUTES", "15"))
if interval_minutes < 0:
    raise ValueError("ASSET_RECONCILIATION_INTERVAL_MINUTES must be zero or a positive integer")

with DAG(
    dag_id="scheduler_state_reconciliation",
    schedule=timedelta(minutes=interval_minutes) if interval_minutes else None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["reconciliation"],
) as dag:
    PythonOperator(
        task_id="reconcile_scheduler_state",
        python_callable=reconcile_periodically,
        retries=0,
    )
