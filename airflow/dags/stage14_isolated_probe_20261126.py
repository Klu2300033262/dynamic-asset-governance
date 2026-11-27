from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


def produce_isolated_event(**context):
    from asset_registry.registry import register_runtime_event
    path = "/opt/airflow/data/output/stage14_monitor_probe_20261126.csv"
    with open(path, "w", encoding="utf-8") as output:
        output.write("probe\n1\n")
    # Deliberately omit the activation callback to create an isolated missed activation.
    register_runtime_event({
        "asset_name": "stage14_monitor_probe_20261126.csv",
        "source_dag": context["dag"].dag_id,
        "dag_run_id": context["dag_run"].run_id,
        "task_id": context["task"].task_id,
        "runtime_status": "produced",
    })


with DAG("stage14_monitor_probe_source_20261126", start_date=datetime(2024, 1, 1),
         schedule=None, catchup=False, is_paused_upon_creation=True) as source:
    PythonOperator(task_id="produce", python_callable=produce_isolated_event)

with DAG("stage14_monitor_probe_target_20261126", start_date=datetime(2024, 1, 1),
         schedule=None, catchup=False, is_paused_upon_creation=True) as target:
    target.consumes_assets = ["stage14_monitor_probe_20261126.csv"]
    EmptyOperator(task_id="consume")
