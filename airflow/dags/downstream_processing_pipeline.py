from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
import logging

def downstream_task(**kwargs):
    """
    Simulates a task that processes data after being triggered.
    It expects configuration detailing the asset that triggered it.
    """
    dag_run = kwargs['dag_run']
    conf = dag_run.conf or {}
    source_asset = conf.get("source_asset", "unknown_asset")
    source_run_id = conf.get("source_run_id", "unknown_run_id")
    asset_metadata = conf.get("asset_metadata", {})
    
    logging.info(f"Triggered by asset: {source_asset}")
    logging.info(f"From source run ID: {source_run_id}")
    logging.info(f"Asset metadata: {asset_metadata}")
    logging.info("Downstream task executing successfully.")
    
    if source_asset == "unknown_asset":
        logging.warning("Warning: DAG ran without a configured dataset trigger payload.")

with DAG(
    dag_id='downstream_processing_pipeline',
    schedule=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    is_paused_upon_creation=False,
    tags=['stage7', 'downstream']
) as dag:

    dag.consumes_assets = ["iris.csv"]

    process_task = PythonOperator(
        task_id='process_triggered_data',
        python_callable=downstream_task
    )
