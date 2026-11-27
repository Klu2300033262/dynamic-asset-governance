import os
import csv
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from asset_discovery.runtime_discovery import on_task_success, on_task_failure

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

INPUT_FILE = '/opt/airflow/data/input/winequality_red.csv'
OUTPUT_FILE = '/opt/airflow/data/output/wine_quality_scored.csv'


def generate_data_func():
    os.makedirs(os.path.dirname(INPUT_FILE), exist_ok=True)
    if not os.path.exists(INPUT_FILE):
        logging.error(f"Input file NOT FOUND at {INPUT_FILE}")
        raise FileNotFoundError(f"{INPUT_FILE} is missing")
    logging.info(f"Input file already exists at {INPUT_FILE}")


def process_data_func():
    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)
    if not os.path.exists(INPUT_FILE):
        raise FileNotFoundError(f"Input file not found at {INPUT_FILE}")

    processed_rows = []
    with open(INPUT_FILE, 'r', newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames
        for row in reader:
            # Derive a quality grade and mark the row as processed
            quality = int(row['quality'])
            row['quality_grade'] = 'high' if quality >= 7 else ('medium' if quality >= 5 else 'low')
            row['status'] = 'processed'
            processed_rows.append(row)

    with open(OUTPUT_FILE, 'w', newline='', encoding='utf-8') as f:
        out_fieldnames = (fieldnames or []) + ['quality_grade', 'status']
        writer = csv.DictWriter(f, fieldnames=out_fieldnames)
        writer.writeheader()
        writer.writerows(processed_rows)
    logging.info(f"Processed data written to {OUTPUT_FILE}")


def create_dataset_func():
    if not os.path.exists(OUTPUT_FILE):
        raise FileNotFoundError(f"Output file not found at {OUTPUT_FILE}")

    stat_info = os.stat(OUTPUT_FILE)
    creation_time = datetime.fromtimestamp(stat_info.st_mtime).isoformat()

    with open(OUTPUT_FILE, 'r', newline='', encoding='utf-8') as f:
        reader = csv.reader(f)
        rows = list(reader)
        record_count = len(rows) - 1

    logging.info("==========================================")
    logging.info("DATASET METADATA REGISTERED:")
    logging.info(f"Dataset File Name: {os.path.basename(OUTPUT_FILE)}")
    logging.info(f"Location: {OUTPUT_FILE}")
    logging.info(f"Number of Records: {record_count}")
    logging.info(f"File Size (bytes): {stat_info.st_size}")
    logging.info(f"Creation/Modification Time: {creation_time}")
    logging.info("==========================================")


def validate_output_func():
    if not os.path.exists(OUTPUT_FILE):
        raise ValueError(f"Validation Failed: Output file {OUTPUT_FILE} does not exist.")

    stat_info = os.stat(OUTPUT_FILE)
    if stat_info.st_size == 0:
        raise ValueError(f"Validation Failed: Output file {OUTPUT_FILE} is empty.")

    with open(OUTPUT_FILE, 'r', newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames or []
        for field in ('quality_grade', 'status'):
            if field not in fieldnames:
                raise ValueError(f"Validation Failed: Expected column '{field}' not found in output file.")

        rows = list(reader)
        if len(rows) == 0:
            raise ValueError("Validation Failed: No records found in the output file.")

    logging.info("Validation Succeeded: All checks passed successfully.")


with DAG(
    'wine_quality_pipeline',
    default_args=default_args,
    description='Wine quality dataset pipeline demonstrating discovery, registration, and validation',
    schedule=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['demo', 'wine-quality'],
) as dag:

    generate_data = PythonOperator(
        task_id='generate_data',
        python_callable=generate_data_func,
        on_success_callback=on_task_success,
        on_failure_callback=on_task_failure,
    )
    generate_data.static_assets = [
        {
            "asset_name": "winequality_red.csv",
            "asset_path": "data/input/winequality_red.csv",
            "asset_type": "csv"
        }
    ]

    process_data = PythonOperator(
        task_id='process_data',
        python_callable=process_data_func,
        on_success_callback=on_task_success,
        on_failure_callback=on_task_failure,
    )
    process_data.static_assets = [
        {
            "asset_name": "wine_quality_scored.csv",
            "asset_path": "data/output/wine_quality_scored.csv",
            "asset_type": "csv"
        }
    ]

    create_dataset = PythonOperator(
        task_id='create_dataset',
        python_callable=create_dataset_func,
    )

    validate_output = PythonOperator(
        task_id='validate_output',
        python_callable=validate_output_func,
    )

    generate_data >> process_data >> create_dataset >> validate_output
