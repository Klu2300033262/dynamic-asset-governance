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

INPUT_FILE = '/opt/airflow/data/input/customer_data.csv'
OUTPUT_FILE = '/opt/airflow/data/output/processed_customer_data.csv'

def generate_data_func():
    os.makedirs(os.path.dirname(INPUT_FILE), exist_ok=True)
    if not os.path.exists(INPUT_FILE):
        logging.info(f"Creating input file at {INPUT_FILE}")
        with open(INPUT_FILE, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(['customer_id', 'name', 'age'])
            writer.writerows([
                ['1', 'John', '25'],
                ['2', 'Alice', '30'],
                ['3', 'Bob', '28']
            ])
    else:
        logging.info(f"Input file already exists at {INPUT_FILE}")

def process_data_func():
    sim_file = '/opt/airflow/data/simulate_failure.txt'
    if os.environ.get('SIMULATE_PROCESS_FAILURE') == 'true' or os.path.exists(sim_file):
        raise RuntimeError("Simulated failure in process_data task for testing runtime discovery")
    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)
    if not os.path.exists(INPUT_FILE):
        raise FileNotFoundError(f"Input file not found at {INPUT_FILE}")
    
    processed_rows = []
    with open(INPUT_FILE, 'r', newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            # Simple transformation: Add status column
            row['status'] = 'processed'
            processed_rows.append(row)
            
    with open(OUTPUT_FILE, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=['customer_id', 'name', 'age', 'status'])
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
        record_count = len(rows) - 1 # exclude header
        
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
        fieldnames = reader.fieldnames
        expected_fields = ['customer_id', 'name', 'age', 'status']
        for field in expected_fields:
            if field not in fieldnames:
                raise ValueError(f"Validation Failed: Expected column '{field}' not found in output file.")
        
        rows = list(reader)
        if len(rows) == 0:
            raise ValueError("Validation Failed: No records found in the output file.")
            
    logging.info("Validation Succeeded: All checks passed successfully.")

with DAG(
    'dynamic_asset_demo_pipeline',
    default_args=default_args,
    description='A demo pipeline demonstrating data generation, processing, and validation',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['demo', 'stage1'],
) as dag:

    generate_data = PythonOperator(
        task_id='generate_data',
        python_callable=generate_data_func,
        on_success_callback=on_task_success,
        on_failure_callback=on_task_failure,
    )
    generate_data.static_assets = [
        {
            "asset_name": "customer_data.csv",
            "asset_path": "data/input/customer_data.csv",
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
            "asset_name": "processed_customer_data.csv",
            "asset_path": "data/output/processed_customer_data.csv",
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
