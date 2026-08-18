# Dynamic Asset Registration and Dataset-Triggered Pipeline Governance Platform

A two-semester capstone project.

---

## STAGE 1 — BASIC AIRFLOW PIPELINE
*Completed successfully.* Sets up a minimal Dockerized Apache Airflow environment (SQLite standalone) running a 4-task sequential data-processing pipeline.

---

## STAGE 2 — STATIC ASSET DISCOVERY

### 1. What Static Asset Discovery Means
Static asset discovery analyzes the Airflow DAG definition *before* runtime execution. It identifies expected or declared input/output data assets that are hardcoded or configured in the workflow definition. 

### 2. How It Works
We attach explicit custom metadata (`static_assets`) to task instances in the DAG file ([dynamic_asset_demo_pipeline.py](file:///c:/dynamic-asset-governance/airflow/dags/dynamic_asset_demo_pipeline.py)). The static discovery module uses Airflow's `DagBag` to parse and load the DAG without executing any task runs, inspecting each task for this custom metadata.

### 3. Discovered Assets
The discovery module extracts two static assets from `dynamic_asset_demo_pipeline`:
1. **customer_data.csv** (produced by `generate_data` task)
2. **processed_customer_data.csv** (produced by `process_data` task)

### 4. How to Run Discovery
Run the static discovery module inside the running Airflow container:
```powershell
docker exec dynamic-asset-governance-airflow-1 python /opt/airflow/dags/asset_discovery/static_discovery.py
```

To run the automated tests verifying the static discovery mechanism:
```powershell
docker exec dynamic-asset-governance-airflow-1 python /opt/airflow/dags/asset_discovery/test_static_discovery.py
```

### 5. Output JSON Storage
The structured asset definitions are saved to:
* **Host Path**: `data/discovery/static_assets.json`
* **Container Path**: `/opt/airflow/data/discovery/static_assets.json`

### 6. Difference from Runtime Discovery
* **Static Discovery**: Parses only the source code and configuration to determine the *intent* of what files *should* exist or be created. It does not look at the actual filesystem or verify that files exist. Even if no files exist, discovery succeeds.
* **Runtime Discovery** *(Stage 3)*: Tracks and logs what actually occurred during a specific DAG run, creating a historical record of executions.

---

## STAGE 3 — RUNTIME ASSET DISCOVERY

### 1. What Runtime Asset Discovery Means
Runtime asset discovery observes and records the assets that are actually produced or processed during the execution of a DAG run.

### 2. How It Differs from Static Asset Discovery
* **Static**: What assets *should* be produced based on DAG/code configuration (e.g., `"processed_customer_data.csv"` is expected).
* **Runtime**: What assets *were actually* produced during execution run X (e.g., `"processed_customer_data.csv"` was actually produced by `process_data` during DAG run X).

### 3. How Runtime Assets are Captured
We use Airflow-native `on_success_callback` and `on_failure_callback` hooks attached to the operators. When tasks complete, these callbacks invoke a logger that collects contextual execution information (DAG ID, Run ID, Task ID, execution date, and status) and writes them to a JSON file.

### 4. What Information is Stored
Each record includes:
- `asset_name` and `asset_path`
- `source_dag` and `source_task`
- `dag_run_id` (important for distinguishing different runs of the same DAG)
- `execution_timestamp`
- `runtime_status` (e.g., `produced` or `failed`)
- `discovery_type = "runtime"`

### 5. What Happens When a Task Fails
If a task fails (such as `process_data` failing), the corresponding asset is logged with a `runtime_status` of `"failed"`. It is NOT falsely marked as `"produced"`.

### 6. Where runtime_assets.json is Stored
* **Host Path**: `data/discovery/runtime_assets.json`
* **Container Path**: `/opt/airflow/data/discovery/runtime_assets.json`

### 7. Why DAG Run ID is Important
It uniquely identifies a specific execution of a DAG. Keeping run IDs separate is essential for retaining a history of multiple runs, which later stages will use to detect missed activations and perform reconciliation.

### 8. How to Run Runtime Tests & Reports
To run the automated tests:
```powershell
docker exec dynamic-asset-governance-airflow-1 python /opt/airflow/dags/asset_discovery/test_runtime_discovery.py
```

To print the comparison report showing static expected assets vs runtime observed assets:
```powershell
docker exec -e PYTHONPATH=/opt/airflow/dags dynamic-asset-governance-airflow-1 python -c "from asset_discovery.runtime_discovery import print_comparison_report; print_comparison_report()"
```
