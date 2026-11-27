import os
from urllib.parse import quote

import requests
from fastapi import HTTPException

from repair.activation_repair import check_repair_eligibility
from repair.reconciliation_core import build_reconciliation, get_group_reference


def validate_airflow_credentials(credentials):
    base_url = os.environ.get("AIRFLOW_API_URL", "").rstrip("/")
    if not base_url:
        raise HTTPException(status_code=503, detail="Airflow API is not configured.")
    try:
        response = requests.get(
            f"{base_url}/api/v1/dags", auth=(credentials.username, credentials.password),
            params={"limit": 1}, timeout=15,
        )
    except requests.RequestException:
        raise HTTPException(status_code=503, detail="Airflow API is unavailable.")
    if response.status_code in (401, 403):
        raise HTTPException(status_code=response.status_code, detail="Airflow authorization failed.")
    if response.status_code != 200:
        raise HTTPException(status_code=502, detail="Airflow authorization check failed.")


def find_airflow_runs(asset_name, target_dag_id, source_run_id, credentials):
    base_url = os.environ.get("AIRFLOW_API_URL", "").rstrip("/")
    if not base_url:
        raise HTTPException(status_code=503, detail="Airflow API is not configured.")
    url = f"{base_url}/api/v1/dags/{quote(target_dag_id, safe='')}/dagRuns"
    offset = 0
    all_runs = []
    while True:
        try:
            response = requests.get(
                url, auth=(credentials.username, credentials.password),
                params={"limit": 100, "offset": offset}, timeout=30,
            )
        except requests.RequestException:
            raise HTTPException(status_code=503, detail="Airflow API is unavailable.")
        if response.status_code in (401, 403, 404):
            raise HTTPException(status_code=response.status_code, detail="Airflow DAG runs are not accessible.")
        if response.status_code != 200:
            raise HTTPException(status_code=502, detail="Airflow DAG run lookup failed.")
        try:
            payload = response.json()
            runs = payload["dag_runs"]
            total = payload["total_entries"]
            if not isinstance(runs, list) or not isinstance(total, int) or total < 0:
                raise ValueError("Invalid DAG run collection")
            for run in runs:
                if not isinstance(run, dict) or not isinstance(run.get("dag_run_id"), str):
                    raise ValueError("Invalid DAG run")
                all_runs.append(run)
        except (ValueError, KeyError, TypeError, AttributeError):
            raise HTTPException(status_code=502, detail="Invalid Airflow DAG run response.")
        offset += len(runs)
        if offset >= total:
            return all_runs
        if not runs:
            raise HTTPException(status_code=502, detail="Incomplete Airflow DAG run response.")


def reconcile_activation(asset_name, target_dag_id, source_run_id, credentials):
    runs = find_airflow_runs(asset_name, target_dag_id, source_run_id, credentials)
    eligibility, reason = check_repair_eligibility(asset_name, target_dag_id, source_run_id)
    if eligibility == "ERROR":
        raise HTTPException(status_code=503, detail="Registry reconciliation failed.")
    group_reference = None
    if runs and "trigger event already exists" in reason:
        try:
            group_reference = get_group_reference(asset_name, target_dag_id, source_run_id)
        except Exception as exc:
            raise HTTPException(status_code=503, detail="Registry group lookup failed.") from exc
    result = build_reconciliation(asset_name, target_dag_id, source_run_id, runs, eligibility, reason,
                                  group_reference)
    result["preliminary_state"] = result["state"]
    result["state"] = "VERIFICATION_REQUIRED"
    result["repair_eligible"] = False
    result["verification_request_endpoint"] = "/scheduler/reconciliation-requests"
    result["verification_message"] = (
        "Submit an asynchronous reconciliation request for Airflow-local verification; "
        "the synchronous result is preliminary."
    )
    return result
