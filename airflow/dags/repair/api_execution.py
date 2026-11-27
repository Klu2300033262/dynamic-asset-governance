from fastapi import HTTPException


def execute_missed_repair(asset_name, target_dag_id, source_run_id, credentials):
    raise HTTPException(
        status_code=410,
        detail="Direct repair execution is disabled; use the authenticated Admin POST /repairs/execute API.",
    )
