from typing import Literal
import logging
import os
import json
from urllib.parse import quote

import requests
from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, constr
from asset_registry.registry import get_all_assets, get_asset, get_asset_events, register_asset

repair_auth = HTTPBasic()
optional_repair_auth = HTTPBasic(auto_error=False)


def require_registry_auth(credentials: HTTPBasicCredentials = Depends(repair_auth)):
    from repair.scheduler_reconciliation import validate_airflow_credentials
    validate_airflow_credentials(credentials)
    return credentials


def _require_roles(credentials, allowed, message):
    base_url = os.environ.get("AIRFLOW_API_URL", "").rstrip("/")
    if not base_url:
        raise HTTPException(status_code=503, detail="Airflow API is not configured.")
    try:
        result = requests.get(
            f"{base_url}/api/v1/users/{quote(credentials.username, safe='')}",
            auth=(credentials.username, credentials.password), timeout=15,
        )
    except requests.RequestException:
        raise HTTPException(status_code=503, detail="Airflow authorization is unavailable.")
    if result.status_code in (401, 403):
        if result.status_code == 403 and "Operator" in allowed and _is_registry_operator(credentials.username):
            return credentials
        raise HTTPException(status_code=403, detail=message)
    if result.status_code != 200:
        raise HTTPException(status_code=502, detail="Airflow authorization lookup failed.")
    try:
        roles = result.json()["roles"]
        if not isinstance(roles, list):
            raise ValueError("Invalid roles")
        permitted = any(isinstance(role, dict) and role.get("name") in allowed for role in roles)
    except (ValueError, KeyError, TypeError):
        raise HTTPException(status_code=502, detail="Invalid Airflow authorization response.")
    if not permitted and "Operator" in allowed:
        permitted = _is_registry_operator(credentials.username)
    if not permitted:
        raise HTTPException(status_code=403, detail=message)
    return credentials


def _is_registry_operator(username):
    from asset_registry.database import get_db_connection
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT enabled FROM registry_operator_memberships WHERE username = %s",
                            (username,))
                row = cur.fetchone()
                return bool(row and row["enabled"])
        finally:
            conn.close()
    except Exception as exc:
        logging.exception("Operator authorization unavailable")
        raise HTTPException(status_code=503, detail="Operator authorization unavailable.") from exc


def require_registry_admin(credentials: HTTPBasicCredentials = Depends(require_registry_auth)):
    return _require_roles(credentials, {"Admin"}, "Registry administrator access required.")


def require_registry_operator(credentials: HTTPBasicCredentials = Depends(require_registry_auth)):
    return _require_roles(credentials, {"Admin", "Operator"}, "Registry operator access required.")


app = FastAPI(
    title="Asset Registry API",
    description="FastAPI service for querying assets, events, and dependencies.",
    version="1.0.0",
    dependencies=[Depends(require_registry_auth)],
)


def _airflow_json(path, credentials, params=None):
    base_url = os.environ.get("AIRFLOW_API_URL", "").rstrip("/")
    if not base_url:
        raise HTTPException(status_code=503, detail="Airflow API is not configured.")
    try:
        response = requests.get(
            f"{base_url}{path}",
            auth=(credentials.username, credentials.password),
            params=params,
            timeout=30,
        )
    except requests.RequestException as exc:
        raise HTTPException(status_code=503, detail="Airflow API is unavailable.") from exc
    if response.status_code in (401, 403, 404):
        raise HTTPException(status_code=response.status_code, detail="Airflow resource is not accessible.")
    if response.status_code != 200:
        raise HTTPException(status_code=502, detail="Airflow API request failed.")
    try:
        payload = response.json()
    except ValueError as exc:
        raise HTTPException(status_code=502, detail="Airflow returned invalid JSON.") from exc
    if not isinstance(payload, dict):
        raise HTTPException(status_code=502, detail="Airflow returned an invalid response.")
    return payload


@app.get("/auth/session")
def get_auth_session(credentials: HTTPBasicCredentials = Depends(require_registry_auth)):
    try:
        _require_roles(credentials, {"Admin"}, "Registry administrator access required.")
        role = "Admin"
    except HTTPException as exc:
        if exc.status_code != 403:
            raise
        try:
            _require_roles(credentials, {"Admin", "Operator"}, "Registry operator access required.")
            role = "Operator"
        except HTTPException as operator_exc:
            if operator_exc.status_code != 403:
                raise
            role = "Viewer"
    return {
        "username": credentials.username,
        "role": role,
        "capabilities": {
            "read": True,
            "operate": role in ("Admin", "Operator"),
            "admin": role == "Admin",
        },
    }


@app.get("/airflow/dags")
def list_airflow_dags(
    limit: int = Query(100, ge=1, le=100),
    offset: int = Query(0, ge=0),
    credentials: HTTPBasicCredentials = Depends(require_registry_auth),
):
    payload = _airflow_json("/api/v1/dags", credentials, {"limit": limit, "offset": offset})
    dags = payload.get("dags")
    total_entries = payload.get("total_entries")
    if (not isinstance(dags, list) or not isinstance(total_entries, int)
            or any(not isinstance(dag, dict) for dag in dags)):
        raise HTTPException(status_code=502, detail="Airflow returned an invalid DAG list.")
    fields = ("dag_id", "description", "is_paused", "is_active", "owners", "tags",
              "next_dagrun", "next_dagrun_create_after", "timetable_description")
    return {
        "dags": [{field: dag.get(field) for field in fields} for dag in dags],
        "total_entries": total_entries,
        "limit": limit,
        "offset": offset,
    }


@app.get("/airflow/dags/{dag_id}/runs")
def list_airflow_dag_runs(
    dag_id: str,
    limit: int = Query(100, ge=1, le=100),
    offset: int = Query(0, ge=0),
    credentials: HTTPBasicCredentials = Depends(require_registry_auth),
):
    payload = _airflow_json(
        f"/api/v1/dags/{quote(dag_id, safe='')}/dagRuns",
        credentials,
        {"limit": limit, "offset": offset, "order_by": "-start_date"},
    )
    runs = payload.get("dag_runs")
    total_entries = payload.get("total_entries")
    if (not isinstance(runs, list) or not isinstance(total_entries, int)
            or any(not isinstance(run, dict) for run in runs)):
        raise HTTPException(status_code=502, detail="Airflow returned an invalid DAG run list.")
    fields = ("dag_id", "dag_run_id", "state", "start_date", "end_date", "logical_date",
              "execution_date", "run_type", "data_interval_start", "data_interval_end")
    return {
        "dag_runs": [{field: run.get(field) for field in fields} for run in runs],
        "total_entries": total_entries,
        "limit": limit,
        "offset": offset,
    }


@app.get("/events")
def recent_asset_events(limit: int = Query(100, ge=1, le=500)):
    from asset_registry.database import get_db_connection
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT ae.event_id, a.asset_name, ae.source_dag, ae.dag_run_id,
                           ae.task_id, ae.event_type, ae.runtime_status, ae.event_time
                    FROM asset_events ae
                    JOIN assets a ON a.asset_id = ae.asset_id
                    ORDER BY ae.event_time DESC, ae.event_id DESC LIMIT %s
                """, (limit,))
                return [dict(row) for row in cur.fetchall()]
        finally:
            conn.close()
    except Exception:
        logging.exception("Recent asset events unavailable")
        raise HTTPException(status_code=503, detail="Recent asset events unavailable.")


@app.get("/lineage")
def get_registry_lineage():
    try:
        from lineage.lineage import get_lineage_graph
        return get_lineage_graph()
    except Exception:
        logging.exception("Registry lineage graph unavailable")
        raise HTTPException(status_code=503, detail="Registry lineage graph unavailable.")


@app.get("/discovery/static")
def get_static_discovery_snapshot():
    directory = os.environ.get("ASSET_DISCOVERY_DIR", os.path.join("data", "discovery"))
    path = os.path.join(directory, "static_assets.json")
    try:
        with open(path, "r", encoding="utf-8") as source:
            payload = json.load(source)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail="Static discovery snapshot is unavailable.") from exc
    except (OSError, json.JSONDecodeError) as exc:
        logging.exception("Static discovery snapshot could not be read")
        raise HTTPException(status_code=503, detail="Static discovery snapshot is unavailable.") from exc
    if (not isinstance(payload, dict) or not isinstance(payload.get("assets"), list)
            or not isinstance(payload.get("dags", {}), dict)):
        raise HTTPException(status_code=502, detail="Static discovery snapshot is malformed.")
    return payload


@app.get("/registry/reconciliations/recent")
def recent_registry_reconciliations(limit: int = Query(100, ge=1, le=500)):
    from asset_registry.database import get_db_connection
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT reconciliation_id, dag_id, dag_run_id, fingerprint, result, created_at
                    FROM registry_reconciliations
                    ORDER BY reconciliation_id DESC LIMIT %s
                """, (limit,))
                return [dict(row) for row in cur.fetchall()]
        finally:
            conn.close()
    except Exception:
        logging.exception("Recent registry reconciliations unavailable")
        raise HTTPException(status_code=503, detail="Recent registry reconciliations unavailable.")


@app.get("/scheduler/reconciliation-findings/recent")
def recent_scheduler_reconciliation_findings(limit: int = Query(100, ge=1, le=500)):
    from asset_registry.database import get_db_connection
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT finding_id, asset_name, target_dag_id, source_run_id,
                           fingerprint, result, observed_at
                    FROM scheduler_reconciliation_findings
                    ORDER BY finding_id DESC LIMIT %s
                """, (limit,))
                return [dict(row) for row in cur.fetchall()]
        finally:
            conn.close()
    except Exception:
        logging.exception("Recent scheduler reconciliation findings unavailable")
        raise HTTPException(status_code=503, detail="Recent scheduler reconciliation findings unavailable.")


@app.get("/assets")
def list_assets():
    try:
        assets = get_all_assets()
        return [dict(a) for a in assets]
    except Exception:
        logging.exception("Registry API request failed")
        raise HTTPException(status_code=500, detail="Internal Server Error")


class AssetRegistrationRequest(BaseModel):
    asset_name: constr(strip_whitespace=True, min_length=1, max_length=255)
    asset_path: constr(strip_whitespace=True, min_length=1, max_length=512)
    asset_type: constr(strip_whitespace=True, min_length=1, max_length=50)
    source_dag: constr(strip_whitespace=True, min_length=1, max_length=255)
    source_task: constr(strip_whitespace=True, min_length=1, max_length=255)
    discovery_type: Literal["static", "runtime"]


class RegistryReconciliationRequest(BaseModel):
    dag_id: constr(strip_whitespace=True, min_length=1, max_length=255)
    dag_run_id: constr(strip_whitespace=True, min_length=1, max_length=255)


class VersionGapAssessmentRequest(BaseModel):
    assessment: Literal["REVIEW_REQUIRED", "RECOVERABLE", "PERMANENTLY_UNAVAILABLE"]
    evidence: constr(strip_whitespace=True, min_length=1, max_length=4000)


class HistoricalRunDispositionRequest(BaseModel):
    target_dag_id: constr(strip_whitespace=True, min_length=1, max_length=255)
    target_run_id: constr(strip_whitespace=True, min_length=1, max_length=255)
    source_dag_id: constr(strip_whitespace=True, min_length=1, max_length=255)
    decision: Literal["APPROVE_FUTURE", "REVOKE"]
    evidence: constr(strip_whitespace=True, min_length=1, max_length=4000)


class OperatorMembershipRequest(BaseModel):
    enabled: bool
    reason: constr(strip_whitespace=True, min_length=1, max_length=4000)


class ReviewCreateRequest(BaseModel):
    review_type: Literal["HISTORICAL_RUN", "REGISTRATION_CONFLICT", "DEPENDENCY_FAILURE",
                         "AMBIGUOUS_ACTIVATION", "REPAIR_APPROVAL", "RECONCILIATION", "ALERT"]
    source_id: int
    severity: Literal["INFO", "WARNING", "CRITICAL"] = "WARNING"
    reason: constr(strip_whitespace=True, min_length=1, max_length=4000)


class ReviewAssignmentRequest(BaseModel):
    assigned_to: constr(strip_whitespace=True, min_length=1, max_length=255)
    reason: constr(strip_whitespace=True, min_length=1, max_length=4000)


class ReviewDecisionRequest(BaseModel):
    decision: Literal["APPROVED", "REJECTED", "RESOLVED"]
    reason: constr(strip_whitespace=True, min_length=1, max_length=4000)


@app.put("/governance/operators/{username}")
def set_operator_membership(username: str, req: OperatorMembershipRequest,
                            admin: HTTPBasicCredentials = Depends(require_registry_admin)):
    from asset_registry.database import get_db_connection
    if not username.strip() or len(username) > 255 or username != username.strip():
        raise HTTPException(status_code=422, detail="Invalid username.")
    if req.enabled:
        base_url = os.environ.get("AIRFLOW_API_URL", "").rstrip("/")
        try:
            result = requests.get(f"{base_url}/api/v1/users/{quote(username, safe='')}",
                                  auth=(admin.username, admin.password), timeout=15)
        except requests.RequestException as exc:
            raise HTTPException(status_code=503, detail="Airflow authorization is unavailable.") from exc
        if result.status_code == 404:
            raise HTTPException(status_code=404, detail="Airflow user not found.")
        if result.status_code != 200:
            raise HTTPException(status_code=502, detail="Airflow user lookup failed.")
        try:
            user = result.json()
            if user["username"] != username or not user["active"]:
                raise ValueError("User is inactive or mismatched")
        except (ValueError, KeyError, TypeError) as exc:
            raise HTTPException(status_code=409, detail="Airflow user is not active.") from exc
    try:
        conn = get_db_connection()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 16))", (username,))
                    cur.execute("SELECT enabled FROM registry_operator_memberships WHERE username = %s",
                                (username,))
                    row = cur.fetchone()
                    if not row or row["enabled"] != req.enabled:
                        cur.execute("""
                            INSERT INTO registry_operator_memberships (username, enabled, updated_by)
                            VALUES (%s, %s, %s) ON CONFLICT (username) DO UPDATE SET
                                enabled = EXCLUDED.enabled, updated_by = EXCLUDED.updated_by,
                                updated_at = clock_timestamp()
                        """, (username, req.enabled, admin.username))
                        cur.execute("""
                            INSERT INTO registry_operator_membership_history
                                (username, enabled, actor, reason) VALUES (%s, %s, %s, %s)
                        """, (username, req.enabled, admin.username, req.reason))
                    return {"username": username, "enabled": req.enabled}
        finally:
            conn.close()
    except Exception as exc:
        logging.exception("Operator membership update failed")
        raise HTTPException(status_code=503, detail="Operator membership update failed.") from exc


def _review_call(function, *args, **kwargs):
    try:
        return function(*args, **kwargs)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        logging.exception("Review operation failed")
        raise HTTPException(status_code=503, detail="Review operation unavailable.") from exc


@app.post("/governance/reviews", status_code=201)
def create_operator_review(req: ReviewCreateRequest,
                           operator: HTTPBasicCredentials = Depends(require_registry_operator)):
    from asset_registry.operator_reviews import create_review
    if req.source_id < 1:
        raise HTTPException(status_code=422, detail="Source ID must be positive.")
    return _review_call(create_review, req.review_type, req.source_id, req.severity,
                        operator.username, req.reason)


@app.get("/governance/reviews")
def list_operator_reviews(asset_name: str = None, dag_id: str = None,
                          severity: Literal["INFO", "WARNING", "CRITICAL"] = None,
                          status: Literal["OPEN", "IN_REVIEW", "APPROVED", "REJECTED", "RESOLVED"] = None,
                          limit: int = Query(100, ge=1, le=500)):
    from asset_registry.operator_reviews import get_reviews
    return _review_call(get_reviews, asset_name=asset_name, dag_id=dag_id, severity=severity,
                        status=status, limit=limit)


@app.get("/governance/reviews/{review_id}")
def get_operator_review(review_id: int):
    from asset_registry.operator_reviews import get_reviews
    rows = _review_call(get_reviews, review_id=review_id)
    if not rows:
        raise HTTPException(status_code=404, detail="Review not found.")
    return rows[0]


@app.get("/governance/reviews/{review_id}/history")
def get_operator_review_history(review_id: int):
    from asset_registry.operator_reviews import review_history
    return _review_call(review_history, review_id)


@app.post("/governance/reviews/{review_id}/assign")
def assign_operator_review(review_id: int, req: ReviewAssignmentRequest,
                           operator: HTTPBasicCredentials = Depends(require_registry_operator)):
    from asset_registry.operator_reviews import assign_review
    if req.assigned_to != operator.username:
        _require_roles(operator, {"Admin"}, "Only an administrator can assign another user.")
    return _review_call(assign_review, review_id, req.assigned_to, operator.username, req.reason)


@app.post("/governance/reviews/{review_id}/decisions")
def decide_operator_review(review_id: int, req: ReviewDecisionRequest,
                           admin: HTTPBasicCredentials = Depends(require_registry_admin)):
    from asset_registry.operator_reviews import decide_review
    return _review_call(decide_review, review_id, req.decision, admin.username, req.reason)


@app.get("/monitoring/observations")
def monitoring_observations(limit: int = Query(100, ge=1, le=500)):
    from asset_registry.database import get_db_connection
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT observation_id, cycle_id, component, condition_key, severity,
                           is_active, details, observed_at
                    FROM monitoring_observations ORDER BY observation_id DESC LIMIT %s
                """, (limit,))
                return [dict(row) for row in cur.fetchall()]
        finally:
            conn.close()
    except Exception:
        logging.exception("Monitoring observations unavailable")
        raise HTTPException(status_code=503, detail="Monitoring observations unavailable.")


@app.get("/monitoring/health")
def monitoring_health():
    from asset_registry.database import get_db_connection
    try:
        threshold = int(os.environ.get("ASSET_MONITOR_MAX_AGE_MINUTES", "15"))
        if threshold < 1:
            raise ValueError("ASSET_MONITOR_MAX_AGE_MINUTES must be positive")
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT cycle_id, max(observed_at) AS observed_at
                    FROM monitoring_observations GROUP BY cycle_id
                    ORDER BY max(observation_id) DESC LIMIT 1
                """)
                cycle = cur.fetchone()
                if not cycle:
                    return {"status": "UNKNOWN", "reason": "No monitoring cycle recorded.", "components": []}
                cur.execute("""
                    SELECT component, condition_key, severity, is_active, details, observed_at,
                           observed_at < clock_timestamp() - (%s * interval '1 minute') AS stale
                    FROM monitoring_observations WHERE cycle_id = %s ORDER BY observation_id
                """, (threshold, cycle["cycle_id"]))
                checks = [dict(row) for row in cur.fetchall()]
                status = ("UNKNOWN" if any(row["stale"] for row in checks) else
                          "CRITICAL" if any(row["severity"] == "CRITICAL" and row["is_active"] for row in checks)
                          else "WARNING" if any(row["is_active"] for row in checks) else "HEALTHY")
                return {"status": status, "cycle_id": cycle["cycle_id"],
                        "observed_at": cycle["observed_at"], "components": checks}
        finally:
            conn.close()
    except Exception:
        logging.exception("Monitoring health unavailable")
        raise HTTPException(status_code=503, detail="Monitoring health unavailable.")


@app.get("/monitoring/alerts")
def monitoring_alerts(active_only: bool = True, limit: int = Query(100, ge=1, le=500)):
    from asset_registry.database import get_db_connection
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT alert_id, condition_key, component, severity, status, details, opened_at,
                           last_seen_at, resolved_at, acknowledged_by, acknowledged_at
                    FROM monitoring_alerts WHERE (%s = FALSE OR status IN ('OPEN', 'ACKNOWLEDGED'))
                    ORDER BY alert_id DESC LIMIT %s
                """, (active_only, limit))
                return [dict(row) for row in cur.fetchall()]
        finally:
            conn.close()
    except Exception:
        logging.exception("Monitoring alerts unavailable")
        raise HTTPException(status_code=503, detail="Monitoring alerts unavailable.")


@app.get("/monitoring/alerts/{alert_id}/history")
def monitoring_alert_history(alert_id: int):
    from asset_registry.database import get_db_connection
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT alert_id FROM monitoring_alerts WHERE alert_id = %s", (alert_id,))
                if not cur.fetchone():
                    raise HTTPException(status_code=404, detail="Alert not found.")
                cur.execute("""
                    SELECT history_id, alert_id, status, actor, recorded_at
                    FROM monitoring_alert_history WHERE alert_id = %s ORDER BY history_id
                """, (alert_id,))
                return [dict(row) for row in cur.fetchall()]
        finally:
            conn.close()
    except HTTPException:
        raise
    except Exception:
        logging.exception("Monitoring alert history unavailable")
        raise HTTPException(status_code=503, detail="Monitoring alert history unavailable.")


@app.post("/monitoring/alerts/{alert_id}/acknowledge")
def acknowledge_monitoring_alert(
    alert_id: int, credentials: HTTPBasicCredentials = Depends(require_registry_operator),
):
    from asset_registry.database import get_db_connection
    try:
        conn = get_db_connection()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT status FROM monitoring_alerts WHERE alert_id = %s FOR UPDATE", (alert_id,))
                    row = cur.fetchone()
                    if not row:
                        raise HTTPException(status_code=404, detail="Alert not found.")
                    if row["status"] == "RESOLVED":
                        raise HTTPException(status_code=409, detail="Resolved alert cannot be acknowledged.")
                    if row["status"] == "OPEN":
                        cur.execute("""
                            UPDATE monitoring_alerts SET status = 'ACKNOWLEDGED', acknowledged_by = %s,
                                acknowledged_at = clock_timestamp() WHERE alert_id = %s
                        """, (credentials.username, alert_id))
                        cur.execute("""
                            INSERT INTO monitoring_alert_history (alert_id, status, actor)
                            VALUES (%s, 'ACKNOWLEDGED', %s)
                        """, (alert_id, credentials.username))
                    return {"alert_id": alert_id, "status": "ACKNOWLEDGED"}
        finally:
            conn.close()
    except HTTPException:
        raise
    except Exception:
        logging.exception("Monitoring alert acknowledgement failed")
        raise HTTPException(status_code=503, detail="Monitoring alert acknowledgement failed.")


def fetch_historical_airflow_run(credentials, target_dag, target_run):
    from scheduling.historical_dispositions import run_snapshot
    base_url = os.environ.get("AIRFLOW_API_URL", "").rstrip("/")
    if not base_url:
        raise HTTPException(status_code=503, detail="Airflow API is not configured.")
    url = (f"{base_url}/api/v1/dags/{quote(target_dag, safe='')}"
           f"/dagRuns/{quote(target_run, safe='')}")
    try:
        response = requests.get(url, auth=(credentials.username, credentials.password), timeout=30)
    except requests.RequestException as exc:
        raise HTTPException(status_code=503, detail="Airflow API is unavailable.") from exc
    if response.status_code in (401, 403, 404):
        raise HTTPException(status_code=response.status_code, detail="Airflow run is not accessible.")
    if response.status_code != 200:
        raise HTTPException(status_code=502, detail="Airflow run lookup failed.")
    try:
        snapshot = run_snapshot(response.json())
        if snapshot["dag_id"] != target_dag or snapshot["dag_run_id"] != target_run:
            raise ValueError("Airflow returned a different run")
        return snapshot
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise HTTPException(status_code=502, detail="Invalid Airflow run response.") from exc


@app.get("/scheduling/historical-runs")
def inspect_historical_run(
    target_dag_id: str = Query(..., min_length=1, max_length=255),
    target_run_id: str = Query(..., min_length=1, max_length=255),
    source_dag_id: str = Query(..., min_length=1, max_length=255),
    admin: HTTPBasicCredentials = Depends(require_registry_admin),
):
    from scheduling.historical_dispositions import list_dispositions
    snapshot = fetch_historical_airflow_run(admin, target_dag_id, target_run_id)
    try:
        history = list_dispositions(target_dag_id, target_run_id, source_dag_id)
    except Exception:
        logging.exception("Historical run disposition history lookup failed")
        raise HTTPException(status_code=503, detail="Disposition history is unavailable.")
    return {"run": snapshot, "source_dag_id": source_dag_id, "history": history}


@app.post("/scheduling/historical-runs/dispositions", status_code=201)
def create_historical_run_disposition(
    req: HistoricalRunDispositionRequest,
    admin: HTTPBasicCredentials = Depends(require_registry_admin),
):
    from scheduling.historical_dispositions import record_disposition
    snapshot = fetch_historical_airflow_run(admin, req.target_dag_id, req.target_run_id)
    try:
        return record_disposition(
            req.target_dag_id, req.target_run_id, req.source_dag_id, req.decision,
            req.evidence, admin.username, snapshot,
        )
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception:
        logging.exception("Historical run disposition failed")
        raise HTTPException(status_code=503, detail="Disposition could not be recorded.")


@app.get("/assets/{asset_name}/version-integrity")
def get_version_integrity_for_asset(asset_name: str):
    from asset_registry.version_integrity import get_version_integrity
    try:
        result = get_version_integrity(asset_name)
        if result is None:
            raise HTTPException(status_code=404, detail="Asset not found.")
        return result
    except HTTPException:
        raise
    except Exception:
        logging.exception("Version integrity lookup failed")
        raise HTTPException(status_code=500, detail="Version integrity lookup failed.")


@app.get("/assets/{asset_name}/version-gaps/{version}/assessments")
def list_version_gap_assessments(asset_name: str, version: int):
    from asset_registry.version_integrity import get_gap_assessments
    if version < 1:
        raise HTTPException(status_code=422, detail="Version must be positive.")
    try:
        if not get_asset(asset_name):
            raise HTTPException(status_code=404, detail="Asset not found.")
        return get_gap_assessments(asset_name, version)
    except HTTPException:
        raise
    except Exception:
        logging.exception("Version gap assessment lookup failed")
        raise HTTPException(status_code=500, detail="Version gap assessment lookup failed.")


@app.post("/assets/{asset_name}/version-gaps/{version}/assessments", status_code=201)
def create_version_gap_assessment(
    asset_name: str, version: int, req: VersionGapAssessmentRequest,
    admin: HTTPBasicCredentials = Depends(require_registry_admin),
):
    from asset_registry.version_integrity import assess_version_gap
    try:
        return assess_version_gap(asset_name, version, req.assessment, req.evidence, admin.username)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception:
        logging.exception("Version gap assessment failed")
        raise HTTPException(status_code=500, detail="Version gap assessment failed.")


@app.post("/registry/reconciliations")
def run_registry_reconciliation(
    req: RegistryReconciliationRequest,
    _admin: HTTPBasicCredentials = Depends(require_registry_admin),
):
    from asset_registry.reconciliation import DiscoveryNotFound, reconcile_registry
    try:
        return reconcile_registry(req.dag_id, req.dag_run_id)
    except DiscoveryNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Exception:
        logging.exception("Registry reconciliation failed")
        raise HTTPException(status_code=500, detail="Registry reconciliation failed.")


@app.get("/registry/reconciliations")
def list_registry_reconciliations(
    dag_id: str = Query(..., min_length=1, max_length=255),
    dag_run_id: str = Query(..., min_length=1, max_length=255),
    limit: int = Query(50, ge=1, le=100),
):
    from asset_registry.reconciliation import get_reconciliation_history
    try:
        return get_reconciliation_history(dag_id, dag_run_id, limit)
    except Exception:
        logging.exception("Registry reconciliation history lookup failed")
        raise HTTPException(status_code=500, detail="Registry reconciliation history lookup failed.")


@app.post("/assets", status_code=201)
def create_asset(req: AssetRegistrationRequest, _admin: HTTPBasicCredentials = Depends(require_registry_admin)):
    try:
        asset_id = register_asset(req.dict())
        return {"asset_id": asset_id, "asset_name": req.asset_name}
    except Exception:
        logging.exception("Asset registration failed")
        raise HTTPException(status_code=500, detail="Asset registration failed.")


@app.get("/assets/{asset_name}")
def get_asset_by_name(asset_name: str):
    try:
        asset = get_asset(asset_name)
        if not asset:
            raise HTTPException(status_code=404, detail=f"Asset '{asset_name}' not found.")
        return dict(asset)
    except HTTPException:
        raise
    except Exception:
        logging.exception("Registry API request failed")
        raise HTTPException(status_code=500, detail="Internal Server Error")

@app.get("/assets/{asset_name}/events")
def get_events_for_asset(asset_name: str):
    try:
        asset = get_asset(asset_name)
        if not asset:
            raise HTTPException(status_code=404, detail=f"Asset '{asset_name}' not found.")
        events = get_asset_events(asset_name)
        return [dict(e) for e in events]
    except HTTPException:
        raise
    except Exception:
        logging.exception("Registry API request failed")
        raise HTTPException(status_code=500, detail="Internal Server Error")

@app.get("/assets/{asset_name}/lineage")
def get_lineage_for_asset(asset_name: str):
    try:
        from lineage.lineage import get_asset_lineage
        lineage = get_asset_lineage(asset_name)
        if not lineage:
            raise HTTPException(status_code=404, detail=f"Asset '{asset_name}' not found.")
        return lineage
    except HTTPException:
        raise
    except Exception:
        logging.exception("Registry API request failed")
        raise HTTPException(status_code=500, detail="Internal Server Error")

@app.get("/assets/{asset_name}/dependencies")
def get_dependencies_for_asset(asset_name: str):
    try:
        from lineage.lineage import get_asset_lineage
        lineage = get_asset_lineage(asset_name)
        if not lineage:
            raise HTTPException(status_code=404, detail=f"Asset '{asset_name}' not found.")
        return {
            "upstream": lineage["upstream"],
            "downstream": lineage["downstream"]
        }
    except HTTPException:
        raise
    except Exception:
        logging.exception("Registry API request failed")
        raise HTTPException(status_code=500, detail="Internal Server Error")

@app.get("/assets/{asset_name}/triggers")
def get_triggers_for_asset(asset_name: str):
    try:
        from asset_registry.database import get_db_connection
        triggers = []
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT te.trigger_id, a.asset_name, te.target_dag_id, te.source_run_id, 
                           te.trigger_status, te.target_run_id, te.error_message, te.triggered_at,
                           te.target_state, te.state_checked_at, te.group_trigger_id
                    FROM trigger_events te
                    JOIN assets a ON a.asset_id = te.source_asset_id
                    WHERE a.asset_name = %s
                    ORDER BY te.triggered_at DESC
                """, (asset_name,))
                for row in cur.fetchall():
                    triggers.append(dict(row))
        return triggers
    except Exception:
        logging.exception("Registry API request failed")
        raise HTTPException(status_code=500, detail="Internal Server Error")

@app.get("/triggers")
def list_recent_triggers(limit: int = Query(100, ge=1, le=500)):
    from asset_registry.database import get_db_connection
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT te.trigger_id, a.asset_name, te.source_dag, te.target_dag_id,
                       te.source_run_id, te.trigger_status, te.target_run_id,
                       te.error_message, te.triggered_at, te.target_state,
                       te.state_checked_at, te.group_trigger_id
                FROM trigger_events te
                JOIN assets a ON a.asset_id = te.source_asset_id
                ORDER BY te.triggered_at DESC, te.trigger_id DESC LIMIT %s
            """, (limit,))
            return [dict(row) for row in cur.fetchall()]
    except Exception:
        logging.exception("Recent trigger history unavailable")
        raise HTTPException(status_code=503, detail="Recent trigger history unavailable.")
    finally:
        if conn:
            conn.close()

@app.get("/triggers/{trigger_id}")
def get_trigger_by_id(trigger_id: int):
    try:
        from asset_registry.database import get_db_connection
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT te.trigger_id, a.asset_name, te.target_dag_id, te.source_run_id, 
                           te.trigger_status, te.target_run_id, te.error_message, te.triggered_at,
                           te.target_state, te.state_checked_at, te.group_trigger_id
                    FROM trigger_events te
                    JOIN assets a ON a.asset_id = te.source_asset_id
                    WHERE te.trigger_id = %s
                """, (trigger_id,))
                result = cur.fetchone()
                if not result:
                    raise HTTPException(status_code=404, detail=f"Trigger ID {trigger_id} not found.")
                return dict(result)
    except HTTPException:
        raise
    except Exception:
        logging.exception("Registry API request failed")
        raise HTTPException(status_code=500, detail="Internal Server Error")

@app.get("/repairs")
async def get_repairs(credentials: HTTPBasicCredentials = Depends(optional_repair_auth)):
    # Airflow's DAG parser installs signal handlers and must run on the main thread.
    try:
        from repair.activation_repair import get_repair_history, get_repair_candidates
        from repair.scheduler_reconciliation import find_airflow_runs, validate_airflow_credentials
        from repair.reconciliation_core import build_reconciliation
        if credentials is not None:
            validate_airflow_credentials(credentials)
        history = get_repair_history()
        possible = get_repair_candidates()
        if credentials is None:
            return {
                "history": history,
                "candidates": [],
                "unverified_candidates": [dict(candidate, status="UNVERIFIED") for candidate in possible],
                "verification_required": True,
            }
        candidates, verification = [], []
        for candidate in possible:
            runs = find_airflow_runs(
                candidate["asset_name"], candidate["target_dag_id"],
                candidate["source_run_id"], credentials,
            )
            result = build_reconciliation(
                candidate["asset_name"], candidate["target_dag_id"],
                candidate["source_run_id"], runs, "REPAIR_REQUIRED", "",
            )
            if result["repair_eligible"]:
                candidates.append(candidate)
            elif result["state"] == "VERIFICATION_REQUIRED":
                verification.append(result)
        return {
            "history": history,
            "candidates": candidates,
            "verification_required": bool(verification),
            "verification_required_activations": verification,
        }
    except HTTPException:
        raise
    except Exception:
        logging.exception("Registry API request failed")
        raise HTTPException(status_code=500, detail="Internal Server Error")

@app.get("/repairs/{repair_id}")
def get_repair_by_id(repair_id: int):
    try:
        from asset_registry.database import get_db_connection
        from repair.activation_repair import describe_repair
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT re.repair_id, re.trigger_id, a.asset_name, re.target_dag_id, re.source_run_id,
                           re.repair_status, re.original_trigger_status, re.repair_attempt,
                           re.target_run_id, re.error_message, re.repaired_at, re.requested_by,
                           re.source_dag, re.target_state, re.state_checked_at
                    FROM repair_events re
                    JOIN assets a ON a.asset_id = re.source_asset_id
                    WHERE re.repair_id = %s
                """, (repair_id,))
                result = cur.fetchone()
                if not result:
                    raise HTTPException(status_code=404, detail=f"Repair ID {repair_id} not found.")
                return describe_repair(result)
    except HTTPException:
        raise
    except Exception:
        logging.exception("Registry API request failed")
        raise HTTPException(status_code=500, detail="Internal Server Error")


@app.get("/repairs/{repair_id}/history")
def get_repair_event_history(repair_id: int):
    from asset_registry.database import get_db_connection
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT repair_id FROM repair_events WHERE repair_id = %s", (repair_id,))
            if not cur.fetchone():
                raise HTTPException(status_code=404, detail="Repair not found.")
            cur.execute("""
                SELECT history_id, repair_status, target_state, detail, recorded_at
                FROM repair_event_history WHERE repair_id = %s ORDER BY history_id
            """, (repair_id,))
            return [dict(row) for row in cur.fetchall()]
    except HTTPException:
        raise
    except Exception:
        logging.exception("Repair history lookup failed")
        raise HTTPException(status_code=503, detail="Repair history is unavailable.")
    finally:
        if conn:
            conn.close()

class RepairExecuteRequest(BaseModel):
    asset_name: constr(strip_whitespace=True, min_length=1, max_length=255)
    target_dag_id: constr(strip_whitespace=True, min_length=1, max_length=255)
    source_run_id: constr(strip_whitespace=True, min_length=1, max_length=255)
    issue: Literal["MISSED"] = "MISSED"


@app.post("/scheduler/reconciliation-requests", status_code=202)
def request_scheduler_reconciliation(
    req: RepairExecuteRequest,
    credentials: HTTPBasicCredentials = Depends(require_registry_auth),
):
    from repair.reconciliation_requests import create_request
    try:
        return create_request(req.asset_name, req.target_dag_id, req.source_run_id, credentials.username)
    except Exception:
        logging.exception("Could not enqueue scheduler reconciliation")
        raise HTTPException(status_code=503, detail="Reconciliation request could not be recorded.")


@app.get("/scheduler/reconciliation-requests/{request_id}")
def get_scheduler_reconciliation_request(request_id: int):
    from repair.reconciliation_requests import get_request
    try:
        result = get_request(request_id)
        if result is None:
            raise HTTPException(status_code=404, detail="Reconciliation request not found.")
        return result
    except HTTPException:
        raise
    except Exception:
        logging.exception("Could not retrieve scheduler reconciliation request")
        raise HTTPException(status_code=503, detail="Reconciliation request is unavailable.")


@app.get("/scheduler/reconciliation-findings")
def scheduler_reconciliation_findings(
    asset_name: str = Query(..., min_length=1, max_length=255),
    target_dag_id: str = Query(..., min_length=1, max_length=255),
    source_run_id: str = Query(..., min_length=1, max_length=255),
    limit: int = Query(50, ge=1, le=100),
):
    from repair.reconciliation_history import list_findings
    try:
        return list_findings(asset_name, target_dag_id, source_run_id, limit)
    except Exception:
        logging.exception("Scheduler reconciliation history lookup failed")
        raise HTTPException(status_code=503, detail="Reconciliation history is unavailable.")


@app.post("/repairs/reconcile")
async def reconcile_repair(
    req: RepairExecuteRequest,
    credentials: HTTPBasicCredentials = Depends(repair_auth),
):
    from repair.scheduler_reconciliation import reconcile_activation
    return reconcile_activation(req.asset_name, req.target_dag_id, req.source_run_id, credentials)

@app.post("/repairs/execute")
async def execute_repair(
    req: RepairExecuteRequest,
    credentials: HTTPBasicCredentials = Depends(require_registry_admin),
):
    from repair.managed_repair import RepairConflict, request_repair
    from repair.activation_repair import describe_repair
    try:
        result = describe_repair(request_repair(
            req.asset_name, req.target_dag_id, req.source_run_id, credentials.username
        ))
        return {**result, "status": result["repair_status"]}
    except RepairConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception:
        logging.exception("Repair execution failed")
        raise HTTPException(status_code=500, detail="Repair execution failed.")

@app.get("/assets/{asset_name}/versions")
def get_versions_for_asset(asset_name: str):
    try:
        from asset_registry.registry import get_asset_versions, get_asset
        asset = get_asset(asset_name)
        if not asset:
            raise HTTPException(status_code=404, detail=f"Asset '{asset_name}' not found.")
        versions = get_asset_versions(asset_name)
        return [dict(v) for v in versions]
    except HTTPException:
        raise
    except Exception:
        logging.exception("Registry API request failed")
        raise HTTPException(status_code=500, detail="Internal Server Error")

@app.get("/assets/{asset_name}/versions/{version}")
def get_specific_version_for_asset(asset_name: str, version: int):
    try:
        from asset_registry.registry import get_asset_version, get_asset
        asset = get_asset(asset_name)
        if not asset:
            raise HTTPException(status_code=404, detail=f"Asset '{asset_name}' not found.")
        version_data = get_asset_version(asset_name, version)
        if not version_data:
            raise HTTPException(status_code=404, detail=f"Version {version} for asset '{asset_name}' not found.")
        return dict(version_data)
    except HTTPException:
        raise
    except Exception:
        logging.exception("Registry API request failed")
        raise HTTPException(status_code=500, detail="Internal Server Error")
