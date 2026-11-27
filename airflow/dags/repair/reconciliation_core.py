def get_group_reference(asset_name, target_dag_id, source_run_id):
    from asset_registry.database import get_db_connection
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT owner_asset.asset_name AS owner_asset, owner.target_run_id
                    FROM trigger_events member
                    JOIN assets a ON a.asset_id = member.source_asset_id
                    JOIN trigger_group_links link ON link.member_trigger_id = member.trigger_id
                    JOIN trigger_events owner ON owner.trigger_id = link.owner_trigger_id
                    JOIN assets owner_asset ON owner_asset.asset_id = owner.source_asset_id
                    WHERE a.asset_name = %s AND member.target_dag_id = %s
                      AND member.source_run_id = %s AND member.trigger_status = 'TRIGGERED'
                      AND member.group_trigger_id = owner.trigger_id
                      AND owner.trigger_status = 'TRIGGERED'
                      AND owner.target_dag_id = member.target_dag_id
                      AND owner.source_run_id = member.source_run_id
                      AND owner.target_run_id = member.target_run_id
                """, (asset_name, target_dag_id, source_run_id))
                row = cur.fetchone()
                return dict(row) if row else None
    finally:
        conn.close()


def partition_runs(runs, asset_name, source_run_id):
    matched, ambiguous = [], []
    for run in runs:
        conf = run.get("conf")
        if not isinstance(conf, dict):
            conf = {}
        asset = conf.get("source_asset")
        source = conf.get("source_run_id")
        if isinstance(source, str) and source and source != source_run_id:
            continue
        if asset == asset_name and source == source_run_id:
            matched.append(run)
        else:
            ambiguous.append(run)
    return matched, ambiguous


def build_reconciliation(asset_name, target_dag_id, source_run_id, runs, eligibility, reason,
                         group_reference=None, registry_record=None, registry_checked=False):
    matched, ambiguous = partition_runs(runs, asset_name, source_run_id)
    if group_reference:
        for run in ambiguous[:]:
            conf = run.get("conf")
            if (run.get("dag_run_id") == group_reference["target_run_id"]
                    and isinstance(conf, dict)
                    and conf.get("source_asset") == group_reference["owner_asset"]
                    and conf.get("source_run_id") == source_run_id):
                matched.append(run)
                ambiguous.remove(run)
    if len(matched) > 1:
        state = "DUPLICATE_DOWNSTREAM_RUNS"
    elif any(run.get("state") == "failed" for run in matched):
        state = "DOWNSTREAM_FAILED"
    elif ambiguous:
        state = "VERIFICATION_REQUIRED"
    elif registry_record and registry_record.get("status") == "CONFLICT":
        state = "REGISTRY_AIRFLOW_MISMATCH"
    elif registry_record and registry_record.get("status") == "VERIFICATION_REQUIRED":
        state = "VERIFICATION_REQUIRED"
    elif matched and registry_checked and not registry_record:
        state = "REGISTRY_AIRFLOW_MISMATCH"
    elif matched and registry_record and (
        registry_record.get("status") in ("NOT_TRIGGERED", "FAILED")
        or (registry_record.get("status") == "TRIGGERED" and not registry_record.get("target_run_id"))
        or (registry_record.get("target_run_id")
            and registry_record["target_run_id"] != matched[0]["dag_run_id"])
    ):
        state = "REGISTRY_AIRFLOW_MISMATCH"
    elif (matched and registry_record and registry_record.get("status") == "TRIGGERED"
          and "target_state" in registry_record
          and registry_record["target_state"] != matched[0].get("state")):
        state = "STALE_ACTIVATION_RECORD"
    elif registry_record and registry_record.get("status") in ("REQUESTED", "VALIDATING", "EXECUTING"):
        state = "PENDING"
    elif matched:
        state = "ACTIVATED" if matched[0].get("state") == "success" else "PENDING"
    elif eligibility == "REPAIR_REQUIRED":
        state = "MISSED"
    elif eligibility == "ALREADY_REPAIRED" or "trigger event already exists" in reason:
        state = "REGISTRY_AIRFLOW_MISMATCH"
    else:
        state = "NOT_ELIGIBLE"
    return {
        "asset_name": asset_name,
        "target_dag_id": target_dag_id,
        "source_run_id": source_run_id,
        "state": state,
        "repair_eligible": state == "MISSED",
        "dag_runs": [{"dag_run_id": run["dag_run_id"], "state": run.get("state")}
                     for run in sorted(matched, key=lambda item: item["dag_run_id"])],
        "ambiguous_dag_runs": [
            {"dag_run_id": run["dag_run_id"], "state": run.get("state")}
            for run in sorted(ambiguous, key=lambda item: item["dag_run_id"])
        ],
    }


def local_dag_runs(target_dag_id):
    from airflow.models import DagRun

    return [
        {"dag_run_id": run.run_id, "state": run.state, "conf": run.conf}
        for run in DagRun.find(dag_id=target_dag_id)
    ]


def filter_reviewed_historical_runs(asset_name, target_dag_id, source_run_id, runs, cursor=None):
    from airflow.models import DagRun
    from asset_registry.database import get_db_connection
    from scheduling.historical_dispositions import approved_for_future_source, lock_dispositions

    def filter_with_cursor(cur):
        lock_dispositions(cur, target_dag_id)
        cur.execute("""
            SELECT a.source_dag AS asset_source_dag, e.source_dag, e.runtime_status
            FROM assets a JOIN LATERAL (
                SELECT source_dag, runtime_status FROM asset_events
                WHERE asset_id = a.asset_id AND dag_run_id = %s
                ORDER BY event_id DESC LIMIT 1
            ) e ON TRUE WHERE a.asset_name = %s
        """, (source_run_id, asset_name))
        event = cur.fetchone()
        if (not event or not event["source_dag"] or event["source_dag"] != event["asset_source_dag"]
                or event["runtime_status"] != "produced"):
            return runs
        filtered = []
        for run in runs:
            conf = run.get("conf")
            if (not isinstance(conf, dict) or not isinstance(conf.get("source_run_id"), str)
                    or not conf["source_run_id"]):
                actual = DagRun.find(dag_id=target_dag_id, run_id=run["dag_run_id"])
                if (len(actual) == 1 and actual[0].state == run.get("state")
                        and actual[0].conf == run.get("conf")
                        and approved_for_future_source(cur, actual[0], event["source_dag"], source_run_id)):
                    continue
            filtered.append(run)
        return filtered

    if cursor is not None:
        return filter_with_cursor(cursor)
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                return filter_with_cursor(cur)
    finally:
        conn.close()
