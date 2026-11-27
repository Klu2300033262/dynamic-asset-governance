import unittest
import os
import runpy
from pathlib import Path
from unittest.mock import MagicMock, patch

from repair.periodic_reconciliation import reconcile_periodically
from repair.reconciliation_core import build_reconciliation, partition_runs


class TestPeriodicReconciliation(unittest.TestCase):
    def test_schedule_is_configurable_and_can_be_disabled(self):
        path = str(Path(__file__).resolve().parents[1] / "scheduler_state_reconciliation.py")
        for value, seconds in (("1", 60), ("0", None)):
            with self.subTest(value=value), patch.dict(os.environ, {"ASSET_RECONCILIATION_INTERVAL_MINUTES": value}):
                dag = runpy.run_path(path)["dag"]
                self.assertEqual(dag.schedule_interval.total_seconds() if dag.schedule_interval else None, seconds)
                self.assertFalse(dag.catchup)
                self.assertEqual(dag.max_active_runs, 1)

    def test_invalid_schedule_is_rejected(self):
        path = str(Path(__file__).resolve().parents[1] / "scheduler_state_reconciliation.py")
        with patch.dict(os.environ, {"ASSET_RECONCILIATION_INTERVAL_MINUTES": "-1"}):
            with self.assertRaises(ValueError):
                runpy.run_path(path)

    def test_partition_missing_and_partial_source_metadata(self):
        runs = [
            {"dag_run_id": "unknown", "state": "failed", "conf": {}},
            {"dag_run_id": "partial", "conf": {"source_asset": "iris.csv"}},
            {"dag_run_id": "other", "conf": {"source_run_id": "other"}},
            {"dag_run_id": "match", "conf": {"source_asset": "iris.csv", "source_run_id": "source"}},
        ]
        matched, ambiguous = partition_runs(runs, "iris.csv", "source")
        self.assertEqual([r["dag_run_id"] for r in matched], ["match"])
        self.assertEqual([r["dag_run_id"] for r in ambiguous], ["unknown", "partial"])

    def test_verified_group_link_matches_only_its_exact_airflow_run(self):
        run = {"dag_run_id": "group-run", "state": "success",
               "conf": {"source_asset": "first.csv", "source_run_id": "source"}}
        reference = {"target_run_id": "group-run", "owner_asset": "first.csv"}
        result = build_reconciliation("second.csv", "target", "source", [run],
                                      "NOT_ELIGIBLE", "A trigger event already exists", reference)
        self.assertEqual(result["state"], "ACTIVATED")
        self.assertFalse(result["repair_eligible"])
        run["state"] = "failed"
        result = build_reconciliation("second.csv", "target", "source", [run],
                                      "NOT_ELIGIBLE", "A trigger event already exists", reference)
        self.assertEqual(result["state"], "DOWNSTREAM_FAILED")
        run["conf"] = {"source_asset": "unknown", "source_run_id": "source"}
        result = build_reconciliation("second.csv", "target", "source", [run],
                                      "NOT_ELIGIBLE", "A trigger event already exists", reference)
        self.assertEqual(result["state"], "VERIFICATION_REQUIRED")

    def test_duplicates_and_running_runs_are_not_reported_as_success(self):
        run = {"dag_run_id": "first", "state": "running",
               "conf": {"source_asset": "iris.csv", "source_run_id": "source"}}
        result = build_reconciliation("iris.csv", "target", "source", [run], "REPAIR_REQUIRED", "")
        self.assertEqual(result["state"], "PENDING")
        second = dict(run, dag_run_id="second", state="success")
        result = build_reconciliation("iris.csv", "target", "source", [run, second], "REPAIR_REQUIRED", "")
        self.assertEqual(result["state"], "DUPLICATE_DOWNSTREAM_RUNS")
        self.assertFalse(result["repair_eligible"])

    def test_pending_intent_and_recorded_run_mismatch(self):
        run = {"dag_run_id": "actual", "state": "success",
               "conf": {"source_asset": "iris.csv", "source_run_id": "source"}}
        for status in ("REQUESTED", "VALIDATING", "EXECUTING"):
            pending = {"status": status, "target_run_id": "actual"}
            self.assertEqual(build_reconciliation("iris.csv", "target", "source", [], "NOT_ELIGIBLE", "",
                                                  registry_record=pending)["state"], "PENDING")
        mismatch = {"status": "TRIGGERED", "target_run_id": "different"}
        self.assertEqual(build_reconciliation("iris.csv", "target", "source", [run], "NOT_ELIGIBLE", "",
                                              registry_record=mismatch)["state"], "REGISTRY_AIRFLOW_MISMATCH")
        self.assertEqual(build_reconciliation("iris.csv", "target", "source", [run], "REPAIR_REQUIRED", "",
                                              registry_checked=True)["state"], "REGISTRY_AIRFLOW_MISMATCH")
        stale = {"status": "TRIGGERED", "target_run_id": "actual", "target_state": "running"}
        self.assertEqual(build_reconciliation("iris.csv", "target", "source", [run], "NOT_ELIGIBLE", "",
                                              registry_record=stale)["state"], "STALE_ACTIVATION_RECORD")

    @patch("repair.periodic_reconciliation.local_dag_runs")
    @patch("repair.periodic_reconciliation.get_db_connection")
    @patch("repair.periodic_reconciliation.get_repair_candidates")
    @patch("repair.periodic_reconciliation.filter_reviewed_historical_runs", side_effect=lambda a, d, s, r: r)
    @patch("repair.periodic_reconciliation.record_finding")
    def test_periodic_records_repeatable_findings(self, record, _filter, candidates, db, runs):
        candidates.return_value = [{"asset_name": "iris.csv", "target_dag_id": "target", "source_run_id": "source"}]
        conn = db.return_value
        cursor = conn.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = []
        runs.return_value = [{"dag_run_id": "unknown", "state": "failed", "conf": {}}]
        self.assertEqual(reconcile_periodically(), {"VERIFICATION_REQUIRED": 1})
        self.assertEqual(reconcile_periodically(), {"VERIFICATION_REQUIRED": 1})
        self.assertEqual(record.call_count, 2)
        self.assertEqual(cursor.execute.call_count, 2)
        self.assertTrue(all(call.args[0].strip().startswith("SELECT") for call in cursor.execute.call_args_list))
        self.assertFalse(conn.commit.called)

    @patch("repair.periodic_reconciliation.local_dag_runs", side_effect=RuntimeError("metadata unavailable"))
    @patch("repair.periodic_reconciliation.get_db_connection")
    @patch("repair.periodic_reconciliation.get_repair_candidates")
    def test_periodic_metadata_failure_propagates(self, candidates, db, _runs):
        candidates.return_value = [{"asset_name": "iris.csv", "target_dag_id": "target", "source_run_id": "source"}]
        db.return_value.cursor.return_value.__enter__.return_value.fetchall.return_value = []
        with self.assertRaisesRegex(RuntimeError, "metadata unavailable"):
            reconcile_periodically()

    @patch("repair.periodic_reconciliation.local_dag_runs")
    @patch("repair.periodic_reconciliation.get_db_connection")
    @patch("repair.periodic_reconciliation.get_repair_candidates", return_value=[])
    @patch("repair.periodic_reconciliation.filter_reviewed_historical_runs", side_effect=lambda a, d, s, r: r)
    @patch("repair.periodic_reconciliation.record_finding")
    def test_periodic_checks_failed_repair_runs(self, _record, _filter, _candidates, db, runs):
        cursor = db.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [{
            "asset_name": "iris.csv", "target_dag_id": "target",
            "source_run_id": "source", "evidence": "repair",
        }]
        runs.return_value = [{
            "dag_run_id": "repaired-run", "state": "failed",
            "conf": {"source_asset": "iris.csv", "source_run_id": "source"},
        }]
        self.assertEqual(reconcile_periodically(), {"DOWNSTREAM_FAILED": 1})

    @patch("scheduling.historical_dispositions.approved_for_future_source", return_value=True)
    @patch("airflow.models.DagRun.find")
    @patch("asset_registry.database.get_db_connection")
    def test_local_filter_requires_verified_source_and_exact_reviewed_run(self, db, find, approved):
        from repair.reconciliation_core import filter_reviewed_historical_runs
        cur = db.return_value.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = {"asset_source_dag": "producer", "source_dag": "producer",
                                     "runtime_status": "produced"}
        find.return_value = [MagicMock(state="success", conf={})]
        runs = [{"dag_run_id": "old", "state": "success", "conf": {}}]
        self.assertEqual(filter_reviewed_historical_runs("iris.csv", "target", "source", runs), [])
        approved.assert_called_once()
        cur.fetchone.return_value["asset_source_dag"] = "other"
        self.assertEqual(filter_reviewed_historical_runs("iris.csv", "target", "source", runs), runs)
