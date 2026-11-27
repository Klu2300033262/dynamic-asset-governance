import unittest
from unittest.mock import MagicMock, patch

from fastapi.security import HTTPBasicCredentials
from fastapi.testclient import TestClient

from asset_registry.api import app, require_registry_auth
from repair.reconciliation_requests import local_reconciliation, process_requests


class ReconciliationRequestTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)
        self.addCleanup(app.dependency_overrides.clear)
        self.body = {"asset_name": "iris.csv", "target_dag_id": "target", "source_run_id": "source"}

    def test_request_requires_authentication(self):
        self.assertEqual(self.client.post("/scheduler/reconciliation-requests", json=self.body).status_code, 401)
        self.assertEqual(self.client.get("/scheduler/reconciliation-requests/1").status_code, 401)

    @patch("repair.reconciliation_requests.create_request")
    def test_request_uses_authenticated_username(self, create):
        app.dependency_overrides[require_registry_auth] = lambda: HTTPBasicCredentials(
            username="operator", password="unused"
        )
        create.return_value = {"request_id": 1, "status": "PENDING"}
        response = self.client.post("/scheduler/reconciliation-requests", json=self.body)
        self.assertEqual(response.status_code, 202)
        create.assert_called_once_with("iris.csv", "target", "source", "operator")

    @patch("repair.reconciliation_requests.get_db_connection")
    @patch("repair.reconciliation_requests.record_finding", return_value=7)
    @patch("repair.reconciliation_requests.local_reconciliation", return_value={"state": "ACTIVATED"})
    def test_worker_completes_request(self, local, _record, db):
        cur = db.return_value.cursor.return_value.__enter__.return_value
        cur.fetchone.side_effect = [{"request_id": 3, "asset_name": "iris.csv",
                                     "target_dag_id": "target", "source_run_id": "source"}, None]
        self.assertEqual(process_requests(), 1)
        local.assert_called_once_with("iris.csv", "target", "source")
        statements = [c.args[0] for c in cur.execute.call_args_list]
        self.assertTrue(any("FOR UPDATE SKIP LOCKED" in statement for statement in statements))
        self.assertTrue(any("status = 'COMPLETED'" in statement for statement in statements))

    @patch("repair.reconciliation_requests.get_db_connection")
    @patch("repair.reconciliation_requests.local_reconciliation", side_effect=RuntimeError("unavailable"))
    def test_worker_reports_failed_request(self, _local, db):
        cur = db.return_value.cursor.return_value.__enter__.return_value
        cur.fetchone.side_effect = [{"request_id": 3, "asset_name": "iris.csv",
                                     "target_dag_id": "target", "source_run_id": "source"}, None]
        with self.assertRaisesRegex(RuntimeError, "1 scheduler reconciliation"):
            process_requests()
        self.assertTrue(any("status = 'FAILED'" in c.args[0] for c in cur.execute.call_args_list))

    @patch("repair.activation_repair.check_repair_eligibility", return_value=("REPAIR_REQUIRED", ""))
    @patch("repair.reconciliation_requests.get_db_connection")
    @patch("repair.reconciliation_requests.local_dag_runs", return_value=[])
    @patch("repair.reconciliation_requests.filter_reviewed_historical_runs", return_value=[])
    @patch("airflow.models.DagRun.find", return_value=[])
    def test_missing_source_run_blocks_repair(self, _find, _filter, _runs, db, _eligibility):
        cur = db.return_value.cursor.return_value.__enter__.return_value
        cur.fetchall.return_value = []
        cur.fetchone.return_value = {"asset_source_dag": "producer", "source_dag": "producer",
                                     "runtime_status": "produced"}
        result = local_reconciliation("iris.csv", "target", "source")
        self.assertEqual(result["state"], "VERIFICATION_REQUIRED")
        self.assertFalse(result["repair_eligible"])

    @patch("repair.activation_repair.check_repair_eligibility", return_value=("REPAIR_REQUIRED", ""))
    @patch("repair.reconciliation_requests.get_db_connection")
    @patch("repair.reconciliation_requests.local_dag_runs", return_value=[])
    @patch("repair.reconciliation_requests.filter_reviewed_historical_runs", return_value=[])
    @patch("airflow.models.DagRun.find", return_value=[MagicMock(state="success")])
    @patch("scheduling.validation.validate_activation", return_value=(False, "UPSTREAM_NOT_READY"))
    def test_invalid_multi_asset_readiness_blocks_repair(self, _validation, _find, _filter, _runs,
                                                        db, _eligibility):
        cur = db.return_value.cursor.return_value.__enter__.return_value
        cur.fetchall.return_value = []
        cur.fetchone.return_value = {"asset_source_dag": "producer", "source_dag": "producer",
                                     "runtime_status": "produced"}
        result = local_reconciliation("iris.csv", "target", "source")
        self.assertEqual(result["state"], "NOT_ELIGIBLE")
        self.assertFalse(result["repair_eligible"])
