import unittest
from unittest.mock import MagicMock, patch

from fastapi import HTTPException
from fastapi.security import HTTPBasicCredentials

from repair.scheduler_reconciliation import find_airflow_runs, reconcile_activation


class TestSchedulerReconciliation(unittest.TestCase):
    def setUp(self):
        self.credentials = HTTPBasicCredentials(username="operator", password="test")
        self.conf = {"source_asset": "iris.csv", "source_run_id": "source"}

    @patch.dict("os.environ", {"AIRFLOW_API_URL": "http://airflow:8080"})
    @patch("repair.scheduler_reconciliation.requests.get")
    def test_pagination_and_exact_source_matching(self, get):
        other = [{"dag_run_id": str(i), "conf": {}} for i in range(100)]
        match = {"dag_run_id": "match", "state": "success", "conf": self.conf}
        get.side_effect = [
            MagicMock(status_code=200, json=lambda: {"dag_runs": other, "total_entries": 101}),
            MagicMock(status_code=200, json=lambda: {"dag_runs": [match], "total_entries": 101}),
        ]
        self.assertEqual(find_airflow_runs("iris.csv", "target", "source", self.credentials), other + [match])
        self.assertEqual(get.call_args.kwargs["params"]["offset"], 100)

    @patch.dict("os.environ", {"AIRFLOW_API_URL": "http://airflow:8080"})
    @patch("repair.scheduler_reconciliation.requests.get")
    def test_incomplete_response_fails_closed(self, get):
        get.return_value = MagicMock(status_code=200, json=lambda: {"dag_runs": [], "total_entries": 1})
        with self.assertRaises(HTTPException) as error:
            find_airflow_runs("iris.csv", "target", "source", self.credentials)
        self.assertEqual(error.exception.status_code, 502)

    @patch.dict("os.environ", {"AIRFLOW_API_URL": "http://airflow:8080"})
    @patch("repair.scheduler_reconciliation.requests.get")
    def test_auth_failure_and_malformed_response_fail_closed(self, get):
        for response, expected in (
            (MagicMock(status_code=401), 401),
            (MagicMock(status_code=200, json=lambda: {"dag_runs": [{}], "total_entries": 1}), 502),
        ):
            with self.subTest(expected=expected):
                get.return_value = response
                with self.assertRaises(HTTPException) as error:
                    find_airflow_runs("iris.csv", "target", "source", self.credentials)
                self.assertEqual(error.exception.status_code, expected)

    @patch("repair.scheduler_reconciliation.check_repair_eligibility")
    @patch("repair.scheduler_reconciliation.find_airflow_runs")
    def test_missing_and_existing_runs(self, find, eligibility):
        eligibility.return_value = ("REPAIR_REQUIRED", "")
        for runs, expected, eligible in (
            ([], "MISSED", True),
            ([{"dag_run_id": "ok", "state": "success", "conf": self.conf}], "ACTIVATED", False),
            ([{"dag_run_id": "failed", "state": "failed", "conf": self.conf}], "DOWNSTREAM_FAILED", False),
            ([{"dag_run_id": "unknown", "state": "failed", "conf": {}}], "VERIFICATION_REQUIRED", False),
            ([{"dag_run_id": "partial", "state": "success", "conf": {"source_asset": "iris.csv"}}], "VERIFICATION_REQUIRED", False),
            ([{"dag_run_id": "other", "state": "success", "conf": {"source_asset": "other"}}], "VERIFICATION_REQUIRED", False),
        ):
            with self.subTest(expected=expected):
                find.return_value = runs
                result = reconcile_activation("iris.csv", "target", "source", self.credentials)
                self.assertEqual(result["preliminary_state"], expected)
                self.assertEqual(result["state"], "VERIFICATION_REQUIRED")
                self.assertFalse(result["repair_eligible"])
                self.assertEqual(result["verification_request_endpoint"],
                                 "/scheduler/reconciliation-requests")

    @patch("repair.scheduler_reconciliation.check_repair_eligibility", return_value=("ERROR", "database unavailable"))
    @patch("repair.scheduler_reconciliation.find_airflow_runs", return_value=[])
    def test_registry_error_is_not_a_missed_activation(self, _find, _eligibility):
        with self.assertRaises(HTTPException) as error:
            reconcile_activation("iris.csv", "target", "source", self.credentials)
        self.assertEqual(error.exception.status_code, 503)

    @patch("repair.scheduler_reconciliation.check_repair_eligibility")
    @patch("repair.scheduler_reconciliation.find_airflow_runs", return_value=[])
    def test_recorded_trigger_without_run_is_not_repaired(self, _find, eligibility):
        eligibility.return_value = ("NOT_ELIGIBLE", "A trigger event already exists; only missed activations can be repaired.")
        result = reconcile_activation("iris.csv", "target", "source", self.credentials)
        self.assertEqual(result["preliminary_state"], "REGISTRY_AIRFLOW_MISMATCH")
        self.assertEqual(result["state"], "VERIFICATION_REQUIRED")
        self.assertFalse(result["repair_eligible"])
