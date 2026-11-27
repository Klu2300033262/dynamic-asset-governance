import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from asset_registry.api import app, require_registry_auth
from repair.reconciliation_history import record_finding


class ReconciliationHistoryTests(unittest.TestCase):
    def setUp(self):
        self.result = {"asset_name": "a", "target_dag_id": "target", "source_run_id": "source",
                       "state": "VERIFICATION_REQUIRED", "repair_eligible": False}

    @patch("asset_registry.operator_reviews.create_review_in_transaction")
    @patch("repair.reconciliation_history.get_db_connection")
    def test_identical_finding_reuses_latest_record(self, db, create_review):
        cur = db.return_value.cursor.return_value.__enter__.return_value
        cur.fetchone.side_effect = [None, {"finding_id": 7}, {"finding_id": 7, "fingerprint": None}]
        self.assertEqual(record_finding(self.result), 7)
        insert = next(c for c in cur.execute.call_args_list if "INSERT INTO" in c.args[0])
        fingerprint = insert.args[1][3]
        cur.fetchone.side_effect = [{"finding_id": 7, "fingerprint": fingerprint}]
        cur.execute.reset_mock()
        self.assertEqual(record_finding(self.result), 7)
        self.assertFalse(any("INSERT INTO scheduler_reconciliation_findings" in c.args[0]
                             for c in cur.execute.call_args_list))
        self.assertTrue(any("INSERT INTO scheduler_reconciliation_checks" in c.args[0]
                            for c in cur.execute.call_args_list))
        self.assertEqual(create_review.call_args.args[1:4],
                         ("RECONCILIATION", 7, "WARNING"))

    def test_history_requires_auth(self):
        client = TestClient(app)
        self.addCleanup(app.dependency_overrides.clear)
        url = "/scheduler/reconciliation-findings?asset_name=a&target_dag_id=target&source_run_id=source"
        self.assertEqual(client.get(url).status_code, 401)
        app.dependency_overrides[require_registry_auth] = lambda: None
        with patch("repair.reconciliation_history.list_findings", return_value=[{"finding_id": 7}]):
            response = client.get(url)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), [{"finding_id": 7}])
