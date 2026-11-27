import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from fastapi.security import HTTPBasicCredentials
from fastapi.testclient import TestClient

from asset_registry.api import app, require_registry_admin, require_registry_auth
from scheduling.historical_dispositions import approved_for_future_source, local_snapshot, record_disposition


NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def target():
    return SimpleNamespace(
        dag_id="target", run_id="legacy", id=10, state="success", conf={},
        execution_date=NOW - timedelta(days=1), start_date=NOW - timedelta(days=1),
        end_date=NOW - timedelta(hours=23),
    )


def source():
    return SimpleNamespace(
        id=11, queued_at=NOW + timedelta(seconds=1), start_date=NOW + timedelta(seconds=2),
        execution_date=NOW + timedelta(seconds=1),
    )


class HistoricalDispositionTests(unittest.TestCase):
    def setUp(self):
        self.cur = MagicMock()
        self.run = target()
        self.approval = {"decision": "APPROVE_FUTURE", "reviewed_at": NOW,
                         "run_snapshot": local_snapshot(self.run)}
        self.cur.fetchone.return_value = self.approval

    @patch("airflow.models.DagRun.find")
    def test_only_new_verified_source_is_excluded(self, find):
        find.return_value = [source()]
        self.assertTrue(approved_for_future_source(self.cur, self.run, "producer", "new"))
        find.assert_called_once_with(dag_id="producer", run_id="new")

    @patch("airflow.models.DagRun.find")
    def test_old_queued_source_and_old_logical_date_remain_ambiguous(self, find):
        for field in ("queued_at", "start_date", "execution_date"):
            candidate = source()
            setattr(candidate, field, NOW - timedelta(seconds=1))
            find.return_value = [candidate]
            self.assertFalse(approved_for_future_source(self.cur, self.run, "producer", "old"), field)
        candidate = source()
        candidate.id = 9
        find.return_value = [candidate]
        self.assertFalse(approved_for_future_source(self.cur, self.run, "producer", "old"))

    @patch("airflow.models.DagRun.find")
    def test_missing_source_and_changed_or_revoked_run_block(self, find):
        find.return_value = []
        self.assertFalse(approved_for_future_source(self.cur, self.run, "producer", "missing"))
        find.return_value = [source()]
        self.run.conf = {"changed": True}
        self.assertFalse(approved_for_future_source(self.cur, self.run, "producer", "new"))
        self.run.conf = {}
        self.approval["decision"] = "REVOKE"
        self.assertFalse(approved_for_future_source(self.cur, self.run, "producer", "new"))

    def test_nonterminal_and_identified_runs_cannot_be_approved(self):
        snapshot = local_snapshot(self.run)
        snapshot["state"] = "running"
        with self.assertRaises(ValueError):
            record_disposition("target", "legacy", "producer", "APPROVE_FUTURE", "evidence", "admin", snapshot)
        snapshot["state"] = "success"
        snapshot["conf"] = {"source_run_id": "known"}
        with self.assertRaises(ValueError):
            record_disposition("target", "legacy", "producer", "APPROVE_FUTURE", "evidence", "admin", snapshot)

    @patch("asset_registry.operator_reviews.create_review_in_transaction")
    @patch("scheduling.historical_dispositions.get_db_connection")
    def test_exact_repeat_is_idempotent_and_changed_evidence_is_not_silently_discarded(
        self, db, create_review
    ):
        conn = db.return_value
        cur = conn.cursor.return_value.__enter__.return_value
        snapshot = local_snapshot(self.run)
        cur.fetchone.return_value = {"disposition_id": 1, "decision": "APPROVE_FUTURE", "run_snapshot": snapshot,
                                     "evidence": "reviewed", "reviewed_by": "admin"}
        result = record_disposition("target", "legacy", "producer", "APPROVE_FUTURE",
                                    "reviewed", "admin", snapshot)
        self.assertEqual(result["evidence"], "reviewed")
        self.assertEqual(create_review.call_args.args[1:4],
                         ("HISTORICAL_RUN", 1, "WARNING"))
        self.assertFalse(any("INSERT INTO historical_run_dispositions" in c.args[0]
                             for c in cur.execute.call_args_list))
        with self.assertRaises(ValueError):
            record_disposition("target", "legacy", "producer", "APPROVE_FUTURE",
                               "different", "admin", snapshot)


class HistoricalDispositionAPITests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)
        self.addCleanup(app.dependency_overrides.clear)
        self.body = {"target_dag_id": "target", "target_run_id": "legacy", "source_dag_id": "producer",
                     "decision": "APPROVE_FUTURE", "evidence": "reviewed"}

    def test_anonymous_is_rejected(self):
        self.assertEqual(self.client.post("/scheduling/historical-runs/dispositions", json=self.body).status_code, 401)

    @patch("asset_registry.api.fetch_historical_airflow_run")
    @patch("scheduling.historical_dispositions.record_disposition")
    def test_admin_identity_and_required_evidence(self, record, fetch):
        app.dependency_overrides[require_registry_auth] = lambda: None
        app.dependency_overrides[require_registry_admin] = lambda: HTTPBasicCredentials(
            username="operator", password="unused"
        )
        fetch.return_value = local_snapshot(target())
        record.return_value = {"disposition_id": 1}
        response = self.client.post("/scheduling/historical-runs/dispositions", json=self.body)
        self.assertEqual(response.status_code, 201)
        self.assertEqual(record.call_args.args[5], "operator")
        self.body["evidence"] = " "
        self.assertEqual(self.client.post("/scheduling/historical-runs/dispositions", json=self.body).status_code, 422)


if __name__ == "__main__":
    unittest.main()
