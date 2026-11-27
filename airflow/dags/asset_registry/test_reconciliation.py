import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from asset_registry.api import app, require_registry_admin, require_registry_auth
from asset_registry.reconciliation import compare_registry


class TestRegistryReconciliation(unittest.TestCase):
    def setUp(self):
        self.declaration = {
            "asset_name": "a.csv", "asset_path": "a.csv", "asset_type": "csv",
            "source_dag": "dag", "source_task": "task", "discovery_type": "static",
        }
        self.observation = dict(self.declaration, runtime_status="produced")
        self.event = {"asset_name": "a.csv", "task_id": "task", "runtime_status": "produced",
                      "source_dag": "dag", "event_id": 1}

    def compare(self, declarations=None, observations=None, assets=None, events=None):
        return compare_registry(
            "dag", "run",
            [self.declaration] if declarations is None else declarations,
            [self.observation] if observations is None else observations,
            [self.declaration] if assets is None else assets,
            [self.event] if events is None else events,
        )

    def test_consistent(self):
        self.assertEqual(self.compare()["status"], "CONSISTENT")

    def test_missing_unexpected_stale_and_inconsistent(self):
        stale = dict(self.declaration, asset_name="stale.csv")
        unexpected = dict(self.observation, asset_name="unexpected.csv", source_task="other")
        wrong_asset = dict(self.declaration, asset_path="wrong.csv")
        result = self.compare(observations=[unexpected], assets=[wrong_asset, stale], events=[])
        self.assertEqual({item["kind"] for item in result["findings"]},
                         {"MISSING", "UNEXPECTED", "STALE", "INCONSISTENT"})

    def test_legacy_event_is_not_attributed_to_dag(self):
        event = dict(self.event, source_dag=None)
        result = self.compare(events=[event])
        self.assertEqual(result["findings"][0]["kind"], "VERIFICATION_REQUIRED")

    def test_other_dag_event_not_counted(self):
        result = self.compare(events=[dict(self.event, source_dag="other")])
        self.assertEqual(result["findings"][0]["kind"], "MISSING")

    def test_newer_legacy_event_is_not_ignored(self):
        unknown = dict(self.event, source_dag=None, event_id=2)
        result = self.compare(events=[unknown, self.event])
        self.assertEqual(result["findings"][0]["kind"], "VERIFICATION_REQUIRED")

    def test_absent_runtime_history_is_not_treated_as_a_known_empty_run(self):
        result = compare_registry("dag", "run", [self.declaration], None, [self.declaration], [])
        self.assertEqual(result["findings"][0]["kind"], "VERIFICATION_REQUIRED")

    def test_latest_event_status_is_compared(self):
        result = self.compare(events=[dict(self.event, runtime_status="failed"), self.event])
        self.assertTrue(any(f["kind"] == "INCONSISTENT" for f in result["findings"]))

    def test_failed_runtime_event_is_not_consistent(self):
        result = self.compare(
            observations=[dict(self.observation, runtime_status="failed")],
            events=[dict(self.event, runtime_status="failed")],
        )
        self.assertTrue(any(f["kind"] == "INCONSISTENT" for f in result["findings"]))

    def test_duplicate_declarations_fail_explicitly(self):
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.compare(declarations=[self.declaration, self.declaration])


class TestReconciliationAPI(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)
        self.addCleanup(app.dependency_overrides.clear)

    def test_history_requires_auth(self):
        self.assertEqual(self.client.get("/registry/reconciliations",
                                         params={"dag_id": "dag", "dag_run_id": "run"}).status_code, 401)

    @patch("asset_registry.reconciliation.reconcile_registry", return_value={"reconciliation_id": 1})
    def test_admin_can_reconcile(self, reconcile):
        app.dependency_overrides[require_registry_auth] = lambda: None
        app.dependency_overrides[require_registry_admin] = lambda: None
        response = self.client.post("/registry/reconciliations", json={"dag_id": "dag", "dag_run_id": "run"})
        self.assertEqual(response.status_code, 200)
        reconcile.assert_called_once_with("dag", "run")

    @patch("asset_registry.reconciliation.get_reconciliation_history", return_value=[])
    def test_history_is_available_to_authenticated_users(self, history):
        app.dependency_overrides[require_registry_auth] = lambda: None
        response = self.client.get("/registry/reconciliations", params={"dag_id": "dag", "dag_run_id": "run"})
        self.assertEqual(response.status_code, 200)
        history.assert_called_once_with("dag", "run", 50)

    @patch("asset_registry.reconciliation.create_review_in_transaction")
    @patch("asset_registry.reconciliation._read_discoveries")
    @patch("asset_registry.reconciliation.get_db_connection")
    def test_findings_persist_freshness_and_open_review(self, database, discoveries, create_review):
        declaration = {
            "asset_name": "asset.csv", "asset_path": "asset.csv", "asset_type": "csv",
            "source_dag": "dag", "source_task": "task", "discovery_type": "static",
        }
        declarations = [declaration]
        observations = [dict(declaration, runtime_status="produced")]
        discoveries.return_value = (declarations, observations)
        cursor = database.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [
            {"assets": [], "events": []},
            None,
            {"reconciliation_id": 8, "fingerprint": "fingerprint",
             "result": {}, "created_at": None},
        ]

        from asset_registry.reconciliation import reconcile_registry
        result = reconcile_registry("dag", "run")

        self.assertEqual(result["reconciliation_id"], 8)
        self.assertTrue(any("INSERT INTO registry_reconciliation_checks" in call.args[0]
                            for call in cursor.execute.call_args_list))
        create_review.assert_called_once()
        self.assertEqual(create_review.call_args.args[1:4],
                         ("REGISTRATION_CONFLICT", 8, "WARNING"))


if __name__ == "__main__":
    unittest.main()
