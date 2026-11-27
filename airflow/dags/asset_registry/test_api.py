import json
import os
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient
from fastapi import HTTPException

from asset_registry.api import app, require_registry_auth, require_registry_admin


class TestRegistryAPI(unittest.TestCase):
    def setUp(self):
        app.dependency_overrides[require_registry_auth] = lambda: None
        self.addCleanup(app.dependency_overrides.clear)
        self.client = TestClient(app)
        self.asset = {"asset_id": 1, "asset_name": "iris.csv", "status": "PRODUCED"}

    def test_asset_reads_require_authentication(self):
        app.dependency_overrides.clear()
        self.assertEqual(self.client.get("/assets").status_code, 401)

    @patch("asset_registry.api.register_asset", return_value=42)
    def test_register_asset_requires_admin_and_valid_metadata(self, register):
        app.dependency_overrides[require_registry_admin] = lambda: None
        body = {"asset_name": "new.csv", "asset_path": "data/new.csv", "asset_type": "csv",
                "source_dag": "sample", "source_task": "producer", "discovery_type": "static"}
        response = self.client.post("/assets", json=body)
        self.assertEqual(response.status_code, 201)
        self.assertEqual(response.json(), {"asset_id": 42, "asset_name": "new.csv"})
        register.assert_called_once()
        body["asset_name"] = ""
        self.assertEqual(self.client.post("/assets", json=body).status_code, 422)

    @patch.dict("os.environ", {"AIRFLOW_API_URL": "http://airflow:8080"})
    @patch("asset_registry.api.requests.get")
    @patch("asset_registry.api.register_asset")
    def test_non_admin_cannot_register_asset(self, register, get):
        app.dependency_overrides.clear()
        from fastapi.security import HTTPBasicCredentials
        app.dependency_overrides[require_registry_auth] = lambda: HTTPBasicCredentials(
            username="viewer", password="test-password"
        )
        get.return_value = MagicMock(status_code=200, json=lambda: {"roles": [{"name": "Viewer"}]})
        body = {"asset_name": "new.csv", "asset_path": "data/new.csv", "asset_type": "csv",
                "source_dag": "sample", "source_task": "producer", "discovery_type": "static"}
        self.assertEqual(self.client.post("/assets", json=body).status_code, 403)
        register.assert_not_called()

    @patch("asset_registry.api.get_all_assets")
    def test_list_assets(self, mock_assets):
        mock_assets.return_value = [self.asset]
        response = self.client.get("/assets")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), [self.asset])

    @patch("asset_registry.api._require_roles")
    def test_auth_session_reports_effective_operator_capabilities(self, require_roles):
        from fastapi.security import HTTPBasicCredentials
        app.dependency_overrides[require_registry_auth] = lambda: HTTPBasicCredentials(
            username="operator", password="unused"
        )

        def authorize(_credentials, allowed, _message):
            if allowed == {"Admin"}:
                raise HTTPException(status_code=403, detail="forbidden")
            return _credentials

        require_roles.side_effect = authorize
        response = self.client.get("/auth/session")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {
            "username": "operator",
            "role": "Operator",
            "capabilities": {"read": True, "operate": True, "admin": False},
        })

    @patch.dict("os.environ", {"AIRFLOW_API_URL": "http://airflow:8080"})
    @patch("asset_registry.api.requests.get")
    def test_airflow_dag_list_exposes_only_dashboard_fields(self, get):
        from fastapi.security import HTTPBasicCredentials
        app.dependency_overrides[require_registry_auth] = lambda: HTTPBasicCredentials(
            username="viewer", password="unused"
        )
        get.return_value = MagicMock(
            status_code=200,
            json=lambda: {
                "dags": [{
                    "dag_id": "sample",
                    "description": "sample pipeline",
                    "is_paused": False,
                    "is_active": True,
                    "owners": ["platform"],
                    "tags": [],
                    "confidential_field": "must not escape",
                }],
                "total_entries": 1,
            },
        )
        response = self.client.get("/airflow/dags?limit=10")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["dags"][0]["dag_id"], "sample")
        self.assertNotIn("confidential_field", response.json()["dags"][0])
        self.assertEqual(get.call_args.kwargs["auth"], ("viewer", "unused"))

    @patch.dict("os.environ", {"AIRFLOW_API_URL": "http://airflow:8080"})
    @patch("asset_registry.api.requests.get")
    def test_airflow_dag_runs_do_not_expose_conf(self, get):
        from fastapi.security import HTTPBasicCredentials
        app.dependency_overrides[require_registry_auth] = lambda: HTTPBasicCredentials(
            username="viewer", password="unused"
        )
        get.return_value = MagicMock(
            status_code=200,
            json=lambda: {
                "dag_runs": [{
                    "dag_id": "sample",
                    "dag_run_id": "scheduled__one",
                    "state": "success",
                    "conf": {"secret": "not for dashboard"},
                }],
                "total_entries": 1,
            },
        )
        response = self.client.get("/airflow/dags/sample/runs")
        self.assertEqual(response.status_code, 200)
        run = response.json()["dag_runs"][0]
        self.assertEqual(run["dag_run_id"], "scheduled__one")
        self.assertNotIn("conf", run)

    def test_static_discovery_snapshot_is_read_only_and_validated(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = {"dag_id": "sample", "assets": [], "dags": {"sample": []}}
            with open(os.path.join(directory, "static_assets.json"), "w", encoding="utf-8") as target:
                json.dump(snapshot, target)
            with patch.dict("os.environ", {"ASSET_DISCOVERY_DIR": directory}):
                response = self.client.get("/discovery/static")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json(), snapshot)

            with open(os.path.join(directory, "static_assets.json"), "w", encoding="utf-8") as target:
                json.dump({"assets": "invalid"}, target)
            with patch.dict("os.environ", {"ASSET_DISCOVERY_DIR": directory}):
                self.assertEqual(self.client.get("/discovery/static").status_code, 502)

    @patch("lineage.lineage.get_lineage_graph")
    def test_global_lineage_graph_uses_registry_evidence(self, get_graph):
        get_graph.return_value = {"nodes": [{"asset_name": "iris.csv"}], "edges": []}
        response = self.client.get("/lineage")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), get_graph.return_value)

    @patch("asset_registry.database.get_db_connection")
    def test_recent_trigger_list_closes_database_connection(self, connect):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [{"trigger_id": 8, "asset_name": "iris.csv"}]
        connect.return_value = connection
        response = self.client.get("/triggers?limit=20")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), [{"trigger_id": 8, "asset_name": "iris.csv"}])
        self.assertEqual(cursor.execute.call_args.args[1], (20,))
        connection.close.assert_called_once()

    @patch("asset_registry.database.get_db_connection")
    def test_dashboard_recent_evidence_routes_return_limited_database_records(self, connect):
        rows = [
            [{"event_id": 1, "asset_name": "iris.csv"}],
            [{"reconciliation_id": 2, "dag_id": "sample"}],
            [{"finding_id": 3, "asset_name": "iris.csv"}],
        ]
        connections = []
        for result in rows:
            connection = MagicMock()
            cursor = connection.cursor.return_value.__enter__.return_value
            cursor.fetchall.return_value = result
            connections.append(connection)
        connect.side_effect = connections

        self.assertEqual(self.client.get("/events?limit=25").json(), rows[0])
        self.assertEqual(self.client.get("/registry/reconciliations/recent?limit=25").json(), rows[1])
        self.assertEqual(
            self.client.get("/scheduler/reconciliation-findings/recent?limit=25").json(),
            rows[2],
        )
        self.assertEqual(connect.call_count, 3)
        for connection in connections:
            connection.close.assert_called_once()

    @patch("asset_registry.api.get_asset")
    def test_asset_and_missing_asset(self, mock_asset):
        mock_asset.return_value = self.asset
        response = self.client.get("/assets/iris.csv")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), self.asset)
        mock_asset.return_value = None
        self.assertEqual(self.client.get("/assets/missing.csv").status_code, 404)

    @patch("asset_registry.api.get_asset_events")
    @patch("asset_registry.api.get_asset")
    def test_asset_events(self, mock_asset, mock_events):
        mock_asset.return_value = self.asset
        mock_events.return_value = [{"asset_id": 1, "runtime_status": "produced"}]
        response = self.client.get("/assets/iris.csv/events")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()[0]["runtime_status"], "produced")
        mock_asset.return_value = None
        self.assertEqual(self.client.get("/assets/missing.csv/events").status_code, 404)

    @patch("lineage.lineage.get_asset_lineage")
    def test_asset_lineage(self, mock_lineage):
        mock_lineage.return_value = {
            "asset_name": "iris.csv", "upstream": [], "downstream": ["processed_iris.csv"]
        }
        response = self.client.get("/assets/iris.csv/lineage")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["downstream"], ["processed_iris.csv"])
        mock_lineage.return_value = None
        self.assertEqual(self.client.get("/assets/missing.csv/lineage").status_code, 404)

    @patch("asset_registry.registry.get_asset_versions")
    @patch("asset_registry.registry.get_asset")
    def test_asset_versions(self, mock_asset, mock_versions):
        mock_asset.return_value = self.asset
        mock_versions.return_value = [{"version": 1, "asset_id": 1}]
        response = self.client.get("/assets/iris.csv/versions")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()[0]["version"], 1)
        mock_asset.return_value = None
        self.assertEqual(self.client.get("/assets/missing.csv/versions").status_code, 404)

    @patch("repair.activation_repair.get_repair_candidates")
    @patch("repair.activation_repair.get_repair_history")
    def test_repairs(self, mock_history, mock_candidates):
        mock_history.return_value = []
        mock_candidates.return_value = [{"issue": "MISSED"}]
        response = self.client.get("/repairs")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {
            "history": [], "candidates": [],
            "unverified_candidates": [{"issue": "MISSED", "status": "UNVERIFIED"}],
            "verification_required": True,
        })

    @patch("repair.scheduler_reconciliation.find_airflow_runs", return_value=[])
    @patch("repair.scheduler_reconciliation.validate_airflow_credentials")
    @patch("repair.activation_repair.get_repair_candidates")
    @patch("repair.activation_repair.get_repair_history", return_value=[])
    def test_authenticated_repairs_only_include_verified_candidates(
        self, _history, candidates, _auth, runs
    ):
        candidates.return_value = [{
            "asset_name": "iris.csv", "target_dag_id": "test", "source_run_id": "source"
        }]
        response = self.client.get("/repairs", auth=("operator", "test-password"))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(response.json()["candidates"]), 1)
        runs.return_value = [{"dag_run_id": "existing", "state": "failed",
                              "conf": {"source_asset": "iris.csv", "source_run_id": "source"}}]
        response = self.client.get("/repairs", auth=("operator", "test-password"))
        self.assertEqual(response.json()["candidates"], [])
        runs.return_value = [{"dag_run_id": "unknown", "state": "failed", "conf": {}}]
        response = self.client.get("/repairs", auth=("operator", "test-password"))
        self.assertEqual(response.json()["candidates"], [])
        self.assertEqual(response.json()["verification_required_activations"][0]["state"], "VERIFICATION_REQUIRED")

    @patch("asset_registry.api.get_all_assets", side_effect=RuntimeError("database unavailable"))
    def test_database_failure_returns_500(self, _mock_assets):
        response = self.client.get("/assets")
        self.assertEqual(response.status_code, 500)

    @patch("repair.activation_repair.get_repair_history", side_effect=RuntimeError("database unavailable"))
    def test_repair_failure_returns_500(self, _mock_history):
        response = self.client.get("/repairs")
        self.assertEqual(response.status_code, 500)

    def test_repair_execution_requires_credentials(self):
        app.dependency_overrides.clear()
        response = self.client.post(
            "/repairs/execute",
            json={"asset_name": "iris.csv", "target_dag_id": "test", "source_run_id": "run"},
        )
        self.assertEqual(response.status_code, 401)

    def test_reconciliation_requires_credentials(self):
        response = self.client.post(
            "/repairs/reconcile",
            json={"asset_name": "iris.csv", "target_dag_id": "test", "source_run_id": "run"},
        )
        self.assertEqual(response.status_code, 401)

    @patch("repair.scheduler_reconciliation.reconcile_activation")
    def test_reconciliation_forwards_credentials(self, reconcile):
        reconcile.return_value = {"state": "MISSED", "repair_eligible": True, "dag_runs": []}
        response = self.client.post(
            "/repairs/reconcile", auth=("operator", "test-password"),
            json={"asset_name": "iris.csv", "target_dag_id": "test", "source_run_id": "run"},
        )
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json()["repair_eligible"])
        self.assertEqual(reconcile.call_args.args[3].username, "operator")

    @patch("repair.managed_repair.request_repair")
    def test_repair_execution_forwards_authenticated_identity(self, mock_execute):
        from fastapi.security import HTTPBasicCredentials
        app.dependency_overrides[require_registry_admin] = lambda: HTTPBasicCredentials(
            username="operator", password="test-password"
        )
        mock_execute.return_value = {"repair_status": "REQUESTED", "repair_id": 1, "target_run_id": "repair__test"}
        response = self.client.post(
            "/repairs/execute",
            auth=("operator", "test-password"),
            json={"asset_name": "iris.csv", "target_dag_id": "test", "source_run_id": "run"},
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["status"], "REQUESTED")
        self.assertEqual(mock_execute.call_args.args[3], "operator")

    def test_repair_rejects_failed_issue(self):
        app.dependency_overrides[require_registry_admin] = lambda: None
        response = self.client.post(
            "/repairs/execute",
            auth=("operator", "test-password"),
            json={"asset_name": "iris.csv", "target_dag_id": "test", "source_run_id": "run", "issue": "FAILED"},
        )
        self.assertEqual(response.status_code, 422)

    @patch.dict("os.environ", {"AIRFLOW_API_URL": "http://airflow:8080"})
    @patch("asset_registry.api.requests.get")
    @patch("repair.managed_repair.request_repair")
    def test_viewer_cannot_execute_repair(self, execute, get):
        from fastapi.security import HTTPBasicCredentials
        app.dependency_overrides[require_registry_auth] = lambda: HTTPBasicCredentials(
            username="viewer", password="unused"
        )
        get.return_value = MagicMock(status_code=200, json=lambda: {"roles": [{"name": "Viewer"}]})
        response = self.client.post(
            "/repairs/execute",
            json={"asset_name": "iris.csv", "target_dag_id": "test", "source_run_id": "run"},
        )
        self.assertEqual(response.status_code, 403)
        execute.assert_not_called()
