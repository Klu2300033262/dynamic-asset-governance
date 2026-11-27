import os
import sqlite3
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import psycopg2
from fastapi.testclient import TestClient

from asset_registry.api import app, require_registry_auth
from asset_registry.monitoring import (
    _outbox_event_observations, _outbox_observation, _positive_int,
    _registry_reconciliation_observations, run_monitoring,
)


class MonitoringTests(unittest.TestCase):
    def test_outbox_missing_is_reported_not_healthy(self):
        with tempfile.TemporaryDirectory() as directory:
            result = _outbox_observation(os.path.join(directory, "missing.sqlite3"))
        self.assertEqual(result[:4], ("runtime_outbox_pending", "runtime_outbox", "WARNING", True))
        self.assertEqual(result[4]["reason"], "outbox_not_found")

    def test_pending_and_repeated_failures_are_counted(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "outbox.sqlite3")
            conn = sqlite3.connect(path)
            try:
                conn.execute("CREATE TABLE runtime_outbox (completed INTEGER, attempts INTEGER)")
                conn.executemany("INSERT INTO runtime_outbox VALUES (?, ?)", [(0, 3), (0, 0), (1, 10)])
                conn.commit()
            finally:
                conn.close()
            with patch.dict(os.environ, {"ASSET_MONITOR_REPLAY_ATTEMPTS": "3"}):
                result = _outbox_observation(path)
        self.assertTrue(result[3])
        self.assertEqual(result[4], {"pending": 2, "repeated_failures": 1,
                                     "stale": 0, "age_unknown": 2})

    def test_invalid_threshold_is_rejected(self):
        with patch.dict(os.environ, {"ASSET_MONITOR_STALE_MINUTES": "0"}):
            with self.assertRaises(ValueError):
                _positive_int("ASSET_MONITOR_STALE_MINUTES", 15)

    def test_pending_age_and_unknown_legacy_age_are_distinguished(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "outbox.sqlite3")
            conn = sqlite3.connect(path)
            try:
                conn.execute("CREATE TABLE runtime_outbox (completed INTEGER, attempts INTEGER, enqueued_at REAL)")
                conn.executemany("INSERT INTO runtime_outbox VALUES (?, ?, ?)",
                                 [(0, 3, time.time() - 1800), (0, 0, None), (1, 0, time.time())])
                conn.commit()
            finally:
                conn.close()
            with patch.dict(os.environ, {"ASSET_MONITOR_OUTBOX_STALE_MINUTES": "15"}):
                result = _outbox_observation(path)
        self.assertEqual(result[4], {"pending": 2, "repeated_failures": 1,
                                     "stale": 1, "age_unknown": 1})

    def test_outbox_migration_preserves_unknown_legacy_timestamps(self):
        from asset_discovery.runtime_discovery import _outbox_connection

        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "runtime_outbox.sqlite3")
            conn = sqlite3.connect(path)
            try:
                conn.execute("CREATE TABLE runtime_outbox (event_key TEXT PRIMARY KEY, payload TEXT NOT NULL, "
                             "completed INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0, "
                             "last_error TEXT)")
                conn.execute("INSERT INTO runtime_outbox (event_key, payload) VALUES ('old', '{}')")
                conn.commit()
            finally:
                conn.close()
            with _outbox_connection(directory) as migrated:
                self.assertIsNone(migrated.execute(
                    "SELECT enqueued_at FROM runtime_outbox WHERE event_key = 'old'"
                ).fetchone()[0])

    def test_outbox_event_references_and_resolution(self):
        import json
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "outbox.sqlite3")
            conn = sqlite3.connect(path)
            try:
                conn.execute("CREATE TABLE runtime_outbox (event_key TEXT, payload TEXT, completed INTEGER, "
                             "attempts INTEGER, enqueued_at REAL)")
                conn.execute("INSERT INTO runtime_outbox VALUES (?, ?, 0, 4, ?)",
                             ("event-1", json.dumps({"dag_id": "source", "dag_run_id": "run",
                                                    "event": {"asset_name": "asset"}}), time.time() - 1800))
                conn.commit()
                pending = _outbox_event_observations(path, set())
                self.assertEqual(pending[0][4]["asset_name"], "asset")
                self.assertTrue(pending[0][4]["stale"])
                self.assertTrue(pending[0][4]["repeated_failure"])
                conn.execute("UPDATE runtime_outbox SET completed = 1")
                conn.commit()
                cleared = _outbox_event_observations(path, {pending[0][0]})
                self.assertFalse(cleared[0][3])
                self.assertEqual(_outbox_event_observations(path, set()), [])
            finally:
                conn.close()

    def test_registry_reconciliation_is_asset_scoped_and_fresh(self):
        now = datetime.now(timezone.utc)
        evidence = {
            "result": {"findings": [{
                "kind": "MISSING", "asset_name": "asset.csv", "source_task": "produce",
                "reason": "Not registered",
            }]},
            "declarations": [{"asset_name": "asset.csv"}],
            "observations": [{"asset_name": "asset.csv"}],
        }
        cursor = unittest.mock.Mock()
        cursor.fetchall.side_effect = [[{
            "reconciliation_id": 5, "dag_id": "source", "dag_run_id": "run",
            "result": evidence, "checked_at": now, "fresh": True,
        }], []]
        result = _registry_reconciliation_observations(cursor, 15)
        self.assertEqual(len(result), 1)
        self.assertTrue(result[0][3])
        self.assertEqual(result[0][4]["asset_name"], "asset.csv")
        self.assertEqual(result[0][4]["reconciliation_id"], 5)

    def test_stale_registry_evidence_stays_active_until_fresh_clear_check(self):
        now = datetime.now(timezone.utc)
        stale = {
            "reconciliation_id": 5, "dag_id": "source", "dag_run_id": "run",
            "result": {"result": {"findings": []}, "declarations": [{"asset_name": "asset.csv"}],
                       "observations": [{"asset_name": "asset.csv"}]},
            "checked_at": now - timedelta(minutes=30), "fresh": False,
        }
        cursor = unittest.mock.Mock()
        cursor.fetchall.side_effect = [[stale], []]
        pending = _registry_reconciliation_observations(cursor, 15)
        self.assertTrue(pending[0][3])
        self.assertFalse(pending[0][4]["fresh"])

        cleared = dict(stale, reconciliation_id=6, checked_at=now, fresh=True)
        cleared["result"] = {"result": {"findings": []},
                             "declarations": [{"asset_name": "asset.csv"}],
                             "observations": [{"asset_name": "asset.csv"}]}
        cursor.fetchall.side_effect = [[cleared], [{
            "condition_key": pending[0][0], "details": pending[0][4],
        }]]
        current = _registry_reconciliation_observations(cursor, 15)
        self.assertEqual(current[0][0], pending[0][0])
        self.assertFalse(current[0][3])

    @patch("asset_registry.monitoring._record_outage")
    @patch("asset_registry.monitoring.collect_observations",
           side_effect=psycopg2.OperationalError("connection unavailable"))
    def test_database_failure_is_spooled_and_propagated(self, _collect, spool):
        with self.assertRaises(psycopg2.OperationalError):
            run_monitoring()
        spool.assert_called_once_with()

    def test_monitoring_endpoints_require_credentials(self):
        client = TestClient(app)
        self.addCleanup(app.dependency_overrides.clear)
        self.assertEqual(client.get("/monitoring/health").status_code, 401)
        self.assertEqual(client.get("/monitoring/alerts").status_code, 401)
        self.assertEqual(client.post("/monitoring/alerts/1/acknowledge").status_code, 401)

    @patch.dict(os.environ, {"AIRFLOW_API_URL": "http://airflow:8080"})
    @patch("asset_registry.api._is_registry_operator", return_value=False)
    @patch("asset_registry.api.requests.get")
    def test_viewer_cannot_acknowledge(self, get, _membership):
        from fastapi.security import HTTPBasicCredentials

        app.dependency_overrides[require_registry_auth] = lambda: HTTPBasicCredentials(
            username="viewer", password="test-password"
        )
        self.addCleanup(app.dependency_overrides.clear)
        get.return_value.status_code = 200
        get.return_value.json.return_value = {"roles": [{"name": "Viewer"}]}
        response = TestClient(app).post("/monitoring/alerts/1/acknowledge")
        self.assertEqual(response.status_code, 403)

    @patch.dict(os.environ, {"AIRFLOW_API_URL": "http://airflow:8080"})
    @patch("asset_registry.api.requests.get")
    def test_operator_role_passes_role_check(self, get):
        from fastapi.security import HTTPBasicCredentials
        from asset_registry.api import require_registry_operator

        get.return_value.status_code = 200
        get.return_value.json.return_value = {"roles": [{"name": "Operator"}]}
        credentials = HTTPBasicCredentials(username="operator", password="test-password")
        self.assertIs(require_registry_operator(credentials), credentials)
