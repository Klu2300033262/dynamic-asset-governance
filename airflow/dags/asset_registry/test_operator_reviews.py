import os
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import psycopg2
from fastapi.security import HTTPBasicCredentials
from fastapi.testclient import TestClient

from asset_registry.api import app, require_registry_auth
from asset_registry.operator_reviews import assign_review, create_review, decide_review, review_history


class ReviewAuthorizationTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)
        self.addCleanup(app.dependency_overrides.clear)

    def test_anonymous_cannot_read_or_decide(self):
        self.assertEqual(self.client.get("/governance/reviews").status_code, 401)
        self.assertEqual(self.client.post("/governance/reviews/1/decisions",
                                         json={"decision": "APPROVED", "reason": "reviewed"}).status_code, 401)

    @patch.dict(os.environ, {"AIRFLOW_API_URL": "http://airflow:8080"})
    @patch("asset_registry.api._is_registry_operator", return_value=False)
    @patch("asset_registry.api.requests.get")
    def test_viewer_cannot_create_or_decide(self, get, _membership):
        app.dependency_overrides[require_registry_auth] = lambda: HTTPBasicCredentials(
            username="viewer", password="test")
        get.return_value.status_code = 403
        self.assertEqual(self.client.post("/governance/reviews", json={
            "review_type": "ALERT", "source_id": 1, "reason": "review"}).status_code, 403)
        self.assertEqual(self.client.post("/governance/reviews/1/decisions", json={
            "decision": "APPROVED", "reason": "review"}).status_code, 403)

    @patch.dict(os.environ, {"AIRFLOW_API_URL": "http://airflow:8080"})
    @patch("asset_registry.api._is_registry_operator", return_value=True)
    @patch("asset_registry.api.requests.get")
    def test_operator_cannot_approve_or_assign_others(self, get, _membership):
        app.dependency_overrides[require_registry_auth] = lambda: HTTPBasicCredentials(
            username="operator", password="test")
        get.return_value.status_code = 403
        self.assertEqual(self.client.post("/governance/reviews/1/decisions", json={
            "decision": "APPROVED", "reason": "review"}).status_code, 403)
        self.assertEqual(self.client.post("/governance/reviews/1/assign", json={
            "assigned_to": "other", "reason": "review"}).status_code, 403)

    @patch.dict(os.environ, {"AIRFLOW_API_URL": "http://airflow:8080"})
    @patch("asset_registry.api._is_registry_operator", return_value=True)
    @patch("asset_registry.api.requests.get")
    def test_revoked_credentials_never_use_membership_fallback(self, get, membership):
        from fastapi import HTTPException
        from asset_registry.api import require_registry_operator
        get.return_value.status_code = 401
        with self.assertRaises(HTTPException):
            require_registry_operator(HTTPBasicCredentials(username="operator", password="test"))
        membership.assert_not_called()

    def test_unverified_review_types_cannot_be_approved(self):
        from asset_registry.operator_reviews import _assert_current
        for review_type in ("HISTORICAL_RUN", "REPAIR_APPROVAL",
                            "REGISTRATION_CONFLICT", "DEPENDENCY_FAILURE", "ALERT"):
            with self.subTest(review_type=review_type), self.assertRaises(ValueError):
                _assert_current(review_type, 1, {})

    def test_scheduler_review_requires_latest_fresh_finding(self):
        from asset_registry.operator_reviews import _assert_current
        evidence = {"latest_finding_id": 7, "fresh": True, "result": {"state": "MISSED"}}
        _assert_current("RECONCILIATION", 7, evidence)
        with self.assertRaisesRegex(ValueError, "stale"):
            _assert_current("RECONCILIATION", 6, evidence)
        with self.assertRaisesRegex(ValueError, "stale"):
            _assert_current("RECONCILIATION", 7, dict(evidence, fresh=False))


@unittest.skipUnless(os.environ.get("RUN_OPERATOR_REVIEW_DB_TESTS") == "1",
                     "Set RUN_OPERATOR_REVIEW_DB_TESTS=1 for isolated PostgreSQL tests")
class ReviewPostgresTests(unittest.TestCase):
    def setUp(self):
        from asset_registry.database import get_db_connection
        self.conn = get_db_connection()
        self.addCleanup(self.conn.close)
        with self.conn:
            with self.conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO monitoring_alerts
                        (condition_key, component, severity, status, details)
                    VALUES (%s, 'review_test', 'WARNING', 'OPEN', %s::jsonb) RETURNING alert_id
                """, ("review_test_" + uuid.uuid4().hex,
                      '{"asset_name":"isolated_review_asset","target_dag_id":"isolated_review_dag"}'))
                self.alert_id = cur.fetchone()["alert_id"]
                cur.execute("INSERT INTO monitoring_alert_history (alert_id, status, actor) "
                            "VALUES (%s, 'OPEN', 'isolated_test')", (self.alert_id,))
        self.addCleanup(self.resolve_fixture)

    def resolve_fixture(self):
        from asset_registry.monitoring import record_cycle
        with self.conn.cursor() as cur:
            cur.execute("SELECT condition_key, component, severity, status, details "
                        "FROM monitoring_alerts WHERE alert_id = %s", (self.alert_id,))
            row = cur.fetchone()
        if row["status"] != "RESOLVED":
            record_cycle([(row["condition_key"], row["component"], row["severity"], False, row["details"])])

    def create(self):
        return create_review("ALERT", self.alert_id, "WARNING", "test_operator", "isolated test")

    def test_idempotent_creation_assignment_and_decision(self):
        row = self.create()
        review_id = row["review_id"]
        self.assertEqual(self.create()["review_id"], review_id)
        assign_review(review_id, "test_operator", "test_operator", "investigate")
        assign_review(review_id, "test_operator", "test_operator", "investigate")
        with self.assertRaisesRegex(ValueError, "Alert approval is disabled"):
            decide_review(review_id, "APPROVED", "test_admin", "evidence reviewed")
        decide_review(review_id, "REJECTED", "test_admin", "evidence reviewed")
        self.assertEqual([x["action"] for x in review_history(review_id)],
                         ["OPEN", "IN_REVIEW", "REJECTED"])
        with self.assertRaises(ValueError):
            decide_review(review_id, "REJECTED", "test_admin", "conflict")
        with self.assertRaises(psycopg2.Error):
            with self.conn:
                with self.conn.cursor() as cur:
                    cur.execute("UPDATE operator_review_history SET reason = 'changed' WHERE review_id = %s",
                                (review_id,))

    def test_stale_evidence_rejects_approval(self):
        review_id = self.create()["review_id"]
        with self.conn:
            with self.conn.cursor() as cur:
                cur.execute("UPDATE monitoring_alerts SET status = 'RESOLVED', "
                            "resolved_at = clock_timestamp() WHERE alert_id = %s",
                            (self.alert_id,))
                cur.execute("INSERT INTO monitoring_alert_history (alert_id, status, actor) "
                            "VALUES (%s, 'RESOLVED', 'isolated_test')", (self.alert_id,))
        with self.assertRaises(ValueError):
            decide_review(review_id, "APPROVED", "test_admin", "stale")
        self.assertEqual(decide_review(review_id, "REJECTED", "test_admin", "stale")["status"], "REJECTED")

    def test_concurrent_conflicting_decisions(self):
        review_id = self.create()["review_id"]

        def decide(decision):
            try:
                return decide_review(review_id, decision, "test_admin", decision)["status"]
            except ValueError:
                return "CONFLICT"

        with ThreadPoolExecutor(max_workers=2) as executor:
            outcomes = list(executor.map(decide, ("APPROVED", "REJECTED")))
        self.assertEqual(outcomes.count("CONFLICT"), 1)
        self.assertEqual(len(review_history(review_id)), 2)

    def test_outbox_event_alert_is_deduplicated_and_resolved(self):
        import json
        import sqlite3
        import tempfile
        import time
        from asset_registry.monitoring import _outbox_event_observations, record_cycle
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "outbox.sqlite3")
            sqlite = sqlite3.connect(path)
            try:
                sqlite.execute("CREATE TABLE runtime_outbox (event_key TEXT, payload TEXT, completed INTEGER, "
                               "attempts INTEGER, enqueued_at REAL)")
                sqlite.execute("INSERT INTO runtime_outbox VALUES (?, ?, 0, 3, ?)",
                               (uuid.uuid4().hex,
                                json.dumps({"dag_id": "test_source", "dag_run_id": "test_run",
                                            "event": {"asset_name": "test_asset"}}), time.time() - 1800))
                sqlite.commit()
                observation = _outbox_event_observations(path, set())[0]
                record_cycle([observation])
                record_cycle([observation])
                with self.conn.cursor() as cur:
                    cur.execute("SELECT alert_id FROM monitoring_alerts WHERE condition_key = %s",
                                (observation[0],))
                    alerts = cur.fetchall()
                self.assertEqual(len(alerts), 1)
                sqlite.execute("UPDATE runtime_outbox SET completed = 1")
                sqlite.commit()
                record_cycle(_outbox_event_observations(path, {observation[0]}))
                with self.conn.cursor() as cur:
                    cur.execute("SELECT status FROM monitoring_alerts WHERE alert_id = %s",
                                (alerts[0]["alert_id"],))
                    self.assertEqual(cur.fetchone()["status"], "RESOLVED")
            finally:
                sqlite.close()
