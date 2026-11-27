import unittest
from unittest.mock import MagicMock, patch

from fastapi.security import HTTPBasicCredentials
from fastapi.testclient import TestClient

from asset_registry.api import app, require_registry_admin, require_registry_auth
from asset_registry.version_integrity import assess_version_gap, get_version_integrity


class VersionIntegrityTests(unittest.TestCase):
    def setUp(self):
        self.conn = MagicMock()
        self.conn.__enter__.return_value = self.conn
        self.cur = self.conn.cursor.return_value.__enter__.return_value

    @patch("asset_registry.version_integrity.get_db_connection")
    def test_missing_asset_returns_none(self, db):
        db.return_value = self.conn
        self.cur.fetchone.return_value = None
        self.assertIsNone(get_version_integrity("missing"))

    @patch("asset_registry.version_integrity.get_db_connection")
    def test_assessment_is_appended_without_inserting_a_snapshot(self, db):
        db.return_value = self.conn
        self.cur.fetchone.side_effect = [
            {"asset_id": 1, "version": 2}, None,
            {"assessment_id": 4, "version": 1, "assessment": "RECOVERABLE"},
        ]
        result = assess_version_gap("a", 1, "RECOVERABLE", "Verified archive reference", "operator")
        self.assertEqual(result["assessment_id"], 4)
        statements = [call.args[0] for call in self.cur.execute.call_args_list]
        self.assertTrue(any("INSERT INTO asset_version_gap_assessments" in sql for sql in statements))
        self.assertFalse(any("INSERT INTO asset_versions" in sql for sql in statements))

    @patch("asset_registry.version_integrity.get_db_connection")
    def test_existing_snapshot_cannot_be_assessed_as_missing(self, db):
        db.return_value = self.conn
        self.cur.fetchone.side_effect = [{"asset_id": 1, "version": 2}, {"exists": 1}]
        with self.assertRaisesRegex(ValueError, "already exists"):
            assess_version_gap("a", 1, "PERMANENTLY_UNAVAILABLE", "Checked archives", "operator")

    def test_evidence_and_assessor_are_required(self):
        with self.assertRaises(ValueError):
            assess_version_gap("a", 1, "RECOVERABLE", " ", "operator")
        with self.assertRaises(ValueError):
            assess_version_gap("a", 1, "RECOVERABLE", "archive", "")


class VersionIntegrityAPITests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)
        self.addCleanup(app.dependency_overrides.clear)

    def test_integrity_requires_authentication(self):
        self.assertEqual(self.client.get("/assets/a/version-integrity").status_code, 401)

    @patch("asset_registry.version_integrity.get_version_integrity")
    def test_integrity_exposes_gap_status(self, lookup):
        app.dependency_overrides[require_registry_auth] = lambda: None
        lookup.return_value = {"asset_name": "a", "current_version": 2,
                               "gaps": [{"version": 1, "assessment": "REVIEW_REQUIRED"}]}
        response = self.client.get("/assets/a/version-integrity")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["gaps"][0]["assessment"], "REVIEW_REQUIRED")

    @patch("asset_registry.version_integrity.assess_version_gap")
    def test_admin_identity_is_recorded(self, assess):
        app.dependency_overrides[require_registry_auth] = lambda: None
        app.dependency_overrides[require_registry_admin] = lambda: HTTPBasicCredentials(
            username="operator", password="test"
        )
        assess.return_value = {"assessment_id": 1}
        response = self.client.post("/assets/a/version-gaps/1/assessments",
                                    json={"assessment": "RECOVERABLE", "evidence": "verified archive"})
        self.assertEqual(response.status_code, 201)
        assess.assert_called_once_with("a", 1, "RECOVERABLE", "verified archive", "operator")
        self.assertEqual(self.client.post("/assets/a/version-gaps/1/assessments",
                                          json={"assessment": "RECOVERABLE", "evidence": " "}).status_code, 422)


if __name__ == "__main__":
    unittest.main()
