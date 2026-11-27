import unittest
from unittest.mock import MagicMock, patch
from types import SimpleNamespace

from scheduling.validation import validate_activation


class TestActivationValidation(unittest.TestCase):
    def setUp(self):
        self.mock_conn = MagicMock()
        self.mock_cur = MagicMock()
        self.mock_conn.__enter__.return_value = self.mock_conn
        self.mock_conn.cursor.return_value.__enter__.return_value = self.mock_cur
        self.mock_cur.fetchone.return_value = {"status": "PRODUCED"}

    @patch("scheduling.validation.DagBag")
    @patch("scheduling.validation.conf.get", return_value="/configured/airflow/dags")
    @patch("scheduling.validation.get_db_connection")
    def test_uses_airflow_configured_dag_folder(
        self, mock_get_conn, mock_dags_folder, mock_dagbag
    ):
        mock_get_conn.return_value = self.mock_conn
        mock_dagbag.return_value.dags = {
            "downstream_processing_pipeline": MagicMock()
        }

        result = validate_activation("iris.csv", "downstream_processing_pipeline")

        self.assertEqual(result, (True, "VALID"))
        mock_dags_folder.assert_called_once_with("core", "dags_folder")
        mock_dagbag.assert_called_once_with(
            dag_folder="/configured/airflow/dags"
        )

    @patch("scheduling.validation.DagBag")
    @patch("scheduling.validation.conf.get", return_value="/configured/airflow/dags")
    @patch("scheduling.validation.get_db_connection")
    def test_reports_missing_target_from_configured_dag_folder(
        self, mock_get_conn, _mock_dags_folder, mock_dagbag
    ):
        mock_get_conn.return_value = self.mock_conn
        mock_dagbag.return_value.dags = {}

        result = validate_activation("iris.csv", "missing_pipeline")

        self.assertEqual(result, (False, "TARGET_DAG_NOT_FOUND"))

    @patch("scheduling.validation.DagBag")
    @patch("scheduling.validation.conf.get", return_value="/configured/airflow/dags")
    @patch("scheduling.validation.get_db_connection")
    def test_requires_all_dependencies_from_same_run(self, get_conn, _conf, dagbag):
        get_conn.return_value = self.mock_conn
        dagbag.return_value.dags = {"target": SimpleNamespace(consumes_assets=["a", "b"])}
        self.mock_cur.fetchone.return_value = {"status": "FAILED"}
        assets = [{"asset_name": name, "source_dag": "source"} for name in ("a", "b")]
        events = [{"asset_name": name, "source_dag": "source", "runtime_status": "produced", "event_id": i}
                  for i, name in enumerate(("a", "b"), 1)]
        for records, expected in (
            (events, (True, "VALID")),
            (events[:1], (False, "MISSING_RUN_EVENT")),
            ([events[0], dict(events[1], runtime_status="failed")], (False, "UPSTREAM_NOT_READY")),
            ([events[0], dict(events[1], source_dag=None)], (False, "VERIFICATION_REQUIRED")),
            ([events[0], dict(events[1], source_dag="other")], (False, "VERIFICATION_REQUIRED")),
        ):
            with self.subTest(expected=expected, records=records):
                self.mock_cur.fetchall.side_effect = [[], assets, records]
                self.assertEqual(validate_activation("a", "target", "source-run"), expected)

    @patch("scheduling.validation.DagBag")
    @patch("scheduling.validation.conf.get", return_value="/configured/airflow/dags")
    @patch("scheduling.validation.get_db_connection")
    def test_does_not_correlate_independent_source_dags(self, get_conn, _conf, dagbag):
        get_conn.return_value = self.mock_conn
        dagbag.return_value.dags = {"target": SimpleNamespace(consumes_assets=["a", "b"])}
        self.mock_cur.fetchall.side_effect = [
            [], [{"asset_name": "a", "source_dag": "source-a"},
                 {"asset_name": "b", "source_dag": "source-b"}],
            [{"asset_name": "a", "source_dag": "source-a", "runtime_status": "produced", "event_id": 1},
             {"asset_name": "b", "source_dag": "source-b", "runtime_status": "produced", "event_id": 2}],
        ]
        self.assertEqual(validate_activation("a", "target", "same-run-id"),
                         (False, "VERIFICATION_REQUIRED"))
