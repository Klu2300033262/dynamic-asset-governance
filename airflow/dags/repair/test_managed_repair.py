import unittest
from unittest.mock import MagicMock, patch

from repair.managed_repair import _process_repair, _target_run_id, request_repair, RepairConflict


class ManagedRepairTests(unittest.TestCase):
    def setUp(self):
        self.conn = MagicMock()
        self.cur = self.conn.cursor.return_value.__enter__.return_value
        self.metadata = {"asset_name": "iris.csv", "asset_path": "iris.csv", "asset_type": "csv"}
        self.repair = {"repair_id": 1, "asset_name": "iris.csv", "target_dag_id": "target",
                       "source_run_id": "source", "source_dag": "producer",
                       "target_run_id": _target_run_id("iris.csv", "target", "source"),
                       "asset_metadata": self.metadata}

    @patch("asset_registry.operator_reviews.create_review_in_transaction")
    @patch("repair.managed_repair.activation_group_has_existing_work", return_value=False)
    @patch("repair.managed_repair.find_downstream_dags", return_value=["target"])
    @patch("repair.managed_repair.get_db_connection")
    def test_request_is_durable_and_records_requester(self, db, _dags, _group, create_review):
        db.return_value = self.conn
        self.cur.fetchone.side_effect = [
            {"asset_id": 1, "asset_name": "iris.csv", "asset_path": "iris.csv",
             "asset_type": "csv", "source_dag": "producer"},
            None, {"source_dag": "producer", "runtime_status": "produced"}, None,
            {"repair_id": 1, "repair_status": "REQUESTED", "target_run_id": self.repair["target_run_id"],
             "target_state": None},
        ]
        result = request_repair("iris.csv", "target", "source", "operator")
        self.assertEqual(result["repair_status"], "REQUESTED")
        self.assertEqual(create_review.call_args.args[1:4],
                         ("REPAIR_APPROVAL", 1, "WARNING"))
        inserts = [c for c in self.cur.execute.call_args_list if "INSERT INTO" in c.args[0]]
        self.assertEqual(len(inserts), 2)
        self.assertIn("operator", inserts[0].args[1])

    @patch("repair.managed_repair.find_downstream_dags", return_value=[])
    def test_wrong_dependency_is_rejected(self, _dags):
        with self.assertRaises(RepairConflict):
            request_repair("iris.csv", "target", "source", "operator")

    @patch("repair.managed_repair._set_status")
    @patch("airflow.models.DagRun.find")
    @patch("repair.managed_repair.get_db_connection")
    def test_submitted_success_is_verified_before_repaired(self, db, find, status):
        db.return_value = self.conn
        self.cur.fetchone.side_effect = [{"asset_name": "iris.csv"}, self.repair,
                                         {"repair_status": "REPAIR_SUBMITTED"}]
        find.return_value = [MagicMock(state="success", conf={"source_asset": "iris.csv",
                                                              "source_run_id": "source",
                                                              "asset_metadata": self.metadata})]
        _process_repair(1)
        status.assert_called_once_with(1, "REPAIRED", "success")

    @patch("repair.managed_repair._set_status")
    @patch("airflow.models.DagRun.find")
    @patch("repair.managed_repair.get_db_connection")
    def test_failed_downstream_is_not_marked_repaired(self, db, find, status):
        db.return_value = self.conn
        self.cur.fetchone.side_effect = [{"asset_name": "iris.csv"}, self.repair,
                                         {"repair_status": "REPAIR_SUBMITTED"}]
        find.return_value = [MagicMock(state="failed", conf={"source_asset": "iris.csv",
                                                             "source_run_id": "source",
                                                             "asset_metadata": self.metadata})]
        _process_repair(1)
        status.assert_called_once_with(1, "FAILED", "failed", "Downstream DagRun failed.")

    @patch("repair.managed_repair.trigger_downstream_dag")
    @patch("repair.managed_repair.filter_reviewed_historical_runs", return_value=[])
    @patch("repair.managed_repair.local_dag_runs", return_value=[])
    @patch("repair.managed_repair.find_downstream_dags", return_value=["target"])
    @patch("scheduling.validation.validate_activation", return_value=(True, "VALID"))
    @patch("airflow.models.DagRun.find", return_value=[MagicMock(state="success")])
    @patch("repair.managed_repair._set_status")
    @patch("repair.managed_repair.get_db_connection")
    def test_new_request_is_submitted_not_repaired(self, db, status, _source, _valid, _find, _runs,
                                                    _filter, trigger):
        db.return_value = self.conn
        self.cur.fetchone.side_effect = [
            {"asset_name": "iris.csv"}, self.repair, {"repair_status": "REQUESTED"},
            {"source_dag": "producer", "asset_source_dag": "producer", "runtime_status": "produced"}, None,
        ]
        trigger.return_value = (self.repair["target_run_id"], None)
        _process_repair(1)
        self.assertEqual([c.args[1] for c in status.call_args_list],
                         ["VALIDATING", "EXECUTING", "REPAIR_SUBMITTED"])

    @patch("repair.managed_repair.trigger_downstream_dag")
    @patch("repair.managed_repair.filter_reviewed_historical_runs")
    @patch("repair.managed_repair.local_dag_runs", return_value=[])
    @patch("repair.managed_repair.find_downstream_dags", return_value=["target"])
    @patch("scheduling.validation.validate_activation", return_value=(True, "VALID"))
    @patch("airflow.models.DagRun.find", return_value=[MagicMock(state="success")])
    @patch("repair.managed_repair._set_status")
    @patch("repair.managed_repair.get_db_connection")
    def test_interrupted_confirmation_recovers_only_exact_run(
            self, db, status, _source, _valid, _find, _runs, filtered, trigger):
        db.return_value = self.conn
        expected = {"source_asset": "iris.csv", "source_run_id": "source",
                    "asset_metadata": self.metadata}
        for conf, outcome in ((expected, "REPAIR_SUBMITTED"),
                              (dict(expected, asset_metadata={}), "VERIFICATION_REQUIRED")):
            with self.subTest(outcome=outcome):
                self.cur.fetchone.side_effect = [
                    {"asset_name": "iris.csv"}, self.repair, {"repair_status": "EXECUTING"},
                    {"source_dag": "producer", "asset_source_dag": "producer",
                     "runtime_status": "produced"}, None,
                ]
                filtered.return_value = [{"dag_run_id": self.repair["target_run_id"],
                                          "state": "running", "conf": conf}]
                status.reset_mock()
                _process_repair(1)
                self.assertEqual(status.call_args.args[1], outcome)
                trigger.assert_not_called()

    @patch("repair.managed_repair.trigger_downstream_dag", return_value=(None, "temporary timeout"))
    @patch("repair.managed_repair.filter_reviewed_historical_runs", return_value=[])
    @patch("repair.managed_repair.local_dag_runs", return_value=[])
    @patch("repair.managed_repair.find_downstream_dags", return_value=["target"])
    @patch("scheduling.validation.validate_activation", return_value=(True, "VALID"))
    @patch("airflow.models.DagRun.find", return_value=[MagicMock(state="success")])
    @patch("repair.managed_repair._set_status")
    @patch("repair.managed_repair.get_db_connection")
    def test_uncertain_trigger_failure_leaves_recoverable_executing_state(
            self, db, status, _source, _valid, _find, _runs, _filter, _trigger):
        db.return_value = self.conn
        self.cur.fetchone.side_effect = [
            {"asset_name": "iris.csv"}, self.repair, {"repair_status": "REQUESTED"},
            {"source_dag": "producer", "asset_source_dag": "producer",
             "runtime_status": "produced"}, None,
        ]
        with self.assertRaisesRegex(RuntimeError, "requires retry"):
            _process_repair(1)
        self.assertEqual([c.args[1] for c in status.call_args_list], ["VALIDATING", "EXECUTING"])
