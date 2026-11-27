import unittest
from unittest.mock import patch, MagicMock
from repair.activation_repair import (
    find_failed_activations,
    find_missed_activations,
    check_repair_eligibility,
    repair_activation,
    record_repair_event,
    describe_repair,
    get_repair_history,
    get_repair_candidates
)

class TestActivationRepair(unittest.TestCase):
    def setUp(self):
        self.mock_conn = MagicMock()
        self.mock_cur = MagicMock()
        self.mock_conn.__enter__.return_value = self.mock_conn
        self.mock_conn.cursor.return_value.__enter__.return_value = self.mock_cur

    @patch('repair.activation_repair.get_db_connection', side_effect=RuntimeError('database unavailable'))
    def test_repair_queries_propagate_database_errors(self, mock_get_conn):
        for query in (find_failed_activations, find_missed_activations, get_repair_history):
            with self.subTest(query=query.__name__):
                with self.assertRaisesRegex(RuntimeError, 'database unavailable'):
                    query()

    @patch('repair.activation_repair.find_failed_activations')
    @patch('repair.activation_repair.find_missed_activations', return_value=[{"issue": "MISSED"}])
    def test_only_missed_activations_are_repair_candidates(self, mock_missed, mock_failed):
        self.assertEqual(get_repair_candidates(), [{"issue": "MISSED"}])
        mock_missed.assert_called_once()
        mock_failed.assert_not_called()

    @patch('repair.activation_repair.get_db_connection')
    def test_find_failed_activations(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchall.return_value = [{
            "trigger_id": 1,
            "asset_name": "customer_data.csv",
            "target_dag_id": "downstream_processing_pipeline",
            "source_run_id": "run_1",
            "trigger_status": "FAILED",
            "runtime_status": "produced"
        }]
        
        failed = find_failed_activations()
        self.assertEqual(len(failed), 1)
        self.assertEqual(failed[0]['issue'], 'FAILED')

    @patch('repair.activation_repair.DagBag')
    @patch('repair.activation_repair.find_downstream_dags')
    @patch('repair.activation_repair.get_db_connection')
    def test_find_missed_activations(self, mock_get_conn, mock_find_dags, mock_dagbag):
        mock_get_conn.return_value = self.mock_conn
        mock_find_dags.return_value = ['downstream_processing_pipeline']
        
        # Mock produced events
        self.mock_cur.fetchall.return_value = [{
            "asset_id": 1,
            "asset_name": "customer_data.csv",
            "dag_run_id": "run_2",
            "runtime_status": "produced"
        }]
        # Mock trigger lookup returning None (missed)
        self.mock_cur.fetchone.return_value = None
        
        missed = find_missed_activations()
        self.assertEqual(len(missed), 1)
        self.assertEqual(missed[0]['issue'], 'MISSED')
        mock_find_dags.assert_called_once_with("customer_data.csv", dagbag=mock_dagbag.return_value)
        mock_dagbag.assert_called_once()

    @patch('repair.activation_repair.DagBag')
    @patch('repair.activation_repair.find_downstream_dags', return_value=[])
    @patch('repair.activation_repair.get_db_connection')
    def test_multiple_assets_share_one_dag_snapshot(self, mock_get_conn, mock_find_dags, mock_dagbag):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchall.return_value = [
            {"asset_id": 1, "asset_name": "a.csv", "dag_run_id": "run", "runtime_status": "produced"},
            {"asset_id": 2, "asset_name": "b.csv", "dag_run_id": "run", "runtime_status": "produced"},
        ]
        self.assertEqual(find_missed_activations(), [])
        mock_dagbag.assert_called_once()
        self.assertEqual(mock_find_dags.call_count, 2)
        for call in mock_find_dags.call_args_list:
            self.assertIs(call.kwargs["dagbag"], mock_dagbag.return_value)

    @patch('repair.activation_repair.DagBag')
    @patch('repair.activation_repair.find_downstream_dags')
    @patch('repair.activation_repair.get_db_connection')
    def test_repaired_activation_is_not_a_missed_candidate(self, mock_get_conn, mock_find_dags, _dagbag):
        mock_get_conn.return_value = self.mock_conn
        mock_find_dags.return_value = ['downstream_processing_pipeline']
        self.mock_cur.fetchall.return_value = [{
            "asset_id": 1, "asset_name": "iris.csv", "dag_run_id": "run_2",
            "runtime_status": "produced",
        }]
        self.mock_cur.fetchone.side_effect = [None, {"repair_id": 1}]

        self.assertEqual(find_missed_activations(), [])

    @patch('repair.activation_repair.find_downstream_dags')
    @patch('repair.activation_repair.get_db_connection')
    def test_eligibility_produced_asset(self, mock_get_conn, mock_find_dags):
        mock_get_conn.return_value = self.mock_conn
        mock_find_dags.return_value = ['downstream_processing_pipeline']
        
        # asset event fetch
        # repair event fetch
        # trigger event fetch
        self.mock_cur.fetchone.side_effect = [
            {"asset_id": 1, "runtime_status": "produced"}, # asset event
            None, # repair record (not already repaired)
            None  # trigger record (no successful trigger)
        ]
        
        status, msg = check_repair_eligibility("customer_data.csv", "downstream_processing_pipeline", "run_1")
        self.assertEqual(status, "REPAIR_REQUIRED")

    @patch('repair.activation_repair.get_db_connection')
    def test_eligibility_failed_upstream_asset(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        
        self.mock_cur.fetchone.return_value = {"asset_id": 1, "runtime_status": "failed"}
        
        status, msg = check_repair_eligibility("customer_data.csv", "downstream_processing_pipeline", "run_1")
        self.assertEqual(status, "NOT_ELIGIBLE")
        self.assertIn("not successfully produced", msg)

    @patch('repair.activation_repair.find_downstream_dags')
    @patch('repair.activation_repair.get_db_connection')
    def test_eligibility_already_repaired(self, mock_get_conn, mock_find_dags):
        mock_get_conn.return_value = self.mock_conn
        mock_find_dags.return_value = ['downstream_processing_pipeline']
        
        self.mock_cur.fetchone.side_effect = [
            {"asset_id": 1, "runtime_status": "produced"},
            {"repair_status": "REPAIRED"}, # repair record exists
            None 
        ]
        
        status, msg = check_repair_eligibility("customer_data.csv", "downstream_processing_pipeline", "run_1")
        self.assertEqual(status, "ALREADY_REPAIRED")

    @patch('repair.activation_repair.find_downstream_dags')
    @patch('repair.activation_repair.get_db_connection')
    def test_existing_trigger_is_not_a_missed_activation(self, mock_get_conn, mock_find_dags):
        mock_get_conn.return_value = self.mock_conn
        mock_find_dags.return_value = ['downstream_processing_pipeline']
        for trigger_status in ('TRIGGERED', 'FAILED', 'NOT_TRIGGERED'):
            with self.subTest(trigger_status=trigger_status):
                self.mock_cur.fetchone.side_effect = [
                    {"asset_id": 1, "runtime_status": "produced"},
                    None,
                    {"trigger_id": 1, "trigger_status": trigger_status},
                ]
                status, _ = check_repair_eligibility(
                    "customer_data.csv", "downstream_processing_pipeline", "run_1"
                )
                self.assertEqual(status, "NOT_ELIGIBLE")

    def test_direct_execution_and_history_writes_are_disabled(self):
        for issue in ("MISSED", "FAILED"):
            with self.subTest(issue=issue):
                with self.assertRaisesRegex(RuntimeError, "authenticated Admin"):
                    repair_activation("iris.csv", "target", "source", original_issue=issue)
        with self.assertRaisesRegex(RuntimeError, "authenticated repair API"):
            record_repair_event(None, "iris.csv", "target", "source", "REPAIRED", "MISSED", "run", None)

    def test_legacy_repaired_is_not_execution_verified(self):
        legacy = describe_repair({"repair_status": "REPAIRED", "requested_by": None})
        self.assertTrue(legacy["legacy_submission_only"])
        self.assertFalse(legacy["execution_verified"])
        verified = describe_repair({"repair_status": "REPAIRED", "requested_by": "admin",
                                    "target_state": "success", "state_checked_at": "checked"})
        self.assertTrue(verified["execution_verified"])
        self.assertFalse(verified["legacy_submission_only"])

if __name__ == '__main__':
    unittest.main()
