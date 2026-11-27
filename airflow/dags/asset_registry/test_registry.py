import os
import unittest
from unittest.mock import patch, MagicMock
from datetime import datetime

# Import registry modules
from asset_registry.database import get_db_connection, init_db
from asset_registry.registry import (
    register_asset,
    get_asset,
    get_all_assets,
    update_asset_status,
    update_asset_version,
    register_runtime_event,
    get_asset_events,
    register_dependency,
    get_asset_versions,
    get_asset_version
)

class TestRegistry(unittest.TestCase):
    def setUp(self):
        # Configure mock connection and cursor
        self.mock_conn = MagicMock()
        self.mock_cur = MagicMock()
        self.mock_conn.cursor.return_value.__enter__.return_value = self.mock_cur

    @patch('asset_registry.registry.get_db_connection')
    def test_static_registration_rejects_another_dag_owner(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchone.return_value = {"source_dag": "first_dag"}
        with self.assertRaisesRegex(ValueError, "already registered to another DAG"):
            register_asset({"asset_name": "same.csv", "source_dag": "second_dag"},
                           enforce_source_ownership=True)
        self.mock_conn.rollback.assert_called_once()
        self.assertFalse(any("UPDATE assets" in call.args[0]
                             for call in self.mock_cur.execute.call_args_list))

    @patch('asset_registry.registry.get_db_connection')
    def test_registration_status_only_update_creates_snapshot(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        asset = {"asset_id": 1, "asset_name": "a", "asset_path": "p", "asset_type": "csv",
                 "source_dag": "d", "source_task": "t", "discovery_type": "static",
                 "status": "REGISTERED", "version": 1}
        self.mock_cur.fetchone.return_value = asset
        register_asset(dict(asset, status="FAILED"))
        snapshot = next(call for call in self.mock_cur.execute.call_args_list
                        if "INSERT INTO asset_versions" in call.args[0])
        self.assertEqual(snapshot.args[1][1:4], (2, "FAILED", "status_update"))

    @patch('asset_registry.registry.get_db_connection')
    def test_manual_version_cannot_skip_or_rewind(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchone.return_value = {"asset_id": 1, "version": 3, "status": "REGISTERED"}
        with self.assertRaisesRegex(ValueError, "exactly one"):
            update_asset_version("a", 1)
        self.mock_conn.rollback.assert_called_once()

    @patch('asset_registry.registry.get_db_connection')
    def test_status_update_creates_new_snapshot(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchone.return_value = {"asset_id": 1, "version": 3, "status": "REGISTERED"}
        update_asset_status("a", "PRODUCED")
        snapshot = next(call for call in self.mock_cur.execute.call_args_list
                        if "INSERT INTO asset_versions" in call.args[0])
        self.assertEqual(snapshot.args[1][1:4], (4, "PRODUCED", "status_update"))

    @patch('asset_registry.registry.get_db_connection')
    def test_3_asset_can_be_inserted(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        
        # Mock cursor search returning None (new asset)
        self.mock_cur.fetchone.side_effect = [None, {"asset_id": 42}]
        
        asset = {
            "asset_name": "test_asset.csv",
            "asset_path": "data/test_asset.csv",
            "asset_type": "csv",
            "source_dag": "test_dag",
            "source_task": "test_task",
            "discovery_type": "static",
            "status": "REGISTERED"
        }
        
        asset_id = register_asset(asset)
        self.assertEqual(asset_id, 42)
        
        # Verify insert query was executed
        insert_calls = [call for call in self.mock_cur.execute.call_args_list if "INSERT INTO assets" in call[0][0]]
        self.assertEqual(len(insert_calls), 1)

    @patch('asset_registry.registry.get_db_connection')
    def test_4_duplicate_asset_does_not_create_duplicate_records(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        
        # Mock existing asset returned
        existing_record = {
            "asset_id": 42,
            "asset_name": "test_asset.csv",
            "asset_path": "data/test_asset.csv",
            "asset_type": "csv",
            "source_dag": "test_dag",
            "source_task": "test_task",
            "discovery_type": "static",
            "status": "REGISTERED",
            "version": 1
        }
        self.mock_cur.fetchone.return_value = existing_record
        
        asset = {
            "asset_name": "test_asset.csv",
            "asset_path": "data/test_asset.csv",
            "asset_type": "csv",
            "source_dag": "test_dag",
            "source_task": "test_task",
            "discovery_type": "static",
            "status": "REGISTERED"
        }
        
        asset_id = register_asset(asset)
        self.assertEqual(asset_id, 42)
        
        # Verify UPDATE was run but version stayed same (no meta change)
        update_calls = [call for call in self.mock_cur.execute.call_args_list if "UPDATE assets" in call[0][0]]
        self.assertEqual(len(update_calls), 1)
        self.assertEqual(update_calls[0][0][1][6], 1) # version parameter

        # Verify no snapshot was created because version didn't change
        snapshot_calls = [call for call in self.mock_cur.execute.call_args_list if "INSERT INTO asset_versions" in call[0][0]]
        self.assertEqual(len(snapshot_calls), 0)

    @patch('asset_registry.registry.get_db_connection')
    def test_5_existing_asset_can_be_updated(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        
        # Mock existing asset returned
        existing_record = {
            "asset_id": 42,
            "asset_name": "test_asset.csv",
            "asset_path": "data/test_asset.csv",
            "asset_type": "csv",
            "source_dag": "test_dag",
            "source_task": "test_task",
            "discovery_type": "static",
            "status": "REGISTERED",
            "version": 1
        }
        self.mock_cur.fetchone.return_value = existing_record
        
        # Change metadata path (should increment version)
        asset = {
            "asset_name": "test_asset.csv",
            "asset_path": "data/new_path.csv",
            "asset_type": "csv",
            "source_dag": "test_dag",
            "source_task": "test_task",
            "discovery_type": "static",
            "status": "REGISTERED"
        }
        
        asset_id = register_asset(asset)
        self.assertEqual(asset_id, 42)
        
        # Verify UPDATE incremented version to 2
        update_calls = [call for call in self.mock_cur.execute.call_args_list if "UPDATE assets" in call[0][0]]
        self.assertEqual(len(update_calls), 1)
        self.assertEqual(update_calls[0][0][1][6], 2) # version parameter is updated

    @patch('asset_registry.registry.get_db_connection')
    def test_6_asset_can_be_retrieved(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        expected_record = {"asset_id": 100, "asset_name": "retrieved_asset.csv"}
        self.mock_cur.fetchone.return_value = expected_record
        
        asset = get_asset("retrieved_asset.csv")
        self.assertEqual(asset["asset_id"], 100)
        self.assertEqual(asset["asset_name"], "retrieved_asset.csv")

    @patch('asset_registry.registry.get_db_connection')
    def test_7_8_runtime_event_can_be_inserted_and_linked(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        
        # Mock resolving asset_id = 42, inserting event returns event_id = 999, then getting status
        self.mock_cur.fetchone.side_effect = [{"asset_id": 42}, {"event_id": 999}, {"status": "REGISTERED", "version": 1}]
        
        event = {
            "asset_name": "test_asset.csv",
            "dag_run_id": "run_123",
            "task_id": "task_1",
            "event_type": "runtime",
            "runtime_status": "produced",
            "event_time": datetime.utcnow()
        }
        
        event_id = register_runtime_event(event)
        self.assertEqual(event_id, 999)
        
        # Verify insert event was executed
        event_calls = [call for call in self.mock_cur.execute.call_args_list if "INSERT INTO asset_events" in call[0][0]]
        self.assertEqual(len(event_calls), 1)
        self.assertEqual(event_calls[0][0][1][0], 42) # linked to correct asset_id

        # Verify asset status was updated to PRODUCED
        status_calls = [call for call in self.mock_cur.execute.call_args_list if "UPDATE assets SET status" in call[0][0]]
        self.assertEqual(len(status_calls), 1)
        self.assertEqual(status_calls[0][0][1][0], "PRODUCED")

    @patch('asset_registry.registry.get_db_connection')
    def test_9_dependency_records_can_be_inserted(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        
        # Mock resolving source_id = 10, target_id = 20, inserting dependency returns dependency_id = 7
        self.mock_cur.fetchone.side_effect = [{"asset_id": 10}, {"asset_id": 20}, {"dependency_id": 7}]
        
        res = register_dependency("source.csv", "target.csv", "produces")
        self.assertEqual(res["dependency_id"], 7)
        self.assertEqual(res["status"], "VALID")
        
        # Verify insert dependency was executed
        dep_calls = [call for call in self.mock_cur.execute.call_args_list if "INSERT INTO dependencies" in call[0][0]]
        self.assertEqual(len(dep_calls), 1)

    def test_1_database_connection_error_handling(self):
        # Verify that get_db_connection raises exception when config is invalid / database down
        with patch('psycopg2.connect', side_effect=Exception("Connection refused")):
            with self.assertRaises(Exception):
                get_db_connection()

    @patch('asset_registry.database.get_db_connection')
    def test_2_assets_table_initialization(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        init_db()
        # Verify table creation statements were executed
        create_calls = [call for call in self.mock_cur.execute.call_args_list if "CREATE TABLE" in call[0][0]]
        for table in ("assets", "asset_events", "asset_versions", "dependencies",
                      "trigger_events", "repair_events", "registry_reconciliations"):
            self.assertTrue(any(f"CREATE TABLE IF NOT EXISTS {table} " in call.args[0]
                                for call in create_calls), table)

    @patch('asset_registry.registry.get_db_connection')
    @patch('lineage.lineage.check_circular_dependency')
    def test_9b_dependency_validation_circular(self, mock_check_circle, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchone.side_effect = [{"asset_id": 1}, {"asset_id": 2}]
        mock_check_circle.return_value = True # simulate cycle
        
        res = register_dependency("source.csv", "target.csv")
        self.assertEqual(res["status"], "CIRCULAR_DEPENDENCY")
        self.assertIsNone(res["dependency_id"])

    @patch('asset_registry.registry.get_db_connection')
    @patch('lineage.lineage.check_circular_dependency')
    def test_9c_dependency_validation_duplicate(self, mock_check_circle, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        # fetchone for source, target, then INSERT returning nothing (duplicate ON CONFLICT)
        self.mock_cur.fetchone.side_effect = [{"asset_id": 1}, {"asset_id": 2}, None,
                                               {"dependency_type": "produces"}]
        mock_check_circle.return_value = False
        
        res = register_dependency("source.csv", "target.csv")
        self.assertEqual(res["status"], "DUPLICATE_DEPENDENCY")
        self.assertIsNone(res["dependency_id"])
        # Stage 4 Reconciliation still loads and reconciles successfully
        from asset_discovery.reconciliation import reconcile_assets
        static_assets = [{"asset_name": "test.csv", "asset_path": "a/b", "source_task": "t1"}]
        runtime_events = [{"dag_run_id": "r1", "assets": [{"asset_name": "test.csv", "source_task": "t1", "runtime_status": "produced"}]}]
        res = reconcile_assets(static_assets, runtime_events, "r1")
        self.assertEqual(res["overall_status"], "CONSISTENT")

    @patch('asset_registry.registry.get_db_connection')
    @patch('lineage.lineage.check_circular_dependency', return_value=False)
    def test_conflicting_dependency_type_is_rejected(self, _cycle, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchone.side_effect = [{"asset_id": 1}, {"asset_id": 2}, None,
                                               {"dependency_type": "depends_on"}]
        self.assertEqual(register_dependency("source.csv", "target.csv", "produces")["status"],
                         "CONFLICTING_DEPENDENCY")

    @patch('asset_registry.registry.get_db_connection')
    def test_11_first_version_creation(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchone.side_effect = [None, {"asset_id": 100}]
        
        asset = {"asset_name": "v1_asset.csv", "status": "REGISTERED"}
        register_asset(asset)
        
        snapshot_calls = [call for call in self.mock_cur.execute.call_args_list if "INSERT INTO asset_versions" in call[0][0]]
        self.assertEqual(len(snapshot_calls), 1)
        self.assertEqual(snapshot_calls[0][0][1][1], 1) # version = 1
        self.assertEqual(snapshot_calls[0][0][1][3], "registration")

    @patch('asset_registry.registry.get_db_connection')
    def test_12_version_increment_on_update(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchone.return_value = {"asset_id": 100, "status": "REGISTERED", "version": 1, "asset_path": "old", "asset_type": "csv", "source_dag": "d", "source_task": "t", "discovery_type": "static"}
        
        asset = {"asset_name": "v_asset.csv", "asset_path": "new"}
        register_asset(asset)
        
        snapshot_calls = [call for call in self.mock_cur.execute.call_args_list if "INSERT INTO asset_versions" in call[0][0]]
        self.assertEqual(len(snapshot_calls), 1)
        self.assertEqual(snapshot_calls[0][0][1][1], 2) # new version = 2
        self.assertEqual(snapshot_calls[0][0][1][3], "metadata_update")

    @patch('asset_registry.registry.get_db_connection')
    def test_13_version_increment_on_status_change(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        
        # side_effect: 1 for finding asset_id, 1 for returning event_id, 1 for checking current status
        self.mock_cur.fetchone.side_effect = [{"asset_id": 42}, {"event_id": 999}, {"status": "REGISTERED", "version": 2}]
        
        event = {"asset_name": "test_asset.csv", "runtime_status": "produced"}
        register_runtime_event(event)
        
        snapshot_calls = [call for call in self.mock_cur.execute.call_args_list if "INSERT INTO asset_versions" in call[0][0]]
        self.assertEqual(len(snapshot_calls), 1)
        self.assertEqual(snapshot_calls[0][0][1][1], 3) # new version = 3
        self.assertEqual(snapshot_calls[0][0][1][2], "PRODUCED")
        self.assertEqual(snapshot_calls[0][0][1][3], "runtime_event")

    @patch('asset_registry.registry.get_db_connection')
    def test_14_no_version_increment_on_same_status(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        
        self.mock_cur.fetchone.side_effect = [{"asset_id": 42}, {"event_id": 1000}, {"status": "PRODUCED", "version": 3}]
        
        event = {"asset_name": "test_asset.csv", "runtime_status": "produced"}
        register_runtime_event(event)
        
        # Status didn't change (PRODUCED -> PRODUCED), so no snapshot should be created
        snapshot_calls = [call for call in self.mock_cur.execute.call_args_list if "INSERT INTO asset_versions" in call[0][0]]
        self.assertEqual(len(snapshot_calls), 0)

    @patch('asset_registry.registry.get_db_connection')
    def test_15_get_versions(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchall.return_value = [{"version": 2}, {"version": 1}]
        self.mock_cur.fetchone.return_value = {"version": 2, "status": "PRODUCED"}
        
        versions = get_asset_versions("test_asset.csv")
        self.assertEqual(len(versions), 2)
        
        v2 = get_asset_version("test_asset.csv", 2)
        self.assertEqual(v2["status"], "PRODUCED")

if __name__ == '__main__':
    unittest.main()
