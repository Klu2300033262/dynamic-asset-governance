import unittest
from unittest.mock import patch, MagicMock
from scheduling.dataset_trigger import (
    find_downstream_dags,
    is_asset_ready,
    get_trigger_status,
    process_asset_trigger,
    trigger_downstream_dag,
    record_trigger_event
)

class TestDatasetTrigger(unittest.TestCase):
    def setUp(self):
        self.mock_conn = MagicMock()
        self.mock_cur = MagicMock()
        self.mock_conn.__enter__.return_value = self.mock_conn
        self.mock_conn.cursor.return_value.__enter__.return_value = self.mock_cur
        self.lock_patch = patch('scheduling.dataset_trigger.locked_asset')
        self.mock_lock = self.lock_patch.start()
        self.addCleanup(self.lock_patch.stop)
        self.mock_lock.return_value.__enter__.return_value.fetchone.return_value = None

    @patch('scheduling.dataset_trigger.DagBag')
    @patch('scheduling.dataset_trigger.get_db_connection')
    def test_dependent_dag_lookup(self, mock_get_conn, mock_dagbag):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchall.return_value = [{"source_dag": "downstream_processing_pipeline"}]
        mock_dagbag.return_value.dags = {}
        
        dags = find_downstream_dags('customer_data.csv')
        self.assertIn('downstream_processing_pipeline', dags)
        
        self.mock_cur.fetchall.return_value = []
        missing = find_downstream_dags('unknown.csv')
        self.assertEqual(missing, [])

    @patch('scheduling.dataset_trigger.DagBag')
    @patch('scheduling.dataset_trigger.get_db_connection')
    def test_dag_consumer_declaration_is_discovered(self, mock_get_conn, mock_dagbag):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchall.return_value = []
        downstream_dag = MagicMock()
        downstream_dag.consumes_assets = ['iris.csv']
        mock_dagbag.return_value.dags = {
            'downstream_processing_pipeline': downstream_dag
        }

        dags = find_downstream_dags('iris.csv')

        self.assertEqual(dags, ['downstream_processing_pipeline'])

    @patch('scheduling.dataset_trigger.DagBag')
    @patch('scheduling.dataset_trigger.get_db_connection')
    def test_preloaded_dagbag_is_reused(self, mock_get_conn, mock_dagbag):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchall.return_value = [{"source_dag": "registry_target"}]
        bag = MagicMock()
        consumer = MagicMock()
        consumer.consumes_assets = ["iris.csv"]
        bag.dags = {"declared_target": consumer}
        self.assertEqual(find_downstream_dags("iris.csv", dagbag=bag),
                         ["registry_target", "declared_target"])
        mock_dagbag.assert_not_called()

    @patch('scheduling.dataset_trigger.get_db_connection')
    def test_asset_readiness_check_success(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchone.return_value = {"runtime_status": "produced"}
        
        ready = is_asset_ready('customer_data.csv', 'run_1')
        self.assertTrue(ready)

    @patch('scheduling.dataset_trigger.get_db_connection')
    def test_asset_readiness_check_failed(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchone.return_value = {"runtime_status": "failed"}
        
        ready = is_asset_ready('customer_data.csv', 'run_1')
        self.assertFalse(ready)

    @patch('scheduling.dataset_trigger.find_downstream_dags')
    @patch('scheduling.validation.validate_activation')
    @patch('scheduling.dataset_trigger.trigger_downstream_dag')
    @patch('scheduling.dataset_trigger.get_trigger_status')
    @patch('scheduling.dataset_trigger.record_trigger_event')
    @patch('scheduling.dataset_trigger._source_dag_for_event', return_value='source_dag')
    @patch('scheduling.dataset_trigger._group_already_activated', return_value=False)
    @patch('scheduling.dataset_trigger._check_unrecorded_airflow_runs')
    @patch('scheduling.dataset_trigger._create_or_load_intent', return_value='target_run_123')
    @patch('scheduling.dataset_trigger._update_intent')
    def test_successful_trigger(self, mock_update, mock_intent, _runs, mock_group, mock_source,
                                mock_record, mock_status, mock_trigger, mock_validate, mock_find):
        mock_find.return_value = ['downstream_processing_pipeline']
        mock_validate.return_value = (True, "VALID")
        mock_status.return_value = None
        mock_trigger.return_value = ("target_run_123", None)
        
        metadata = {
            "asset_path": "data/input/customer_data.csv",
            "asset_type": "csv",
        }
        process_asset_trigger('customer_data.csv', 'run_1', 'produced', metadata)
        
        # Verify trigger was called
        mock_trigger.assert_called_once_with(
            'downstream_processing_pipeline', 'customer_data.csv', 'run_1', metadata,
            target_run_id='target_run_123'
        )
        mock_intent.assert_called_once()
        mock_update.assert_called_once_with(
            'customer_data.csv', 'downstream_processing_pipeline', 'run_1', 'TRIGGERED'
        )
        mock_record.assert_not_called()

    @patch('scheduling.dataset_trigger.find_downstream_dags')
    @patch('scheduling.validation.validate_activation')
    @patch('scheduling.dataset_trigger.trigger_downstream_dag')
    @patch('scheduling.dataset_trigger.get_trigger_status')
    @patch('scheduling.dataset_trigger.record_trigger_event')
    def test_failed_asset_does_not_trigger(self, mock_record, mock_status, mock_trigger, mock_validate, mock_find):
        mock_find.return_value = ['downstream_processing_pipeline']
        mock_status.return_value = None
        
        process_asset_trigger('customer_data.csv', 'run_1', 'failed')
        
        # Verify trigger was NOT called
        mock_trigger.assert_not_called()
        
        # Verify NOT_TRIGGERED record
        mock_record.assert_called_once()
        args, kwargs = mock_record.call_args
        self.assertEqual(args[3], 'NOT_TRIGGERED')

    @patch('scheduling.dataset_trigger.find_downstream_dags')
    @patch('scheduling.validation.validate_activation')
    @patch('scheduling.dataset_trigger.trigger_downstream_dag')
    @patch('scheduling.dataset_trigger.get_trigger_status')
    @patch('scheduling.dataset_trigger.record_trigger_event')
    def test_validation_failure_stops_trigger(self, mock_record, mock_status, mock_trigger, mock_validate, mock_find):
        mock_find.return_value = ['downstream_processing_pipeline']
        mock_validate.return_value = (False, "UPSTREAM_NOT_READY")
        mock_status.return_value = None
        
        process_asset_trigger('customer_data.csv', 'run_1', 'produced')
        
        mock_trigger.assert_not_called()
        args, kwargs = mock_record.call_args
        self.assertEqual(args[3], 'NOT_TRIGGERED')
        self.assertIn("Validation failed: UPSTREAM_NOT_READY", kwargs.get('error_message', ''))

    @patch('scheduling.dataset_trigger.find_downstream_dags')
    @patch('scheduling.dataset_trigger.trigger_downstream_dag')
    @patch('scheduling.dataset_trigger.get_trigger_status')
    @patch('scheduling.dataset_trigger.record_trigger_event')
    def test_missing_asset_mapping_bypassed(self, mock_record, mock_status, mock_trigger, mock_find):
        mock_find.return_value = []
        process_asset_trigger('unmapped.csv', 'run_1', 'produced')
        mock_trigger.assert_not_called()
        mock_record.assert_not_called()

    @patch('scheduling.dataset_trigger.find_downstream_dags')
    @patch('scheduling.dataset_trigger.trigger_downstream_dag')
    @patch('scheduling.dataset_trigger.get_trigger_status')
    @patch('scheduling.dataset_trigger.record_trigger_event')
    def test_duplicate_trigger_prevented(self, mock_record, mock_status, mock_trigger, mock_find):
        mock_find.return_value = ['downstream_processing_pipeline']
        # Simulate ALREADY TRIGGERED
        mock_status.return_value = "TRIGGERED"
        
        process_asset_trigger('customer_data.csv', 'run_1', 'produced')
        
        mock_trigger.assert_not_called()
        mock_record.assert_not_called()

    @patch('scheduling.dataset_trigger.find_downstream_dags')
    @patch('scheduling.dataset_trigger.trigger_downstream_dag')
    def test_repaired_activation_is_not_triggered_again(self, mock_trigger, mock_find):
        mock_find.return_value = ['downstream_processing_pipeline']
        self.mock_lock.return_value.__enter__.return_value.fetchone.return_value = {"repair_id": 1}

        process_asset_trigger('iris.csv', 'source_run', 'produced')

        mock_trigger.assert_not_called()

    @patch('scheduling.dataset_trigger.get_db_connection')
    def test_record_trigger_event_fields(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchone.return_value = {"asset_id": 99}
        
        record_trigger_event('customer_data.csv', 'target_dag', 'run_1', 'TRIGGERED', target_run_id='run_2', error_message=None)
        
        insert_call = None
        for call in self.mock_cur.execute.call_args_list:
            if "INSERT INTO trigger_events" in call[0][0]:
                insert_call = call
                break
        self.assertIsNotNone(insert_call)
        
        # Check that correct source_run_id and target_dag are passed
        args = insert_call[0][1]
        self.assertEqual(args[0], 99) # asset_id
        self.assertEqual(args[1], 'target_dag')
        self.assertEqual(args[2], 'run_1') # source_run_id
        self.assertEqual(args[3], 'TRIGGERED')
        self.assertEqual(args[4], 'run_2') # target_run_id

    @patch('airflow.api.common.trigger_dag.trigger_dag')
    def test_trigger_passes_metadata_and_returns_actual_run_id(self, mock_trigger):
        from scheduling.dataset_trigger import trigger_downstream_dag

        mock_trigger.return_value.run_id = 'dataset_trigger__iris.csv__actual'
        metadata = {
            "asset_path": "data/input/iris.csv",
            "asset_type": "csv",
        }

        run_id, error = trigger_downstream_dag(
            'downstream_processing_pipeline',
            'iris.csv',
            'source_run_123',
            metadata,
        )

        self.assertIsNone(error)
        self.assertEqual(run_id, 'dataset_trigger__iris.csv__actual')
        self.assertEqual(
            mock_trigger.call_args.kwargs['conf'],
            {
                "source_asset": "iris.csv",
                "source_run_id": "source_run_123",
                "asset_metadata": metadata,
            },
        )

    @patch('airflow.models.DagRun.find')
    @patch('airflow.api.common.trigger_dag.trigger_dag', side_effect=RuntimeError('connection lost'))
    def test_existing_deterministic_run_is_confirmed(self, _trigger, find):
        metadata = {"asset_path": "data/input/iris.csv"}
        find.return_value = [MagicMock(
            run_id='stable', conf={"source_asset": "iris.csv", "source_run_id": "source",
                                   "asset_metadata": metadata}
        )]
        self.assertEqual(trigger_downstream_dag('target', 'iris.csv', 'source', metadata,
                                                target_run_id='stable'), ('stable', None))

    @patch('airflow.models.DagRun.find')
    @patch('airflow.api.common.trigger_dag.trigger_dag', side_effect=RuntimeError('connection lost'))
    def test_conflicting_deterministic_run_requires_verification(self, _trigger, find):
        find.return_value = [MagicMock(run_id='stable', conf={})]
        run_id, error = trigger_downstream_dag('target', 'iris.csv', 'source',
                                                target_run_id='stable')
        self.assertIsNone(run_id)
        self.assertIn('VERIFICATION_REQUIRED', error)

    @patch('scheduling.dataset_trigger.find_downstream_dags', return_value=['target'])
    @patch('scheduling.validation.validate_activation', return_value=(True, 'VALID'))
    @patch('scheduling.dataset_trigger.get_trigger_status', return_value=None)
    @patch('scheduling.dataset_trigger._source_dag_for_event', return_value='source_dag')
    @patch('scheduling.dataset_trigger._group_already_activated', return_value=False)
    @patch('scheduling.dataset_trigger._check_unrecorded_airflow_runs')
    @patch('scheduling.dataset_trigger._create_or_load_intent', return_value='stable')
    @patch('scheduling.dataset_trigger.trigger_downstream_dag', return_value=(None, 'unavailable'))
    @patch('scheduling.dataset_trigger._update_intent')
    def test_trigger_failure_stays_retryable(self, update, _trigger, intent, _runs, _group, _source,
                                             _status, _validation, _find):
        with self.assertRaises(RuntimeError):
            process_asset_trigger('iris.csv', 'source', 'produced')
        intent.assert_called_once()
        update.assert_called_once_with('iris.csv', 'target', 'source', 'REQUESTED', 'unavailable')

    def test_legacy_group_requires_verification(self):
        from scheduling.dataset_trigger import _group_already_activated
        self.mock_cur.fetchall.return_value = [
            {"asset_name": "other.csv", "source_dag": None, "trigger_status": "TRIGGERED"}
        ]
        with self.assertRaisesRegex(RuntimeError, 'VERIFICATION_REQUIRED'):
            _group_already_activated(self.mock_cur, 'iris.csv', 'source_dag', 'target', 'source')

    def test_existing_group_prevents_second_trigger(self):
        from scheduling.dataset_trigger import _group_already_activated
        self.mock_cur.fetchall.return_value = [
            {"asset_name": "other.csv", "source_dag": "source_dag", "trigger_status": "TRIGGERED"}
        ]
        self.assertTrue(_group_already_activated(self.mock_cur, 'iris.csv', 'source_dag',
                                                 'target', 'source'))

    @patch('airflow.models.DagRun.find')
    def test_unrecorded_matching_airflow_run_blocks_duplicate(self, find):
        from scheduling.dataset_trigger import _check_unrecorded_airflow_runs
        find.return_value = [MagicMock(
            run_id='legacy', conf={"source_asset": "iris.csv", "source_run_id": "source"}
        )]
        self.mock_cur.fetchone.return_value = {"source_dag": "producer"}
        with self.assertRaisesRegex(RuntimeError, 'VERIFICATION_REQUIRED'):
            _check_unrecorded_airflow_runs(self.mock_cur, 'iris.csv', 'producer', 'target', 'source')

    @patch('airflow.models.DagRun.find')
    def test_unrecorded_other_source_dag_is_not_attributed_to_this_run(self, find):
        from scheduling.dataset_trigger import _check_unrecorded_airflow_runs
        find.return_value = [MagicMock(
            run_id='legacy', conf={"source_asset": "other.csv", "source_run_id": "source"}
        )]
        self.mock_cur.fetchone.return_value = {"source_dag": "other_producer"}
        _check_unrecorded_airflow_runs(self.mock_cur, 'iris.csv', 'producer', 'target', 'source')

    @patch('airflow.models.DagRun.find')
    def test_existing_deterministic_run_can_be_confirmed_on_replay(self, find):
        from scheduling.dataset_trigger import _activation_run_id, _check_unrecorded_airflow_runs
        find.return_value = [MagicMock(
            run_id=_activation_run_id('producer', 'target', 'source'),
            conf={"source_asset": "iris.csv", "source_run_id": "source"}
        )]
        _check_unrecorded_airflow_runs(self.mock_cur, 'iris.csv', 'producer', 'target', 'source')
        self.assertEqual(self.mock_cur.execute.call_count, 1)

    @patch('airflow.models.DagRun.find')
    def test_unidentified_legacy_run_blocks_activation(self, find):
        from scheduling.dataset_trigger import _check_unrecorded_airflow_runs, VerificationRequired
        find.return_value = [MagicMock(run_id='legacy', conf={})]
        with self.assertRaisesRegex(VerificationRequired, 'no source-run metadata'):
            _check_unrecorded_airflow_runs(self.mock_cur, 'iris.csv', 'producer', 'target', 'source')

    @patch('scheduling.historical_dispositions.approved_for_future_source', return_value=True)
    @patch('airflow.models.DagRun.find')
    def test_exact_approved_historical_run_does_not_block_new_source(self, find, approved):
        from scheduling.dataset_trigger import _check_unrecorded_airflow_runs
        legacy = MagicMock(run_id='legacy', conf={})
        find.return_value = [legacy]
        _check_unrecorded_airflow_runs(self.mock_cur, 'iris.csv', 'producer', 'target', 'source')
        approved.assert_called_once_with(self.mock_cur, legacy, 'producer', 'source')

    @patch('scheduling.dataset_trigger.find_downstream_dags', return_value=['target'])
    @patch('scheduling.validation.validate_activation', return_value=(True, 'VALID'))
    @patch('scheduling.dataset_trigger.get_trigger_status', return_value=None)
    @patch('scheduling.dataset_trigger._source_dag_for_event', return_value='producer')
    @patch('scheduling.dataset_trigger._group_already_activated', return_value=False)
    @patch('scheduling.dataset_trigger.record_trigger_event')
    @patch('scheduling.dataset_trigger._check_unrecorded_airflow_runs')
    @patch('scheduling.dataset_trigger.trigger_downstream_dag')
    def test_ambiguous_run_records_verification_and_never_triggers(
        self, trigger, check, record, _group, _source, _status, _validation, _find
    ):
        from scheduling.dataset_trigger import VerificationRequired
        check.side_effect = VerificationRequired('VERIFICATION_REQUIRED: unknown run')
        process_asset_trigger('iris.csv', 'source', 'produced')
        trigger.assert_not_called()
        record.assert_called_once_with('iris.csv', 'target', 'source', 'VERIFICATION_REQUIRED',
                                       error_message='VERIFICATION_REQUIRED: unknown run')

    @patch('airflow.models.DagRun.find')
    def test_group_member_rejects_mismatched_target_metadata(self, find):
        from scheduling.dataset_trigger import _link_group_member, VerificationRequired
        self.mock_cur.fetchone.return_value = {
            "trigger_id": 1, "target_run_id": "target-run", "source_run_id": "source",
            "source_dag": "producer", "asset_name": "first.csv",
        }
        find.return_value = [MagicMock(conf={"source_asset": "wrong", "source_run_id": "source"})]
        with self.assertRaisesRegex(VerificationRequired, 'DagRun is unverified'):
            _link_group_member(self.mock_cur, 'second.csv', 'producer', 'target', 'source',
                               {"trigger_id": 1})

    @patch('airflow.models.DagRun.find')
    def test_group_member_links_only_with_proven_run_and_source(self, find):
        from scheduling.dataset_trigger import _link_group_member
        self.mock_cur.fetchone.side_effect = [
            {"trigger_id": 1, "target_run_id": "target-run", "source_run_id": "source",
             "source_dag": "producer", "asset_name": "first.csv"},
            {"asset_id": 2, "source_dag": "producer", "runtime_status": "produced"},
            {"trigger_id": 2, "trigger_status": "NOT_TRIGGERED", "group_trigger_id": None,
             "error_message": "Validation failed: MISSING_UPSTREAM"},
        ]
        find.return_value = [MagicMock(
            state="success", conf={"source_asset": "first.csv", "source_run_id": "source"}
        )]
        _link_group_member(self.mock_cur, 'second.csv', 'producer', 'target', 'source',
                           {"trigger_id": 1})
        statements = [call.args[0] for call in self.mock_cur.execute.call_args_list]
        self.assertTrue(any("INSERT INTO trigger_group_links" in sql for sql in statements))
        update = next(call for call in self.mock_cur.execute.call_args_list
                      if "UPDATE trigger_events SET source_dag" in call.args[0])
        self.assertEqual(update.args[1], ("producer", "target-run", "success", 1, 2))

    @patch('airflow.models.DagRun.find')
    def test_group_member_does_not_replace_unrelated_failure(self, find):
        from scheduling.dataset_trigger import _link_group_member, VerificationRequired
        self.mock_cur.fetchone.side_effect = [
            {"trigger_id": 1, "target_run_id": "target-run", "source_run_id": "source",
             "source_dag": "producer", "asset_name": "first.csv"},
            {"asset_id": 2, "source_dag": "producer", "runtime_status": "produced"},
            {"trigger_id": 2, "trigger_status": "NOT_TRIGGERED", "group_trigger_id": None,
             "error_message": "Validation failed: VERIFICATION_REQUIRED"},
        ]
        find.return_value = [MagicMock(conf={"source_asset": "first.csv", "source_run_id": "source"})]
        with self.assertRaisesRegex(VerificationRequired, 'cannot be safely linked'):
            _link_group_member(self.mock_cur, 'second.csv', 'producer', 'target', 'source',
                               {"trigger_id": 1})

    @patch('scheduling.dataset_trigger.get_db_connection')
    def test_database_failure_does_not_look_like_missing_trigger(self, db):
        db.side_effect = RuntimeError('database unavailable')
        with self.assertRaisesRegex(RuntimeError, 'database unavailable'):
            get_trigger_status('iris.csv', 'target', 'source')

    @patch('scheduling.dataset_trigger.find_downstream_dags', return_value=['target'])
    @patch('scheduling.validation.validate_activation', return_value=(False, 'INVALID'))
    @patch('scheduling.dataset_trigger.get_trigger_status', return_value=None)
    @patch('scheduling.dataset_trigger.record_trigger_event')
    def test_validation_system_error_remains_retryable(self, record, _status, _validation, _find):
        with self.assertRaisesRegex(RuntimeError, 'INVALID'):
            process_asset_trigger('iris.csv', 'source', 'produced')
        record.assert_not_called()

    @patch('scheduling.dataset_trigger.get_db_connection')
    def test_trigger_record_database_failure_propagates(self, db):
        db.side_effect = RuntimeError('database unavailable')
        with self.assertRaisesRegex(RuntimeError, 'database unavailable'):
            record_trigger_event('iris.csv', 'target', 'source', 'NOT_TRIGGERED')

    @patch('airflow.models.DagRun.find')
    @patch('scheduling.dataset_trigger.get_db_connection')
    def test_refresh_records_verified_airflow_state(self, db, find):
        from scheduling.dataset_trigger import refresh_trigger_states
        db.return_value = self.mock_conn
        self.mock_cur.fetchall.return_value = [{
            "trigger_id": 1, "target_dag_id": "target", "target_run_id": "run",
            "source_run_id": "source", "asset_name": "iris.csv",
        }]
        find.return_value = [MagicMock(
            state='success', conf={"source_asset": "iris.csv", "source_run_id": "source"}
        )]
        self.assertEqual(refresh_trigger_states(), 1)
        self.assertEqual(self.mock_cur.execute.call_args.args[1], ('success', 1))

    @patch('scheduling.dataset_trigger.get_trigger_status', return_value='TRIGGERED')
    @patch('scheduling.dataset_trigger._process_locked_target')
    @patch('scheduling.dataset_trigger.get_db_connection')
    def test_periodic_intent_recovery_without_outbox(self, db, process, _status):
        from scheduling.dataset_trigger import recover_trigger_intents
        db.return_value = self.mock_conn
        self.mock_cur.fetchall.return_value = [{
            "asset_name": "iris.csv", "target_dag_id": "target", "source_run_id": "source",
            "source_dag": "producer", "asset_metadata": {"asset_name": "iris.csv"},
        }]
        self.assertEqual(recover_trigger_intents(), 1)
        process.assert_called_once_with('iris.csv', 'target', 'source', 'produced',
                                        {"asset_name": "iris.csv"})

    @patch('scheduling.dataset_trigger._process_locked_target')
    @patch('scheduling.dataset_trigger.get_db_connection')
    def test_periodic_intent_recovery_rejects_missing_metadata(self, db, process):
        from scheduling.dataset_trigger import recover_trigger_intents
        db.return_value = self.mock_conn
        self.mock_cur.fetchall.return_value = [{
            "asset_name": "iris.csv", "target_dag_id": "target", "source_run_id": "source",
            "source_dag": None, "asset_metadata": {},
        }]
        with self.assertRaisesRegex(RuntimeError, 'remain unresolved'):
            recover_trigger_intents()
        process.assert_not_called()

if __name__ == '__main__':
    unittest.main()
