import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import psycopg2

from asset_discovery import runtime_discovery, static_discovery


class TestBatch1Discovery(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.asset = {"asset_name": "example.csv", "asset_path": "example.csv", "asset_type": "csv"}

    @patch("asset_registry.registry.register_asset", return_value=7)
    @patch("asset_discovery.static_discovery.DagBag")
    @patch("asset_discovery.static_discovery.conf.get", return_value="/configured/dags")
    def test_discovers_selected_dag_and_registers(self, _conf, dagbag, register):
        dagbag.return_value.import_errors = {}
        dagbag.return_value.get_dag.return_value = SimpleNamespace(
            tasks=[SimpleNamespace(task_id="producer", static_assets=[self.asset])]
        )
        with patch("asset_discovery.static_discovery.get_data_dir", return_value=self.tmp.name):
            result = static_discovery.run_discovery("other_pipeline")
        self.assertEqual(result[0]["source_dag"], "other_pipeline")
        register.assert_called_once()

    @patch("asset_registry.registry.register_asset", side_effect=RuntimeError("registry unavailable"))
    @patch("asset_discovery.static_discovery.DagBag")
    @patch("asset_discovery.static_discovery.conf.get", return_value="/configured/dags")
    def test_registration_failure_propagates(self, _conf, dagbag, _register):
        dagbag.return_value.import_errors = {}
        dagbag.return_value.get_dag.return_value = SimpleNamespace(
            tasks=[SimpleNamespace(task_id="producer", static_assets=[self.asset])]
        )
        with patch("asset_discovery.static_discovery.get_data_dir", return_value=self.tmp.name), \
                patch("logging.exception"):
            with self.assertRaisesRegex(RuntimeError, "registry unavailable"):
                static_discovery.run_discovery("other_pipeline")

    @patch("asset_discovery.static_discovery.DagBag")
    @patch("asset_discovery.static_discovery.conf.get", return_value="/configured/dags")
    def test_missing_dag_is_reported(self, _conf, dagbag):
        dagbag.return_value.import_errors = {}
        dagbag.return_value.get_dag.return_value = None
        with self.assertRaisesRegex(ValueError, "not found"):
            static_discovery.run_discovery("missing")

    @patch("asset_discovery.static_discovery.DagBag")
    @patch("asset_discovery.static_discovery.conf.get", return_value="/configured/dags")
    def test_dag_import_failure_is_reported(self, _conf, dagbag):
        dagbag.return_value.import_errors = {"broken.py": "import failed"}
        with self.assertRaisesRegex(RuntimeError, "broken.py"):
            static_discovery.run_discovery("example")

    @patch("scheduling.dataset_trigger.process_asset_trigger")
    @patch("asset_registry.registry.register_runtime_event")
    @patch("asset_discovery.runtime_discovery.time.sleep")
    def test_runtime_retry_reuses_idempotency_key(self, _sleep, register, trigger):
        register.side_effect = [psycopg2.OperationalError("unavailable"), 4, 4]
        with patch("asset_discovery.runtime_discovery.get_data_dir", return_value=self.tmp.name):
            for _ in range(2):
                runtime_discovery.record_runtime_asset(
                    "dag", "run", "task", self.asset, "produced", "2024-01-01T00:00:00Z", 1
                )
        keys = [call.args[0]["event_key"] for call in register.call_args_list]
        self.assertEqual(len(set(keys)), 1)
        self.assertEqual(trigger.call_count, 1)
        content = json.loads((Path(self.tmp.name) / "discovery" / "runtime_assets.json").read_text())
        self.assertEqual(len(content[0]["assets"]), 1)

    @patch("asset_registry.registry.register_runtime_event")
    def test_invalid_history_is_not_overwritten(self, register):
        directory = Path(self.tmp.name) / "discovery"
        directory.mkdir()
        history = directory / "runtime_assets.json"
        history.write_text("{bad", encoding="utf-8")
        with patch("asset_discovery.runtime_discovery.get_data_dir", return_value=self.tmp.name):
            with self.assertRaises(json.JSONDecodeError):
                runtime_discovery.record_runtime_asset(
                    "dag", "run", "task", self.asset, "produced", "2024-01-01T00:00:00Z"
                )
        self.assertEqual(history.read_text(encoding="utf-8"), "{bad")
        register.assert_not_called()

    @patch("scheduling.dataset_trigger.process_asset_trigger")
    @patch("asset_registry.registry.register_runtime_event", side_effect=psycopg2.OperationalError("unavailable"))
    @patch("asset_discovery.runtime_discovery.time.sleep")
    def test_retry_exhaustion_does_not_trigger(self, _sleep, register, trigger):
        with patch("asset_discovery.runtime_discovery.get_data_dir", return_value=self.tmp.name), \
                patch("logging.exception"):
            with self.assertRaises(psycopg2.OperationalError):
                runtime_discovery.record_runtime_asset(
                    "dag", "run", "task", self.asset, "produced", "2024-01-01T00:00:00Z"
                )
        self.assertEqual(register.call_count, 3)
        trigger.assert_not_called()

    @patch("scheduling.dataset_trigger.process_asset_trigger")
    @patch("asset_registry.registry.register_runtime_event")
    def test_concurrent_runtime_history_writes_are_preserved(self, _register, _trigger):
        def record(index):
            runtime_discovery.record_runtime_asset(
                "dag", f"run-{index}", "task", self.asset, "produced", "2024-01-01T00:00:00Z"
            )
        with patch("asset_discovery.runtime_discovery.get_data_dir", return_value=self.tmp.name):
            with ThreadPoolExecutor(max_workers=8) as executor:
                list(executor.map(record, range(16)))
        history = json.loads((Path(self.tmp.name) / "discovery" / "runtime_assets.json").read_text())
        self.assertEqual({entry["dag_run_id"] for entry in history}, {f"run-{i}" for i in range(16)})

    @patch("scheduling.dataset_trigger.process_asset_trigger")
    @patch("asset_registry.registry.register_runtime_event")
    @patch("asset_discovery.runtime_discovery.time.sleep")
    def test_outage_and_replay_are_durable_and_idempotent(self, _sleep, register, trigger):
        register.side_effect = psycopg2.OperationalError("unavailable")
        with patch("asset_discovery.runtime_discovery.get_data_dir", return_value=self.tmp.name), \
                patch("logging.exception"):
            with self.assertRaises(psycopg2.OperationalError):
                runtime_discovery.record_runtime_asset(
                    "dag", "run", "task", self.asset, "produced", "2024-01-01T00:00:00Z"
                )
            register.side_effect = None
            self.assertEqual(runtime_discovery.replay_runtime_events(), 1)
            self.assertEqual(runtime_discovery.replay_runtime_events(), 0)
        self.assertEqual(len({call.args[0]["event_key"] for call in register.call_args_list}), 1)
        trigger.assert_called_once()

    @patch("scheduling.dataset_trigger.process_asset_trigger")
    @patch("asset_registry.registry.register_runtime_event")
    def test_corrupt_history_keeps_event_pending_until_repaired(self, register, trigger):
        directory = Path(self.tmp.name) / "discovery"
        directory.mkdir()
        history = directory / "runtime_assets.json"
        history.write_text("{bad", encoding="utf-8")
        with patch("asset_discovery.runtime_discovery.get_data_dir", return_value=self.tmp.name), \
                patch("logging.exception"):
            with self.assertRaises(json.JSONDecodeError):
                runtime_discovery.record_runtime_asset(
                    "dag", "run", "task", self.asset, "produced", "2024-01-01T00:00:00Z"
                )
            self.assertEqual(history.read_text(encoding="utf-8"), "{bad")
            history.write_text("[]", encoding="utf-8")
            self.assertEqual(runtime_discovery.replay_runtime_events(), 1)
        register.assert_called_once()
        trigger.assert_called_once()

    def test_static_discovery_preserves_multiple_dags(self):
        output = Path(self.tmp.name) / "static_assets.json"
        output.write_text(json.dumps({"dag_id": "old", "assets": [self.asset]}), encoding="utf-8")
        with ThreadPoolExecutor(max_workers=4) as executor:
            list(executor.map(lambda i: static_discovery.save_static_assets(
                str(output), f"dag-{i}", [{"asset_name": f"asset-{i}"}]
            ), range(8)))
        result = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(set(result["dags"]), {"old"} | {f"dag-{i}" for i in range(8)})
        self.assertEqual(result["dags"]["old"], [self.asset])
        from asset_discovery.reconciliation import load_static_assets
        self.assertEqual(load_static_assets(str(output), "old"), [self.asset])
        self.assertEqual(load_static_assets(str(output), "dag-3"), [{"asset_name": "asset-3"}])
        with self.assertRaisesRegex(ValueError, "No static assets"):
            load_static_assets(str(output), "missing")

    def test_corrupt_static_history_is_preserved(self):
        output = Path(self.tmp.name) / "static_assets.json"
        output.write_text("{bad", encoding="utf-8")
        with self.assertRaises(json.JSONDecodeError):
            static_discovery.save_static_assets(str(output), "dag", [self.asset])
        self.assertEqual(output.read_text(encoding="utf-8"), "{bad")

    @patch("scheduling.dataset_trigger.process_asset_trigger")
    @patch("asset_registry.registry.register_runtime_event")
    def test_replay_after_failure_following_registration_reuses_key(self, register, trigger):
        trigger.side_effect = [RuntimeError("trigger unavailable"), None]
        with patch("asset_discovery.runtime_discovery.get_data_dir", return_value=self.tmp.name), \
                patch("logging.exception"):
            with self.assertRaises(RuntimeError):
                runtime_discovery.record_runtime_asset(
                    "dag", "run", "task", self.asset, "produced", "2024-01-01T00:00:00Z"
                )
            self.assertEqual(runtime_discovery.replay_runtime_events(), 1)
        self.assertEqual(register.call_count, 2)
        self.assertEqual(register.call_args_list[0].args[0]["event_key"],
                         register.call_args_list[1].args[0]["event_key"])

    @patch("scheduling.dataset_trigger.process_asset_trigger")
    @patch("asset_registry.registry.register_runtime_event")
    @patch("asset_discovery.runtime_discovery.time.sleep")
    def test_later_attempt_waits_for_earlier_pending_event(self, _sleep, register, _trigger):
        register.side_effect = psycopg2.OperationalError("unavailable")
        with patch("asset_discovery.runtime_discovery.get_data_dir", return_value=self.tmp.name), \
                patch("logging.exception"):
            with self.assertRaises(psycopg2.OperationalError):
                runtime_discovery.record_runtime_asset(
                    "dag", "run", "task", self.asset, "failed", "2024-01-01T00:00:00Z", 1
                )
            with self.assertRaisesRegex(RuntimeError, "earlier event"):
                runtime_discovery.record_runtime_asset(
                    "dag", "run", "task", self.asset, "produced", "2024-01-01T00:00:00Z", 2
                )
            register.side_effect = None
            self.assertEqual(runtime_discovery.replay_runtime_events(), 2)
        self.assertEqual([call.args[0]["runtime_status"] for call in register.call_args_list[-2:]],
                         ["failed", "produced"])
