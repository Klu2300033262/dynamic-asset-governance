import json
import os
import unittest
import base64
from urllib.error import HTTPError
from urllib.request import Request, urlopen


API_URL = os.environ.get("REGISTRY_API_URL")
API_USERNAME = os.environ.get("REGISTRY_API_USERNAME")
API_PASSWORD = os.environ.get("REGISTRY_API_PASSWORD")


@unittest.skipUnless(API_URL and API_USERNAME and API_PASSWORD,
                     "Set REGISTRY_API_URL and Airflow credentials to run live API integration tests")
class TestRegistryAPIIntegration(unittest.TestCase):
    def get_json(self, path):
        token = base64.b64encode(f"{API_USERNAME}:{API_PASSWORD}".encode()).decode()
        request = Request(API_URL.rstrip("/") + path, headers={"Authorization": f"Basic {token}"})
        with urlopen(request, timeout=60) as response:
            self.assertEqual(response.status, 200)
            return json.load(response)

    def test_assets(self):
        assets = self.get_json("/assets")
        self.assertIsInstance(assets, list)
        self.assertTrue(any(asset["asset_name"] == "iris.csv" for asset in assets))

    def test_asset(self):
        asset = self.get_json("/assets/iris.csv")
        self.assertEqual(asset["asset_name"], "iris.csv")
        self.assertEqual(asset["asset_type"], "csv")

    def test_events(self):
        events = self.get_json("/assets/iris.csv/events")
        self.assertIsInstance(events, list)
        self.assertTrue(any(event["runtime_status"] == "produced" for event in events))

    def test_lineage(self):
        lineage = self.get_json("/assets/iris.csv/lineage")
        self.assertEqual(lineage["asset_name"], "iris.csv")
        self.assertIn("processed_iris.csv", lineage["downstream"])

    def test_versions(self):
        versions = self.get_json("/assets/iris.csv/versions")
        self.assertIsInstance(versions, list)
        self.assertTrue(any(version["version"] >= 1 for version in versions))

    def test_repairs(self):
        repairs = self.get_json("/repairs")
        self.assertIsInstance(repairs["history"], list)
        self.assertIsInstance(repairs["candidates"], list)

    def test_missing_asset_returns_404(self):
        with self.assertRaises(HTTPError) as error:
            self.get_json("/assets/asset-that-does-not-exist.csv")
        self.assertEqual(error.exception.code, 404)
