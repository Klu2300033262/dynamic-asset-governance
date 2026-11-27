import unittest

from fastapi import HTTPException

from repair.api_execution import execute_missed_repair


class LegacyExecutionTests(unittest.TestCase):
    def test_direct_execution_is_disabled(self):
        with self.assertRaises(HTTPException) as error:
            execute_missed_repair("iris.csv", "target", "source", None)
        self.assertEqual(error.exception.status_code, 410)
        self.assertIn("authenticated Admin", error.exception.detail)
