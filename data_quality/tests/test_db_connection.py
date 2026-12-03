import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from db import get_conn


class DataQualityDatabaseConfigTests(unittest.TestCase):
    def setUp(self):
        self.valid_env = {
            "DB_HOST": "127.0.0.1",
            "DB_PORT": "5434",
            "DB_NAME": "bronze_db_incident_it_20261201",
            "DB_USER": "test_user",
            "DB_PASSWORD": "test-only-secret",
        }

    def test_explicit_settings_are_forwarded(self):
        with patch.dict(os.environ, self.valid_env, clear=True):
            with patch("db.psycopg2.connect") as connect:
                get_conn()
                kwargs = connect.call_args.kwargs
                self.assertEqual(kwargs["dbname"], self.valid_env["DB_NAME"])
                self.assertEqual(kwargs["password"], self.valid_env["DB_PASSWORD"])
                self.assertEqual(kwargs["application_name"], "data_black_box_data_quality")
                self.assertEqual(kwargs["connect_timeout"], 10)

    def test_missing_required_settings_fail_before_connect(self):
        for name in ("DB_HOST", "DB_NAME", "DB_USER", "DB_PASSWORD"):
            with self.subTest(variable=name):
                env = dict(self.valid_env)
                env.pop(name)
                with patch.dict(os.environ, env, clear=True):
                    with patch("db.psycopg2.connect") as connect:
                        with self.assertRaisesRegex(RuntimeError, name):
                            get_conn()
                        connect.assert_not_called()

    def test_blank_required_settings_fail_before_connect(self):
        for name in ("DB_HOST", "DB_NAME", "DB_USER", "DB_PASSWORD"):
            with self.subTest(variable=name):
                env = {**self.valid_env, name: "  "}
                with patch.dict(os.environ, env, clear=True):
                    with patch("db.psycopg2.connect") as connect:
                        with self.assertRaisesRegex(RuntimeError, name):
                            get_conn()
                        connect.assert_not_called()

    def test_invalid_ports_fail_before_connect(self):
        for port in ("invalid", "0", "65536"):
            with self.subTest(port=port):
                env = {**self.valid_env, "DB_PORT": port}
                with patch.dict(os.environ, env, clear=True):
                    with patch("db.psycopg2.connect") as connect:
                        with self.assertRaises(RuntimeError):
                            get_conn()
                        connect.assert_not_called()


if __name__ == "__main__":
    unittest.main()
