import unittest

from Bronze.db_config import build_db_config


class BronzeDatabaseConfigTests(unittest.TestCase):
    def setUp(self):
        self.valid_env = {
            "DB_HOST": "127.0.0.1",
            "DB_NAME": "bronze_test_db",
            "DB_USER": "test_user",
            "DB_PASSWORD": "test-only-secret",
        }

    def test_explicit_settings_are_preserved(self):
        config = build_db_config({**self.valid_env, "DB_PORT": "5544"})
        self.assertEqual(config["host"], "127.0.0.1")
        self.assertEqual(config["port"], 5544)
        self.assertEqual(config["dbname"], "bronze_test_db")
        self.assertEqual(config["user"], "test_user")
        self.assertEqual(config["password"], "test-only-secret")
        self.assertEqual(config["connect_timeout"], 10)

    def test_existing_port_default_is_preserved(self):
        self.assertEqual(build_db_config(self.valid_env)["port"], 5433)

    def test_missing_or_blank_required_settings_are_rejected(self):
        for name in ("DB_HOST", "DB_NAME", "DB_USER", "DB_PASSWORD"):
            for value in (None, "  "):
                with self.subTest(variable=name, value=value):
                    env = dict(self.valid_env)
                    if value is None:
                        env.pop(name)
                    else:
                        env[name] = value
                    with self.assertRaisesRegex(RuntimeError, name):
                        build_db_config(env)

    def test_invalid_ports_are_rejected(self):
        for port in ("invalid", "0", "65536"):
            with self.subTest(port=port):
                with self.assertRaises(RuntimeError):
                    build_db_config({**self.valid_env, "DB_PORT": port})


if __name__ == "__main__":
    unittest.main()
