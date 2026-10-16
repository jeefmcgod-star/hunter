import os
import sqlite3
import subprocess
import tempfile
import unittest
from pathlib import Path
import sys
from unittest.mock import patch

from app import callouts, db, rugcheck_logger
from scripts import run_hunter


class RuntimeSchemaBootstrapTests(unittest.TestCase):
    def test_service_command_starts_only_the_requested_entrypoint(self):
        script = Path("scripts") / "run_collector.py"
        self.assertEqual(
            run_hunter._service_command(script),
            [run_hunter.sys.executable, str(script)],
        )

    def test_no_discord_service_set_excludes_callout_sender(self):
        services = run_hunter._services_for_run(include_discord=False)
        self.assertEqual(
            [name for name, _script in services],
            ["collector", "RugCheck logger"],
        )
        self.assertEqual(
            [
                name for name, _script in run_hunter._services_for_run(
                    include_discord=False, include_rugcheck=False
                )
            ],
            ["collector"],
        )
        self.assertEqual(
            run_hunter._services_for_run(include_discord=True),
            run_hunter.SERVICES,
        )

    def test_duration_argument_requires_positive_integer_seconds(self):
        self.assertEqual(run_hunter._positive_seconds("120"), 120)
        for value in ("0", "-1", "1.5", "invalid"):
            with self.subTest(value=value):
                with self.assertRaises(run_hunter.argparse.ArgumentTypeError):
                    run_hunter._positive_seconds(value)

    def test_database_path_can_be_isolated_with_environment_variable(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "canary.db"
            environment = os.environ.copy()
            environment["HUNTER_DB_PATH"] = str(database_path)
            result = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    "from app.db import DB_PATH; print(DB_PATH)",
                ],
                cwd=run_hunter.ROOT,
                env=environment,
                capture_output=True,
                text=True,
                check=True,
            )
            self.assertEqual(
                Path(result.stdout.strip()), database_path.resolve()
            )

    def test_supervisor_bootstraps_schema_before_read_only_runtime_validation(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "hunter.db"
            with (
                patch.object(db, "DB_PATH", database_path),
                patch.object(callouts, "DB_PATH", database_path),
                patch.object(rugcheck_logger, "DB_PATH", database_path),
                patch.dict(os.environ, {db.SCHEMA_BOOTSTRAPPED_ENV: ""}),
            ):
                run_hunter._initialize_runtime_schemas()

                connection = sqlite3.connect(database_path)
                try:
                    before = connection.execute(
                        """SELECT type,name,sql FROM sqlite_master
                        ORDER BY type,name"""
                    ).fetchall()
                finally:
                    connection.close()

                with patch.dict(
                    os.environ, {db.SCHEMA_BOOTSTRAPPED_ENV: "1"}
                ):
                    runtime_connection = db.connect(database_path)
                    runtime_connection.close()
                    rugcheck_connection = rugcheck_logger.open_database()
                    rugcheck_connection.close()

                connection = sqlite3.connect(database_path)
                try:
                    after = connection.execute(
                        """SELECT type,name,sql FROM sqlite_master
                        ORDER BY type,name"""
                    ).fetchall()
                finally:
                    connection.close()

                self.assertEqual(before, after)
                self.assertIn(
                    "candidates",
                    {row[1] for row in before if row[0] == "table"},
                )

    def test_no_discord_bootstrap_creates_runtime_callout_tables_without_sender(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "hunter.db"
            with (
                patch.object(db, "DB_PATH", database_path),
                patch.object(callouts, "DB_PATH", database_path),
                patch.object(rugcheck_logger, "DB_PATH", database_path),
            ):
                run_hunter._initialize_runtime_schemas(include_callouts=True)

            connection = sqlite3.connect(database_path)
            try:
                tables = {
                    row[0] for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
            finally:
                connection.close()
            self.assertIn("automatic_callouts", tables)
            self.assertIn("candidates", tables)

    def test_supervised_runtime_refuses_incomplete_schema_without_mutating_it(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "incomplete.db"
            sqlite3.connect(database_path).close()
            with patch.dict(
                os.environ, {db.SCHEMA_BOOTSTRAPPED_ENV: "1"}
            ):
                with self.assertRaisesRegex(
                    RuntimeError, "schema is incomplete"
                ):
                    db.connect(database_path)

            connection = sqlite3.connect(database_path)
            try:
                tables = connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            finally:
                connection.close()
            self.assertEqual(tables, [])


if __name__ == "__main__":
    unittest.main()
