import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from app import callouts, db, rugcheck_logger
from app.runtime_lock import (
    ProcessAlreadyRunningError,
    ProcessLock,
    _safe_command_line,
    record_runtime_process,
    runtime_lock_path,
)
from app import collector as collector_app
from scripts import run_collector
from scripts import run_hunter


class RuntimeSchemaBootstrapTests(unittest.TestCase):
    def test_service_restart_backoff_is_bounded(self):
        self.assertEqual(
            [
                run_hunter._service_restart_delay(attempt)
                for attempt in range(1, 7)
            ],
            [5, 10, 20, 40, 60, 60],
        )

    def test_console_thesis_worker_reports_sqlite_error_details(self):
        stop_event = threading.Event()
        stop_event.set()
        output = StringIO()
        with (
            patch.object(
                run_hunter,
                "process_next_callout_thesis_job",
                side_effect=sqlite3.OperationalError("database is locked"),
            ),
            redirect_stdout(output),
            self.assertLogs("scripts.run_hunter", level="ERROR"),
        ):
            run_hunter._console_thesis_worker(stop_event)

        self.assertIn("database is locked", output.getvalue())
        self.assertIn("sqlite_errorcode", output.getvalue())

    def test_console_thesis_worker_displays_mcap_for_pending_result(self):
        stop_event = threading.Event()
        stop_event.set()
        output = StringIO()
        with (
            patch.object(
                run_hunter,
                "process_next_callout_thesis_job",
                side_effect=[7, None],
            ),
            patch.object(
                run_hunter,
                "get_callout_thesis_result",
                return_value={
                    "status": "pending",
                    "callout_mint": "mint-1",
                    "entry_mcap": 1234.5,
                },
            ),
            redirect_stdout(output),
        ):
            run_hunter._console_thesis_worker(stop_event)

        self.assertIn("Mint: mint-1 | Entry Mcap: $1,234.50", output.getvalue())
        self.assertIn("retry queued", output.getvalue())
        self.assertNotIn("Post-callout thesis worker error", output.getvalue())

    def test_process_lock_excludes_second_process_and_releases_on_close(self):
        with tempfile.TemporaryDirectory() as directory:
            lock_path = runtime_lock_path(directory, "supervisor")
            code = "\n".join((
                "import sys",
                "from app.runtime_lock import ProcessLock, ProcessAlreadyRunningError",
                "try_lock = ProcessLock(sys.argv[1])",
                "try:",
                "    try_lock.acquire()",
                "except ProcessAlreadyRunningError:",
                "    print('locked')",
                "else:",
                "    print('acquired')",
                "    try_lock.close()",
            ))
            holder = ProcessLock(lock_path).acquire()
            try:
                blocked = subprocess.run(
                    [sys.executable, "-c", code, str(lock_path)],
                    cwd=run_hunter.ROOT,
                    capture_output=True,
                    text=True,
                    timeout=10,
                    check=True,
                )
                self.assertEqual(blocked.stdout.strip(), "locked")
            finally:
                holder.close()
            released = subprocess.run(
                [sys.executable, "-c", code, str(lock_path)],
                cwd=run_hunter.ROOT,
                capture_output=True,
                text=True,
                timeout=10,
                check=True,
            )
            self.assertEqual(released.stdout.strip(), "acquired")

    def test_concurrent_launchers_with_different_databases_share_project_lock(self):
        child_code = "\n".join((
            "import sys, time",
            "from pathlib import Path",
            "sys.path.insert(0, sys.argv[7])",
            "from app.runtime_lock import ProcessLock, ProcessAlreadyRunningError, runtime_lock_path",
            "project_root, service, database, gate, release, marker = sys.argv[1:7]",
            "while not Path(gate).exists(): time.sleep(0.01)",
            "lock = ProcessLock(runtime_lock_path(project_root, service))",
            "try:",
            "    lock.acquire()",
            "except ProcessAlreadyRunningError:",
            "    print('rejected', flush=True)",
            "    raise SystemExit(2)",
            "with open(marker, 'a', encoding='utf-8') as output:",
            "    output.write(database + '\\n')",
            "print('acquired', flush=True)",
            "while not Path(release).exists(): time.sleep(0.01)",
            "lock.close()",
        ))
        for service in ("supervisor", "collector"):
            with self.subTest(service=service), tempfile.TemporaryDirectory() as directory:
                root = Path(directory) / "project"
                root.mkdir()
                gate = Path(directory) / "start"
                release = Path(directory) / "release"
                marker = Path(directory) / "workers-started"
                databases = [
                    Path(directory) / "first.db",
                    Path(directory) / "second.db",
                ]
                processes = []
                try:
                    for index, database in enumerate(databases):
                        working_directory = root if index == 0 else Path(directory)
                        processes.append(subprocess.Popen(
                            [
                                sys.executable, "-c", child_code,
                                str(root), service, str(database),
                                str(gate), str(release), str(marker),
                                str(run_hunter.ROOT),
                            ],
                            cwd=working_directory,
                            env={
                                **os.environ,
                                "HUNTER_DB_PATH": str(database),
                            },
                            stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE,
                            text=True,
                        ))
                    gate.touch()
                    outcomes = [
                        process.stdout.readline().strip()
                        for process in processes
                    ]
                    release.touch()
                    for process in processes:
                        process.communicate(timeout=10)
                    self.assertEqual(sorted(outcomes), ["acquired", "rejected"])
                    self.assertEqual(
                        sorted(process.returncode for process in processes),
                        [0, 2],
                    )
                    self.assertEqual(
                        len(marker.read_text(encoding="utf-8").splitlines()),
                        1,
                    )
                finally:
                    release.touch()
                    for process in processes:
                        if process.poll() is None:
                            process.terminate()
                            process.wait(timeout=10)

    def test_lock_is_released_when_lock_holding_process_is_terminated(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "project"
            lock_path = runtime_lock_path(root, "collector")
            acquired = Path(directory) / "acquired"
            code = "\n".join((
                "import sys, time",
                "from pathlib import Path",
                "from app.runtime_lock import ProcessLock",
                "lock = ProcessLock(sys.argv[1]).acquire()",
                "Path(sys.argv[2]).touch()",
                "while True: time.sleep(1)",
            ))
            holder = subprocess.Popen(
                [
                    sys.executable, "-c", code, str(lock_path), str(acquired)
                ],
                cwd=run_hunter.ROOT,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            try:
                deadline = time.monotonic() + 10
                while not acquired.exists() and holder.poll() is None:
                    if time.monotonic() >= deadline:
                        self.fail("Lock-holder process did not acquire the lock.")
                    time.sleep(0.01)
                self.assertTrue(acquired.exists())
                holder.terminate()
                holder.wait(timeout=10)
            finally:
                if holder.poll() is None:
                    holder.terminate()
                    holder.wait(timeout=10)
                if holder.stderr is not None:
                    holder.stderr.close()
            with ProcessLock(lock_path):
                pass

    def test_duplicate_collector_launcher_is_rejected_before_worker_start(self):
        with tempfile.TemporaryDirectory() as directory:
            lock_path = Path(directory) / "hunter.collector.lock"
            with (
                patch.object(
                    run_collector,
                    "runtime_lock_path",
                    return_value=lock_path,
                ),
                patch.object(run_collector, "record_runtime_process"),
                patch.object(collector_app, "run_forever") as run_forever,
                ProcessLock(lock_path),
                self.assertRaises(ProcessAlreadyRunningError),
            ):
                run_collector.main()
            run_forever.assert_not_called()

    def test_duplicate_supervisor_exits_before_starting_services(self):
        with tempfile.TemporaryDirectory() as directory:
            project_root = Path(directory) / "project"
            database = Path(directory) / "custom.db"
            with (
                patch.object(db, "DB_PATH", database),
                patch.object(run_hunter, "ROOT", project_root),
                ProcessLock(runtime_lock_path(project_root, "supervisor")),
                patch.object(
                    run_hunter,
                    "_run_services",
                    side_effect=AssertionError(
                        "Duplicate supervisor must not start services."
                    ),
                ),
                redirect_stderr(StringIO()) as stderr,
            ):
                self.assertEqual(
                    run_hunter.main(["--no-discord"]),
                    2,
                )
                self.assertIn("already running", stderr.getvalue())
            diagnostic = json.loads(
                (project_root / "logs" / "runtime_processes.jsonl")
                .read_text(encoding="utf-8")
            )
            self.assertEqual(diagnostic["lock_status"], "rejected")
            self.assertEqual(diagnostic["database_path"], str(database.resolve()))

    def test_script_duplicate_exits_before_importing_runtime_services(self):
        with tempfile.TemporaryDirectory() as directory:
            lock_path = Path(directory) / "hunter.supervisor.lock"
            script_path = run_hunter.ROOT / "scripts" / "run_hunter.py"
            code = "\n".join((
                "import runpy,sys",
                "from pathlib import Path",
                "import app.runtime_lock as runtime_lock",
                "lock_path=Path(sys.argv[1])",
                "script_path=Path(sys.argv[2])",
                "runtime_lock.runtime_lock_path=lambda root,service: lock_path",
                "runtime_lock.record_runtime_process=lambda *a,**k: None",
                "try:",
                "    runpy.run_path(str(script_path),run_name='__main__')",
                "except SystemExit as error:",
                "    print('exit=',error.code,'callouts_loaded=',",
                "          'app.callouts' in sys.modules)",
                "    raise",
            ))
            with ProcessLock(lock_path):
                result = subprocess.run(
                    [sys.executable, "-c", code, str(lock_path), str(script_path)],
                    cwd=run_hunter.ROOT,
                    capture_output=True,
                    text=True,
                    timeout=10,
                )

            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertIn("already running", result.stderr)
            self.assertIn("callouts_loaded= False", result.stdout)

    def test_project_lock_path_is_independent_of_database_configuration(self):
        with tempfile.TemporaryDirectory() as directory:
            project_root = Path(directory) / "project"
            lock_path = runtime_lock_path(project_root, "collector")
            self.assertEqual(
                lock_path,
                project_root / "data" / "hunter.collector.lock",
            )

    def test_runtime_process_diagnostic_records_process_and_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            project_root = Path(directory) / "project"
            database_path = Path(directory) / "custom.db"
            lock_path = runtime_lock_path(project_root, "collector")
            record_runtime_process(
                project_root,
                "collector",
                database_path,
                lock_path,
                "acquired",
            )
            record = json.loads(
                (project_root / "logs" / "runtime_processes.jsonl")
                .read_text(encoding="utf-8")
            )
            self.assertEqual(record["service"], "collector")
            self.assertEqual(record["lock_status"], "acquired")
            self.assertEqual(record["pid"], os.getpid())
            self.assertEqual(record["parent_pid"], os.getppid())
            self.assertEqual(
                record["executable_path"], str(Path(sys.executable).resolve())
            )
            self.assertEqual(
                record["command_line"][0], str(Path(sys.executable).resolve())
            )
            self.assertEqual(
                record["database_path"], str(database_path.resolve())
            )
            self.assertEqual(record["lock_path"], str(lock_path.resolve()))

    def test_runtime_command_line_redacts_secrets_without_hiding_script(self):
        safe = _safe_command_line([
            r"C:\Python\python.exe",
            r"C:\dev\hunter\scripts\run_token_thesis.py",
            "--api-key",
            "sensitive-key",
            "--duration=30",
            "wss://example.test/?api-key=second-secret",
        ])
        self.assertIn("run_token_thesis.py", safe[1])
        self.assertEqual(safe[2:4], ["--api-key", "[REDACTED]"])
        self.assertNotIn("sensitive-key", " ".join(safe))
        self.assertNotIn("second-secret", " ".join(safe))

    def test_scorecard_reports_24h_outcome_return(self):
        record = {
            "mint": "outcome-mint",
            "entry_mcap": 25_000,
            "entry_price": 1.0,
        }
        outcome_stats = {
            "wins": 1,
            "resolved": 2,
            "win_rate_pct": 50.0,
            "average_24h_outcome_return_pct": 12.5,
            "pending": 1,
        }
        output = StringIO()
        with (
            patch.object(
                run_hunter,
                "callout_digest",
                return_value=([], None, outcome_stats, [record]),
            ),
            redirect_stdout(output),
        ):
            run_hunter._print_callout_scorecard()
        self.assertIn("Average 24h Outcome Return: +12.50%", output.getvalue())
        self.assertIn("Token: `outcome-mint`", output.getvalue())
        self.assertNotIn("Peak Mcap", output.getvalue())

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
            [name for name, _script in run_hunter.SERVICES],
            ["Discord bot", "collector", "RugCheck logger"],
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
                tables = {
                    row[1] for row in before if row[0] == "table"
                }
                self.assertTrue({
                    "ml_candidate_evaluations",
                    "ml_candidate_outcomes",
                    "ml_model_runs",
                    "ml_shadow_predictions",
                    "ml_pipeline_state",
                }.issubset(tables))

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
