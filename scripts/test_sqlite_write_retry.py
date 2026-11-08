import sqlite3
import multiprocessing
import threading
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from app.db import (
    SQLITE_RUNTIME_BUSY_TIMEOUT_MS,
    connect,
    coordinate_database_writes,
    run_write_transaction,
)


def _multiprocess_serialized_writer(path, value, barrier, active, maximum, guard, results):
    connection = sqlite3.connect(path, timeout=5)
    try:
        barrier.wait(timeout=10)

        def persist():
            with guard:
                active.value += 1
                maximum.value = max(maximum.value, active.value)
            try:
                time.sleep(0.15)
                connection.execute("INSERT INTO writes(value) VALUES (?)", (value,))
            finally:
                with guard:
                    active.value -= 1

        result = run_write_transaction(
            connection, f"multiprocess_{value}", persist,
            component="test_multiprocess", max_attempts=2, base_delay=0,
        )
        results.put((value, "ok", result[1]))
    except Exception as error:
        results.put((value, type(error).__name__, str(error)))
    finally:
        connection.close()


class SQLiteWriteRetryTests(unittest.TestCase):
    def test_runtime_connections_allow_shorter_writer_contention(self):
        self.assertEqual(SQLITE_RUNTIME_BUSY_TIMEOUT_MS, 1000)
        with tempfile.TemporaryDirectory() as directory:
            connection = connect(Path(directory) / "busy-timeout.db")
            try:
                timeout = connection.execute(
                    "PRAGMA busy_timeout"
                ).fetchone()[0]
            finally:
                connection.close()
        self.assertEqual(timeout, 1000)

    def test_project_connection_rejects_writes_outside_coordinated_transaction(self):
        with tempfile.TemporaryDirectory() as directory:
            connection = connect(Path(directory) / "guarded.db")
            try:
                with self.assertRaisesRegex(
                    sqlite3.DatabaseError, "not authorized"
                ):
                    connection.execute(
                        "CREATE TABLE uncoordinated(value INTEGER)"
                    )
                with self.assertRaisesRegex(
                    sqlite3.DatabaseError, "not authorized"
                ):
                    connection.execute(
                        "INSERT INTO candidates(mint) VALUES (?)", ("unlocked",)
                    )
                with self.assertRaisesRegex(
                    sqlite3.DatabaseError, "not authorized"
                ):
                    connection.execute("BEGIN IMMEDIATE")
                self.assertFalse(connection.in_transaction)

                with coordinate_database_writes(
                    connection,
                    component="test_schema",
                    operation="create_coordinated_table",
                ):
                    connection.execute(
                        "CREATE TABLE coordinated(value INTEGER)"
                    )
                    connection.commit()
                run_write_transaction(
                    connection,
                    "guarded_insert",
                    lambda: connection.execute(
                        "INSERT INTO candidates(mint) VALUES (?)", ("locked",)
                    ),
                    component="test",
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT mint FROM candidates WHERE mint='locked'"
                    ).fetchone()[0],
                    "locked",
                )
            finally:
                connection.close()

    def test_cross_process_writers_are_serialized_and_owner_wait_is_visible(self):
        context = multiprocessing.get_context("spawn")
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "cross-process.db")
            setup = sqlite3.connect(path)
            setup.execute("CREATE TABLE writes (value INTEGER PRIMARY KEY)")
            setup.commit()
            setup.close()
            barrier = context.Barrier(2)
            active = context.Value("i", 0)
            maximum = context.Value("i", 0)
            guard = context.Lock()
            results = context.Queue()
            processes = [
                context.Process(
                    target=_multiprocess_serialized_writer,
                    args=(path, value, barrier, active, maximum, guard, results),
                )
                for value in (1, 2)
            ]
            for process in processes:
                process.start()
            for process in processes:
                process.join(timeout=15)
            self.assertFalse(any(process.is_alive() for process in processes))
            self.assertEqual([process.exitcode for process in processes], [0, 0])
            self.assertEqual(
                sorted(results.get(timeout=2)[:2] for _ in processes),
                [(1, "ok"), (2, "ok")],
            )
            self.assertEqual(maximum.value, 1)
            verify = sqlite3.connect(path)
            try:
                self.assertEqual(
                    verify.execute("SELECT value FROM writes ORDER BY value").fetchall(),
                    [(1,), (2,)],
                )
            finally:
                verify.close()

    def test_callback_lock_failure_rolls_back_before_retry(self):
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        connection.execute("CREATE TABLE writes (id INTEGER PRIMARY KEY)")
        connection.commit()
        calls = 0

        def write_then_fail_once():
            nonlocal calls
            calls += 1
            if calls > 1:
                self.assertEqual(
                    connection.execute("SELECT COUNT(*) FROM writes").fetchone()[0],
                    0,
                )
            connection.execute("INSERT INTO writes VALUES (1)")
            if calls == 1:
                raise sqlite3.OperationalError("database is locked")
            return calls

        with patch("app.db.time.sleep"):
            result, retries = run_write_transaction(
                connection, "rollback_before_retry", write_then_fail_once,
                component="test", base_delay=0,
            )

        self.assertEqual((result, retries), (2, 1))
        self.assertEqual(connection.execute("SELECT id FROM writes").fetchall(), [(1,)])
        self.assertFalse(connection.in_transaction)

    def test_busy_writer_is_rolled_back_then_retried_without_duplicate_effects(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "writes.db"
        connection = sqlite3.connect(path, timeout=0)
        blocker = sqlite3.connect(path, timeout=0)
        self.addCleanup(connection.close)
        self.addCleanup(blocker.close)
        connection.execute("PRAGMA journal_mode=WAL")
        blocker.execute("PRAGMA journal_mode=WAL")
        connection.execute("CREATE TABLE writes (id INTEGER PRIMARY KEY)")
        connection.commit()
        blocker.execute("INSERT INTO writes VALUES (1)")

        def release_blocker(_delay):
            blocker.commit()

        with patch("app.db.time.sleep", side_effect=release_blocker):
            result, retries = run_write_transaction(
                connection,
                "insert_test_row",
                lambda: connection.execute("INSERT INTO writes VALUES (2)").rowcount,
                component="test",
                base_delay=0,
            )

        self.assertEqual(result, 1)
        self.assertEqual(retries, 1)
        self.assertEqual(
            connection.execute("SELECT id FROM writes ORDER BY id").fetchall(),
            [(1,), (2,)],
        )

    def test_non_lock_database_errors_are_not_retried(self):
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        calls = 0

        def fail():
            nonlocal calls
            calls += 1
            connection.execute("INSERT INTO missing_table VALUES (1)")

        with self.assertRaisesRegex(sqlite3.OperationalError, "no such table"):
            run_write_transaction(
                connection, "invalid_insert", fail, component="test"
            )
        self.assertEqual(calls, 1)
        self.assertFalse(connection.in_transaction)

    def test_same_database_writers_are_serialized_between_threads(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "serialized.db"
            setup = sqlite3.connect(path)
            setup.execute("CREATE TABLE writes (value INTEGER PRIMARY KEY)")
            setup.commit()
            setup.close()

            start = threading.Barrier(3)
            state_lock = threading.Lock()
            active = 0
            max_active = 0
            failures = []

            def writer(value):
                nonlocal active, max_active
                connection = sqlite3.connect(path, timeout=0.1)
                try:
                    start.wait(timeout=5)

                    def persist():
                        nonlocal active, max_active
                        with state_lock:
                            active += 1
                            max_active = max(max_active, active)
                        try:
                            time.sleep(0.05)
                            connection.execute(
                                "INSERT INTO writes(value) VALUES (?)",
                                (value,),
                            )
                        finally:
                            with state_lock:
                                active -= 1

                    run_write_transaction(
                        connection,
                        f"concurrent_writer_{value}",
                        persist,
                        component="test",
                        max_attempts=2,
                        base_delay=0,
                    )
                except Exception as error:
                    failures.append(error)
                finally:
                    connection.close()

            threads = [
                threading.Thread(target=writer, args=(value,))
                for value in (1, 2)
            ]
            for thread in threads:
                thread.start()
            start.wait(timeout=5)
            for thread in threads:
                thread.join(timeout=5)

            self.assertFalse(any(thread.is_alive() for thread in threads))
            self.assertEqual(failures, [])
            self.assertEqual(max_active, 1)
            verify = sqlite3.connect(path)
            try:
                self.assertEqual(
                    verify.execute(
                        "SELECT value FROM writes ORDER BY value"
                    ).fetchall(),
                    [(1,), (2,)],
                )
            finally:
                verify.close()

    def test_schema_bootstrap_and_runtime_writes_share_the_same_writer_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "schema-coordination.db"
            setup = sqlite3.connect(path)
            setup.execute("CREATE TABLE writes (value INTEGER PRIMARY KEY)")
            setup.commit()
            setup.close()

            start = threading.Barrier(3)
            state_lock = threading.Lock()
            active = 0
            max_active = 0
            failures = []

            def enter_write(schema):
                nonlocal active, max_active
                connection = sqlite3.connect(path, timeout=0.2)
                start.wait(timeout=5)

                def critical_section():
                    nonlocal active, max_active
                    with state_lock:
                        active += 1
                        max_active = max(max_active, active)
                    try:
                        time.sleep(0.05)
                        connection.execute(
                            "INSERT INTO writes VALUES (?)",
                            (2 if schema else 1,),
                        )
                    finally:
                        with state_lock:
                            active -= 1

                try:
                    if schema:
                        with coordinate_database_writes(
                            connection,
                            component="test_schema",
                            operation="bootstrap",
                        ):
                            critical_section()
                            connection.commit()
                    else:
                        run_write_transaction(
                            connection, "runtime_write", critical_section,
                            component="test",
                        )
                except Exception as error:
                    failures.append(error)
                finally:
                    connection.close()

            threads = [
                threading.Thread(
                    target=enter_write,
                    args=(schema,),
                )
                for schema in (False, True)
            ]
            for thread in threads:
                thread.start()
            start.wait(timeout=5)
            for thread in threads:
                thread.join(timeout=5)

            self.assertFalse(any(thread.is_alive() for thread in threads))
            self.assertEqual(failures, [])
            self.assertEqual(max_active, 1)

    def test_full_write_diagnostics_can_be_enabled_for_live_sampling(self):
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        with patch("app.db.SQLITE_WRITE_DIAGNOSTICS_ENABLED", True):
            with self.assertLogs("app.db", level="INFO") as captured:
                run_write_transaction(
                    connection,
                    "sampled_write",
                    lambda: connection.execute("SELECT 1").fetchone()[0],
                    component="test",
                )
        output = "\n".join(captured.output)
        self.assertIn("sqlite_write_complete", output)
        self.assertIn("transaction_execution_ms=", output)
        self.assertIn("outcome=success", output)

    def test_prolonged_rugcheck_write_reports_lock_hold_duration(self):
        with tempfile.TemporaryDirectory() as directory:
            connection = sqlite3.connect(Path(directory) / "rugcheck.db")
            connection.execute("CREATE TABLE observations (value INTEGER)")
            connection.commit()
            try:
                with patch("app.db.SQLITE_WRITE_DIAGNOSTICS_ENABLED", True), \
                     self.assertLogs("app.db", level="INFO") as captured:
                    run_write_transaction(
                        connection,
                        "persist_rugcheck_observation",
                        lambda: (
                            time.sleep(0.3),
                            connection.execute(
                                "INSERT INTO observations VALUES (1)"
                            ),
                        ),
                        component="rugcheck",
                    )
            finally:
                connection.close()

        output = "\n".join(captured.output)
        self.assertIn("hunter_advisory_writer_lock_released", output)
        self.assertIn("component=rugcheck", output)
        self.assertIn("held_ms=", output)
        self.assertIn("sqlite_write_complete", output)

    def test_writer_lock_is_released_after_callback_exception(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "exception-release.db"
            connection = sqlite3.connect(path)
            connection.execute("CREATE TABLE writes (value INTEGER)")
            connection.commit()
            try:
                with patch("app.db.SQLITE_WRITE_DIAGNOSTICS_ENABLED", True), \
                     self.assertLogs("app.db", level="INFO") as captured:
                    with self.assertRaisesRegex(RuntimeError, "simulated"):
                        run_write_transaction(
                            connection,
                            "rugcheck_exception",
                            lambda: (_ for _ in ()).throw(
                                RuntimeError("simulated persistence error")
                            ),
                            component="rugcheck",
                        )
                run_write_transaction(
                    connection,
                    "writer_after_exception",
                    lambda: connection.execute(
                        "INSERT INTO writes VALUES (2)"
                    ),
                    component="pumpportal",
                )
                self.assertEqual(
                    connection.execute("SELECT value FROM writes").fetchall(),
                    [(2,)],
                )
            finally:
                connection.close()

        self.assertIn("sqlite_write_failed", "\n".join(captured.output))
        self.assertIn(
            "hunter_advisory_writer_lock_released", "\n".join(captured.output)
        )

    def test_nested_transactions_reenter_the_database_writer_lock(self):
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        connection.execute("CREATE TABLE writes (value INTEGER PRIMARY KEY)")
        connection.commit()

        def outer_write():
            connection.execute("INSERT INTO writes VALUES (1)")
            run_write_transaction(
                connection,
                "nested_write",
                lambda: connection.execute("INSERT INTO writes VALUES (2)"),
                component="test",
            )

        run_write_transaction(
            connection, "outer_write", outer_write, component="test"
        )
        self.assertEqual(
            connection.execute("SELECT value FROM writes ORDER BY value").fetchall(),
            [(1,), (2,)],
        )

    def test_unmanaged_outer_transaction_is_rejected_without_releasing_it(self):
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        connection.execute("CREATE TABLE writes (value INTEGER PRIMARY KEY)")
        connection.commit()
        connection.execute("BEGIN IMMEDIATE")
        connection.execute("INSERT INTO writes VALUES (1)")

        with self.assertRaisesRegex(RuntimeError, "started outside"):
            run_write_transaction(
                connection,
                "nested_after_unmanaged_write",
                lambda: connection.execute("INSERT INTO writes VALUES (2)"),
                component="test",
            )

        self.assertTrue(connection.in_transaction)
        connection.rollback()
        run_write_transaction(
            connection,
            "write_after_unmanaged_rollback",
            lambda: connection.execute("INSERT INTO writes VALUES (3)"),
            component="test",
        )
        self.assertEqual(
            connection.execute("SELECT value FROM writes").fetchall(), [(3,)]
        )

    def test_retry_diagnostics_separate_lock_wait_work_and_backoff(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "diagnostics.db"
            connection = sqlite3.connect(path, timeout=0)
            blocker = sqlite3.connect(path, timeout=0)
            connection.execute("PRAGMA journal_mode=WAL")
            blocker.execute("PRAGMA journal_mode=WAL")
            connection.execute("CREATE TABLE writes (value INTEGER PRIMARY KEY)")
            connection.commit()
            blocker.execute("INSERT INTO writes VALUES (1)")

            def release_blocker(_delay):
                blocker.commit()

            try:
                with patch("app.db.time.sleep", side_effect=release_blocker), \
                     self.assertLogs("app.db", level="INFO") as captured:
                    result, retries = run_write_transaction(
                        connection,
                        "diagnostic_retry",
                        lambda: connection.execute(
                            "INSERT INTO writes VALUES (2)"
                        ).rowcount,
                        component="test",
                        max_attempts=3,
                        base_delay=0.01,
                    )
            finally:
                connection.close()
                blocker.close()

        self.assertEqual((result, retries), (1, 1))
        output = "\n".join(captured.output)
        for field in (
            "process_lock_wait_ms=",
            "cross_process_lock_wait_ms=",
            "sqlite_begin_wait_ms=",
            "transaction_execution_ms=",
            "retry_delay_ms=",
            "thread_id=",
            "database_id=",
            "outcome=retrying",
            "outcome=success",
        ):
            self.assertIn(field, output)

    def test_external_busy_writer_fails_after_configured_bounded_attempts(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bounded.db"
            connection = sqlite3.connect(path, timeout=0)
            blocker = sqlite3.connect(path, timeout=0)
            connection.execute("PRAGMA journal_mode=WAL")
            blocker.execute("PRAGMA journal_mode=WAL")
            connection.execute("CREATE TABLE writes (value INTEGER PRIMARY KEY)")
            connection.commit()
            blocker.execute("BEGIN IMMEDIATE")
            blocker.execute("INSERT INTO writes VALUES (1)")
            callback_calls = []

            try:
                with self.assertLogs("app.db", level="ERROR") as captured:
                    with self.assertRaisesRegex(
                        sqlite3.OperationalError, "locked"
                    ):
                        run_write_transaction(
                            connection,
                            "bounded_external_lock",
                            lambda: callback_calls.append(True),
                            component="test",
                            max_attempts=2,
                            base_delay=0,
                        )
            finally:
                blocker.rollback()
                connection.close()
                blocker.close()

        self.assertEqual(callback_calls, [])
        output = "\n".join(captured.output)
        self.assertIn("retry_count=1/1", output)
        self.assertIn("outcome=failure", output)
        self.assertIn("sqlite_begin_wait_ms=", output)


if __name__ == "__main__":
    unittest.main()
