import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from app.db import run_write_transaction


class SQLiteWriteRetryTests(unittest.TestCase):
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


if __name__ == "__main__":
    unittest.main()
