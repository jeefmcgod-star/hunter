import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from app.collector import (
    _mark_migration_discovery_attempt,
    _migration_retry_delay,
    _persist_mint_snapshot_with_retry,
)


class SnapshotPersistenceRetryTests(unittest.TestCase):
    def test_migration_discovery_retry_backoff_is_bounded(self):
        self.assertEqual(_migration_retry_delay(1), 15)
        self.assertEqual(_migration_retry_delay(2), 30)
        self.assertEqual(_migration_retry_delay(99), 300)

    def test_migration_retry_records_outcome_and_does_not_drop_event(self):
        connection = sqlite3.connect(":memory:")
        connection.execute(
            """CREATE TABLE pumpportal_migration_event_inbox (
                event_id TEXT PRIMARY KEY,mint TEXT,processing_status TEXT,
                discovery_attempts INTEGER,next_discovery_at TEXT,
                last_discovery_error TEXT,processing_error TEXT
            )"""
        )
        connection.execute(
            """INSERT INTO pumpportal_migration_event_inbox
            VALUES ('event','mint','pending',0,NULL,NULL,NULL)"""
        )
        connection.commit()
        _mark_migration_discovery_attempt(
            connection, "mint", "2026-10-16T00:00:00+00:00",
            "success_empty", "no matching pool",
        )
        row = connection.execute(
            """SELECT processing_status,discovery_attempts,
                      next_discovery_at,last_discovery_error,processing_error
            FROM pumpportal_migration_event_inbox WHERE event_id='event'"""
        ).fetchone()
        self.assertEqual(row[0], "pending")
        self.assertEqual(row[1], 1)
        self.assertTrue(row[2].startswith("2026-10-16T00:00:15"))
        self.assertEqual(row[3], "no matching pool")
        self.assertEqual(row[4], "provider_returned_no_market_pair")
        connection.close()

    def test_busy_writer_lock_is_retried_after_rollback(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "snapshot-retry.db"
        connection = sqlite3.connect(path, timeout=0)
        other_writer = sqlite3.connect(path, timeout=0)
        self.addCleanup(other_writer.close)
        self.addCleanup(connection.close)
        connection.execute("PRAGMA journal_mode=WAL")
        other_writer.execute("PRAGMA journal_mode=WAL")
        connection.execute("CREATE TABLE observations (value INTEGER)")
        connection.execute("INSERT INTO observations VALUES (0)")
        connection.commit()

        other_writer.execute("UPDATE observations SET value=1")
        self.assertTrue(other_writer.in_transaction)

        def persist():
            connection.execute("UPDATE observations SET value=2")
            return connection.execute(
                "SELECT value FROM observations"
            ).fetchone()[0]

        def release_writer(_delay):
            other_writer.commit()

        with (
            patch("app.collector.log_cycle_exception"),
            patch("app.collector.time.sleep", side_effect=release_writer),
        ):
            result, retries = _persist_mint_snapshot_with_retry(
                connection,
                persist,
                mint="TestMint",
                pass_started_at="test-pass",
            )

        self.assertEqual(result, 2)
        self.assertEqual(retries, 1)
        self.assertEqual(
            connection.execute(
                "SELECT value FROM observations"
            ).fetchone()[0],
            2,
        )

    def test_non_lock_operational_error_is_not_retried(self):
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        calls = 0

        def persist():
            nonlocal calls
            calls += 1
            raise sqlite3.OperationalError("no such table: missing_table")

        with self.assertRaisesRegex(
            sqlite3.OperationalError, "no such table"
        ):
            _persist_mint_snapshot_with_retry(
                connection,
                persist,
                mint="TestMint",
                pass_started_at="test-pass",
            )

        self.assertEqual(calls, 1)


if __name__ == "__main__":
    unittest.main()
