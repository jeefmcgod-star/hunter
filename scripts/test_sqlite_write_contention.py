import sqlite3
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from app import callouts, collector, rugcheck_logger
from app.db import (
    SQLITE_BUSY_TIMEOUT_MS,
    SQLITE_RUNTIME_BUSY_TIMEOUT_MS,
    connect,
    run_write_transaction,
)
from app.pumpportal import PumpPortalMigrationWorker
from app.solana_tracker_collection import SolanaTrackerCollectionWorker


MINT = "So11111111111111111111111111111111111111112"
POOL = "11111111111111111111111111111111"
NOW = datetime(2026, 10, 18, 12, 0, tzinfo=timezone.utc)


class FakeSolanaTrackerClient:
    def __init__(self):
        self.calls = 0
        self.guard = threading.Lock()

    def get_latest_tokens(self, page=1):
        with self.guard:
            self.calls += 1
        return []


class SQLiteAffectedWriterConcurrencyTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "hunter.db"
        connection = connect(self.db_path)
        migration_worker = PumpPortalMigrationWorker(
            stop_event=threading.Event(), api_key="test-key"
        )
        inserted = migration_worker._persist_event(
            connection,
            {
                "txType": "migrate",
                "mint": MINT,
                "signature": "migration-fixture-signature",
                "pool": POOL,
            },
        )
        self.assertTrue(inserted)
        run_write_transaction(
            connection,
            "clear_test_candidate",
            lambda: connection.execute(
                "DELETE FROM candidates WHERE mint=?", (MINT,)
            ),
            component="test",
        )
        connection.close()
        with patch("app.callouts.DB_PATH", self.db_path):
            callouts.initialize_callouts()
        with patch("app.rugcheck_logger.DB_PATH", self.db_path):
            rugcheck_logger.initialize_schema()
        self.tracker_api = FakeSolanaTrackerClient()

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_rugcheck_runtime_connection_uses_bounded_busy_timeout(self):
        with patch("app.rugcheck_logger.DB_PATH", self.db_path):
            connection = rugcheck_logger.open_database()
        try:
            self.assertEqual(
                connection.execute("PRAGMA busy_timeout").fetchone()[0],
                SQLITE_RUNTIME_BUSY_TIMEOUT_MS,
            )
        finally:
            connection.close()

    def test_rugcheck_schema_initialization_uses_bounded_busy_timeout(self):
        connection = sqlite3.connect(self.db_path, timeout=60)
        try:
            rugcheck_logger._initialize_database_schema(connection)
            self.assertEqual(
                connection.execute("PRAGMA busy_timeout").fetchone()[0],
                SQLITE_BUSY_TIMEOUT_MS,
            )
        finally:
            connection.close()

    def test_rugcheck_runtime_connection_does_not_initialize_schema(self):
        database_path = Path(self.temp_dir.name) / "incomplete.db"
        sqlite3.connect(database_path).close()
        with patch("app.rugcheck_logger.DB_PATH", database_path), patch.object(
            rugcheck_logger,
            "_initialize_database_schema",
            side_effect=AssertionError(
                "A runtime connection must not initialize schema."
            ),
        ):
            with self.assertRaisesRegex(
                RuntimeError, "supervised schema bootstrap"
            ):
                rugcheck_logger.open_database()

    def test_external_sqlite_writer_does_not_hold_hunter_lock_past_busy_timeout(self):
        with patch("app.rugcheck_logger.DB_PATH", self.db_path), \
             patch("app.rugcheck_logger.SQLITE_RUNTIME_BUSY_TIMEOUT_MS", 100):
            connection = rugcheck_logger.open_database()
        blocker = sqlite3.connect(self.db_path, timeout=0)
        blocker.execute("BEGIN IMMEDIATE")
        try:
            started = datetime.now(timezone.utc)
            with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
                run_write_transaction(
                    connection,
                    "bounded_external_writer",
                    lambda: connection.execute(
                        "INSERT INTO token_checks(mint) VALUES (?)",
                        ("blocked-write",),
                    ),
                    component="test",
                    max_attempts=1,
                    base_delay=0,
                )
            elapsed = (datetime.now(timezone.utc) - started).total_seconds()
            self.assertLess(elapsed, 2)

            blocker.rollback()
            run_write_transaction(
                connection,
                "write_after_external_writer",
                lambda: connection.execute(
                    "INSERT INTO token_checks(mint) VALUES (?)",
                    ("unblocked-write",),
                ),
                component="test",
                max_attempts=1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM token_checks WHERE mint=?",
                    ("unblocked-write",),
                ).fetchone()[0],
                1,
            )
        finally:
            blocker.close()
            connection.close()

    def test_three_affected_writers_race_without_losing_or_duplicating_events(self):
        start = threading.Barrier(5)
        results = []
        failures = []
        results_lock = threading.Lock()
        event = {
            "txType": "migrate",
            "mint": MINT,
            "signature": "concurrent-migration-fixture-signature",
            "pool": POOL,
        }
        pumpportal_worker = PumpPortalMigrationWorker(
            stop_event=threading.Event(), api_key="test-key"
        )
        solana_worker = SolanaTrackerCollectionWorker(
            self.tracker_api,
            db_path=self.db_path,
            discovery_interval_seconds=60,
        )

        def run_writer(name, operation):
            connection = None
            try:
                connection = connect(self.db_path)
                start.wait(timeout=5)
                result = operation(connection)
                with results_lock:
                    results.append((name, result))
            except Exception as error:
                with results_lock:
                    failures.append((name, error))
            finally:
                if connection is not None:
                    connection.close()

        operations = [
            (
                "reserve_discovery",
                lambda _connection: solana_worker.discover_if_due(now=NOW),
            ),
            (
                "enqueue_pending_migration_candidates",
                lambda connection: collector._enqueue_pending_migration_candidates(
                    connection, NOW
                ),
            ),
            (
                "persist_migration_first",
                lambda connection: pumpportal_worker._persist_event(
                    connection, event
                ),
            ),
            (
                "persist_migration_duplicate",
                lambda connection: pumpportal_worker._persist_event(
                    connection, event
                ),
            ),
        ]
        threads = [
            threading.Thread(target=run_writer, args=(name, operation))
            for name, operation in operations
        ]
        try:
            for thread in threads:
                thread.start()
            start.wait(timeout=5)
            for thread in threads:
                thread.join(timeout=10)
        finally:
            solana_worker.close()

        self.assertFalse(any(thread.is_alive() for thread in threads))
        self.assertEqual(failures, [])
        self.assertEqual(len(results), 4)
        self.assertEqual(self.tracker_api.calls, 0)
        by_name = dict(results)
        self.assertEqual(by_name["reserve_discovery"]["status"], "disabled")
        self.assertEqual(
            sum(by_name[name] for name in (
                "persist_migration_first",
                "persist_migration_duplicate",
            )),
            1,
        )

        verify = connect(self.db_path)
        try:
            self.assertEqual(
                verify.execute(
                    "SELECT COUNT(*) FROM candidates WHERE mint=?", (MINT,)
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                verify.execute(
                    "SELECT COUNT(*) FROM pumpportal_migration_event_inbox "
                    "WHERE event_id=? AND processing_status='pending'",
                    ("concurrent-migration-fixture-signature",),
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                verify.execute(
                    "SELECT COUNT(*) FROM pumpportal_migration_event_inbox "
                    "WHERE event_id=? AND processing_status='pending'",
                    ("migration-fixture-signature",),
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                verify.execute(
                    "SELECT COUNT(*) FROM solana_tracker_discovery_observations"
                ).fetchone()[0],
                0,
            )
        finally:
            verify.close()

    def test_rugcheck_persistence_races_safely_with_pumpportal(self):
        with patch("app.rugcheck_logger.DB_PATH", self.db_path):
            setup = rugcheck_logger.open_database()
            setup.close()
        row = rugcheck_logger.make_check_row(
            {
                "mint": MINT,
                "snapshot_id": 987654,
                "ts": NOW.isoformat(),
                "liquidity_usd": 1.0,
                "mcap": 1.0,
                "known_pool_addresses": [],
            },
            503,
            None,
        )
        migration_worker = PumpPortalMigrationWorker(
            stop_event=threading.Event(), api_key="test-key"
        )
        start = threading.Barrier(3)
        failures = []

        def persist_rugcheck():
            with patch("app.rugcheck_logger.DB_PATH", self.db_path):
                connection = rugcheck_logger.open_database()
            try:
                start.wait(timeout=5)
                rugcheck_logger.persist_rugcheck_observation(connection, row)
            except Exception as error:
                failures.append(("rugcheck", error))
            finally:
                connection.close()

        def persist_pumpportal():
            connection = connect(self.db_path)
            try:
                start.wait(timeout=5)
                migration_worker._persist_event(
                    connection,
                    {
                        "txType": "migrate",
                        "mint": MINT,
                        "signature": "concurrent-migration-signature",
                        "pool": POOL,
                    },
                )
            except Exception as error:
                failures.append(("pumpportal", error))
            finally:
                connection.close()

        threads = [
            threading.Thread(target=persist_rugcheck),
            threading.Thread(target=persist_pumpportal),
        ]
        for thread in threads:
            thread.start()
        start.wait(timeout=5)
        for thread in threads:
            thread.join(timeout=10)

        self.assertFalse(any(thread.is_alive() for thread in threads))
        self.assertEqual(failures, [])
        verify = connect(self.db_path)
        try:
            self.assertEqual(
                verify.execute(
                    "SELECT COUNT(*) FROM token_checks WHERE snapshot_id=?",
                    (987654,),
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                verify.execute(
                    "SELECT COUNT(*) FROM security_observations WHERE snapshot_id=?",
                    (987654,),
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                verify.execute(
                    "SELECT COUNT(*) FROM pumpportal_migration_event_inbox "
                    "WHERE event_id=? AND processing_status='pending'",
                    ("concurrent-migration-signature",),
                ).fetchone()[0],
                1,
            )
        finally:
            verify.close()


if __name__ == "__main__":
    unittest.main()
