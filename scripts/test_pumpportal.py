import json
import sqlite3
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from app.pumpportal import (
    PumpPortalMigrationWorker,
    parse_migration_event,
    pumpportal_websocket_url,
)
from app.db import initialize_pumpportal_schema


MINT = "So11111111111111111111111111111111111111112"
POOL = "11111111111111111111111111111111"
SIGNATURE = "migration-signature"


class PumpPortalMigrationTests(unittest.TestCase):
    def setUp(self):
        self.connection = sqlite3.connect(":memory:")
        self.connection.execute(
            """CREATE TABLE candidates (
                mint TEXT PRIMARY KEY,first_seen_at TEXT,symbol TEXT,
                first_dex_id TEXT,first_mcap REAL,last_pool_seen_at TEXT
            )"""
        )
        self.connection.execute(
            "CREATE TABLE candidate_tracking_exclusions (mint TEXT PRIMARY KEY)"
        )
        self.connection.execute(
            """CREATE TABLE snapshots (
                id INTEGER PRIMARY KEY,mint TEXT,ts TEXT,found INTEGER,
                pair_address TEXT
            )"""
        )
        initialize_pumpportal_schema(self.connection)
        self.connection.execute(
            """CREATE TABLE token_lifecycle_observations (
                snapshot_id INTEGER PRIMARY KEY,mint TEXT NOT NULL,
                launchpad TEXT,status TEXT NOT NULL,observed_at TEXT NOT NULL,
                source TEXT NOT NULL,migration_signature TEXT,
                destination_pool TEXT,evidence_json TEXT,error TEXT
            )"""
        )
        self.connection.execute(
            "INSERT INTO candidates (mint) VALUES (?)", (MINT,)
        )
        self.worker = PumpPortalMigrationWorker(
            stop_event=threading.Event(),
            api_key="test-key",
        )

    def tearDown(self):
        self.connection.close()

    @staticmethod
    def _event(**changes):
        return {
            "txType": "migrate",
            "mint": MINT,
            "signature": SIGNATURE,
            "pool": POOL,
            **changes,
        }

    def test_parser_accepts_only_well_formed_migration_events(self):
        parsed = parse_migration_event(self._event())
        self.assertEqual(
            {key: parsed[key] for key in ("mint", "signature", "pool")},
            {"mint": MINT, "signature": SIGNATURE, "pool": POOL},
        )
        self.assertIsNone(parse_migration_event({"message": "subscribed"}))
        self.assertIsNone(parse_migration_event(self._event(txType="create")))
        self.assertIsNone(parse_migration_event(self._event(mint="not-a-mint")))
        self.assertIsNone(parse_migration_event(self._event(pool="not-a-pool")))
        parsed_pump_amm = parse_migration_event(self._event(pool="pump-amm"))
        self.assertIsNotNone(parsed_pump_amm)
        self.assertEqual(parsed_pump_amm["pool"], "pump-amm")
        self.assertIsNone(parse_migration_event(self._event(signature="")))

    def test_websocket_url_encodes_api_key_as_query_parameter(self):
        self.assertEqual(
            pumpportal_websocket_url("key with&reserved"),
            "wss://pumpportal.fun/api/data?api-key=key+with%26reserved",
        )
        with self.assertRaises(ValueError):
            pumpportal_websocket_url("")

    def test_events_are_persisted_before_matching_and_duplicates_are_ignored(self):
        received_at = "2026-10-15T12:00:00+00:00"
        with patch("app.pumpportal.utc_now", return_value=received_at):
            self.assertTrue(
                self.worker._persist_event(self.connection, self._event())
            )
            self.assertFalse(
                self.worker._persist_event(self.connection, self._event())
            )
            self.assertTrue(
                self.worker._persist_event(
                    self.connection,
                    self._event(
                        mint="11111111111111111111111111111111",
                        signature="untracked-signature",
                    ),
                )
            )
        rows = self.connection.execute(
            """SELECT signature,mint,pool,received_at,processing_status
            FROM pumpportal_migration_event_inbox ORDER BY signature"""
        ).fetchall()
        self.assertEqual(
            rows,
            [
                (SIGNATURE, MINT, POOL, received_at, "pending"),
                (
                    "untracked-signature",
                    "11111111111111111111111111111111",
                    POOL,
                    received_at,
                    "pending",
                ),
            ],
        )

    def test_excluded_mints_are_retained_and_queued_for_discovery(self):
        self.connection.execute(
            "INSERT INTO candidate_tracking_exclusions VALUES (?)",
            (MINT,),
        )
        self.assertTrue(
            self.worker._persist_event(self.connection, self._event())
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM candidates WHERE mint=?", (MINT,)
            ).fetchone()[0],
            1,
        )
        self.assertTrue(self.worker.reconcile_pending_events(self.connection))
        self.assertEqual(
            self.connection.execute(
                """SELECT COUNT(*) FROM pumpportal_migration_event_inbox
                WHERE processing_status='pending'"""
            ).fetchone()[0],
            1,
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM candidates WHERE mint=?", (MINT,)
            ).fetchone()[0],
            1,
        )

    def test_event_is_associated_with_delayed_snapshot_after_receipt(self):
        received_at = datetime(2026, 10, 15, 12, 0, tzinfo=timezone.utc)
        with patch("app.pumpportal.utc_now", return_value=received_at.isoformat()):
            self.worker._persist_event(self.connection, self._event())
        before = received_at - timedelta(seconds=1)
        self.connection.execute(
            "INSERT INTO snapshots VALUES (1,?,?,1,?)",
            (MINT, before.isoformat(), POOL),
        )
        first = [(1, MINT, POOL)]
        # The event handler already reconciles the newly inserted matching row.
        self.assertTrue(self.worker.associate_snapshots(self.connection, first))

        after = received_at + timedelta(seconds=181)
        self.connection.execute(
            "INSERT INTO snapshots VALUES (2,?,?,1,?)",
            (MINT, after.isoformat(), POOL),
        )
        self.assertTrue(
            self.worker.associate_snapshots(
                self.connection, [(2, MINT, POOL)]
            )
        )
        row = self.connection.execute(
            """SELECT mint,launchpad,status,observed_at,source,
                      migration_signature,destination_pool,evidence_json
            FROM token_lifecycle_observations WHERE snapshot_id=2"""
        ).fetchone()
        self.assertEqual(row[:7], (
            MINT,
            "pump.fun",
            "MIGRATED_CONFIRMED",
            received_at.isoformat(),
            "pumpportal",
            SIGNATURE,
            POOL,
        ))
        evidence = json.loads(row[7])
        self.assertIs(evidence["pumpportal_migration_event"], True)
        self.assertEqual(evidence["event"], self._event())
        self.assertEqual(
            self.connection.execute(
                """SELECT processing_status,matched_snapshot_id
                FROM pumpportal_migration_event_inbox WHERE event_id=?""",
                (SIGNATURE,),
            ).fetchone(),
            ("associated", 2),
        )

    def test_missing_snapshot_keeps_valid_event_pending(self):
        received_at = datetime(2026, 10, 15, 12, 0, tzinfo=timezone.utc)
        with patch("app.pumpportal.utc_now", return_value=received_at.isoformat()):
            self.worker._persist_event(self.connection, self._event())
        after = received_at + timedelta(seconds=1)
        self.connection.execute(
            "INSERT INTO snapshots VALUES (1,?,?,1,?)",
            (MINT, after.isoformat(), "different-pool"),
        )
        self.connection.execute(
            "INSERT INTO snapshots VALUES (2,?,?,0,?)",
            (MINT, after.isoformat(), POOL),
        )
        self.assertTrue(
            self.worker.associate_snapshots(
                self.connection,
                [(1, MINT, "different-pool"), (2, MINT, POOL)],
            )
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM token_lifecycle_observations"
            ).fetchone()[0],
            0,
        )
        self.assertEqual(
            self.connection.execute(
                """SELECT processing_status
                FROM pumpportal_migration_event_inbox WHERE event_id=?""",
                (SIGNATURE,),
            ).fetchone()[0],
            "pending",
        )

    def test_event_is_reconciled_when_candidate_and_snapshot_arrive_later(self):
        self.connection.execute("DELETE FROM candidates WHERE mint=?", (MINT,))
        received_at = "2026-10-15T12:00:00+00:00"
        with patch("app.pumpportal.utc_now", return_value=received_at):
            self.assertTrue(
                self.worker._persist_event(self.connection, self._event())
            )
        self.assertTrue(self.worker.reconcile_pending_events(self.connection))
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM candidates WHERE mint=?", (MINT,)
            ).fetchone()[0],
            1,
        )
        self.connection.execute(
            "INSERT INTO snapshots VALUES (1,?,?,1,?)",
            (MINT, "2026-10-15T12:05:00+00:00", POOL),
        )
        self.assertTrue(self.worker.reconcile_pending_events(self.connection))
        lifecycle = self.connection.execute(
            """SELECT mint,migration_signature,destination_pool
            FROM token_lifecycle_observations WHERE snapshot_id=1"""
        ).fetchone()
        self.assertEqual(lifecycle, (MINT, SIGNATURE, POOL))
        self.assertEqual(
            self.connection.execute(
                """SELECT processing_status,matched_snapshot_id
                FROM pumpportal_migration_event_inbox WHERE event_id=?""",
                (SIGNATURE,),
            ).fetchone(),
            ("associated", 1),
        )
        self.assertEqual(
            self.connection.execute(
                """SELECT mint,reason FROM callout_snapshot_rechecks
                WHERE snapshot_id=1"""
            ).fetchone(),
            (MINT, "pumpportal_migration_evidence"),
        )

    def test_malformed_migration_payload_is_persisted_but_never_verified(self):
        malformed = self._event(pool="not-a-pool")
        self.assertTrue(self.worker._persist_event(self.connection, malformed))
        row = self.connection.execute(
            """SELECT processing_status,processing_error
            FROM pumpportal_migration_event_inbox WHERE event_id=?""",
            (SIGNATURE,),
        ).fetchone()
        self.assertEqual(row[0], "rejected_invalid_event")
        self.assertTrue(row[1])
        self.assertFalse(self.worker.reconcile_pending_events(self.connection))
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM token_lifecycle_observations"
            ).fetchone()[0],
            0,
        )

    def test_run_reconnects_and_records_connection_gap(self):
        migration_event = self._event(signature="migration-from-stream")

        class FakeSocket:
            def __init__(self, index, stop_event):
                self.index = index
                self.stop_event = stop_event

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def send(self, _message):
                return None

            def recv(self, timeout):
                if self.index == 1:
                    raise RuntimeError("offline")
                if not hasattr(self, "messages"):
                    self.messages = iter((
                        json.dumps({
                            "errors": "Minimum balance not met for PumpSwap websocket data."
                        }),
                        json.dumps({"message": "Successfully subscribed to migration events."}),
                        json.dumps({"message": "Successfully subscribed to new token events."}),
                        json.dumps({
                            "txType": "create", "mint": MINT,
                            "signature": "create-from-stream", "symbol": "LIVE",
                        }),
                        json.dumps(migration_event),
                    ))
                try:
                    return next(self.messages)
                except StopIteration:
                    self.stop_event.set()
                    raise TimeoutError

        class FakeSocketContext:
            def __init__(self, socket):
                self.socket = socket

            def __enter__(self):
                return self.socket

            def __exit__(self, *_args):
                return False

        with tempfile.TemporaryDirectory() as directory:
            self.worker.db_path = Path(directory) / "hunter.db"
            calls = []

            def fake_connect(*_args, **_kwargs):
                calls.append(1)
                return FakeSocketContext(
                    FakeSocket(len(calls), self.worker.stop_event)
                )

            with patch(
                "app.pumpportal.websocket_connect", side_effect=fake_connect
            ):
                with patch.object(self.worker, "_log_error"):
                    with patch.object(
                        self.worker.stop_event, "wait", return_value=False
                    ):
                        self.worker._run()

            self.assertEqual(len(calls), 2)
            connection = sqlite3.connect(self.worker.db_path)
            try:
                self.assertEqual(
                    [
                        row[0]
                        for row in connection.execute(
                            """SELECT event_type FROM pumpportal_connection_events
                            ORDER BY id"""
                        )
                    ],
                    ["disconnected", "connected"],
                )
            finally:
                connection.close()
            connection = sqlite3.connect(self.worker.db_path)
            try:
                self.assertEqual(
                    connection.execute(
                        "SELECT symbol FROM candidates WHERE mint=?", (MINT,)
                    ).fetchone(),
                    ("LIVE",),
                )
                self.assertEqual(
                    connection.execute(
                        """SELECT processing_status
                        FROM pumpportal_migration_event_inbox
                        WHERE event_id='migration-from-stream'"""
                    ).fetchone(),
                    ("pending",),
                )
            finally:
                connection.close()

    def test_token_creation_event_is_saved_as_candidate_and_inbox_evidence(self):
        initialize_pumpportal_schema(self.connection)
        event = {
            "txType": "create", "mint": MINT,
            "signature": "create-signature", "symbol": "TEST",
        }
        self.assertTrue(self.worker._persist_token_creation(self.connection, event))
        self.assertFalse(self.worker._persist_token_creation(self.connection, event))
        self.assertEqual(
            self.connection.execute(
                "SELECT first_seen_at,symbol FROM candidates WHERE mint=?",
                (MINT,),
            ).fetchone()[1],
            "TEST",
        )
        stored = self.connection.execute(
            """SELECT event_id,mint,processing_status
            FROM pumpportal_token_creation_event_inbox"""
        ).fetchone()
        self.assertEqual(stored, ("create-signature", MINT, "candidate_saved"))

    def test_pumpswap_minimum_balance_warning_is_nonfatal_classified_warning(self):
        from app.pumpportal import classify_pumpportal_message

        message = {
            "message": "PumpSwap requires a minimum balance of 0.02 SOL in your wallet."
        }
        self.assertEqual(classify_pumpportal_message(message), "warning")
        self.assertEqual(
            classify_pumpportal_message(
                {"message": "Successfully subscribed to migration events."}
            ),
            "subscription_confirmation",
        )
        self.assertEqual(
            classify_pumpportal_message({"error": "subscription denied"}),
            "error",
        )
        self.assertEqual(
            classify_pumpportal_message(
                {"errors": "Minimum balance not met for PumpSwap websocket data."}
            ),
            "warning",
        )
        self.assertEqual(
            classify_pumpportal_message(
                {
                    "type": "subscription_error",
                    "errors": "Minimum balance not met for PumpSwap websocket data.",
                }
            ),
            "error",
        )
        self.assertEqual(
            classify_pumpportal_message(
                {
                    "errors": "Minimum balance not met for PumpSwap websocket data.",
                    "error": "Subscription rejected.",
                }
            ),
            "error",
        )


    def test_pump_amm_venue_pool_associates_with_snapshot(self):
        received_at = datetime(2026, 10, 15, 12, 0, tzinfo=timezone.utc)
        with patch("app.pumpportal.utc_now", return_value=received_at.isoformat()):
            self.assertTrue(
                self.worker._persist_event(
                    self.connection,
                    self._event(pool="pump-amm", signature="pump-amm-sig"),
                )
            )
        # Snapshot has a DEX pair address (different from 'pump-amm')
        after = received_at + timedelta(seconds=15)
        self.connection.execute(
            "INSERT INTO snapshots VALUES (10,?,?,1,?)",
            (MINT, after.isoformat(), "DexPairAddress1111111111111111111111111"),
        )
        self.assertTrue(
            self.worker.associate_snapshots(
                self.connection,
                [(10, MINT, "DexPairAddress1111111111111111111111111")],
            )
        )
        row = self.connection.execute(
            """SELECT status, migration_signature, destination_pool
            FROM token_lifecycle_observations WHERE snapshot_id=10"""
        ).fetchone()
        self.assertEqual(row, ("MIGRATED_CONFIRMED", "pump-amm-sig", "pump-amm"))


if __name__ == "__main__":
    unittest.main()
