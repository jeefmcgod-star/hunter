import json
import sqlite3
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from app import collector
from app.pumpportal import (
    PumpPortalMigrationWorker,
    parse_migration_event,
    parse_token_creation_event,
    pumpportal_websocket_url,
)
from app.db import initialize_pumpportal_schema


MINT = "So11111111111111111111111111111111111111112"
POOL = "11111111111111111111111111111111"
SIGNATURE = "migration-signature"


class PumpPortalMigrationTests(unittest.TestCase):
    def setUp(self):
        # Model application call sites: fixture writes commit independently,
        # and each production persistence operation owns its managed unit.
        self.connection = sqlite3.connect(":memory:", isolation_level=None)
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
        self.assertIsNone(parse_migration_event(self._event(pool="")))
        self.assertIsNone(parse_migration_event(self._event(pool=None)))
        parsed_pump_amm = parse_migration_event(self._event(pool="pump-amm"))
        self.assertIsNotNone(parsed_pump_amm)
        self.assertEqual(parsed_pump_amm["pool"], "pump-amm")
        parsed_new_pool = parse_migration_event(self._event(pool="new-provider-pool"))
        self.assertIsNotNone(parsed_new_pool)
        self.assertEqual(parsed_new_pool["pool"], "new-provider-pool")
        parsed_case_variant = parse_migration_event(self._event(txType=" Migrate "))
        self.assertIsNotNone(parsed_case_variant)
        self.assertIsNone(parse_migration_event(self._event(signature="")))

    def test_creation_parser_validates_exact_mint_events(self):
        create = {
            "txType": "create",
            "mint": MINT,
            "signature": "create-signature",
        }

        self.assertEqual(
            parse_token_creation_event(create)["signature"],
            "create-signature",
        )
        self.assertEqual(
            parse_token_creation_event({
                **create, "txType": " CREATE "
            })["signature"],
            "create-signature",
        )
        self.assertIsNone(parse_token_creation_event({
            **create, "signature": ""
        }))

    def test_token_creation_is_durably_persisted_and_idempotent(self):
        event = {
            "txType": "create",
            "mint": MINT,
            "signature": "create-signature",
            "symbol": "NEW",
            "vSolInBondingCurve": 30.0,
        }
        received_at = "2026-10-15T12:00:00+00:00"
        self.connection.execute(
            """INSERT INTO snapshots (mint,ts,found,pair_address)
            VALUES (?,?,1,'existing-pool')""",
            (MINT, received_at),
        )

        self.assertTrue(self.worker._persist_token_creation(
            self.connection, event, received_at=received_at
        ))
        self.assertFalse(self.worker._persist_token_creation(
            self.connection, event, received_at=received_at
        ))
        self.assertEqual(
            self.connection.execute(
                """SELECT processing_status FROM
                pumpportal_token_creation_event_inbox
                WHERE event_id='create-signature'"""
            ).fetchone(),
            ("candidate_saved",),
        )
        self.assertEqual(
            self.connection.execute(
                """SELECT mint,search_status FROM migration_enrichment_jobs
                WHERE event_id='pre:create-signature'"""
            ).fetchone(),
            (MINT, "pending"),
        )
        self.assertEqual(
            self.connection.execute(
                """SELECT symbol FROM candidates WHERE mint=?""", (MINT,)
            ).fetchone(),
            ("NEW",),
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT trade_count,migration_seen FROM pumpportal_curve_tracking WHERE mint=?",
                (MINT,),
            ).fetchone(),
            (0, 0),
        )
        self.assertEqual(
            self.connection.execute(
                """SELECT status,source FROM token_lifecycle_observations
                WHERE mint=?""",
                (MINT,),
            ).fetchone(),
            ("PRE_MIGRATION_CONFIRMED", "pumpportal"),
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM snapshots WHERE mint=?", (MINT,)
            ).fetchone(),
            (2,),
        )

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

    def test_pending_migration_discovery_uses_bounded_exponential_retries(self):
        first_attempt = datetime(2026, 10, 18, 1, 0, tzinfo=timezone.utc)
        self.worker._persist_event(self.connection, self._event())

        collector._mark_migration_discovery_attempt(
            self.connection,
            MINT,
            first_attempt.isoformat(),
            "success_empty",
        )
        attempts, next_at, error = self.connection.execute(
            """SELECT discovery_attempts,next_discovery_at,
                      last_discovery_error
            FROM pumpportal_migration_event_inbox WHERE signature=?""",
            (SIGNATURE,),
        ).fetchone()
        self.assertEqual(attempts, 1)
        self.assertEqual(
            datetime.fromisoformat(next_at),
            first_attempt + timedelta(seconds=15),
        )
        self.assertEqual(error, "provider_returned_no_market_pair")

        second_attempt = first_attempt + timedelta(seconds=15)
        collector._mark_migration_discovery_attempt(
            self.connection,
            MINT,
            second_attempt.isoformat(),
            "success_empty",
        )
        attempts, next_at = self.connection.execute(
            """SELECT discovery_attempts,next_discovery_at
            FROM pumpportal_migration_event_inbox WHERE signature=?""",
            (SIGNATURE,),
        ).fetchone()
        self.assertEqual(attempts, 2)
        self.assertEqual(
            datetime.fromisoformat(next_at),
            second_attempt + timedelta(seconds=30),
        )

    def test_event_is_associated_with_delayed_snapshot_after_receipt(self):
        received_at = datetime(2026, 10, 15, 12, 0, tzinfo=timezone.utc)
        self.connection.execute(
            "ALTER TABLE candidate_tracking_exclusions "
            "ADD COLUMN exclusion_type TEXT NOT NULL DEFAULT 'permanent'"
        )
        self.connection.execute(
            "INSERT INTO candidate_tracking_exclusions VALUES (?,'below_market_cap')",
            (MINT,),
        )
        with patch("app.pumpportal.utc_now", return_value=received_at.isoformat()):
            self.worker._persist_event(self.connection, self._event())
        before = received_at - timedelta(seconds=1)
        self.connection.execute(
            "INSERT INTO snapshots (mint,ts,found,pair_address) VALUES (?,?,1,?)",
            (MINT, before.isoformat(), POOL),
        )
        before_id = self.connection.execute(
            "SELECT last_insert_rowid()"
        ).fetchone()[0]
        first = [(before_id, MINT, POOL)]
        # The event handler already reconciles the newly inserted matching row.
        self.assertTrue(self.worker.associate_snapshots(self.connection, first))

        after = received_at + timedelta(seconds=181)
        self.connection.execute(
            "INSERT INTO snapshots (mint,ts,found,pair_address) VALUES (?,?,1,?)",
            (MINT, after.isoformat(), POOL),
        )
        after_id = self.connection.execute(
            "SELECT last_insert_rowid()"
        ).fetchone()[0]
        self.assertTrue(
            self.worker.associate_snapshots(
                self.connection, [(after_id, MINT, POOL)]
            )
        )
        row = self.connection.execute(
            """SELECT mint,launchpad,status,observed_at,source,
                      migration_signature,destination_pool,evidence_json
            FROM token_lifecycle_observations WHERE snapshot_id=?""",
            (after_id,),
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
                ("associated", after_id),
        )
        self.assertIsNone(
            self.connection.execute(
                "SELECT 1 FROM candidate_tracking_exclusions WHERE mint=?",
                (MINT,),
            ).fetchone()
        )

    def test_market_pair_without_pumpportal_event_is_not_migration(self):
        connection = sqlite3.connect(":memory:", isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.executescript("""
            CREATE TABLE snapshots (
                id INTEGER PRIMARY KEY,mint TEXT,ts TEXT,found INTEGER,
                dex_id TEXT,pair_address TEXT,pairing_status TEXT,
                target_token_mint TEXT,raw_json TEXT,market_source_ts TEXT
            );
            CREATE TABLE token_lifecycle_observations (
                snapshot_id INTEGER PRIMARY KEY,mint TEXT,launchpad TEXT,
                status TEXT,observed_at TEXT,source TEXT,
                migration_signature TEXT,destination_pool TEXT,
                evidence_json TEXT,error TEXT
            );
        """)
        initialize_pumpportal_schema(connection)
        observed_at = "2026-10-21T04:58:00+00:00"
        connection.execute(
            """INSERT INTO snapshots
            (id,mint,ts,found,dex_id,pair_address,pairing_status,
             target_token_mint,raw_json,market_source_ts)
            VALUES (1,?,?,1,'pumpswap','PumpSwapPool','verified_exact_mint',?,?,?)""",
            (
                MINT, observed_at, MINT,
                json.dumps({"pairAddress": "PumpSwapPool"}), observed_at,
            ),
        )
        try:
            self.assertFalse(
                self.worker._associate_snapshots(
                    connection, [(1, MINT, "PumpSwapPool")]
                )
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM token_lifecycle_observations"
                ).fetchone()[0],
                0,
            )
        finally:
            connection.close()

    def test_database_persistence_cannot_block_token_creation_intake(self):
        events = [
            {
                "txType": "create",
                "mint": MINT,
                "signature": f"queued-create-{index}",
                "symbol": "LIVE",
            }
            for index in (1, 2)
        ]
        persistence_started = threading.Event()
        release_persistence = threading.Event()
        spool_count_while_blocked = []
        worker = self.worker

        class FakeSocket:
            def __init__(self):
                self.messages = iter(json.dumps(event) for event in events)

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def send(self, _message):
                return None

            def recv(self, timeout):
                try:
                    return next(self.messages)
                except StopIteration:
                    persistence_started.wait(timeout=2)
                    spool_count_while_blocked.append(
                        len(list(worker.spool_path.glob("*.json")))
                    )
                    release_persistence.set()
                    worker.stop_event.set()
                    raise TimeoutError

        class FakeSocketContext:
            def __enter__(self):
                return FakeSocket()

            def __exit__(self, *_args):
                return False

        with tempfile.TemporaryDirectory() as directory:
            self.worker.db_path = Path(directory) / "hunter.db"
            self.worker.spool_path = Path(directory) / "spool"
            original_persist = self.worker._persist_token_creation

            def blocked_persist(*args, **kwargs):
                persistence_started.set()
                release_persistence.wait(timeout=5)
                return original_persist(*args, **kwargs)

            with patch(
                "app.pumpportal.websocket_connect",
                return_value=FakeSocketContext(),
            ), patch.object(
                self.worker, "_persist_token_creation",
                side_effect=blocked_persist,
            ), patch.object(self.worker, "_log_error"):
                self.worker._run()

            self.assertEqual(spool_count_while_blocked, [2])
            connection = sqlite3.connect(self.worker.db_path)
            try:
                self.assertEqual(
                    connection.execute(
                        """SELECT COUNT(*) FROM
                        pumpportal_token_creation_event_inbox"""
                    ).fetchone()[0],
                    2,
                )
            finally:
                connection.close()

    def test_missing_snapshot_keeps_valid_event_pending(self):
        received_at = datetime(2026, 10, 15, 12, 0, tzinfo=timezone.utc)
        with patch("app.pumpportal.utc_now", return_value=received_at.isoformat()):
            self.worker._persist_event(self.connection, self._event())
        after = received_at + timedelta(seconds=1)
        self.connection.execute(
            "INSERT INTO snapshots (mint,ts,found,pair_address) VALUES (?,?,1,?)",
            (MINT, after.isoformat(), "different-pool"),
        )
        different_id = self.connection.execute(
            "SELECT last_insert_rowid()"
        ).fetchone()[0]
        self.connection.execute(
            "INSERT INTO snapshots (mint,ts,found,pair_address) VALUES (?,?,0,?)",
            (MINT, after.isoformat(), POOL),
        )
        matching_unfound_id = self.connection.execute(
            "SELECT last_insert_rowid()"
        ).fetchone()[0]
        self.assertTrue(
            self.worker.associate_snapshots(
                self.connection,
                [(different_id, MINT, "different-pool"),
                 (matching_unfound_id, MINT, POOL)],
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
            "INSERT INTO snapshots (mint,ts,found,pair_address) VALUES (?,?,1,?)",
            (MINT, "2026-10-15T12:05:00+00:00", POOL),
        )
        snapshot_id = self.connection.execute(
            "SELECT last_insert_rowid()"
        ).fetchone()[0]
        self.assertTrue(self.worker.reconcile_pending_events(self.connection))
        lifecycle = self.connection.execute(
            """SELECT mint,migration_signature,destination_pool
            FROM token_lifecycle_observations WHERE snapshot_id=?""",
            (snapshot_id,),
        ).fetchone()
        self.assertEqual(lifecycle, (MINT, SIGNATURE, POOL))
        self.assertEqual(
            self.connection.execute(
                """SELECT processing_status,matched_snapshot_id
                FROM pumpportal_migration_event_inbox WHERE event_id=?""",
                (SIGNATURE,),
            ).fetchone(),
            ("associated", snapshot_id),
        )
        self.assertEqual(
            self.connection.execute(
                """SELECT mint,reason FROM callout_snapshot_rechecks
                WHERE snapshot_id=?""",
                (snapshot_id,),
            ).fetchone(),
            (MINT, "pumpportal_migration_evidence"),
        )

    def test_received_migration_immediately_reconciles_existing_snapshot(self):
        received_at = "2026-10-15T12:00:00+00:00"
        snapshot_at = "2026-10-15T12:00:01+00:00"
        self.connection.execute(
            "INSERT INTO snapshots VALUES (1,?,?,1,?)",
            (MINT, snapshot_at, POOL),
        )
        with (
            patch("app.pumpportal.utc_now", return_value=received_at),
            patch.object(self.worker, "_spool_event", return_value=Path("spool")),
            patch.object(self.worker, "_remove_spooled_event"),
        ):
            self.assertTrue(
                self.worker._persist_received_event(self.connection, self._event())
            )
        lifecycle = self.connection.execute(
            """SELECT migration_signature,destination_pool
            FROM token_lifecycle_observations WHERE snapshot_id=1"""
        ).fetchone()
        self.assertEqual(lifecycle, (SIGNATURE, POOL))
        self.assertEqual(
            self.connection.execute(
                "SELECT reason FROM callout_snapshot_rechecks WHERE snapshot_id=1"
            ).fetchone()[0],
            "pumpportal_migration_evidence",
        )

    def test_unknown_migration_pool_is_retained_but_never_verified(self):
        unknown_pool = self._event(pool="new-provider-pool")
        self.assertTrue(self.worker._persist_event(self.connection, unknown_pool))
        self.assertTrue(
            self.worker.reconcile_pending_events(self.connection)
        )
        row = self.connection.execute(
            """SELECT processing_status,processing_error
            FROM pumpportal_migration_event_inbox WHERE event_id=?""",
            (SIGNATURE,),
        ).fetchone()
        self.assertEqual(row, ("pending", "waiting_for_market_snapshot"))
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM token_lifecycle_observations"
            ).fetchone()[0],
            0,
        )

    def test_run_reconnects_and_records_connection_gap(self):
        migration_event = self._event(
            signature="migration-from-stream",
            errors="provider diagnostic attached to the event",
        )
        sent_methods = []

        class FakeSocket:
            def __init__(self, index, stop_event):
                self.index = index
                self.stop_event = stop_event

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def send(self, message):
                sent_methods.append(json.loads(message)["method"])

            def recv(self, timeout):
                if self.index == 1:
                    raise RuntimeError("offline")
                if not hasattr(self, "messages"):
                    self.messages = iter((
                        json.dumps({
                            "errors": "Minimum balance not met for PumpSwap websocket data."
                        }),
                        json.dumps({"message": "Successfully subscribed to new token events."}),
                        json.dumps({"message": "Successfully subscribed to migration events."}),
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
            self.worker.spool_path = Path(directory) / "spool"
            calls = []

            def fake_connect(*_args, **_kwargs):
                calls.append(1)
                return FakeSocketContext(
                    FakeSocket(len(calls), self.worker.stop_event)
                )

            with patch(
                "app.pumpportal.websocket_connect", side_effect=fake_connect
            ):
                with patch.object(self.worker, "_log_error") as log_error:
                    with patch.object(
                        self.worker.stop_event, "wait", return_value=False
                    ):
                        self.worker._run()
            self.assertEqual(
                sent_methods,
                [
                    "subscribeMigration",
                    "subscribeNewToken",
                    "subscribeMigration",
                    "subscribeNewToken",
                ],
            )
            self.assertFalse(any(
                "minimum balance" in str(call.args[0]).lower()
                for call in log_error.call_args_list
            ))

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
                        "SELECT COUNT(*) FROM pumpportal_token_creation_event_inbox"
                    ).fetchone(),
                    (1,),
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

    def test_database_persistence_cannot_block_migration_socket_intake(self):
        first_event = self._event(signature="queued-migration-1")
        second_event = self._event(signature="queued-migration-2")
        persistence_started = threading.Event()
        release_persistence = threading.Event()
        spool_count_while_blocked = []
        worker = self.worker

        class FakeSocket:
            def __init__(self):
                self.messages = iter((
                    json.dumps({"message": "Successfully subscribed to migration events."}),
                    json.dumps(first_event),
                    json.dumps(second_event),
                ))

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def send(self, _message):
                return None

            def recv(self, timeout):
                try:
                    return next(self.messages)
                except StopIteration:
                    persistence_started.wait(timeout=2)
                    spool_count_while_blocked.append(
                        len(list(worker.spool_path.glob("*.json")))
                    )
                    release_persistence.set()
                    worker.stop_event.set()
                    raise TimeoutError

        class FakeSocketContext:
            def __enter__(self):
                return FakeSocket()

            def __exit__(self, *_args):
                return False

        def blocked_persist(connection, message, **kwargs):
            persistence_started.set()
            release_persistence.wait(timeout=5)
            return original_persist(connection, message, **kwargs)

        with tempfile.TemporaryDirectory() as directory:
            self.worker.db_path = Path(directory) / "hunter.db"
            self.worker.spool_path = Path(directory) / "spool"
            original_persist = self.worker._persist_event
            with patch(
                "app.pumpportal.websocket_connect",
                return_value=FakeSocketContext(),
            ), patch.object(
                self.worker, "_persist_event", side_effect=blocked_persist
            ), patch.object(self.worker, "_log_error"):
                self.worker._run()

            self.assertEqual(spool_count_while_blocked, [2])
            connection = sqlite3.connect(self.worker.db_path)
            try:
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) FROM pumpportal_migration_event_inbox"
                    ).fetchone()[0],
                    2,
                )
            finally:
                connection.close()

    def test_disconnect_telemetry_lock_does_not_stop_reconnect_loop(self):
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

            with patch("app.pumpportal.websocket_connect", side_effect=fake_connect):
                with patch.object(
                    self.worker, "_record_connection_event",
                    side_effect=sqlite3.OperationalError("database is locked"),
                ):
                    with patch.object(self.worker, "_log_error"):
                        with patch.object(
                            self.worker.stop_event, "wait", return_value=False
                        ):
                            self.worker._run()
            self.assertEqual(len(calls), 2)

    def test_reconnect_backoff_is_capped_to_reduce_feed_blind_time(self):
        class FakeSocket:
            def __init__(self, attempt, stop_event):
                self.attempt = attempt
                self.stop_event = stop_event

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def send(self, _message):
                return None

            def recv(self, timeout):
                if self.attempt == 5:
                    self.stop_event.set()
                raise RuntimeError("offline")

        class FakeSocketContext:
            def __init__(self, socket):
                self.socket = socket

            def __enter__(self):
                return self.socket

            def __exit__(self, *_args):
                return False

        with tempfile.TemporaryDirectory() as directory:
            self.worker.db_path = Path(directory) / "hunter.db"
            self.worker.spool_path = Path(directory) / "spool"
            attempts = []
            waits = []

            def fake_connect(*_args, **_kwargs):
                attempts.append(1)
                return FakeSocketContext(
                    FakeSocket(len(attempts), self.worker.stop_event)
                )

            with patch(
                "app.pumpportal.websocket_connect", side_effect=fake_connect
            ), patch(
                "app.pumpportal.random.uniform",
                side_effect=lambda _low, high: high,
            ), patch.object(
                self.worker.stop_event,
                "wait",
                side_effect=lambda seconds: waits.append(seconds) or False,
            ), patch.object(self.worker, "_log_error"):
                self.worker._run()

            self.assertEqual(len(attempts), 5)
            self.assertEqual(waits, [2.5, 5.0, 10.0, 10.0])

    def test_recovered_subscription_logs_that_gap_events_were_not_backfilled(self):
        class FakeSocket:
            def __init__(self, attempt, stop_event):
                self.attempt = attempt
                self.stop_event = stop_event
                self.messages = iter((
                    json.dumps({
                        "message": "Successfully subscribed to migration events."
                    }),
                    json.dumps({
                        "message": "Successfully subscribed to new token events."
                    }),
                ))

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def send(self, _message):
                return None

            def recv(self, timeout):
                if self.attempt == 1:
                    raise RuntimeError("offline")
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
            self.worker.spool_path = Path(directory) / "spool"
            attempts = []

            def fake_connect(*_args, **_kwargs):
                attempts.append(1)
                return FakeSocketContext(
                    FakeSocket(len(attempts), self.worker.stop_event)
                )

            with patch(
                "app.pumpportal.websocket_connect", side_effect=fake_connect
            ), patch(
                "app.pumpportal.random.uniform", return_value=0
            ), patch.object(
                self.worker.stop_event, "wait", return_value=False
            ), patch.object(self.worker, "_log_error"):
                with self.assertLogs("app.pumpportal", level="WARNING") as logs:
                    self.worker._run()

            self.assertEqual(len(attempts), 2)
            self.assertTrue(any(
                "migrations during the disconnect were not backfilled"
                in message
                for message in logs.output
            ))

    def test_missing_subscription_ack_forces_reconnect(self):
        calls = []

        class FakeSocket:
            def __init__(self, stop_on_receive):
                self.stop_on_receive = stop_on_receive

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def send(self, _message):
                return None

            def recv(self, timeout):
                if self.stop_on_receive:
                    self.worker.stop_event.set()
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

            def fake_connect(*_args, **_kwargs):
                calls.append(1)
                socket = FakeSocket(stop_on_receive=len(calls) == 2)
                socket.worker = self.worker
                return FakeSocketContext(socket)

            with patch(
                "app.pumpportal.websocket_connect", side_effect=fake_connect
            ), patch(
                "app.pumpportal.SUBSCRIPTION_ACK_TIMEOUT_SECONDS", 0
            ), patch.object(self.worker, "_log_error") as log_error, patch.object(
                self.worker.stop_event, "wait", return_value=False
            ):
                self.worker._run()

            self.assertEqual(len(calls), 2)
            self.assertTrue(any(
                "not acknowledged" in str(call.args[0]).lower()
                for call in log_error.call_args_list
            ))

    def test_migration_event_does_not_replace_missing_subscription_ack(self):
        calls = []
        connection_events = []
        migration = self._event(signature="migration-before-ack")

        class FakeSocket:
            def __init__(self, index):
                self.index = index
                self.received = False

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def send(self, _message):
                return None

            def recv(self, timeout):
                if self.index == 1 and not self.received:
                    self.received = True
                    return json.dumps(migration)
                if self.index == 2:
                    self.worker.stop_event.set()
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
            self.worker.spool_path = Path(directory) / "spool"

            def fake_connect(*_args, **_kwargs):
                calls.append(1)
                socket = FakeSocket(len(calls))
                socket.worker = self.worker
                return FakeSocketContext(socket)

            with patch(
                "app.pumpportal.websocket_connect", side_effect=fake_connect
            ), patch(
                "app.pumpportal.SUBSCRIPTION_ACK_TIMEOUT_SECONDS", 0
            ), patch.object(
                self.worker, "_queue_connection_event",
                side_effect=lambda event_type, _error=None:
                    connection_events.append(event_type),
            ), patch.object(self.worker, "_log_error"), patch.object(
                self.worker.stop_event, "wait", return_value=False
            ):
                self.worker._run()

        self.assertEqual(len(calls), 2)
        self.assertNotIn("connected", connection_events)
        self.assertIn("disconnected", connection_events)

    def test_supervisor_restarts_worker_after_unexpected_exit(self):
        calls = []

        def unexpected_exit():
            calls.append(1)
            if len(calls) == 2:
                self.worker.stop_event.set()

        with patch.object(self.worker, "_run", side_effect=unexpected_exit), patch.object(
            self.worker.stop_event, "wait", return_value=False
        ):
            self.worker._run_supervised()

        self.assertEqual(len(calls), 2)

    def test_locked_event_is_spooled_and_replayed_after_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            self.worker.db_path = Path(directory) / "hunter.db"
            self.worker.spool_path = Path(directory) / "spool"
            connection = sqlite3.connect(self.worker.db_path)
            initialize_pumpportal_schema(connection)
            connection.execute(
                "CREATE TABLE candidates (mint TEXT PRIMARY KEY, first_seen_at TEXT, "
                "last_pool_seen_at TEXT)"
            )
            connection.execute("CREATE TABLE lock_holder (value INTEGER)")
            connection.commit()
            blocker = sqlite3.connect(self.worker.db_path, timeout=0)
            blocker.execute("PRAGMA journal_mode=WAL")
            blocker.execute("BEGIN IMMEDIATE")
            blocker.execute("INSERT INTO lock_holder VALUES (1)")
            connection.execute("PRAGMA busy_timeout=1")
            event = self._event(signature="restart-replay-signature")
            with patch("app.db.time.sleep"):
                with self.assertRaises(sqlite3.OperationalError):
                    self.worker._persist_received_event(connection, event)
            spool_files = list(self.worker.spool_path.glob("*.json"))
            self.assertEqual(len(spool_files), 1)
            blocker.rollback()
            blocker.close()
            restarted_worker = PumpPortalMigrationWorker(
                db_path=self.worker.db_path,
                stop_event=threading.Event(),
                api_key="test-key",
            )
            restarted_worker.spool_path = self.worker.spool_path
            restarted_worker._replay_spooled_events(connection)
            self.assertEqual(
                connection.execute(
                    "SELECT event_id FROM pumpportal_migration_event_inbox"
                ).fetchall(),
                [("restart-replay-signature",)],
            )
            self.assertEqual(list(self.worker.spool_path.glob("*.json")), [])
            # A crash after commit but before spool deletion is safe to replay.
            restarted_worker._spool_event(event)
            restarted_worker._replay_spooled_events(connection)
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM pumpportal_migration_event_inbox"
                ).fetchone()[0],
                1,
            )
            self.assertEqual(list(self.worker.spool_path.glob("*.json")), [])
            staged = restarted_worker._spool_event(event)
            interrupted_write = staged.with_suffix(".tmp")
            staged.replace(interrupted_write)
            restarted_worker._recover_interrupted_spool_writes()
            restarted_worker._replay_spooled_events(connection)
            self.assertEqual(list(self.worker.spool_path.glob("*.tmp")), [])
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM pumpportal_migration_event_inbox"
                ).fetchone()[0],
                1,
            )
            connection.close()

    def test_spool_file_is_retained_when_replay_database_write_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            self.worker.spool_path = Path(directory) / "spool"
            self.worker._spool_event(self._event(signature="retry-signature"))
            with patch.object(
                self.worker, "_persist_event",
                side_effect=sqlite3.OperationalError("database is locked"),
            ):
                self.worker._replay_spooled_events(self.connection)
            self.assertEqual(len(list(self.worker.spool_path.glob("*.json"))), 1)

    def test_spooled_token_creation_is_persisted_before_spool_removal(self):
        with tempfile.TemporaryDirectory() as directory:
            self.worker.spool_path = Path(directory) / "spool"
            event = {
                "txType": "create",
                "mint": MINT,
                "signature": "spooled-create-signature",
                "symbol": "NEW",
            }
            staged = self.worker._spool_event(event)

            self.worker._replay_spooled_events(self.connection)

            self.assertEqual(
                self.connection.execute(
                    """SELECT event_id,mint,processing_status
                    FROM pumpportal_token_creation_event_inbox"""
                ).fetchall(),
                [(
                    "spooled-create-signature",
                    MINT,
                    "candidate_saved",
                )],
            )
            self.assertEqual(
                self.connection.execute(
                    """SELECT mint,search_status FROM migration_enrichment_jobs
                    WHERE event_id='pre:spooled-create-signature'"""
                ).fetchone(),
                (MINT, "pending"),
            )
            self.assertFalse(staged.exists())

    def test_unknown_pool_migration_spool_replays_into_inbox(self):
        with tempfile.TemporaryDirectory() as directory:
            self.worker.spool_path = Path(directory) / "spool"
            event = self._event(
                pool="new-provider-pool",
                signature="unknown-pool-spool-signature",
            )
            self.worker._spool_event(event)
            self.worker._replay_spooled_events(self.connection)

            row = self.connection.execute(
                """SELECT pool,processing_status FROM
                pumpportal_migration_event_inbox WHERE event_id=?""",
                ("unknown-pool-spool-signature",),
            ).fetchone()
            self.assertEqual(row, ("new-provider-pool", "pending"))
            self.assertEqual(
                list(self.worker.spool_path.glob("*.json")), []
            )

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
            classify_pumpportal_message({
                **self._event(),
                "errors": "optional provider diagnostic",
            }),
            "migration",
        )
        self.assertEqual(
            classify_pumpportal_message({
                **self._event(txType=" MIGRATE "),
                "type": "error",
            }),
            "migration",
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
