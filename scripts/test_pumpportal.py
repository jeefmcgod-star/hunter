import json
import socket
import sqlite3
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from app import collector
from app.pumpportal import (
    MigrationTransactionUnavailable,
    PUMP_AMM_PROGRAM_ID,
    PUMP_PROGRAM_ID,
    PumpPortalMigrationWorker,
    WEBSOCKET_RECV_QUEUE_LIMIT,
    parse_migration_event,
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

    def test_pumpswap_migration_uses_onchain_base_mint_not_quote_mint(self):
        base_mint = "C2MEPrVQuWfW35J5oo4yBju2hKnrGQZDxjaLAPzwpump"
        quote_mint = "Pren1FvFX6J3E4kXhJuCiAD5aDmGEb7qJRncwA8Lkhw"
        event = self._event(
            mint=quote_mint,
            signature="migration-v2-signature",
            pool="pump-amm",
        )
        transaction = {
            "meta": {"err": None},
            "transaction": {
                "signatures": [event["signature"]],
                "message": {
                    "instructions": [{
                        "programId": PUMP_PROGRAM_ID,
                        "data": "YQq8B6nbicx",
                        "accounts": [
                            "11111111111111111111111111111111",
                            "11111111111111111111111111111111",
                            base_mint,
                            quote_mint,
                            PUMP_AMM_PROGRAM_ID,
                        ],
                    }],
                },
            },
        }

        class FakeResponse:
            status_code = 200

            @staticmethod
            def json():
                return {"result": transaction}

        with tempfile.TemporaryDirectory() as directory:
            self.worker.spool_path = Path(directory) / "spool"
            self.worker._spool_event(event)
            with patch(
                "app.pumpportal.httpx.post",
                return_value=FakeResponse(),
            ) as rpc_post:
                self.worker._replay_spooled_events(self.connection)

        row = self.connection.execute(
            """SELECT mint,event_json,processing_status
            FROM pumpportal_migration_event_inbox WHERE event_id=?""",
            (event["signature"],),
        ).fetchone()
        self.assertEqual(row[0], base_mint)
        self.assertEqual(row[2], "pending")
        stored_event = json.loads(row[1])
        self.assertEqual(stored_event["mint"], base_mint)
        self.assertEqual(stored_event["provider_reported_mint"], quote_mint)
        self.assertEqual(
            self.connection.execute(
                "SELECT mint FROM migration_enrichment_jobs WHERE event_id=?",
                (event["signature"],),
            ).fetchone(),
            (base_mint,),
        )
        self.assertEqual(rpc_post.call_count, 1)

    def test_pumpswap_migration_spool_waits_for_rpc_before_persisting(self):
        event = self._event(
            signature="migration-rpc-retry-signature",
            pool="pump-amm",
        )
        with tempfile.TemporaryDirectory() as directory:
            self.worker.spool_path = Path(directory) / "spool"
            spool_file = self.worker._spool_event(event)
            with patch.object(
                self.worker,
                "_fetch_migration_transaction",
                side_effect=MigrationTransactionUnavailable(
                    "temporary timeout"
                ),
            ) as rpc_post:
                self.worker._replay_spooled_events(self.connection)
                self.worker._replay_spooled_events(self.connection)
            self.assertTrue(spool_file.exists())
            self.assertEqual(rpc_post.call_count, 1)
            self.assertIsNone(
                self.connection.execute(
                    "SELECT 1 FROM pumpportal_migration_event_inbox "
                    "WHERE event_id=?",
                    (event["signature"],),
                ).fetchone()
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

    def test_rpc_migration_persistence_records_its_source(self):
        self.connection.execute(
            "ALTER TABLE snapshots ADD COLUMN market_source TEXT"
        )
        self.connection.execute(
            "ALTER TABLE snapshots ADD COLUMN market_data_status TEXT"
        )
        self.connection.execute(
            "ALTER TABLE snapshots ADD COLUMN market_coverage_json TEXT"
        )
        event = self._event(pool="pump-amm", signature="rpc-migration-source")
        self.assertTrue(
            self.worker.persist_verified_migration(
                self.connection,
                event,
                source="solana_tracker_rpc",
            )
        )
        stored = self.connection.execute(
            """SELECT event_json FROM pumpportal_migration_event_inbox
            WHERE event_id=?""",
            (event["signature"],),
        ).fetchone()
        self.assertEqual(json.loads(stored[0])["_hunter_source"], "solana_tracker_rpc")
        snapshot = self.connection.execute(
            """SELECT market_source,market_coverage_json FROM snapshots
            WHERE mint=?""",
            (MINT,),
        ).fetchone()
        self.assertEqual(snapshot[0], "solana_tracker_rpc_migration_event")
        self.assertEqual(
            json.loads(snapshot[1])["provider"],
            "solana_tracker_rpc",
        )

    def test_pumpportal_event_cannot_override_its_recorded_source(self):
        self.connection.execute(
            "ALTER TABLE snapshots ADD COLUMN market_source TEXT"
        )
        self.connection.execute(
            "ALTER TABLE snapshots ADD COLUMN market_data_status TEXT"
        )
        self.connection.execute(
            "ALTER TABLE snapshots ADD COLUMN market_coverage_json TEXT"
        )
        event = self._event(
            pool="pump-amm",
            signature="pumpportal-source-spoof",
            _hunter_source="solana_tracker_rpc",
        )
        self.assertTrue(self.worker._persist_event(self.connection, event))
        stored = self.connection.execute(
            """SELECT event_json FROM pumpportal_migration_event_inbox
            WHERE event_id=?""",
            (event["signature"],),
        ).fetchone()
        self.assertNotIn("_hunter_source", json.loads(stored[0]))
        snapshot = self.connection.execute(
            """SELECT market_source FROM snapshots WHERE mint=?""",
            (MINT,),
        ).fetchone()
        self.assertEqual(snapshot[0], "pumpportal_migration_event")

    def test_verified_rpc_migration_promotes_rejected_pumpportal_signature(self):
        signature = "shared-rejected-signature"
        rejected = self._event(
            mint=None,
            signature=signature,
            pool="pump-amm",
            _hunter_verification_error="temporary verification mismatch",
        )
        self.assertTrue(self.worker._persist_event(self.connection, rejected))
        self.assertTrue(
            self.worker.persist_verified_migration(
                self.connection,
                self._event(mint=MINT, signature=signature, pool="pump-amm"),
                source="solana_tracker_rpc",
            )
        )

        row = self.connection.execute(
            """SELECT mint,pool,processing_status,event_json
            FROM pumpportal_migration_event_inbox WHERE event_id=?""",
            (signature,),
        ).fetchone()
        self.assertEqual(row[:3], (MINT, "pump-amm", "pending"))
        self.assertEqual(
            json.loads(row[3])["_hunter_source"],
            "solana_tracker_rpc",
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM pumpportal_migration_event_inbox "
                "WHERE event_id=?",
                (signature,),
            ).fetchone()[0],
            1,
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT mint FROM migration_enrichment_jobs WHERE event_id=?",
                (signature,),
            ).fetchone(),
            (MINT,),
        )

    def test_distinct_same_mint_events_from_both_feeds_share_one_job(self):
        received_at = datetime(2026, 11, 21, 3, 40, tzinfo=timezone.utc)
        canonical = self._event(
            pool="pump-amm",
            signature="pumpportal-migration-signature",
        )
        duplicate = self._event(
            pool="alternate-pool-label",
            signature="rpc-migration-signature",
        )

        self.assertTrue(self.worker._persist_event(
            self.connection, canonical,
            received_at=received_at.isoformat(),
            source="pumpportal",
        ))
        self.assertTrue(self.worker._persist_event(
            self.connection, duplicate,
            received_at=(received_at + timedelta(seconds=2)).isoformat(),
            source="solana_tracker_rpc",
        ))

        status, matched_snapshot_id, error = self.connection.execute(
            """SELECT processing_status,matched_snapshot_id,processing_error
            FROM pumpportal_migration_event_inbox WHERE event_id=?""",
            (duplicate["signature"],),
        ).fetchone()
        self.assertEqual(status, "coalesced_duplicate")
        self.assertIsNone(matched_snapshot_id)
        self.assertEqual(
            error, f"duplicate_of:{canonical['signature']}"
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM migration_enrichment_jobs"
            ).fetchone()[0],
            1,
        )
        initialize_pumpportal_schema(self.connection)
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM migration_enrichment_jobs"
            ).fetchone()[0],
            1,
        )

    def test_rejected_migration_still_coalesces_later_rpc_detection(self):
        canonical = self._event(
            pool="pump-amm",
            signature="rejected-migration-signature",
        )
        later = self._event(
            pool="pump-amm",
            signature="later-migration-signature",
        )
        received_at = datetime(2026, 11, 21, 3, 40, tzinfo=timezone.utc)
        self.worker._persist_event(
            self.connection, canonical, received_at=received_at.isoformat()
        )
        self.connection.execute(
            """UPDATE pumpportal_migration_event_inbox
            SET processing_status='rejected_eligibility'
            WHERE event_id=?""",
            (canonical["signature"],),
        )

        self.assertTrue(self.worker._persist_event(
            self.connection,
            later,
            received_at=(received_at + timedelta(seconds=2)).isoformat(),
            source="solana_tracker_rpc",
        ))
        self.assertEqual(
            self.connection.execute(
                """SELECT processing_status,processing_error
                FROM pumpportal_migration_event_inbox WHERE event_id=?""",
                (later["signature"],),
            ).fetchone(),
            (
                "coalesced_duplicate",
                f"duplicate_of:{canonical['signature']}",
            ),
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM migration_enrichment_jobs"
            ).fetchone()[0],
            1,
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM migration_enrichment_jobs"
            ).fetchone()[0],
            2,
        )

    def test_same_valid_migration_from_both_feeds_is_persisted_once(self):
        event = self._event(pool="pump-amm", signature="shared-valid-signature")
        self.assertTrue(self.worker._persist_event(self.connection, event))
        self.assertFalse(
            self.worker.persist_verified_migration(
                self.connection,
                event,
                source="solana_tracker_rpc",
            )
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM pumpportal_migration_event_inbox "
                "WHERE event_id=?",
                (event["signature"],),
            ).fetchone()[0],
            1,
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM migration_enrichment_jobs "
                "WHERE event_id=?",
                (event["signature"],),
            ).fetchone()[0],
            1,
        )

    def test_conflicting_valid_duplicate_does_not_create_stray_candidate(self):
        signature = "shared-conflicting-signature"
        original = self._event(pool="pump-amm", signature=signature)
        conflicting = self._event(
            mint="C2MEPrVQuWfW35J5oo4yBju2hKnrGQZDxjaLAPzwpump",
            pool="pump-amm",
            signature=signature,
        )
        self.assertTrue(self.worker._persist_event(self.connection, original))
        self.assertFalse(
            self.worker.persist_verified_migration(
                self.connection,
                conflicting,
                source="solana_tracker_rpc",
            )
        )
        self.assertIsNone(
            self.connection.execute(
                "SELECT 1 FROM candidates WHERE mint=?",
                (conflicting["mint"],),
            ).fetchone()
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT mint FROM pumpportal_migration_event_inbox "
                "WHERE event_id=?",
                (signature,),
            ).fetchone(),
            (MINT,),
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
        connection_options = []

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
                        json.dumps({"message": "Successfully subscribed to migration events."}),
                        json.dumps({
                            "txType": "create", "mint": MINT,
                            "signature": "create-from-stream", "symbol": "LIVE",
                        }),
                        json.dumps({
                            "txType": "migrate_v2",
                            "data": {
                                "mint": MINT,
                                "signature": "migration-v2-from-stream",
                                "pool": "pump-amm",
                            },
                        }),
                        json.dumps({
                            "payload": {
                                "txType": "migrate",
                                "mint": MINT,
                                "signature": "nested-migration-from-stream",
                                "pool": "pump-amm",
                            },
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

            def fake_connect(*_args, **kwargs):
                calls.append(1)
                connection_options.append(kwargs)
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
                        with self.assertLogs(
                            "app.pumpportal", level="WARNING"
                        ) as pumpportal_logs:
                            self.worker._run()
            self.assertTrue(any(
                "minimum balance" in line.lower()
                for line in pumpportal_logs.output
            ))
            self.assertTrue(any(
                "possible migration schema change" in line.lower()
                for line in pumpportal_logs.output
            ))
            self.assertTrue(any(
                "possible schema change" in line.lower()
                for line in pumpportal_logs.output
            ))
            self.assertEqual(
                sent_methods,
                [
                    "subscribeMigration",
                    "subscribeMigration",
                ],
            )
            self.assertFalse(any(
                "minimum balance" in str(call.args[0]).lower()
                for call in log_error.call_args_list
            ))
            self.assertTrue(self.worker.wait_until_connected(timeout=0))

            self.assertEqual(len(calls), 2)
            self.assertEqual(
                [options["max_queue"] for options in connection_options],
                [WEBSOCKET_RECV_QUEUE_LIMIT] * 2,
            )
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
                        """SELECT COUNT(*) FROM candidates
                        WHERE mint=? AND symbol='LIVE'""",
                        (MINT,),
                    ).fetchone(),
                    (0,),
                )
                self.assertEqual(
                    connection.execute(
                        """SELECT COUNT(*) FROM sqlite_master
                        WHERE type='table'
                          AND name='pumpportal_token_creation_event_inbox'"""
                    ).fetchone(),
                    (0,),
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

    def test_persistence_worker_is_restarted_after_unexpected_exit(self):
        class DeadThread:
            @staticmethod
            def is_alive():
                return False

        class ReplacementThread:
            def __init__(self):
                self.started = False

            def start(self):
                self.started = True

            def is_alive(self):
                return self.started

        replacement = ReplacementThread()
        self.worker.persistence_thread = DeadThread()
        self.worker.stop_event.clear()
        self.worker._persistence_stop.clear()
        with patch(
            "app.pumpportal.threading.Thread",
            return_value=replacement,
        ) as thread_factory:
            self.assertTrue(self.worker._ensure_persistence_worker())

        thread_factory.assert_called_once_with(
            target=self.worker._persist_spooled_events,
            name="pumpportal-event-persistence",
            daemon=True,
        )
        self.assertTrue(replacement.started)
        self.assertTrue(self.worker._persistence_wakeup.is_set())

    def test_intake_health_warns_when_spool_backlog_grows(self):
        class AliveThread:
            @staticmethod
            def is_alive():
                return True

        with tempfile.TemporaryDirectory() as directory:
            self.worker.spool_path = Path(directory) / "spool"
            self.worker._spool_event(self._event())
            self.worker.persistence_thread = AliveThread()
            with patch(
                "app.pumpportal.INTAKE_HEALTH_LOG_INTERVAL_SECONDS", 0
            ), patch(
                "app.pumpportal.SPOOL_BACKLOG_WARNING_COUNT", 1
            ), self.assertLogs("app.pumpportal", level="WARNING") as logs:
                self.worker._log_intake_health()

        self.assertTrue(any(
            "spool_backlog=1" in message
            for message in logs.output
        ))

    def test_run_warns_when_lifecycle_message_has_unknown_event_type(self):
        unknown_event = self._event(
            txType="migrated",
            signature="unknown-lifecycle-signature",
        )
        messages = iter((
            json.dumps({"message": "Successfully subscribed to new token events."}),
            json.dumps({"message": "Successfully subscribed to migration events."}),
            json.dumps(unknown_event),
        ))

        class FakeSocket:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def send(self, _message):
                return None

            def recv(self, timeout):
                try:
                    return next(messages)
                except StopIteration:
                    self.worker.stop_event.set()
                    raise TimeoutError

        class FakeSocketContext:
            def __enter__(self):
                return fake_socket

            def __exit__(self, *_args):
                return False

        with tempfile.TemporaryDirectory() as directory:
            self.worker.db_path = Path(directory) / "hunter.db"
            self.worker.spool_path = Path(directory) / "spool"
            fake_socket = FakeSocket()
            fake_socket.worker = self.worker
            with (
                patch(
                    "app.pumpportal.websocket_connect",
                    return_value=FakeSocketContext(),
                ),
                self.assertLogs("app.pumpportal", level="WARNING") as captured,
            ):
                self.worker._run()

        self.assertTrue(any(
            "lifecycle-shaped message had an unrecognized event type"
            in message
            and "unknown-lifecycle-signature" in message
            for message in captured.output
        ))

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

    def test_dns_reconnect_backoff_is_short_and_bounded(self):
        delays = []
        waits = []

        def fake_wait(seconds):
            waits.append(seconds)
            if len(waits) == 5:
                self.worker.stop_event.set()
            return False

        with tempfile.TemporaryDirectory() as directory:
            self.worker.db_path = Path(directory) / "hunter.db"

            def fail_dns(*_args, **_kwargs):
                raise socket.gaierror("temporary resolver failure")

            with patch(
                "app.pumpportal.websocket_connect", side_effect=fail_dns
            ), patch(
                "app.pumpportal._jittered_backoff",
                side_effect=lambda delay, _maximum: delays.append(delay) or delay,
            ), patch.object(
                self.worker.stop_event, "wait", side_effect=fake_wait
            ), patch.object(self.worker, "_log_error"):
                self.worker._run()

        self.assertEqual(delays, [0.25, 0.5, 1.0, 1.0, 1.0])
        self.assertEqual(waits, delays)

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
        self.assertFalse(self.worker.wait_until_connected(timeout=0))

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
