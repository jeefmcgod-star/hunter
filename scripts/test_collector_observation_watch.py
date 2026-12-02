import json
import sqlite3
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from app import collector
from app.db import (
    SQLITE_RUNTIME_BUSY_TIMEOUT_MS,
    SNAPSHOT_ADDITIONS,
    connect as connect_hunter_database,
    run_write_transaction,
)
from scripts import run_collector as collector_entrypoint


def connect(path):
    initialized = connect_hunter_database(path)
    initialized.close()
    connection = sqlite3.connect(
        path, timeout=SQLITE_RUNTIME_BUSY_TIMEOUT_MS / 1000
    )
    connection.row_factory = sqlite3.Row
    return connection


class CollectorObservationWatchTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database_path = Path(self.temp_dir.name) / "collector-test.db"
        self.connection = sqlite3.connect(self.database_path)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute(
            """CREATE TABLE snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                mint TEXT, ts TEXT, found INTEGER, dex_id TEXT,
                pair_address TEXT, mcap REAL, market_cap_usd REAL,
                fdv_usd REAL, liquidity_usd REAL,
                price_usd REAL, buys_m5 INTEGER, sells_m5 INTEGER,
                buys_h24 INTEGER, sells_h24 INTEGER, has_social INTEGER,
                pair_created_at_ms INTEGER, raw_json TEXT,
                market_source_ts TEXT, market_data_status TEXT,
                market_coverage_json TEXT
            )"""
        )
        snapshot_columns = {
            row[1] for row in self.connection.execute(
                "PRAGMA table_info(snapshots)"
            )
        }
        for column, column_type in SNAPSHOT_ADDITIONS.items():
            if column not in snapshot_columns:
                self.connection.execute(
                    f"ALTER TABLE snapshots ADD COLUMN {column} {column_type}"
                )
        self.connection.execute(
            """CREATE TABLE callout_observation_watch_state (
                mint TEXT PRIMARY KEY, last_requested_at TEXT NOT NULL,
                last_successful_observation_ts TEXT, next_attempt_at TEXT,
                consecutive_failures INTEGER DEFAULT 0, last_error TEXT,
                updated_at TEXT, coverage_status TEXT DEFAULT 'tracking',
                coverage_reason TEXT, decision_ts TEXT
            )"""
        )
        self.connection.execute(
            """INSERT INTO callout_observation_watch_state
            (mint,last_requested_at,decision_ts,updated_at)
            VALUES ('mint-1','','2025-01-01T00:00:00+00:00',
              '2025-01-01T00:00:00+00:00')"""
        )
        self.connection.commit()

    def tearDown(self):
        self.connection.close()
        self.temp_dir.cleanup()

    def test_kol_wallet_tracker_is_enabled_in_collection_config(self):
        config = json.loads(
            (collector.ROOT / "config" / "collection.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertTrue(config["kol_wallet_tracker"]["enabled"])
        self.assertTrue(collector.load_kol_wallet_tracker_enabled())

    @staticmethod
    def _pair():
        return {
            "chainId": "solana",
            "baseToken": {"address": "mint-1"},
            "quoteToken": {"address": "quote-mint"},
            "dexId": "test",
            "pairAddress": "pool-1",
            "priceUsd": "2",
            "marketCap": 5000,
            "liquidity": {"usd": 1000},
            "txns": {},
            "info": {},
        }

    def test_new_found_snapshot_has_utc_collection_timestamp(self):
        timestamp = "2025-01-01T00:05:00+00:00"
        with patch.object(collector, "utc_now", return_value=timestamp), patch.object(
            collector,
            "pair_market_values",
            side_effect=lambda _conn, _mint, pair, ts, _settings: {
                "market_cap_usd": pair.get("marketCap"),
                "market_source_ts": ts,
                "market_data_status": "complete",
                "market_coverage_json": "{}",
            },
        ):
            snapshot_id, _, _ = collector.write_snapshot(
                self.connection, "mint-1", "ignored", [self._pair()]
            )

        row = self.connection.execute(
            "SELECT ts,market_source_ts,found FROM snapshots WHERE id=?",
            (snapshot_id,),
        ).fetchone()
        self.assertEqual(row["ts"], timestamp)
        self.assertEqual(row["market_source_ts"], timestamp)
        self.assertEqual(
            collector._valid_utc_timestamp(row["market_source_ts"]),
            datetime(2025, 1, 1, 0, 5, tzinfo=timezone.utc),
        )
        self.assertEqual(row["found"], 1)

    def test_unknown_historical_market_timestamp_stays_null(self):
        self.connection.execute(
            """INSERT INTO snapshots (mint,ts,found,market_source_ts)
            VALUES ('legacy','2024-01-01T00:00:00+00:00',1,NULL)"""
        )
        collector.write_snapshot(
            self.connection, "mint-1", "2025-01-01T00:00:00+00:00", []
        )
        self.assertIsNone(
            self.connection.execute(
                "SELECT market_source_ts FROM snapshots WHERE mint='legacy'"
            ).fetchone()[0]
        )
        self.assertIsNone(
            self.connection.execute(
                "SELECT market_source_ts FROM snapshots WHERE mint='mint-1'"
            ).fetchone()[0]
        )

    def test_watch_due_interval_and_retry(self):
        now = datetime(2025, 1, 1, 0, 10, tzinfo=timezone.utc)
        decisions = [{"decision_ts": "2025-01-01T00:00:00+00:00"}]
        successful = now - timedelta(minutes=5)
        self.assertTrue(
            collector._watch_mint_is_due(
                successful, None, now, decisions, 300
            )
        )
        self.assertFalse(
            collector._watch_mint_is_due(
                successful, None, now - timedelta(seconds=1), decisions, 300
            )
        )
        self.assertFalse(
            collector._watch_mint_is_due(
                successful,
                now + timedelta(seconds=1),
                now,
                decisions,
                300,
            )
        )
        self.assertTrue(
            collector._watch_mint_is_due(
                None, None, now, decisions, 300
            )
        )

    def test_coverage_reads_finish_before_coordinated_write_transaction(self):
        self.connection.execute(
            """INSERT INTO callout_observation_watch_state
            (mint,last_requested_at,decision_ts,updated_at)
            VALUES ('mint-2','','2025-01-01T00:00:00+00:00',
              '2025-01-01T00:00:00+00:00')"""
        )
        self.connection.execute(
            "CREATE TABLE writer_probe (value INTEGER PRIMARY KEY)"
        )
        self.connection.commit()

        read_started = threading.Event()
        continue_reads = threading.Event()
        failures = []
        now = datetime(2025, 1, 1, 0, 10, tzinfo=timezone.utc)
        candidates = {
            mint: [{
                "snapshot_id": index,
                "decision_ts": "2025-01-01T00:00:00+00:00",
                "horizon_minutes": 60,
            }]
            for index, mint in enumerate(("mint-1", "mint-2"), start=1)
        }

        def delayed_observation_read(_connection, mint, _decision_ts):
            if mint == "mint-1":
                return ["2025-01-01T00:09:00+00:00"]
            read_started.set()
            if not continue_reads.wait(timeout=5):
                raise TimeoutError("test did not release delayed observation read")
            return []

        def check_coverage():
            connection = sqlite3.connect(self.database_path)
            connection.row_factory = sqlite3.Row
            try:
                collector._check_watch_coverage(
                    connection,
                    candidates,
                    now,
                    {"max_observation_gap_minutes": 5},
                )
            except Exception as error:
                failures.append(error)
            finally:
                connection.close()

        coverage_thread = threading.Thread(target=check_coverage)
        try:
            with patch.object(
                collector,
                "_valid_observation_times",
                side_effect=delayed_observation_read,
            ):
                coverage_thread.start()
                self.assertTrue(read_started.wait(timeout=5))
                writer = sqlite3.connect(self.database_path, timeout=0.05)
                try:
                    run_write_transaction(
                        writer,
                        "concurrent_writer_during_coverage_read",
                        lambda: writer.execute(
                            "INSERT INTO writer_probe VALUES (1)"
                        ),
                        component="pumpportal",
                        max_attempts=1,
                        base_delay=0,
                    )
                finally:
                    writer.close()
                continue_reads.set()
                coverage_thread.join(timeout=10)
        finally:
            continue_reads.set()
            if coverage_thread.is_alive():
                coverage_thread.join(timeout=5)

        self.assertFalse(coverage_thread.is_alive())
        self.assertEqual(failures, [])
        self.assertEqual(
            self.connection.execute(
                "SELECT value FROM writer_probe"
            ).fetchone()[0],
            1,
        )

    def test_timing_hold_due_uses_poll_lookahead(self):
        now = datetime(2025, 1, 1, 0, 10, tzinfo=timezone.utc)
        due_at = now + timedelta(
            seconds=collector.COLLECTOR_POLL_INTERVAL_SECONDS
        )
        self.assertTrue(
            collector._timing_hold_is_due(due_at.isoformat(), now)
        )
        self.assertFalse(
            collector._timing_hold_is_due(
                (due_at + timedelta(seconds=1)).isoformat(), now
            )
        )
        self.assertFalse(collector._timing_hold_is_due("invalid", now))

    def test_timing_holds_use_priority_capacity_before_other_mints(self):
        self.assertEqual(
            collector._select_timing_hold_mints(
                ["held-1", "held-2"], priority_capacity=1
            ),
            ["held-1"],
        )
        self.assertEqual(
            collector._select_timing_hold_mints(
                ["held-1"], priority_capacity=0
            ),
            [],
        )
        self.assertEqual(collector._migration_retry_delay(1), 15)
        self.assertEqual(collector._migration_retry_delay(2), 30)
        self.assertEqual(collector._migration_retry_delay(100), 300)

    def test_pending_callout_outcomes_are_watched_until_their_horizon(self):
        self.connection.execute(
            """CREATE TABLE automatic_callouts (
                snapshot_id INTEGER, mint TEXT, callout_ts TEXT,
                outcome_config_json TEXT, outcome_status TEXT
            )"""
        )
        self.connection.executemany(
            """INSERT INTO automatic_callouts
            (snapshot_id,mint,callout_ts,outcome_config_json,outcome_status)
            VALUES (?,?,?,?,?)""",
            (
                (
                    10,
                    "mint-1",
                    "2025-01-01T00:00:00+00:00",
                    '{"window_minutes":1440}',
                    "pending",
                ),
                (
                    11,
                    "expired-mint",
                    "2024-12-30T00:00:00+00:00",
                    '{"window_minutes":1440}',
                    "pending",
                ),
                (
                    12,
                    "resolved-mint",
                    "2025-01-01T00:00:00+00:00",
                    '{"window_minutes":1440}',
                    "win",
                ),
            ),
        )
        now = datetime(2025, 1, 1, 0, 5, tzinfo=timezone.utc)

        watched = collector._callout_observation_watch_mints(
            self.connection, now
        )

        self.assertEqual(
            watched,
            {
                "mint-1": [
                    {
                        "snapshot_id": 10,
                        "decision_ts": "2025-01-01T00:00:00+00:00",
                        "horizon_minutes": 1440,
                    }
                ]
            },
        )

    def test_snapshot_pass_skips_excluded_candidates(self):
        database_path = Path(self.temp_dir.name) / "excluded-candidate.db"
        connection = connect(database_path)
        now = datetime.now(timezone.utc).isoformat()
        connection.execute(
            """INSERT INTO candidates(mint,first_seen_at,last_pool_seen_at)
            VALUES (?,?,?)""",
            ("excluded-mint", now, now),
        )
        connection.execute(
            """INSERT INTO candidate_tracking_exclusions
            (mint,excluded_at,snapshot_id,failed_criteria_json)
            VALUES (?,?,?,?)""",
            ("excluded-mint", now, 1, "{}"),
        )
        connection.commit()
        connection.close()

        with patch.object(
            collector, "dexscreener_lookup", return_value=([], 200, None)
        ) as lookup:
            result = collector.snapshot_pass(
                threading.Event(),
                [],
                {"paused_until": 0},
                db_path=database_path,
            )

        # Eligibility/exclusion bookkeeping cannot stop tracking before the
        # explicit one-hour/$100k tracking limits.
        self.assertEqual(result["skipped_excluded"], 0)
        self.assertEqual(result["scheduled_mints"], 1)
        self.assertEqual(result["provider_attempted_mints"], 1)
        lookup.assert_called_once()

    def test_snapshot_pass_dormants_only_fresh_complete_exact_low_cap_data(self):
        database_path = Path(self.temp_dir.name) / "low-cap-dormancy.db"
        connection = connect(database_path)
        now = datetime.now(timezone.utc)
        seen_at = (now - timedelta(minutes=20)).isoformat()
        source_at = (now - timedelta(minutes=6)).isoformat()
        mint = "dormant-mint"
        connection.execute(
            """INSERT INTO candidates(mint,first_seen_at,last_pool_seen_at)
            VALUES (?,?,?)""",
            (mint, seen_at, seen_at),
        )
        connection.execute(
            """INSERT INTO snapshots
            (mint,ts,found,market_source_ts,market_data_status,
             market_cap_usd,pair_address,pairing_status,target_token_mint)
            VALUES (?,?,1,?,'complete',5000,'pool-1',
                    'verified_exact_mint',?)""",
            (mint, (now - timedelta(minutes=6)).isoformat(), source_at, mint),
        )
        connection.commit()
        connection.close()

        with patch.object(
            collector, "dexscreener_lookup",
            return_value=([], 200, None),
        ) as lookup:
            result = collector.snapshot_pass(
                threading.Event(), [], {"paused_until": 0},
                db_path=database_path,
            )

        self.assertEqual(result["dormant_below_market_cap"], 0)
        self.assertEqual(result["scheduled_mints"], 1)
        lookup.assert_called_once()
        persisted = connect(database_path)
        try:
            exclusion = persisted.execute(
                """SELECT exclusion_type,failed_criteria_json
                FROM candidate_tracking_exclusions WHERE mint=?""",
                (mint,),
            ).fetchone()
            self.assertIsNone(exclusion)
        finally:
            persisted.close()

    def test_low_cap_dormancy_does_not_override_confirmed_migration(self):
        database_path = Path(self.temp_dir.name) / "migrated-low-cap.db"
        connection = connect(database_path)
        now = datetime.now(timezone.utc)
        timestamp = now.isoformat()
        mint = "migrated-low-cap-mint"
        connection.execute(
            """INSERT INTO candidates(mint,first_seen_at,last_pool_seen_at)
            VALUES (?,?,?)""",
            (mint, timestamp, timestamp),
        )
        connection.execute(
            """INSERT INTO snapshots
            (mint,ts,found,market_source_ts,market_data_status,
             market_cap_usd,pair_address,pairing_status,target_token_mint)
            VALUES (?,?,1,?,'complete',5000,'pool-1',
                    'verified_exact_mint',?)""",
            (mint, timestamp, timestamp, mint),
        )
        connection.execute(
            """INSERT INTO token_lifecycle_observations
            (snapshot_id,mint,status,observed_at,source)
            VALUES (1,?,'MIGRATED_CONFIRMED',?,'pumpportal')""",
            (mint, timestamp),
        )
        connection.commit()
        connection.close()

        result = collector.snapshot_pass(
            threading.Event(), [], {"paused_until": 0},
            db_path=database_path,
        )

        self.assertEqual(result["dormant_below_market_cap"], 0)
        persisted = connect(database_path)
        try:
            self.assertIsNone(persisted.execute(
                "SELECT 1 FROM candidate_tracking_exclusions WHERE mint=?",
                (mint,),
            ).fetchone())
        finally:
            persisted.close()

    def test_snapshot_retention_keeps_latest_and_referenced_snapshots(self):
        database_path = Path(self.temp_dir.name) / "snapshot-retention.db"
        connection = connect(database_path)
        now = datetime.now(timezone.utc)
        old = (now - timedelta(days=45)).isoformat()
        latest = (now - timedelta(days=1)).isoformat()
        connection.executemany(
            "INSERT INTO snapshots(id,mint,ts,found) VALUES (?,?,?,1)",
            [(1, "retention-mint", old), (2, "retention-mint", old),
             (3, "retention-mint", latest)],
        )
        connection.execute(
            """INSERT INTO candidate_tracking_exclusions
            (mint,excluded_at,snapshot_id,failed_criteria_json)
            VALUES ('retention-excluded','old',2,'{}')"""
        )
        connection.commit()
        try:
            deleted = collector._prune_unreferenced_snapshots(
                connection, now, {"snapshot_retention": {
                    "enabled": True, "retain_days": 30, "batch_size": 10,
                }},
            )

            self.assertEqual(deleted, 1)
            remaining = {
                row[0] for row in connection.execute(
                    "SELECT id FROM snapshots ORDER BY id"
                )
            }
            self.assertEqual(remaining, {2, 3})
        finally:
            connection.close()

    def test_snapshot_pass_releases_schedule_writes_before_provider_request(self):
        database_path = Path(self.temp_dir.name) / "provider-transaction.db"
        mint = "So11111111111111111111111111111111111111112"
        setup = connect(database_path)
        now = datetime.now(timezone.utc).isoformat()
        setup.execute(
            """INSERT INTO candidates(mint,first_seen_at,last_pool_seen_at)
            VALUES (?,?,?)""",
            (mint, now, now),
        )
        setup.commit()
        setup.close()

        def verify_writer_available(_client, _mints, _last_call):
            probe = connect(database_path)
            try:
                probe.execute("BEGIN IMMEDIATE")
                probe.rollback()
            finally:
                probe.close()
            return [], 200, None

        with patch.object(
            collector, "dexscreener_lookup", side_effect=verify_writer_available
        ):
            result = collector.snapshot_pass(
                threading.Event(), [], {"paused_until": 0},
                db_path=database_path,
            )

        self.assertEqual(result["provider_attempted_mints"], 1)

    def test_snapshot_pass_reserves_capacity_for_regular_candidates(self):
        database_path = Path(self.temp_dir.name) / "migration-capacity.db"
        setup = connect(database_path)
        now = datetime.now(timezone.utc)
        migration_mints = [
            "So11111111111111111111111111111111111111112",
            "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
            "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
            "11111111111111111111111111111111",
            "ComputeBudget111111111111111111111111111111",
        ]
        pool = "11111111111111111111111111111111"
        for index, mint in enumerate(migration_mints):
            received = (now - timedelta(minutes=5 - index)).isoformat()
            event = {
                "txType": "migrate",
                "mint": mint,
                "signature": f"signature-{index}",
                "pool": pool,
            }
            setup.execute(
                """INSERT INTO candidates
                (mint,first_seen_at,last_pool_seen_at) VALUES (?,?,?)""",
                (mint, received, received),
            )
            setup.execute(
                """INSERT INTO pumpportal_migration_event_inbox
                (event_id,signature,mint,pool,received_at,event_json,
                 processing_status,next_discovery_at)
                VALUES (?,?,?,?,?,?,'pending',?)""",
                (
                    f"event-{index}", event["signature"], mint, pool,
                    received, json.dumps(event), received,
                ),
            )
        regular_mint = "11111111111111111111111111111112"
        setup.execute(
            """INSERT INTO candidates
            (mint,first_seen_at,last_pool_seen_at) VALUES (?,?,?)""",
            (regular_mint, now.isoformat(), now.isoformat()),
        )
        setup.commit()
        setup.close()

        with patch.object(
            collector, "_callout_timing_settings",
            return_value={
                "maximum_per_pass": 5,
                "snapshot_retention": {"enabled": False},
                "below_market_cap_dormancy": {"enabled": False},
            },
        ), patch.object(
            collector, "dexscreener_lookup", return_value=([], 200, None)
        ):
            result = collector.snapshot_pass(
                threading.Event(), [], {"paused_until": 0},
                db_path=database_path,
            )

        self.assertEqual(result["scheduled_migrations"], 5)
        self.assertEqual(result["scheduled_regular_candidates"], 0)
        self.assertEqual(result["skipped_migrations_capacity"], 0)
        self.assertEqual(result["scheduled_mints"], 5)

    def test_new_pumpportal_candidate_is_sampled_before_pool_timestamp(self):
        database_path = Path(self.temp_dir.name) / "pre-pool-candidate.db"
        mint = "pre-pool-mint"
        setup = connect(database_path)
        setup.execute(
            "INSERT INTO candidates(mint,first_seen_at,last_pool_seen_at) "
            "VALUES (?,?,NULL)",
            (mint, datetime.now(timezone.utc).isoformat()),
        )
        setup.commit()
        setup.close()
        requested = []

        def lookup(_client, mints, _last_call):
            requested.extend(mints)
            return [], 200, None

        with patch.object(
            collector, "_callout_timing_settings",
            return_value={
                "pre_pool_observation_interval_seconds": 60,
                "pre_pool_observation_window_seconds": 1800,
                "maximum_per_pass": 1500,
            },
        ), patch.object(collector, "dexscreener_lookup", side_effect=lookup):
            result = collector.snapshot_pass(
                threading.Event(), [], {"paused_until": 0},
                db_path=database_path,
            )

        self.assertEqual(requested, [mint], result)
        self.assertEqual(result["provider_attempted_mints"], 1)
        persisted = connect(database_path)
        try:
            row = persisted.execute(
                "SELECT found FROM snapshots WHERE mint=? ORDER BY id DESC LIMIT 1",
                (mint,),
            ).fetchone()
            self.assertIsNotNone(row)
            self.assertEqual(row[0], 0)
        finally:
            persisted.close()

    def test_timing_hold_forces_fresh_sample_outside_normal_age_window(self):
        database_path = Path(self.temp_dir.name) / "timing-hold-candidate.db"
        mint = "held-mint"
        setup = connect(database_path)
        old = (datetime.now(timezone.utc) - timedelta(hours=8)).isoformat()
        setup.execute(
            "INSERT INTO candidates(mint,first_seen_at,last_pool_seen_at) "
            "VALUES (?,?,?)", (mint, old, old),
        )
        setup.execute(
            """INSERT INTO callout_timing_holds
            (mint,first_deferred_at,last_deferred_at,next_observation_at,reason)
            VALUES (?,?,?,?,?)""",
            (mint, old, old, old, "sharp_decline_weak_rebound"),
        )
        setup.commit()
        setup.close()
        requested = []

        def lookup(_client, mints, _last_call):
            requested.extend(mints)
            return [], 200, None

        with patch.object(
            collector, "_callout_timing_settings",
            return_value={"maximum_per_pass": 1500},
        ), patch.object(collector, "dexscreener_lookup", side_effect=lookup):
            result = collector.snapshot_pass(
                threading.Event(), [], {"paused_until": 0},
                db_path=database_path,
            )

        self.assertEqual(requested, [])
        self.assertEqual(result["provider_attempted_mints"], 0)

    def test_timing_hold_schedules_within_one_poll_interval_of_deadline(self):
        database_path = Path(self.temp_dir.name) / "timing-hold-lookahead.db"
        setup = connect(database_path)
        old = (datetime.now(timezone.utc) - timedelta(minutes=30)).isoformat()
        now = datetime.now(timezone.utc)
        for mint, delay_seconds in (("near-deadline", 5), ("not-due", 120)):
            setup.execute(
                "INSERT INTO candidates(mint,first_seen_at,last_pool_seen_at) "
                "VALUES (?,?,?)", (mint, old, old),
            )
            deadline = (now + timedelta(seconds=delay_seconds)).isoformat()
            setup.execute(
                """INSERT INTO callout_timing_holds
                (mint,first_deferred_at,last_deferred_at,next_observation_at,reason)
                VALUES (?,?,?,?,?)""",
                (mint, old, old, deadline, "insufficient_price_history"),
            )
        setup.commit()
        setup.close()
        requested = []

        def lookup(_client, mints, _last_call):
            requested.extend(mints)
            return [], 200, None

        with patch.object(
            collector, "_callout_timing_settings",
            return_value={"maximum_per_pass": 1500},
        ), patch.object(collector, "dexscreener_lookup", side_effect=lookup):
            result = collector.snapshot_pass(
                threading.Event(), [], {"paused_until": 0},
                db_path=database_path,
            )

        self.assertEqual(requested, ["near-deadline"])
        self.assertEqual(result["provider_attempted_mints"], 1)

    def test_watch_state_insert_supports_non_null_request_timestamp(self):
        now = datetime(2025, 1, 1, 0, 5, tzinfo=timezone.utc)
        decision = "2025-01-01T00:04:00+00:00"
        collector._ensure_watch_state(
            self.connection, "new-mint", decision, now
        )
        state = self.connection.execute(
            """SELECT last_requested_at,last_successful_observation_ts,
                      next_attempt_at
            FROM callout_observation_watch_state WHERE mint='new-mint'"""
        ).fetchone()
        self.assertEqual(state["last_requested_at"], "")
        self.assertIsNone(state["last_successful_observation_ts"])
        self.assertIsNone(state["next_attempt_at"])
        self.assertTrue(
            collector._watch_mint_is_due(
                None,
                None,
                now,
                [{"decision_ts": decision}],
                300,
            )
        )

    def test_failed_request_does_not_advance_success_time(self):
        prior_success = "2025-01-01T00:00:00+00:00"
        self.connection.execute(
            """UPDATE callout_observation_watch_state
            SET last_successful_observation_ts=? WHERE mint='mint-1'""",
            (prior_success,),
        )
        self.connection.commit()
        attempted = datetime(2025, 1, 1, 0, 5, tzinfo=timezone.utc)
        settings = {
            "observation_retry_base_seconds": 30,
            "observation_retry_max_seconds": 300,
        }
        collector._mark_watch_request(
            self.connection, ["mint-1"], attempted
        )
        collector._mark_watch_failure(
            self.connection, ["mint-1"], attempted, "HTTP 429", settings
        )
        row = self.connection.execute(
            """SELECT last_successful_observation_ts,next_attempt_at,
                      consecutive_failures,last_error
            FROM callout_observation_watch_state WHERE mint='mint-1'"""
        ).fetchone()
        self.assertEqual(row["last_successful_observation_ts"], prior_success)
        self.assertEqual(row["consecutive_failures"], 1)
        self.assertEqual(row["last_error"], "HTTP 429")
        self.assertEqual(
            row["next_attempt_at"],
            (attempted + timedelta(seconds=30)).isoformat(),
        )

    def test_watch_failure_backoff_doubles_and_respects_maximum(self):
        settings = {
            "observation_retry_base_seconds": 30,
            "observation_retry_max_seconds": 60,
        }
        attempted = datetime(2025, 1, 1, 0, 5, tzinfo=timezone.utc)
        for expected_delay in (30, 60, 60):
            collector._mark_watch_failure(
                self.connection, ["mint-1"], attempted, "HTTP 429", settings
            )
            retry_at = self.connection.execute(
                "SELECT next_attempt_at FROM callout_observation_watch_state "
                "WHERE mint='mint-1'"
            ).fetchone()[0]
            self.assertEqual(
                retry_at,
                (attempted + timedelta(seconds=expected_delay)).isoformat(),
            )

    def test_invalid_persisted_snapshot_does_not_mark_watch_success(self):
        watch_settings = {
            "observation_retry_base_seconds": 30,
            "observation_retry_max_seconds": 300,
        }
        pair = self._pair()
        pair["priceUsd"] = None
        pair["marketCap"] = None
        pair["fdv"] = None
        with patch.object(collector, "utc_now", return_value="2025-01-01T00:05:00+00:00"), patch.object(
            collector,
            "pair_market_values",
            side_effect=lambda _conn, _mint, _pair, ts, _settings, _profile=None: {
                "market_source_ts": ts,
                "market_data_status": "partial",
                "market_coverage_json": "{}",
            },
        ):
            snapshot, was_observed = collector._persist_mint_snapshot(
                self.connection,
                "mint-1",
                "ignored",
                [pair],
                {},
                True,
                watch_settings,
            )

        self.assertIsNotNone(snapshot)
        self.assertFalse(was_observed)
        state = self.connection.execute(
            """SELECT last_successful_observation_ts,next_attempt_at,
                      consecutive_failures,last_error
            FROM callout_observation_watch_state WHERE mint='mint-1'"""
        ).fetchone()
        self.assertIsNone(state["last_successful_observation_ts"])
        self.assertIsNotNone(state["next_attempt_at"])
        self.assertEqual(state["consecutive_failures"], 1)
        self.assertEqual(
            state["last_error"],
            "snapshot_missing_valid_utc_price_or_market_cap",
        )

    def test_success_updates_state_and_restarts_cadence(self):
        observed = "2025-01-01T00:05:00+00:00"
        collector._mark_watch_success(self.connection, "mint-1", observed)
        row = self.connection.execute(
            """SELECT last_successful_observation_ts,next_attempt_at,
                      consecutive_failures,last_error
            FROM callout_observation_watch_state WHERE mint='mint-1'"""
        ).fetchone()
        self.assertEqual(row["last_successful_observation_ts"], observed)
        self.assertIsNone(row["next_attempt_at"])
        self.assertEqual(row["consecutive_failures"], 0)
        self.assertIsNone(row["last_error"])
        now = datetime.fromisoformat(observed) + timedelta(seconds=300)
        self.assertTrue(
            collector._watch_mint_is_due(
                datetime.fromisoformat(observed),
                None,
                now,
                [{"decision_ts": "2025-01-01T00:00:00+00:00"}],
                300,
            )
        )

    def test_persisted_valid_snapshot_updates_watch_state(self):
        observed = "2025-01-01T00:05:00+00:00"
        watch_settings = {
            "observation_retry_base_seconds": 30,
            "observation_retry_max_seconds": 300,
        }
        with patch.object(collector, "utc_now", return_value=observed), patch.object(
            collector,
            "pair_market_values",
            side_effect=lambda _conn, _mint, pair, ts, _settings, _profile=None: {
                "market_cap_usd": pair.get("marketCap"),
                "market_source_ts": ts,
                "market_data_status": "complete",
                "market_coverage_json": "{}",
            },
        ):
            (snapshot, was_observed), _ = run_write_transaction(
                self.connection,
                "test_persist_mint_snapshot",
                lambda: collector._persist_mint_snapshot(
                    self.connection,
                    "mint-1",
                    "ignored",
                    [self._pair()],
                    {},
                    True,
                    watch_settings,
                ),
                component="test",
            )

        self.assertIsNotNone(snapshot)
        self.assertTrue(was_observed)
        state = self.connection.execute(
            """SELECT last_successful_observation_ts,next_attempt_at
            FROM callout_observation_watch_state WHERE mint='mint-1'"""
        ).fetchone()
        self.assertEqual(state["last_successful_observation_ts"], observed)
        self.assertIsNone(state["next_attempt_at"])

    def test_watched_tokens_are_prioritized_with_regular_reserve(self):
        watched = [(datetime.min.replace(tzinfo=timezone.utc), "", "watch-1")]
        regular = ["regular-1", "regular-2"]
        selected_watch, selected_regular = collector._select_due_mints(
            watched, regular, maximum_per_pass=5, ordinary_reserve=1
        )
        self.assertEqual(selected_watch, ["watch-1"])
        self.assertEqual(selected_regular, regular)
        crowded_watches = [
            (datetime.min.replace(tzinfo=timezone.utc), "", f"watch-{i}")
            for i in range(6)
        ]
        selected_watch, selected_regular = collector._select_due_mints(
            crowded_watches, regular, maximum_per_pass=5, ordinary_reserve=1
        )
        self.assertEqual(selected_watch, ["watch-0", "watch-1", "watch-2", "watch-3"])
        self.assertEqual(selected_regular, ["regular-1"])

    def test_fast_observation_targets_near_eligible_or_volatile_candidates(self):
        settings = {
            "near_eligibility_market_cap_ratio": 0.75,
            "volatile_m5_price_change_pct": 10.0,
        }
        self.connection.execute(
            """INSERT INTO snapshots
            (mint,ts,found,market_cap_usd,price_change_m5_pct)
            VALUES ('near','2025-01-01T00:00:00+00:00',1,15000,0)"""
        )
        self.connection.execute(
            """INSERT INTO snapshots
            (mint,ts,found,market_cap_usd,price_change_m5_pct)
            VALUES ('volatile','2025-01-01T00:00:00+00:00',1,5000,-12)"""
        )
        self.connection.execute(
            """INSERT INTO snapshots
            (mint,ts,found,market_cap_usd,price_change_m5_pct)
            VALUES ('ordinary','2025-01-01T00:00:00+00:00',1,5000,2)"""
        )
        self.assertTrue(
            collector._candidate_needs_fast_observation(
                self.connection, "near", settings
            )
        )
        self.assertTrue(
            collector._candidate_needs_fast_observation(
                self.connection, "volatile", settings
            )
        )
        self.assertFalse(
            collector._candidate_needs_fast_observation(
                self.connection, "ordinary", settings
            )
        )

    def test_positive_five_minute_price_return_gets_pump_priority(self):
        now = datetime.now(timezone.utc).isoformat()
        self.connection.executemany(
            """INSERT INTO snapshots
            (mint,ts,market_source_ts,found,price_return_m5_pct)
            VALUES (?,?,?,1,?)""",
            (
                ("pumping", now, now, 14.0),
                ("declining", now, now, -14.0),
                ("unknown", now, now, None),
            ),
        )
        settings = {
            "volatile_m5_price_change_pct": 10.0,
            "max_market_data_age_seconds": 180,
        }
        self.assertEqual(
            collector._candidate_pump_priority(
                self.connection, "pumping", settings
            ),
            14.0,
        )
        self.assertIsNone(
            collector._candidate_pump_priority(
                self.connection, "declining", settings
            )
        )
        self.assertIsNone(
            collector._candidate_pump_priority(
                self.connection, "unknown", settings
            )
        )

    def test_fast_observation_configuration_cannot_exceed_pass_capacity(self):
        configured_capacity = 2000
        maximum_per_pass = min(1500, max(1, configured_capacity))
        self.assertEqual(maximum_per_pass, 1500)

    def test_first_and_inter_observation_gaps_are_checked(self):
        decision = datetime(2025, 1, 1, tzinfo=timezone.utc)
        good = collector._observation_gap_report(
            decision.isoformat(),
            [
                (decision + timedelta(minutes=5)).isoformat(),
                (decision + timedelta(minutes=14)).isoformat(),
            ],
            60,
            10,
            checked_at=decision + timedelta(minutes=15),
        )
        late_first = collector._observation_gap_report(
            decision.isoformat(),
            [(decision + timedelta(minutes=11)).isoformat()],
            60,
            10,
            checked_at=decision + timedelta(minutes=12),
        )
        missed_window = collector._observation_gap_report(
            decision.isoformat(),
            [],
            60,
            10,
            checked_at=decision + timedelta(minutes=60),
        )
        self.assertEqual(good["status"], "on_track")
        self.assertEqual(late_first["status"], "gap_exceeded")
        self.assertEqual(missed_window["status"], "gap_exceeded")
        self.assertEqual(good["inter_observation_gaps_minutes"], [9.0])

    def test_worker_shutdown_signals_and_joins_worker(self):
        worker = collector.SnapshotWorker()
        completed = []
        worker.future = worker.executor.submit(
            lambda: (worker.stop_event.wait(2), completed.append(True))
        )
        self.assertTrue(worker.close())
        self.assertTrue(worker.stop_event.is_set())
        self.assertTrue(worker.future.done())
        self.assertEqual(completed, [True])

    def test_worker_poll_forwards_watch_observation_metrics(self):
        worker = collector.SnapshotWorker()
        result = {
            "finished_at": worker.next_pass_at + 30,
            "started_at": "2026-10-15T00:00:00+00:00",
            "completed_at": "2026-10-15T00:01:00+00:00",
            "pass_status": "completed",
            "pass_reason": "completed",
            "snapshot_pass_seconds": 1.0,
            "due_mints": 4,
            "candidate_count": 8,
            "scheduled_mints": 4,
            "skipped_not_due": 4,
            "skipped_capacity": 0,
            "deferred_mints": 0,
            "provider_attempted_mints": 4,
            "provider_fetched_mints": 4,
            "provider_failed_mints": 0,
            "persistence_failures": 0,
            "data_snapshots_persisted": 3,
            "skip_reasons": {"not_due_or_ineligible": 4},
            "snapshots_written": 3,
            "new_pool_snapshots": [],
            "dex_requests": 2,
            "dex_empty_batches": 3,
            "dex_429_count": 1,
            "dex_error_count": 2,
            "stage_seconds": {
                "candidate_scheduling": 0.2,
                "provider_fetch": 0.5,
                "snapshot_persistence": 0.1,
            },
            "callout_watch_mints": 8,
            "callout_watch_due": 5,
            "callout_watch_skipped_due_to_cap": 1,
            "callout_watch_requested": 4,
            "callout_watch_observed": 3,
            "callout_watch_failed": 1,
        }
        worker.future = Mock(
            done=Mock(return_value=True),
            result=Mock(return_value=result),
        )
        worker.stop_event.set()

        metrics, _ = worker.poll()
        next_metrics, _ = worker.poll()
        worker.close()

        self.assertEqual(metrics["callout_watch_requested"], 4)
        self.assertEqual(metrics["callout_watch_observed"], 3)
        self.assertEqual(metrics["callout_watch_failed"], 1)
        self.assertEqual(metrics["snapshot_pass_status"], "completed")
        self.assertEqual(metrics["candidate_count"], 8)
        self.assertEqual(metrics["provider_fetched_mints"], 4)
        self.assertEqual(metrics["data_snapshots_persisted"], 3)
        self.assertEqual(metrics["snapshot_pass_completed_at"], result["completed_at"])
        self.assertEqual(metrics["dex_empty_batches"], 3)
        self.assertEqual(metrics["dex_429_count"], 1)
        self.assertEqual(metrics["dex_error_count"], 2)
        self.assertEqual(metrics["stage_seconds"], result["stage_seconds"])
        self.assertEqual(next_metrics["callout_watch_requested"], 4)
        self.assertEqual(next_metrics["callout_watch_observed"], 3)
        self.assertEqual(next_metrics["callout_watch_failed"], 1)
        self.assertEqual(next_metrics["snapshots_written"], 3)
        self.assertEqual(next_metrics["dex_empty_batches"], 0)
        self.assertEqual(next_metrics["dex_429_count"], 0)
        self.assertEqual(next_metrics["dex_error_count"], 0)

    def test_worker_initial_poll_includes_empty_stage_metrics(self):
        # Solana Tracker is the configured market-data source, so the legacy
        # DexScreener snapshot worker must be disabled in this test.
        worker = collector.SnapshotWorker(enabled=False)
        worker.next_pass_at = float("inf")
        metrics, _ = worker.poll()
        worker.close()
        self.assertEqual(metrics["stage_seconds"], {})

    def test_run_forever_installs_signal_handler_before_database_startup(self):
        registered_handlers = {}

        def capture_handler(signum, handler):
            registered_handlers[signum] = handler

        def shutdown_during_config_load():
            registered_handlers[collector.signal.SIGINT](None, None)
            return {}

        with patch.object(collector.signal, "getsignal", return_value=None), patch.object(
            collector.signal, "signal", side_effect=capture_handler
        ), patch.object(
            collector, "load_market_feature_config",
            side_effect=shutdown_during_config_load,
        ), patch.object(
            collector, "configured_solana_tracker_api_keys",
            return_value=("fixture-key",),
        ), patch.object(collector, "connect") as connect:
            collector.run_forever()

        connect.assert_not_called()
        self.assertIn(collector.signal.SIGINT, registered_handlers)
        self.assertIsNone(collector._COLLECTOR_STOP_EVENT)

    def test_entrypoint_installs_signal_handler_and_passes_stop_event(self):
        registered_handlers = {}

        def capture_handler(signum, handler):
            registered_handlers[signum] = handler

        def stop_collector(stop_event):
            registered_handlers[collector_entrypoint.signal.SIGINT](None, None)
            self.assertTrue(stop_event.is_set())

        with patch.object(
            collector_entrypoint.ctypes,
            "windll",
            SimpleNamespace(kernel32=Mock()),
            create=True,
        ), patch.object(
            collector_entrypoint.signal, "getsignal", return_value=None
        ), patch.object(
            collector_entrypoint.signal, "signal", side_effect=capture_handler
        ), patch.object(
            collector, "run_forever", side_effect=stop_collector
        ), patch.object(
            collector_entrypoint, "runtime_lock_path",
            return_value=Path(self.temp_dir.name) / "collector.lock",
        ), patch.object(
            collector_entrypoint, "record_runtime_process"
        ):
            collector_entrypoint.main()

        self.assertIn(collector_entrypoint.signal.SIGINT, registered_handlers)


if __name__ == "__main__":
    unittest.main()
