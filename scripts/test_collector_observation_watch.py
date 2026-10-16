import sqlite3
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from app import collector
from app.db import SNAPSHOT_ADDITIONS, connect
from scripts import run_collector as collector_entrypoint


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
                decision_ts TEXT
            )"""
        )
        self.connection.execute(
            """INSERT INTO callout_observation_watch_state
            (mint,last_requested_at,decision_ts,updated_at)
            VALUES ('mint-1','','2025-01-01T00:00:00+00:00',
              '2025-01-01T00:00:00+00:00')"""
        )

    def tearDown(self):
        self.connection.close()
        self.temp_dir.cleanup()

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

        result = collector.snapshot_pass(
            threading.Event(),
            [],
            {"paused_until": 0},
            db_path=database_path,
        )

        self.assertEqual(result["skipped_excluded"], 1)
        self.assertEqual(result["scheduled_mints"], 0)
        self.assertEqual(result["provider_attempted_mints"], 0)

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
        attempted = datetime(2025, 1, 1, 0, 5, tzinfo=timezone.utc)
        settings = {
            "observation_retry_base_seconds": 30,
            "observation_retry_max_seconds": 300,
        }
        collector._mark_watch_request(
            self.connection, ["mint-1"], attempted, settings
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
            side_effect=lambda _conn, _mint, _pair, ts, _settings: {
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
            side_effect=lambda _conn, _mint, pair, ts, _settings: {
                "market_cap_usd": pair.get("marketCap"),
                "market_source_ts": ts,
                "market_data_status": "complete",
                "market_coverage_json": "{}",
            },
        ):
            snapshot, was_observed = collector._persist_mint_snapshot(
                self.connection,
                "mint-1",
                "ignored",
                [self._pair()],
                {},
                True,
                watch_settings,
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
            "dex_empty_batches": 0,
            "dex_429_count": 0,
            "dex_error_count": 0,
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
        self.assertEqual(next_metrics["callout_watch_requested"], 4)
        self.assertEqual(next_metrics["callout_watch_observed"], 3)
        self.assertEqual(next_metrics["callout_watch_failed"], 1)
        self.assertEqual(next_metrics["snapshots_written"], 3)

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

        with patch.object(collector_entrypoint.os, "name", "posix"), patch.object(
            collector_entrypoint.signal, "getsignal", return_value=None
        ), patch.object(
            collector_entrypoint.signal, "signal", side_effect=capture_handler
        ), patch.object(
            collector, "run_forever", side_effect=stop_collector
        ):
            collector_entrypoint.main()

        self.assertIn(collector_entrypoint.signal.SIGINT, registered_handlers)


if __name__ == "__main__":
    unittest.main()
