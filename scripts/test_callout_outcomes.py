import asyncio
import json
import os
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import discord

from app import callouts, db
from scripts.run_discord_bot import (
    _callout_digest_text,
    _callout_embed,
    _callout_outcome_text,
    _callout_report_csv,
    _observed_peak_text,
    HunterBot,
)


UTC = timezone.utc
ENTRY_TIME = datetime(2026, 10, 14, 12, 0, tzinfo=UTC)
CONFIG = {
    "rule_id": callouts.CALLOUT_OUTCOME_RULE_ID,
    "target_multiple": 1.2,
    "window_minutes": 1440,
    "max_gap_minutes": 10,
    "peak_window_minutes": 1440,
}


def callout():
    return {
        "snapshot_id": 1,
        "callout_ts": ENTRY_TIME.isoformat(),
        "entry_mcap": 100.0,
        "entry_price": 1.0,
        "pair_address": "selected-pair",
        "outcome_config_json": json.dumps(CONFIG),
    }


def observation(minutes, price, pair="selected-pair", snapshot_id=2):
    return {
        "id": snapshot_id,
        "ts": (ENTRY_TIME + timedelta(minutes=minutes)).isoformat(),
        "found": 1,
        "pair_address": pair,
        "price_usd": price,
        "market_cap_usd": price * 100,
    }


class CalloutOutcomeTests(unittest.TestCase):
    def test_h24_volume_preference_is_non_compulsory_and_uses_threshold(self):
        high = callouts._volume_to_market_cap_preference(
            {"volume_to_market_cap_h24": 1.7},
            market_data_fresh=True,
        )
        self.assertEqual("high_preference", high["status"])
        self.assertFalse(high["compulsory"])
        self.assertEqual(1.7, high["threshold"])

        standard = callouts._volume_to_market_cap_preference(
            {"volume_to_market_cap_h24": 1.69},
            market_data_fresh=True,
        )
        self.assertEqual("standard", standard["status"])

        unavailable = callouts._volume_to_market_cap_preference(
            {"volume_to_market_cap_h24": 2.0},
            market_data_fresh=False,
        )
        self.assertEqual("unavailable", unavailable["status"])
        self.assertIsNone(unavailable["ratio"])

    def test_callout_schema_adds_outcome_columns_to_existing_database(self):
        connection = sqlite3.connect(":memory:")
        try:
            connection.execute(
                """CREATE TABLE automatic_callouts (
                    id INTEGER PRIMARY KEY,mint TEXT,stage TEXT,
                    snapshot_id INTEGER,callout_ts TEXT,
                    delivery_status TEXT,next_attempt_at TEXT,
                    performance_cursor_snapshot_id INTEGER,
                    peak_mcap REAL,peak_mcap_ts TEXT,
                    peak_price REAL,peak_price_ts TEXT
                )"""
            )
            connection.execute(
                """INSERT INTO automatic_callouts
                (id,mint,stage,snapshot_id,callout_ts,delivery_status,
                 performance_cursor_snapshot_id,peak_mcap,peak_mcap_ts,
                 peak_price,peak_price_ts)
                VALUES (1,'mint','post-migration',12,'2026-10-14T12:00:00+00:00',
                        'sent',30,25000,'2026-10-14T12:10:00+00:00',
                        2.5,'2026-10-14T12:10:00+00:00')"""
            )
            db.initialize_callout_schema(connection)
            columns = {
                row[1]
                for row in connection.execute(
                    "PRAGMA table_info(automatic_callouts)"
                )
            }
            self.assertTrue(
                {
                    "outcome_config_json",
                    "outcome_status",
                    "outcome_return_pct",
                    "outcome_resolved_ts",
                    "outcome_message_updated",
                    "peak_window_elapsed",
                    "peak_message_updated",
                }.issubset(columns)
            )
            migrated_peak = connection.execute(
                """SELECT performance_cursor_snapshot_id,peak_mcap,peak_mcap_ts,
                          peak_price,peak_price_ts,peak_window_elapsed
                FROM automatic_callouts WHERE id=1"""
            ).fetchone()
            self.assertEqual(
                tuple(migrated_peak),
                (12, None, None, None, None, 0),
            )
        finally:
            connection.close()

    def test_supervised_bot_skips_redundant_callout_schema_initialization(self):
        async def setup():
            bot = HunterBot(
                command_prefix="!",
                intents=discord.Intents.none(),
            )
            bot.callout_task = None
            def discard_task(coroutine, **_kwargs):
                coroutine.close()

            with (
                patch.dict(os.environ, {"HUNTER_SUPERVISED": "1"}),
                patch("scripts.run_discord_bot.initialize_callouts") as initialize,
                patch(
                    "asyncio.create_task",
                    side_effect=discard_task,
                ) as create_task,
                patch.object(bot.tree, "sync", new_callable=AsyncMock),
            ):
                await bot.setup_hook()
                initialize.assert_not_called()
                create_task.assert_called_once()
            bot.callout_task = None
            await bot.close()

        asyncio.run(setup())

    def test_1_2x_market_cap_peak_resolves_after_full_24_hour_window(self):
        now = ENTRY_TIME + timedelta(minutes=1440)
        result = callouts._resolve_callout_outcome(
            callout(),
            [observation(minutes, 1.2, snapshot_id=minutes + 1)
             for minutes in range(10, 1441, 10)],
            now,
        )
        self.assertEqual(result[0], "win")
        self.assertAlmostEqual(result[1], 20.0)
        self.assertEqual(
            result[2], (ENTRY_TIME + timedelta(minutes=1440)).isoformat()
        )

    def test_no_target_is_loss_after_complete_24_hour_observation_window(self):
        now = ENTRY_TIME + timedelta(minutes=1440)
        status, reward, resolved_at = callouts._resolve_callout_outcome(
            callout(),
            [observation(minutes, 1.1, snapshot_id=minutes + 1)
             for minutes in range(10, 1441, 10)],
            now,
        )
        self.assertEqual(status, "loss")
        self.assertAlmostEqual(reward, 10.0)
        self.assertEqual(resolved_at, (ENTRY_TIME + timedelta(minutes=1440)).isoformat())

    def test_pending_and_incomplete_observation_coverage_are_distinct(self):
        self.assertEqual(
            callouts._resolve_callout_outcome(
                callout(),
                [observation(5, 1.1)],
                ENTRY_TIME + timedelta(minutes=10),
            ),
            ("pending", None, None),
        )
        status, reward, _ = callouts._resolve_callout_outcome(
            callout(),
            [observation(11, 1.1)],
            ENTRY_TIME + timedelta(minutes=1440),
        )
        self.assertEqual((status, reward), ("insufficient_coverage", None))

    def test_observations_from_another_pair_do_not_score_the_callout(self):
        status, reward, _ = callouts._resolve_callout_outcome(
            callout(),
            [observation(5, 1.2, pair="different-pair")],
            ENTRY_TIME + timedelta(minutes=1440),
        )
        self.assertEqual((status, reward), ("insufficient_coverage", None))

    def test_observed_peak_is_only_post_callout_and_within_24_hours(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        try:
            db.initialize_callout_schema(connection)
            connection.execute(
                """CREATE TABLE snapshots (
                    id INTEGER PRIMARY KEY,mint TEXT,ts TEXT,found INTEGER,
                    pair_address TEXT,mcap REAL,market_cap_usd REAL,price_usd REAL
                )"""
            )
            connection.execute(
                """INSERT INTO automatic_callouts
                (mint,stage,snapshot_id,callout_ts,pair_address,
                 decision_features_json,assessment_json,narrative_status,
                 delivery_status,performance_cursor_snapshot_id,entry_mcap,
                 outcome_config_json,created_at,updated_at)
                VALUES ('mint','post-migration',1,?,'selected-pair',
                         '{}','{}','unavailable','sent',1,?,?,?,?)""",
                (ENTRY_TIME.isoformat(), 100, json.dumps(CONFIG),
                 ENTRY_TIME.isoformat(), ENTRY_TIME.isoformat()),
            )
            connection.executemany(
                """INSERT INTO snapshots
                (id,mint,ts,found,pair_address,market_cap_usd,price_usd)
                VALUES (?,?,?,1,?,?,?)""",
                [
                    (2, "mint", ENTRY_TIME.isoformat(), "selected-pair", 50000, 5),
                    (
                        3, "mint",
                        (ENTRY_TIME + timedelta(hours=12)).isoformat(),
                        "selected-pair", 75000, 7.5,
                    ),
                    (
                        4, "mint",
                        (ENTRY_TIME + timedelta(hours=23)).isoformat(),
                        "selected-pair", 90000, 9,
                    ),
                    (
                        5, "mint",
                        (ENTRY_TIME + timedelta(hours=24, minutes=1)).isoformat(),
                        "selected-pair", 999999, 99,
                    ),
                    (
                        6, "mint",
                        (ENTRY_TIME + timedelta(hours=10)).isoformat(),
                        "different-pair", 888888, 88,
                    ),
                ],
            )
            callouts._update_observed_peaks(
                connection, ENTRY_TIME + timedelta(hours=24, minutes=2)
            )
            result = connection.execute(
                """SELECT performance_cursor_snapshot_id,peak_mcap,
                          peak_mcap_ts,peak_price,peak_window_elapsed
                FROM automatic_callouts WHERE mint='mint'"""
            ).fetchone()
            self.assertEqual(
                tuple(result),
                (
                    6,
                    90000,
                    (ENTRY_TIME + timedelta(hours=23)).isoformat(),
                    9,
                    1,
                ),
            )
        finally:
            connection.close()

    def test_peak_message_marks_open_and_elapsed_24_hour_windows(self):
        self.assertIn(
            "24-hour window still open",
            _observed_peak_text(
                {"entry_mcap": 25000, "peak_mcap": 30000,
                 "outcome_config_json": json.dumps(CONFIG)}
            ),
        )
        legacy = {
            "entry_mcap": 25000,
            "peak_mcap": 30000,
            "peak_window_elapsed": 1,
            "outcome_config_json": json.dumps({"peak_window_minutes": 240}),
        }
        self.assertIn("first 4 hours", _observed_peak_text(legacy))

    def test_scorecard_highest_performer_excludes_open_24_hour_windows(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        try:
            db.initialize_callout_schema(connection)
            connection.execute(
                """CREATE TABLE snapshots (
                    id INTEGER PRIMARY KEY,mint TEXT,ts TEXT,found INTEGER,
                    pair_address TEXT,mcap REAL,market_cap_usd REAL,price_usd REAL
                )"""
            )
            now = callouts._now()
            for snapshot_id, (mint, peak_mcap, peak_window_elapsed) in enumerate((
                ("completed-mint", 15000, 1),
                ("still-open-mint", 50000, 0),
            ), start=1):
                connection.execute(
                    """INSERT INTO automatic_callouts
                    (mint,stage,snapshot_id,callout_ts,entry_mcap,entry_price,
                     decision_features_json,assessment_json,narrative_status,
                     delivery_status,performance_cursor_snapshot_id,peak_mcap,
                     peak_price,peak_window_elapsed,outcome_config_json,
                     outcome_status,outcome_return_pct,created_at,updated_at)
                    VALUES (?,'post-migration',?,?,10000,1,'{}','{}',
                            'unavailable','sent',1,?,1,?,?, 'win',20,?,?)""",
                    (
                        mint,
                        snapshot_id,
                        now,
                        peak_mcap,
                        peak_window_elapsed,
                        json.dumps(CONFIG),
                        now,
                        now,
                    ),
                )
            with patch("app.callouts._open_database", return_value=connection):
                _, best, _, _ = callouts.callout_digest()
            self.assertEqual(best[2]["mint"], "completed-mint")
        finally:
            connection.close()

    def test_scan_cursor_advance_restarts_after_a_concurrent_wal_commit(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = os.path.join(directory, "hunter.db")
            scanner = sqlite3.connect(database_path, timeout=1)
            writer = sqlite3.connect(database_path, timeout=1)
            try:
                writer.execute("PRAGMA journal_mode=WAL")
                writer.execute(
                    """CREATE TABLE automatic_callout_scan_state (
                        id INTEGER PRIMARY KEY,last_snapshot_id INTEGER,
                        updated_at TEXT
                    )"""
                )
                writer.execute(
                    "INSERT INTO automatic_callout_scan_state VALUES (1,1,'old')"
                )
                writer.execute("CREATE TABLE other_writer (id INTEGER)")
                writer.commit()

                scanner.execute("BEGIN")
                scanner.execute(
                    "SELECT last_snapshot_id FROM automatic_callout_scan_state"
                ).fetchone()
                writer.execute("INSERT INTO other_writer VALUES (1)")
                writer.commit()

                callouts._advance_callout_scan_state(scanner, 2)

                self.assertEqual(
                    scanner.execute(
                        "SELECT last_snapshot_id "
                        "FROM automatic_callout_scan_state WHERE id=1"
                    ).fetchone()[0],
                    2,
                )
            finally:
                scanner.close()
                writer.close()
        self.assertIn(
            "first 4 hours",
            _observed_peak_text(
                {
                    "entry_mcap": 25000,
                    "peak_mcap": 30000,
                    "peak_window_elapsed": 1,
                }
            ),
        )

    def test_outcome_refresh_persists_terminal_result(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        try:
            db.initialize_callout_schema(connection)
            connection.execute(
                """CREATE TABLE snapshots (
                    id INTEGER PRIMARY KEY,mint TEXT,ts TEXT,found INTEGER,
                    pair_address TEXT,price_usd REAL,market_cap_usd REAL
                )"""
            )
            now = callouts._now()
            connection.execute(
                """INSERT INTO automatic_callouts
                (mint,stage,snapshot_id,callout_ts,entry_mcap,entry_price,pair_address,
                 outcome_config_json,outcome_status,decision_features_json,
                 assessment_json,narrative_status,delivery_status,
                 performance_cursor_snapshot_id,created_at,updated_at)
                VALUES ('mint','post-migration',1,?,100,1.0,'selected-pair',?,
                        'pending','{}','{}','unavailable','sent',1,?,?)""",
                (ENTRY_TIME.isoformat(), json.dumps(CONFIG), now, now),
            )
            connection.executemany(
                """INSERT INTO snapshots
                (id,mint,ts,found,pair_address,price_usd,market_cap_usd)
                VALUES (?,'mint',?,1,'selected-pair',1.2,120)""",
                [
                    (
                        minute + 1,
                        (ENTRY_TIME + timedelta(minutes=minute)).isoformat(),
                    )
                    for minute in range(10, 1441, 10)
                ],
            )
            callouts._update_callout_outcomes(
                connection, ENTRY_TIME + timedelta(minutes=1440)
            )
            result = connection.execute(
                """SELECT outcome_status,outcome_return_pct,outcome_resolved_ts
                FROM automatic_callouts WHERE snapshot_id=1"""
            ).fetchone()
            self.assertEqual(result[0], "win")
            self.assertAlmostEqual(result[1], 20.0)
            self.assertEqual(
                result[2], (ENTRY_TIME + timedelta(minutes=1440)).isoformat()
            )
        finally:
            connection.close()

    def test_embed_shows_ca_callout_market_cap_confidence_and_result(self):
        embed = _callout_embed(
            {
                "mint": "ExampleMintAddress",
                "stage": "post-migration",
                "callout_ts": ENTRY_TIME.isoformat(),
                "entry_mcap": 25000,
                "entry_price": 1.0,
                "entry_liquidity_usd": 12000,
                "outcome_config_json": json.dumps(CONFIG),
                "outcome_status": "win",
                "outcome_return_pct": 20.0,
                "outcome_resolved_ts": ENTRY_TIME.isoformat(),
                "decision_features_json": json.dumps(
                    {"snapshot": {}, "metrics": {}, "coverage": {}}
                ),
                "assessment_json": json.dumps(
                    {
                        "metric_coverage": {},
                        "collection_coverage": {},
                        "coverage_caveats": [],
                        "metric_observations": {"groups": {}},
                        "directional_confidence": {
                            "label": "bullish_leaning",
                            "counts": {},
                            "groups": [],
                        },
                        "market_preference": {
                            "status": "high_preference",
                            "threshold": 1.7,
                            "ratio": 1.75,
                            "compulsory": False,
                        },
                    }
                ),
            }
        )
        rendered = "\n".join(
            [embed.description]
            + [field.name + "\n" + field.value for field in embed.fields]
        )
        self.assertIn("ExampleMintAddress", rendered)
        self.assertIn("$25,000.00", rendered)
        self.assertIn("HIGH PREFERENCE", rendered)
        self.assertIn("1.75× market cap", rendered)
        self.assertIn("not an eligibility requirement", rendered)
        self.assertIn("bullish leaning", rendered)
        self.assertIn("Result: WIN", rendered)
        self.assertIn("not represent executable fills", rendered)
        self.assertIn("1.2x callout market cap", "\n".join(
            field.value for field in embed.fields
            if field.name == "Live-test outcome / modeled reward"
        ))

    def test_pending_outcome_text_is_explicit(self):
        self.assertIn(
            "complete 24-hour observation window",
            _callout_outcome_text(
                {
                    "outcome_status": "pending",
                    "outcome_config_json": json.dumps(CONFIG),
                }
            ),
        )

    def test_legacy_price_rule_still_resolves_and_ranking_never_falls_back_to_price(self):
        legacy_callout = {
            **callout(),
            "outcome_config_json": json.dumps({
                "rule_id": callouts.LEGACY_CALLOUT_OUTCOME_RULE_ID,
                "target_multiple": 1.2,
                "window_minutes": 120,
                "max_gap_minutes": 10,
            }),
        }
        outcome = callouts._resolve_callout_outcome(
            legacy_callout,
            [observation(5, 1.2)],
            ENTRY_TIME + timedelta(minutes=10),
        )
        self.assertEqual("win", outcome[0])
        self.assertEqual(
            (None, None),
            callouts._performance({
                "entry_mcap": None,
                "peak_mcap": None,
                "entry_price": 1.0,
                "peak_price": 2.0,
            }),
        )

    def test_digest_reports_win_rate_and_per_callout_mcap(self):
        record = {
            "callout_ts": ENTRY_TIME.isoformat(),
            "mint": "ExampleMintAddress",
            "entry_mcap": 25000,
            "peak_mcap": 50000,
            "entry_price": 1.0,
            "peak_price": 2.0,
            "outcome_status": "win",
            "outcome_return_pct": 31,
            "outcome_config_json": json.dumps(CONFIG),
            "peak_window_elapsed": 1,
            "assessment_json": json.dumps(
                {"directional_confidence": {"label": "bullish_leaning"}}
            ),
        }
        stats = {
            "wins": 1,
            "losses": 1,
            "timeouts": 1,
            "insufficient_coverage": 1,
            "pending": 1,
            "resolved": 3,
            "win_rate_pct": 100 / 3,
            "average_peak_return_pct": 20,
        }
        with patch(
            "scripts.run_discord_bot.callout_digest",
            return_value=([record], None, stats, [record]),
        ):
            text = _callout_digest_text()
        self.assertIn("33.3%", text)
        self.assertIn("ExampleMintAddress", text)
        self.assertIn("$25,000.00", text)
        self.assertIn("Qualitative confidence: bullish leaning", text)
        self.assertIn("Result: WIN", text)
        self.assertIn("Average observed 24-hour peak return", text)
        csv_report = _callout_report_csv([record])
        self.assertIn("ExampleMintAddress", csv_report)
        self.assertIn(
            "maximum_observed_market_cap_within_peak_window_usd",
            csv_report,
        )
        self.assertIn("50000", csv_report)
        self.assertIn(
            "maximum_observed_token_price_within_peak_window_usd",
            csv_report,
        )

    def test_digest_win_rate_excludes_incomplete_outcomes(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        try:
            db.initialize_callout_schema(connection)
            connection.execute(
                """CREATE TABLE snapshots (
                    id INTEGER PRIMARY KEY,mint TEXT,ts TEXT,found INTEGER,
                    pair_address TEXT,mcap REAL,market_cap_usd REAL,price_usd REAL
                )"""
            )
            now = callouts._now()
            for index, status in enumerate(
                ("win", "loss", "timeout", "pending", "insufficient_coverage"),
                start=1,
            ):
                connection.execute(
                    """INSERT INTO automatic_callouts
                    (mint,stage,snapshot_id,callout_ts,entry_mcap,entry_price,
                     outcome_config_json,outcome_status,outcome_return_pct,
                     decision_features_json,assessment_json,narrative_status,delivery_status,
                     performance_cursor_snapshot_id,created_at,updated_at)
                    VALUES (?, 'post-migration', ?, ?, 100, 1, ?, ?, ?, '{}',
                            '{}', 'unavailable', 'sent', ?, ?, ?)""",
                    (
                        f"mint-{index}", index, now, json.dumps(CONFIG),
                        status,
                        {"win": 30, "loss": -10, "timeout": 12}.get(status),
                        index, now, now,
                    ),
                )
            with patch("app.callouts._open_database", return_value=connection):
                _, _, stats, records = callouts.callout_digest()
            self.assertEqual(stats["resolved"], 3)
            self.assertEqual(stats["wins"], 1)
            self.assertEqual(stats["insufficient_coverage"], 1)
            self.assertEqual(stats["pending"], 1)
            self.assertAlmostEqual(stats["win_rate_pct"], 100 / 3)
            self.assertAlmostEqual(
                stats["average_peak_return_pct"], 32 / 3
            )
            self.assertEqual(len(records), 5)
        finally:
            connection.close()


if __name__ == "__main__":
    unittest.main()
