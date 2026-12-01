import asyncio
import json
import os
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock, patch

import discord

from app import callouts, db
from app.social_research import SocialAnalysisError
from app.groq_key_manager import key_id
from scripts.run_discord_bot import (
    _callout_digest_text,
    _callout_embed,
    _callout_outcome_text,
    _callout_report_csv,
    HunterBot,
)


UTC = timezone.utc
ENTRY_TIME = datetime(2026, 10, 14, 12, 0, tzinfo=UTC)
CONFIG = {
    "rule_id": callouts.CALLOUT_OUTCOME_RULE_ID,
    "target_multiple": 1.2,
    "window_minutes": 1440,
    "max_gap_minutes": 10,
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
    def test_explicit_migration_eligibility_failure_discards_pending_work(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        connection.executescript("""
            CREATE TABLE callout_eligibility_decisions (
                snapshot_id INTEGER PRIMARY KEY,mint TEXT,stage TEXT,
                decision_status TEXT,checks_json TEXT,evaluated_at TEXT
            );
            CREATE TABLE migration_enrichment_jobs (
                event_id TEXT PRIMARY KEY,mint TEXT,event_received_at TEXT,
                search_fee_total REAL,search_data_received_at TEXT,
                search_status TEXT,search_next_attempt_at TEXT,
                search_last_error TEXT,fee_status TEXT,fee_next_attempt_at TEXT,
                dex_status TEXT,dex_next_attempt_at TEXT,holder_status TEXT,
                holder_next_attempt_at TEXT,updated_at TEXT,
                callout_delivered_at TEXT,eligibility_evaluated_at TEXT,
                eligibility_evaluation_count INTEGER
            );
            CREATE TABLE pumpportal_migration_event_inbox (
                event_id TEXT PRIMARY KEY,mint TEXT,signature TEXT,
                processing_status TEXT,processed_at TEXT,processing_error TEXT,
                next_discovery_at TEXT,last_discovery_error TEXT,received_at TEXT
            );
            INSERT INTO migration_enrichment_jobs (
                event_id,mint,event_received_at,search_fee_total,
                search_data_received_at,search_status,fee_status,dex_status,
                holder_status,eligibility_evaluation_count
            ) VALUES (
                'event-1','E2MJUFBMaTH7j21P2HncB96erJ4dM3FPL2W6i8Dpump',
                '2026-11-09T12:00:00+00:00',
                4.258541,'2026-11-09T12:00:01+00:00','pending',
                'pending','pending','pending',0
            );
            INSERT INTO pumpportal_migration_event_inbox (
                event_id,mint,signature,processing_status,received_at
            ) VALUES (
                'event-1','E2MJUFBMaTH7j21P2HncB96erJ4dM3FPL2W6i8Dpump',
                'signature-1','associated',
                '2026-11-09T12:00:00+00:00'
            );
        """)

        callouts._persist_eligibility_decision(
            connection,
            {
                "id": 1,
                "mint": "E2MJUFBMaTH7j21P2HncB96erJ4dM3FPL2W6i8Dpump",
                "lifecycle_migration_signature": "signature-1",
            },
            "post-migration",
            {
                "exact_mint_pairing": {"status": "PASS"},
                "hard_market_cap_minimum": {
                    "status": "FAIL",
                    "reason": "market_cap_below_minimum",
                },
            },
        )

        self.assertEqual(
            connection.execute(
                "SELECT processing_status FROM pumpportal_migration_event_inbox"
            ).fetchone()[0],
            "rejected_eligibility",
        )
        self.assertEqual(
            tuple(connection.execute(
                """SELECT search_status,fee_status,dex_status,holder_status
                FROM migration_enrichment_jobs"""
            ).fetchone()),
            (
                "rejected", "skipped_eligibility",
                "skipped_eligibility", "skipped_eligibility",
            ),
        )
        self.assertEqual(
            connection.execute(
                "SELECT decision_status FROM callout_eligibility_decisions"
            ).fetchone()[0],
            "INELIGIBLE",
        )
        fee_gate = callouts._migration_search_fee_gate(
            connection,
            {
                "mint": "E2MJUFBMaTH7j21P2HncB96erJ4dM3FPL2W6i8Dpump",
                "ts": "2026-11-09T12:00:02+00:00",
                "lifecycle_migration_signature": "signature-1",
            },
        )
        self.assertEqual(fee_gate["status"], "PASS")
        self.assertEqual(
            fee_gate["reason"], "total_fees_paid_at_or_above_minimum"
        )
        self.assertEqual(fee_gate["observed_value_sol"], 4.258541)
        self.assertEqual(fee_gate["required_minimum_sol"], 1.3)
        connection.close()

    def test_persisted_thesis_error_keeps_safe_failover_history(self):
        diagnostics = {
            "http_status": 200,
            "api_key_slot": "GROQ_API_KEY_2",
            "key_failovers": 1,
            "key_slots_attempted": ["GROQ_API_KEY", "GROQ_API_KEY_2"],
            "key_failover_events": [{
                "from_key_slot": "GROQ_API_KEY",
                "to_key_slot": "GROQ_API_KEY_2",
                "http_status": 429,
                "provider_code": "rate_limit_exceeded",
                "response_headers": {
                    "retry-after": "12",
                    "x-ratelimit-remaining-tokens": "0",
                    "authorization": "must-not-persist",
                },
            }],
        }

        result = json.loads(callouts._callout_thesis_error_json(
            RuntimeError("Truncated response."),
            diagnostics,
        ))

        stored = result["diagnostics"]
        self.assertEqual(stored["api_key_slot"], "GROQ_API_KEY_2")
        self.assertEqual(
            stored["key_slots_attempted"],
            ["GROQ_API_KEY", "GROQ_API_KEY_2"],
        )
        event = stored["key_failover_events"][0]
        self.assertEqual(event["provider_code"], "rate_limit_exceeded")
        self.assertEqual(event["response_headers"]["retry-after"], "12")
        self.assertNotIn("authorization", event["response_headers"])
        self.assertNotIn("must-not-persist", json.dumps(result))

    def test_thesis_retry_uses_provider_cooldown_and_stops_permanent_errors(self):
        self.assertEqual(
            callouts._retry_delay_from_diagnostics(
                {
                    "http_status": 429,
                    "response_headers": {
                        "x-ratelimit-reset-tokens": "18m 30s"
                    },
                },
                1,
            ),
            1110,
        )
        self.assertEqual(
            callouts._retry_delay_from_diagnostics(
                {
                    "http_status": 400,
                    "provider_code": "json_validate_failed",
                },
                1,
            ),
            callouts.CALLOUT_THESIS_RETRY_SECONDS,
        )
        self.assertIsNone(
            callouts._retry_delay_from_diagnostics(
                {"error_type": "request_budget_exceeded"},
                1,
            )
        )

    def test_rechecking_same_snapshot_does_not_postpone_timing_hold(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        self.addCleanup(connection.close)
        connection.execute(
            """CREATE TABLE callout_timing_holds (
                mint TEXT PRIMARY KEY,
                first_deferred_at TEXT NOT NULL,
                last_deferred_at TEXT NOT NULL,
                next_observation_at TEXT NOT NULL,
                reason TEXT NOT NULL
            )"""
        )
        observed_at = ENTRY_TIME
        first_deferred_at = ENTRY_TIME + timedelta(seconds=5)
        callouts._persist_callout_timing_hold(
            connection,
            "mint",
            observed_at,
            first_deferred_at,
            60,
            "insufficient_price_history",
        )
        repeated_scan_at = first_deferred_at + timedelta(seconds=15)
        callouts._persist_callout_timing_hold(
            connection,
            "mint",
            observed_at,
            repeated_scan_at,
            60,
            "insufficient_price_history",
        )
        row = connection.execute(
            "SELECT * FROM callout_timing_holds WHERE mint='mint'"
        ).fetchone()
        self.assertEqual(
            row["next_observation_at"],
            (observed_at + timedelta(seconds=60)).isoformat(),
        )
        self.assertEqual(
            row["first_deferred_at"], first_deferred_at.isoformat()
        )
        self.assertEqual(
            row["last_deferred_at"], repeated_scan_at.isoformat()
        )

    def test_new_market_observation_advances_timing_hold_deadline(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        self.addCleanup(connection.close)
        connection.execute(
            """CREATE TABLE callout_timing_holds (
                mint TEXT PRIMARY KEY,
                first_deferred_at TEXT NOT NULL,
                last_deferred_at TEXT NOT NULL,
                next_observation_at TEXT NOT NULL,
                reason TEXT NOT NULL
            )"""
        )
        first_observation = ENTRY_TIME
        now = ENTRY_TIME + timedelta(seconds=90)
        callouts._persist_callout_timing_hold(
            connection,
            "mint",
            first_observation,
            now,
            60,
            "insufficient_price_history",
        )
        next_observation = ENTRY_TIME + timedelta(seconds=90)
        callouts._persist_callout_timing_hold(
            connection,
            "mint",
            next_observation,
            now,
            60,
            "insufficient_price_history",
        )
        row = connection.execute(
            "SELECT next_observation_at FROM callout_timing_holds "
            "WHERE mint='mint'"
        ).fetchone()
        self.assertEqual(
            row["next_observation_at"],
            (next_observation + timedelta(seconds=60)).isoformat(),
        )

    def test_dispatch_outcome_is_persisted_with_eligibility_diagnostics(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        self.addCleanup(connection.close)
        connection.execute(
            """CREATE TABLE callout_eligibility_decisions (
                snapshot_id INTEGER PRIMARY KEY,
                checks_json TEXT NOT NULL,
                evaluated_at TEXT
            )"""
        )
        connection.execute(
            """INSERT INTO callout_eligibility_decisions
            (snapshot_id,checks_json,evaluated_at)
            VALUES (1,?,?)""",
            (json.dumps({"profile": {"status": "ELIGIBLE"}}), "before"),
        )
        connection.commit()
        callouts._persist_callout_dispatch_outcome(
            connection,
            1,
            "deferred",
            "insufficient_price_history",
            details={"next_observation_at": "2026-10-14T12:01:00+00:00"},
        )
        checks_json, evaluated_at = connection.execute(
            """SELECT checks_json,evaluated_at
            FROM callout_eligibility_decisions WHERE snapshot_id=1"""
        ).fetchone()
        checks = json.loads(checks_json)
        self.assertEqual(checks["profile"]["status"], "ELIGIBLE")
        self.assertEqual(
            checks["callout_dispatch"]["outcome"], "deferred"
        )
        self.assertEqual(
            checks["callout_dispatch"]["reason"],
            "insufficient_price_history",
        )
        self.assertEqual(
            checks["callout_dispatch"]["details"]["next_observation_at"],
            "2026-10-14T12:01:00+00:00",
        )
        self.assertNotEqual(evaluated_at, "before")

    def test_timing_gate_defers_sharp_decline_with_weak_rebound(self):
        result = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
            },
            {
                "price_return_m5_pct": 2.0,
                "price_return_h1_pct": -30.0,
                "price_return_h6_pct": -45.0,
                "max_drawdown_h1_pct": 35.0,
                "max_drawdown_h6_pct": 50.0,
                "liquidity_change_h1_pct": -20.0,
            },
            now=ENTRY_TIME,
        )
        self.assertEqual(result["status"], "defer")
        self.assertEqual(result["reason"], "price_momentum_downtrend")

    def test_timing_gate_defers_sharp_five_minute_drop_despite_positive_hourly_change(self):
        result = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
                "market_source": "solana_tracker",
                "market_data_status": "complete",
                "pairing_status": "verified_exact_mint",
                "pair_address": "exact-pair",
            },
            {
                "price_change_m5_pct": -8.88,
                "price_change_h1_pct": 79.92,
                "price_change_h6_pct": 79.92,
            },
            now=ENTRY_TIME,
        )

        self.assertEqual(result["status"], "defer")
        self.assertEqual(result["reason"], "sharp_short_window_decline")

    def test_timing_gate_allows_genuine_recovery_after_drawdown(self):
        result = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
            },
            {
                "price_return_m5_pct": 8.0,
                "price_return_h1_pct": 2.0,
                "price_return_h6_pct": -45.0,
                "max_drawdown_h1_pct": 5.0,
                "max_drawdown_h6_pct": 50.0,
                "liquidity_change_h1_pct": 4.0,
            },
            now=ENTRY_TIME,
        )
        self.assertEqual(result["status"], "pass")

    def test_timing_gate_reports_stale_data_and_allows_missing_history(self):
        snapshot = {
            "ts": "2026-10-14T12:00:00+00:00",
            "market_source_ts": "2026-10-14T11:55:00+00:00",
            "price_usd": 1.0,
            "liquidity_usd": 1000,
        }
        stale = callouts._pre_dispatch_timing_assessment(snapshot, {})
        self.assertEqual((stale["status"], stale["reason"]), ("unknown", "market_data_stale"))
        snapshot["market_source_ts"] = snapshot["ts"]
        missing_history = callouts._pre_dispatch_timing_assessment(
            snapshot, {}
        )
        self.assertEqual(
            (missing_history["status"], missing_history["reason"]),
            ("unknown", "momentum_unknown"),
        )
        self.assertEqual(missing_history["momentum_status"], "unknown")
        self.assertEqual(missing_history["history_sources"], {
            "m5": "unavailable",
            "h1": "unavailable",
            "h6": "unavailable",
        })

    def test_timing_gate_does_not_treat_missing_liquidity_as_positive(self):
        result = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
            },
            {"price_return_m5_pct": 1.0},
        )
        self.assertEqual((result["status"], result["reason"]), ("unknown", "liquidity_missing"))

    def test_insufficient_history_is_labeled_unknown_and_does_not_block(self):
        result = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
            },
            {},
        )
        self.assertEqual(
            (result["status"], result["reason"]),
            ("unknown", "momentum_unknown"),
        )
        self.assertEqual(result["momentum_status"], "unknown")
        self.assertIsNone(result["short_window"]["change_pct"])
        self.assertEqual(result["short_window"]["source"], "unavailable")

    def test_available_short_window_with_missing_long_history_is_not_blocked(self):
        result = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
            },
            {"price_return_m5_pct": 2.0},
        )

        self.assertEqual(
            (result["status"], result["reason"]),
            ("unknown", "momentum_unknown"),
        )
        self.assertEqual(result["momentum_status"], "unknown")

    def test_provider_hourly_change_satisfies_long_window_history(self):
        result = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
            },
            {
                "price_return_m5_pct": 1.0,
                "price_change_h1_pct": 4.0,
            },
            now=ENTRY_TIME,
        )
        self.assertEqual(
            (result["status"], result["reason"]),
            ("pass", "no_sharp_decline_weak_rebound"),
        )
        self.assertEqual(result["history_sources"], {
            "m5": "observed_history",
            "h1": "provider",
            "h6": "unavailable",
        })

    def test_dexscreener_pair_m5_change_fallback_satisfies_short_window_gate(self):
        result = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
                "market_source": "solana_tracker",
                "market_data_status": "complete",
                "pairing_status": "verified_exact_mint",
                "pair_address": "exact-pair",
            },
            {
                "price_change_m5_pct": 1.0,
                "price_change_h1_pct": 4.0,
            },
            now=ENTRY_TIME,
        )
        self.assertEqual(
            (result["status"], result["reason"]),
            ("pass", "no_sharp_decline_weak_rebound"),
        )
        self.assertEqual(
            result["history_sources"]["m5"],
            "provider",
        )

    def test_same_pair_recent_observation_satisfies_short_window_gate(self):
        result = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
                "market_source": "solana_tracker",
                "market_data_status": "complete",
                "pairing_status": "verified_exact_mint",
                "pair_address": "exact-pair",
            },
            {"price_change_h1_pct": 4.0},
            now=ENTRY_TIME,
            same_pair_recent={
                "change_pct": 2.0,
                "elapsed_seconds": 240,
                "source": "same_pair_observations",
            },
        )

        self.assertEqual(
            (result["status"], result["reason"]),
            ("pass", "no_sharp_decline_weak_rebound"),
        )
        self.assertEqual(
            result["history_sources"]["m5"],
            "same_pair_observations",
        )
        self.assertEqual(result["short_window"], {
            "change_pct": 2.0,
            "source": "same_pair_observations",
            "observed_window_seconds": 240,
        })

        outside_window = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
            },
            {"price_change_h1_pct": 4.0},
            now=ENTRY_TIME,
            same_pair_recent={
                "change_pct": 2.0,
                "elapsed_seconds": 301,
                "source": "same_pair_observations",
            },
        )
        self.assertEqual(
            (outside_window["status"], outside_window["reason"]),
            ("unknown", "momentum_unknown"),
        )
        self.assertEqual(outside_window["momentum_status"], "unknown")

        wrong_source = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
                "market_source": "rugcheck",
                "market_data_status": "complete",
                "pairing_status": "verified_exact_mint",
                "pair_address": "exact-pair",
            },
            {"price_change_h1_pct": 4.0},
            now=ENTRY_TIME,
            same_pair_recent={
                "change_pct": 2.0,
                "elapsed_seconds": 240,
                "source": "same_pair_observations",
            },
        )
        self.assertEqual(
            (wrong_source["status"], wrong_source["reason"]),
            ("unknown", "momentum_unknown"),
        )
        self.assertEqual(wrong_source["momentum_status"], "unknown")

    def test_recent_same_pair_price_change_requires_fresh_exact_pair_sample(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        self.addCleanup(connection.close)
        connection.execute(
            """CREATE TABLE snapshots (
                id INTEGER PRIMARY KEY,
                mint TEXT,
                ts TEXT,
                market_source_ts TEXT,
                found INTEGER,
                pair_address TEXT,
                market_source TEXT,
                market_data_status TEXT,
                pairing_status TEXT,
                price_usd REAL
            )"""
        )
        snapshot_time = ENTRY_TIME
        connection.execute(
            """INSERT INTO snapshots
            (id,mint,ts,market_source_ts,found,pair_address,market_source,
             market_data_status,pairing_status,price_usd)
            VALUES (1,'mint',?, ?,1,'exact-pair','dexscreener','complete',
                    'verified_exact_mint',0.9)""",
            (
                (snapshot_time - timedelta(minutes=4)).isoformat(),
                (snapshot_time - timedelta(minutes=4)).isoformat(),
            ),
        )
        snapshot = {
            "id": 2,
            "mint": "mint",
            "ts": snapshot_time.isoformat(),
            "market_source_ts": snapshot_time.isoformat(),
            "price_usd": 1.0,
            "market_source": "dexscreener",
            "market_data_status": "complete",
            "pairing_status": "verified_exact_mint",
            "pair_address": "exact-pair",
        }

        result = callouts._recent_same_pair_price_change(connection, snapshot)

        self.assertAlmostEqual(result["change_pct"], 100 / 9)
        self.assertEqual(result["elapsed_seconds"], 240)
        self.assertEqual(result["source"], "same_pair_observations")

        snapshot["pair_address"] = "another-pair"
        self.assertIsNone(
            callouts._recent_same_pair_price_change(connection, snapshot)
        )
        snapshot["pair_address"] = "exact-pair"
        connection.execute(
            "UPDATE snapshots SET market_source_ts=? WHERE id=1",
            ((snapshot_time - timedelta(minutes=6)).isoformat(),),
        )
        self.assertIsNone(
            callouts._recent_same_pair_price_change(connection, snapshot)
        )

    def test_missing_short_window_remains_unknown_without_pair_history(self):
        result = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
                "market_source": "solana_tracker",
                "market_data_status": "complete",
                "pairing_status": "verified_exact_mint",
                "pair_address": "exact-pair",
            },
            {
                "price_change_h1_pct": 4.0,
            },
            now=ENTRY_TIME,
        )
        self.assertEqual(
            (result["status"], result["reason"]),
            ("unknown", "momentum_unknown"),
        )
        self.assertEqual(result["momentum_status"], "unknown")
        self.assertEqual(result["history_sources"]["m5"], "unavailable")

    def test_dexscreener_m5_fallback_preserves_weak_rebound_protection(self):
        result = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
                "market_source": "solana_tracker",
                "market_data_status": "complete",
                "pairing_status": "verified_exact_mint",
                "pair_address": "exact-pair",
            },
            {
                "price_change_m5_pct": 3.0,
                "price_change_h1_pct": -30.0,
                "price_change_h6_pct": -45.0,
                "liquidity_change_h1_pct": -20.0,
            },
            now=ENTRY_TIME,
        )
        self.assertEqual(
            (result["status"], result["reason"]),
            ("defer", "price_momentum_downtrend"),
        )
        self.assertEqual(
            result["history_sources"]["m5"],
            "provider",
        )

    def test_derived_hourly_history_takes_precedence_over_provider_change(self):
        result = callouts._pre_dispatch_timing_assessment(
            {
                "ts": "2026-10-14T12:00:00+00:00",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "price_usd": 1.0,
                "liquidity_usd": 1000,
            },
            {
                "price_return_m5_pct": 1.0,
                "price_return_h1_pct": 3.0,
                "price_change_h1_pct": -30.0,
            },
            now=ENTRY_TIME,
        )
        self.assertEqual(result["status"], "defer")
        self.assertEqual(
            result["reason"], "conflicting_price_momentum_sources"
        )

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
                    "thesis_message_updated",
                }.issubset(columns)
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
            bot.callout_scan_task = None
            bot.thesis_task = None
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
                self.assertEqual(create_task.call_count, 3)
            bot.callout_task = None
            bot.callout_scan_task = None
            bot.thesis_task = None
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
            result[2], (ENTRY_TIME + timedelta(minutes=10)).isoformat()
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

    def test_hourly_outcome_observations_are_covered_under_current_sampling_policy(self):
        config = callouts._load_callout_outcome_config()
        record = callout()
        record["outcome_config_json"] = json.dumps(config)
        hourly = [
            observation(minutes, 1.2 if minutes == 600 else 1.1,
                        snapshot_id=minutes + 1)
            for minutes in range(60, 1441, 60)
        ]
        status, reward, resolved_at = callouts._resolve_callout_outcome(
            record, hourly, ENTRY_TIME + timedelta(minutes=1440)
        )
        self.assertEqual(status, "win")
        self.assertAlmostEqual(reward, 20.0)
        self.assertEqual(resolved_at, (ENTRY_TIME + timedelta(minutes=600)).isoformat())
        self.assertEqual(config["max_gap_minutes"], 75)

    def test_insufficient_hourly_coverage_stays_pending_until_window_closes(self):
        record = callout()
        observations = [observation(60, 1.1), observation(150, 1.1)]
        self.assertEqual(
            callouts._resolve_callout_outcome(
                record, observations, ENTRY_TIME + timedelta(minutes=150)
            ),
            ("pending", None, None),
        )
        self.assertEqual(
            callouts._resolve_callout_outcome(
                record, observations, ENTRY_TIME + timedelta(minutes=1440)
            )[0],
            "insufficient_coverage",
        )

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
            connection.commit()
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
                result[2], (ENTRY_TIME + timedelta(minutes=10)).isoformat()
            )
        finally:
            connection.close()

    def test_embed_shows_social_thesis_and_market_cap_without_reward_fields(self):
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
                    {
                        "snapshot": {},
                        "metrics": {
                            "price_change_m5_pct": -4.2,
                            "price_change_h1_pct": -18.5,
                            "price_change_h24_pct": 12.0,
                        },
                        "token_profile": {
                            "name": "Example Token",
                            "symbol": "EXAMPLE",
                            "image_url": "https://cdn.example/token.png",
                        },
                        "coverage": {},
                    }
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
                        "groq_post_callout_thesis": {
                            "status": "generated",
                            "analysis": {
                                "core_thesis": "A cautious evidence-backed thesis.",
                                "interpretation": "One post makes an event claim.",
                                "evidence_quality": "Single-source claim; unverified.",
                                "bull_case": [],
                                "bear_case": [],
                                "catalysts": [{
                                    "text": "A claimed event next week.",
                                    "status": "unverified",
                                    "evidence_ids": ["x-post:123"],
                                }],
                                "confidence": {
                                    "level": "moderate",
                                    "basis": "Sparse social evidence.",
                                },
                            },
                            "evidence": {
                                "x-post:123": {
                                    "type": "social_post",
                                    "permalink": "https://x.com/example/status/123",
                                },
                            },
                        },
                    }
                ),
            }
        )
        rendered = "\n".join(
            [embed.description]
            + [field.name + "\n" + field.value for field in embed.fields]
        )
        self.assertEqual(embed.title, "Example Token ($EXAMPLE)")
        self.assertEqual(embed.image.url, "https://cdn.example/token.png")
        self.assertIn("ExampleMintAddress", rendered)
        self.assertIn("$25,000.00", rendered)
        self.assertIn("Price change (5m / 1h / 24h)", rendered)
        self.assertIn("5m: -4.2% (provider)", rendered)
        self.assertIn("1h: -18.5% (provider)", rendered)
        self.assertIn("24h: 12% (provider)", rendered)
        self.assertEqual(
            [field.name for field in embed.fields],
            [
                "Confidence", "Thesis", "Market cap",
                "Price change (5m / 1h / 24h)",
            ],
        )
        self.assertEqual(embed.fields[2].value, "$25,000.00")
        self.assertNotIn("reward", rendered.casefold())
        self.assertNotIn("peak mcap", rendered.casefold())
        self.assertNotIn("Security / rug-risk observations", rendered)
        self.assertNotIn("Tracked KOL wallet activity", rendered)

    def test_missing_price_momentum_is_displayed_as_unavailable_not_a_gate(self):
        embed = _callout_embed({
            "mint": "ExampleMintAddress",
            "decision_features_json": json.dumps({"metrics": {}}),
            "assessment_json": "{}",
        })
        momentum = next(
            field for field in embed.fields
            if field.name == "Price change (5m / 1h / 24h)"
        )
        self.assertEqual(
            momentum.value,
            "5m: Unavailable\n1h: Unavailable\n24h: Unavailable",
        )

    def test_discord_update_queries_skip_callouts_without_message_ids(self):
        outcome_connection = sqlite3.connect(":memory:")
        outcome_connection.row_factory = sqlite3.Row
        outcome_connection.execute(
            """CREATE TABLE automatic_callouts (
                id INTEGER PRIMARY KEY,
                delivery_status TEXT,
                discord_message_id TEXT,
                outcome_status TEXT,
                outcome_message_updated INTEGER
            )"""
        )
        outcome_connection.executemany(
            """INSERT INTO automatic_callouts
            VALUES (?,?,?,?,?)""",
            [
                (1, "sent", None, "win", 0),
                (2, "sent", "", "loss", 0),
                (3, "sent", "12345", "win", 0),
            ],
        )
        with patch.object(
            callouts, "_open_database", return_value=outcome_connection
        ):
            outcome_updates = callouts.get_pending_callout_outcome_updates()
        self.assertEqual([row["id"] for row in outcome_updates], [3])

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

    def test_legacy_price_rule_still_resolves(self):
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

    def test_digest_reports_win_rate_and_entry_mcap(self):
        record = {
            "callout_ts": ENTRY_TIME.isoformat(),
            "mint": "ExampleMintAddress",
            "entry_mcap": 25000,
            "entry_price": 1.0,
            "peak_price": 2.0,
            "outcome_status": "win",
            "outcome_return_pct": 31,
            "outcome_config_json": json.dumps(CONFIG),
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
        }
        with patch(
            "scripts.run_discord_bot.callout_digest",
            return_value=([record], None, stats, [record]),
        ):
            text = _callout_digest_text()
        self.assertIn("33.3%", text)
        self.assertIn("ExampleMintAddress", text)
        self.assertIn("$25,000.00", text)
        self.assertNotIn("Qualitative confidence:", text)
        self.assertIn("Result: WIN", text)
        self.assertIn("Average observed 24-hour outcome return", text)
        csv_report = _callout_report_csv([record])
        self.assertIn("ExampleMintAddress", csv_report)
        self.assertIn("24h_outcome_return_pct", csv_report)
        self.assertNotIn("peak_window", csv_report)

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
            self.assertEqual(len(records), 5)
        finally:
            connection.close()


class CalloutThesisJobTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.database_path = os.path.join(self.directory.name, "hunter.db")
        connection = sqlite3.connect(self.database_path)
        try:
            connection.row_factory = sqlite3.Row
            db.initialize_callout_schema(connection)
            now = callouts._now()
            x_social_evidence = {
                "status": "available",
                "source_url": "https://x.com/example",
                "posts": [{
                    "post_id": "1234567890123456789",
                    "text": "A public post.",
                    "permalink": "https://x.com/example/status/1234567890123456789",
                }],
            }
            connection.execute(
                """INSERT INTO automatic_callouts
                (id,mint,stage,snapshot_id,callout_ts,entry_mcap,
                 decision_features_json,
                 assessment_json,narrative_status,delivery_status,
                 discord_channel_id,performance_cursor_snapshot_id,
                 created_at,updated_at)
                VALUES (7,'exact-mint','post-migration',42,?,25000,'{}',?,
                        'pending','sending','123',42,?,?)""",
                (now, json.dumps({"x_social_evidence": x_social_evidence}), now, now),
            )
            connection.execute(
                """INSERT INTO callout_eligibility_decisions
                (snapshot_id,mint,stage,decision_status,checks_json,evaluated_at)
                VALUES (42,'exact-mint','post-migration','ELIGIBLE','{}',?)""",
                (now,),
            )
            connection.execute(
                """INSERT INTO test_only_callouts
                (id,mint,stage,snapshot_id,callout_ts,entry_mcap,
                 decision_features_json,assessment_json,narrative_status,
                 delivery_status,access_mention_status,created_at,updated_at)
                VALUES (7,'exact-mint','post-migration',42,?,25000,'{}',?,
                        'pending','sending','pending',?,?)""",
                (now, json.dumps({"x_social_evidence": x_social_evidence}), now, now),
            )
            connection.execute(
                """INSERT INTO test_only_callout_eligibility_decisions
                (snapshot_id,mint,stage,decision_status,checks_json,evaluated_at)
                VALUES (42,'exact-mint','post-migration','ELIGIBLE','{}',?)""",
                (now,),
            )
            connection.commit()
        finally:
            connection.close()

    def tearDown(self):
        self.directory.cleanup()

    def _open_database(self):
        connection = sqlite3.connect(self.database_path)
        connection.row_factory = sqlite3.Row
        return connection

    def _mark_sent(self):
        with patch.object(
            callouts, "_open_database", side_effect=self._open_database
        ):
            self.assertTrue(callouts.mark_callout_sent(7, 456))
            self.assertFalse(callouts.mark_callout_sent(7, 456))

    def _mark_test_only_sent(self):
        with patch.object(
            callouts, "_open_database", side_effect=self._open_database
        ):
            self.assertTrue(callouts.mark_test_only_callout_sent(7, 457))
            self.assertFalse(callouts.mark_test_only_callout_sent(7, 457))

    def test_test_only_access_mention_is_durable_after_delivery(self):
        self._mark_test_only_sent()
        with patch.object(
            callouts, "_open_database", side_effect=self._open_database
        ):
            pending = callouts.get_pending_test_only_callout_access_mentions()
            self.assertEqual([row["id"] for row in pending], [7])
            self.assertTrue(
                callouts.mark_test_only_callout_access_mention_sending(7)
            )
            self.assertFalse(
                callouts.mark_test_only_callout_access_mention_sending(7)
            )
            callouts.mark_test_only_callout_access_mention_result(
                7, sent=True
            )
            self.assertEqual(
                callouts.get_pending_test_only_callout_access_mentions(), []
            )
            connection = self._open_database()
            try:
                status, error = connection.execute(
                    """SELECT access_mention_status,access_mention_error
                    FROM test_only_callouts WHERE id=7"""
                ).fetchone()
            finally:
                connection.close()
            self.assertEqual((status, error), ("sent", None))

    def test_test_only_delivery_pings_access_role_in_test_channel(self):
        async def dispatch():
            bot = HunterBot(
                command_prefix="!",
                intents=discord.Intents.none(),
            )
            role = Mock()
            role.id = 123
            role.name = "Access"
            role.mention = "<@&123>"
            channel = Mock()
            channel.guild.roles = [role]
            channel.send = AsyncMock(
                side_effect=[Mock(id=456), Mock(id=457)]
            )
            bot.test_only_callout_channel = channel
            embed = discord.Embed(title="Test callout")
            callout_record = {"id": 7, "mint": "test-mint"}

            with (
                patch(
                    "scripts.run_discord_bot.get_queued_test_only_callouts",
                    return_value=[callout_record],
                ),
                patch(
                    "scripts.run_discord_bot."
                    "get_pending_test_only_callout_access_mentions",
                    return_value=[],
                ),
                patch(
                    "scripts.run_discord_bot._callout_embed",
                    return_value=embed,
                ),
                patch(
                    "scripts.run_discord_bot."
                    "mark_test_only_callout_sending",
                    return_value=True,
                ),
                patch(
                    "scripts.run_discord_bot."
                    "mark_test_only_callout_sent",
                    return_value=True,
                ),
                patch(
                    "scripts.run_discord_bot."
                    "mark_test_only_callout_access_mention_sending",
                    return_value=True,
                ),
                patch(
                    "scripts.run_discord_bot."
                    "mark_test_only_callout_access_mention_result"
                ) as mark_mention_result,
            ):
                await bot._dispatch_test_only_callouts()

            self.assertEqual(channel.send.await_count, 2)
            self.assertEqual(
                channel.send.await_args_list[0].kwargs["embed"], embed
            )
            mention_call = channel.send.await_args_list[1]
            self.assertEqual(mention_call.args, (role.mention,))
            allowed_mentions = mention_call.kwargs["allowed_mentions"]
            self.assertEqual(allowed_mentions.roles, [role])
            self.assertFalse(allowed_mentions.users)
            self.assertFalse(allowed_mentions.everyone)
            mark_mention_result.assert_called_once_with(7, sent=True)
            await bot.close()

        asyncio.run(dispatch())

    def test_reconciliation_enqueues_only_sent_callouts_missing_jobs(self):
        connection = self._open_database()
        try:
            now = callouts._now()
            connection.execute(
                "UPDATE automatic_callouts SET delivery_status='sent' WHERE id=7"
            )
            connection.execute(
                """INSERT INTO automatic_callouts
                (id,mint,stage,snapshot_id,callout_ts,decision_features_json,
                 assessment_json,narrative_status,delivery_status,
                 performance_cursor_snapshot_id,created_at,updated_at)
                VALUES (8,'sending-mint','post-migration',43,?,'{}','{}',
                        'pending','sending',43,?,?),
                       (9,'generated-mint','post-migration',44,?,'{}','{}',
                        'generated','sent',44,?,?),
                       (12,'premigration-mint','almost-bonded',47,?,'{}','{}',
                        'pending','sent',47,?,?)""",
                (now, now, now, now, now, now, now, now, now),
            )
            connection.commit()
        finally:
            connection.close()

        with patch.object(
            callouts, "_open_database", side_effect=self._open_database
        ):
            self.assertEqual(callouts.reconcile_callout_thesis_jobs(), 1)
            self.assertEqual(callouts.reconcile_callout_thesis_jobs(), 0)

        connection = self._open_database()
        try:
            rows = connection.execute(
                "SELECT callout_id,status FROM callout_thesis_jobs"
            ).fetchall()
            self.assertEqual(
                [(row["callout_id"], row["status"]) for row in rows],
                [(7, "queued")],
            )
        finally:
            connection.close()

    def test_non_migrated_callout_cannot_be_marked_sent_or_enqueue_thesis(self):
        connection = self._open_database()
        try:
            connection.execute(
                "UPDATE automatic_callouts SET stage='almost-bonded' "
                "WHERE id=7"
            )
            connection.commit()
        finally:
            connection.close()

        with patch.object(
            callouts, "_open_database", side_effect=self._open_database
        ):
            self.assertFalse(callouts.mark_callout_sent(7, 456))

        connection = self._open_database()
        try:
            status, jobs = connection.execute(
                "SELECT delivery_status,(SELECT COUNT(*) FROM callout_thesis_jobs) "
                "FROM automatic_callouts WHERE id=7"
            ).fetchone()
            self.assertEqual(status, "sending")
            self.assertEqual(jobs, 0)
        finally:
            connection.close()

    def test_reconciliation_recovers_only_bounded_validation_failures(self):
        connection = self._open_database()
        try:
            now = callouts._now()
            connection.execute(
                "UPDATE automatic_callouts SET delivery_status='sent' WHERE id=7"
            )
            connection.execute(
                """INSERT INTO automatic_callouts
                (id,mint,stage,snapshot_id,callout_ts,decision_features_json,
                 assessment_json,narrative_status,delivery_status,
                 performance_cursor_snapshot_id,created_at,updated_at)
                VALUES (10,'exhausted-mint','post-migration',45,?,'{}','{}',
                        'pending','sent',45,?,?),
                       (11,'permanent-mint','post-migration',46,?,'{}','{}',
                        'pending','sent',46,?,?)""",
                (now, now, now, now, now, now),
            )
            validation_error = json.dumps({
                "diagnostics": {
                    "provider_code": "json_validate_failed",
                    "validation_stage": "provider JSON-mode validation",
                },
            })
            permanent_error = json.dumps({
                "diagnostics": {"error_type": "request_budget_exceeded"},
            })
            connection.execute(
                """INSERT INTO callout_thesis_jobs
                (callout_id,status,attempts,recovery_count,last_error,
                 created_at,updated_at)
                VALUES (7,'failed',2,0,?,?,?),
                       (10,'failed',2,? ,?,?,?),
                       (11,'failed',2,0,?,?,?)""",
                (
                    validation_error, now, now,
                    callouts.CALLOUT_THESIS_MAX_RECOVERIES,
                    validation_error, now, now,
                    permanent_error, now, now,
                ),
            )
            connection.commit()
        finally:
            connection.close()

        with patch.object(
            callouts, "_open_database", side_effect=self._open_database
        ):
            self.assertEqual(callouts.reconcile_callout_thesis_jobs(), 1)
            self.assertEqual(callouts.reconcile_callout_thesis_jobs(), 0)

        connection = self._open_database()
        try:
            rows = connection.execute(
                """SELECT callout_id,status,attempts,recovery_count,
                          next_attempt_at,last_error
                FROM callout_thesis_jobs ORDER BY callout_id"""
            ).fetchall()
            by_id = {row["callout_id"]: row for row in rows}
            recovered = by_id[7]
            self.assertEqual(
                (
                    recovered["status"],
                    recovered["attempts"],
                    recovered["recovery_count"],
                ),
                ("retry", 0, 1),
            )
            self.assertIsNotNone(recovered["next_attempt_at"])
            self.assertEqual(
                json.loads(recovered["last_error"])["diagnostics"]
                ["provider_code"],
                "json_validate_failed",
            )
            self.assertEqual(
                (
                    by_id[10]["status"],
                    by_id[10]["recovery_count"],
                ),
                ("failed", callouts.CALLOUT_THESIS_MAX_RECOVERIES),
            )
            self.assertEqual(
                (by_id[11]["status"], by_id[11]["recovery_count"]),
                ("failed", 0),
            )
        finally:
            connection.close()

    def test_validation_failure_is_recorded_and_recovers_durably(self):
        self._mark_sent()
        validation_error = SocialAnalysisError(
            "Groq response failed thesis validation.",
            diagnostics={
                "stage": "token metrics thesis",
                "validation_stage": "token metrics thesis validation",
                "local_failure_type": "output_validation",
                "validation_error": "thesis sentence has invalid evidence IDs",
                "response_excerpt": '{"confidence":{"level":"high"}}',
            },
        )
        generated = {
            "status": "generated",
            "thesis": "Recovered thesis.",
        }
        with (
            patch.object(
                callouts, "_open_database", side_effect=self._open_database
            ),
            patch.object(
                callouts, "configured_groq_api_keys", return_value=("key",)
            ),
            patch.object(
                callouts, "next_configured_groq_api_key", return_value="key"
            ),
            patch.object(callouts, "_get_groq_client", return_value=object()),
            patch.object(
                callouts,
                "generate_token_thesis",
                side_effect=[validation_error, validation_error, generated],
            ) as generate,
        ):
            self.assertEqual(callouts.process_next_callout_thesis_job(), 7)
            connection = self._open_database()
            try:
                connection.execute(
                    """UPDATE callout_thesis_jobs SET next_attempt_at=?
                    WHERE callout_id=7""",
                    ((datetime.now(UTC) - timedelta(seconds=1)).isoformat(),),
                )
                connection.commit()
            finally:
                connection.close()

            self.assertEqual(callouts.process_next_callout_thesis_job(), 7)
            connection = self._open_database()
            try:
                status, attempts, recovery_count, last_error = connection.execute(
                    """SELECT status,attempts,recovery_count,last_error
                    FROM callout_thesis_jobs WHERE callout_id=7"""
                ).fetchone()
                self.assertEqual((status, attempts, recovery_count), ("retry", 0, 1))
                diagnostics = json.loads(last_error)["diagnostics"]
                self.assertEqual(
                    diagnostics["validation_stage"],
                    "token metrics thesis validation",
                )
                self.assertIn("invalid evidence IDs", diagnostics["validation_error"])
                self.assertIn("response_excerpt", diagnostics)
                connection.execute(
                    """UPDATE callout_thesis_jobs SET next_attempt_at=?
                    WHERE callout_id=7""",
                    ((datetime.now(UTC) - timedelta(seconds=1)).isoformat(),),
                )
                connection.commit()
            finally:
                connection.close()

            self.assertEqual(callouts.process_next_callout_thesis_job(), 7)

        self.assertEqual(generate.call_count, 3)
        connection = self._open_database()
        try:
            status, recovery_count, result_json = connection.execute(
                """SELECT status,recovery_count,result_json
                FROM callout_thesis_jobs WHERE callout_id=7"""
            ).fetchone()
            self.assertEqual(status, "completed")
            self.assertEqual(recovery_count, 1)
            self.assertEqual(json.loads(result_json)["thesis"], "Recovered thesis.")
        finally:
            connection.close()

    def test_sent_callout_enqueues_one_snapshot_bound_thesis_job(self):
        self._mark_sent()
        thesis_result = {
            "status": "generated",
            "mint": "exact-mint",
            "as_of": "snapshot-time",
            "snapshot": {"id": 42},
            "analysis": {
                "core_thesis": "Evidence-supported summary.",
                "confidence": {"level": "moderate"},
            },
        }
        with (
            patch.object(
                callouts, "_open_database", side_effect=self._open_database
            ),
            patch.object(
                callouts, "configured_groq_api_keys",
                return_value=("test-key-1", "test-key-2"),
            ),
            patch.object(
                callouts, "next_configured_groq_api_key",
                return_value="test-key-2",
            ),
            patch.object(
                callouts, "_get_groq_client", return_value=object()
            ) as client_factory,
            patch.object(
                callouts, "generate_token_thesis",
                return_value=thesis_result,
            ) as generate,
            patch.object(
                callouts, "run_write_transaction",
                wraps=callouts.run_write_transaction,
            ) as write_transaction,
        ):
            self.assertTrue(callouts.process_next_callout_thesis_job())
            self.assertFalse(callouts.process_next_callout_thesis_job())

        self.assertEqual(
            [
                call.args[1]
                for call in write_transaction.call_args_list
            ],
            [
                "claim_callout_thesis_job",
                "persist_callout_thesis_success",
                "claim_callout_thesis_job",
            ],
        )
        generate.assert_called_once()
        self.assertEqual(generate.call_args.args[1], "exact-mint")
        self.assertEqual(generate.call_args.kwargs["snapshot_id"], 42)
        self.assertTrue(generate.call_args.kwargs["eligibility_passed"])
        self.assertEqual(
            generate.call_args.kwargs["external_social_evidence"],
            {
                "status": "available",
                "source_url": "https://x.com/example",
                "posts": [{
                    "post_id": "1234567890123456789",
                    "text": "A public post.",
                    "permalink": "https://x.com/example/status/1234567890123456789",
                }],
            },
        )
        client_factory.assert_called_once_with(
            "test-key-2",
            timeout_seconds=callouts.CALLOUT_THESIS_TIMEOUT_SECONDS,
        )
        with patch.object(
            callouts, "_open_database", side_effect=self._open_database
        ):
            updates = callouts.get_pending_callout_thesis_message_updates()
            console_result = callouts.get_callout_thesis_result(7)
        self.assertEqual(len(updates), 1)
        self.assertEqual(console_result["callout_mint"], "exact-mint")
        self.assertEqual(console_result["entry_mcap"], 25_000)
        self.assertEqual(updates[0]["id"], 7)
        self.assertEqual(
            json.loads(updates[0]["assessment_json"])[
                "groq_post_callout_thesis"
            ],
            thesis_result,
        )

        connection = self._open_database()
        try:
            status, attempts, result_json = connection.execute(
                """SELECT status,attempts,result_json FROM callout_thesis_jobs
                WHERE callout_id=7"""
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual((status, attempts), ("completed", 1))
        self.assertEqual(json.loads(result_json), thesis_result)

    def test_sent_test_only_callout_generates_and_persists_thesis(self):
        self._mark_test_only_sent()
        thesis_result = {
            "status": "generated",
            "mint": "exact-mint",
            "as_of": "snapshot-time",
            "snapshot": {"id": 42},
            "analysis": {
                "core_thesis": "Experimental metrics thesis.",
                "confidence": {"level": "moderate"},
            },
        }
        with (
            patch.object(
                callouts, "_open_database", side_effect=self._open_database
            ),
            patch.object(
                callouts, "configured_groq_api_keys", return_value=("key",)
            ),
            patch.object(
                callouts, "next_configured_groq_api_key", return_value="key"
            ),
            patch.object(callouts, "_get_groq_client", return_value=object()),
            patch.object(
                callouts, "generate_token_thesis",
                return_value=thesis_result,
            ) as generate,
        ):
            self.assertEqual(
                callouts.process_next_callout_thesis_job("TEST ONLY"), 7
            )
            self.assertFalse(
                callouts.process_next_callout_thesis_job("TEST ONLY")
            )
            result = callouts.get_callout_thesis_result(7, "TEST ONLY")
            updates = callouts.get_pending_callout_thesis_message_updates()
            callouts.mark_callout_thesis_message_updated(
                7, metric_set="TEST ONLY"
            )
            pending_after_update = (
                callouts.get_pending_callout_thesis_message_updates()
            )

        generate.assert_called_once()
        self.assertTrue(generate.call_args.kwargs["eligibility_passed"])
        self.assertEqual(result["status"], "generated")
        self.assertEqual(result["callout_mint"], "exact-mint")
        self.assertEqual(len(updates), 1)
        self.assertEqual(updates[0]["metric_set"], "TEST ONLY")
        self.assertEqual(updates[0]["id"], 7)
        self.assertEqual(pending_after_update, [])
        connection = self._open_database()
        try:
            job_status, narrative_status = connection.execute(
                """SELECT j.status,c.narrative_status
                FROM test_only_callout_thesis_jobs j
                JOIN test_only_callouts c ON c.id=j.callout_id
                WHERE j.callout_id=7"""
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual((job_status, narrative_status), ("completed", "generated"))

    def test_thesis_uses_saved_x_evidence_when_assessment_copy_is_missing(self):
        self._mark_sent()
        connection = self._open_database()
        try:
            stored = json.loads(
                connection.execute(
                    "SELECT assessment_json FROM automatic_callouts WHERE id=7"
                ).fetchone()[0]
            )
            x_evidence = stored["x_social_evidence"]
            connection.execute(
                """UPDATE automatic_callouts SET assessment_json='{}',
                   decision_features_json=? WHERE id=7""",
                (json.dumps({"x_social_evidence": x_evidence}),),
            )
            connection.commit()
        finally:
            connection.close()

        with (
            patch.object(
                callouts, "_open_database", side_effect=self._open_database
            ),
            patch.object(
                callouts, "configured_groq_api_keys", return_value=("key",)
            ),
            patch.object(
                callouts, "next_configured_groq_api_key", return_value="key"
            ),
            patch.object(callouts, "_get_groq_client", return_value=object()),
            patch.object(
                callouts,
                "generate_token_thesis",
                return_value={"status": "generated"},
            ) as generate,
        ):
            self.assertEqual(callouts.process_next_callout_thesis_job(), 7)

        self.assertEqual(
            generate.call_args.kwargs["external_social_evidence"]["posts"][0][
                "post_id"
            ],
            "1234567890123456789",
        )

    def test_thesis_retries_x_evidence_after_saved_timeout(self):
        self._mark_sent()
        timeout_evidence = {
            "status": "unavailable",
            "failure_reason": "timeout",
            "posts": [],
        }
        recovered_evidence = {
            "status": "available",
            "source_url": "https://x.com/example",
            "posts": [{
                "post_id": "1234567890123456789",
                "text": "A public post.",
                "permalink": "https://x.com/example/status/1234567890123456789",
            }],
        }
        connection = self._open_database()
        try:
            connection.execute(
                """UPDATE automatic_callouts
                   SET assessment_json=?,decision_features_json=?
                   WHERE id=7""",
                (
                    json.dumps({"x_social_evidence": timeout_evidence}),
                    json.dumps({"x_social_evidence": timeout_evidence}),
                ),
            )
            connection.commit()
        finally:
            connection.close()

        with (
            patch.object(
                callouts, "_open_database", side_effect=self._open_database
            ),
            patch.object(
                callouts,
                "_collect_callout_x_social_evidence",
                return_value=recovered_evidence,
            ) as collect,
            patch.object(
                callouts, "configured_groq_api_keys", return_value=("key",)
            ),
            patch.object(
                callouts, "next_configured_groq_api_key", return_value="key"
            ),
            patch.object(callouts, "_get_groq_client", return_value=object()),
            patch.object(
                callouts,
                "generate_token_thesis",
                return_value={"status": "generated"},
            ) as generate,
        ):
            self.assertEqual(callouts.process_next_callout_thesis_job(), 7)

        collect.assert_called_once()
        self.assertEqual(
            generate.call_args.kwargs["external_social_evidence"],
            recovered_evidence,
        )

    def test_truncated_thesis_errors_are_wrapped_as_valid_json_idempotently(self):
        error = RuntimeError("provider failure " * 500)
        diagnostics = {
            "error_type": "RateLimitError",
            "http_status": 429,
            "provider_code": "rate_limit_exceeded",
            "provider_message": "retry information " * 500,
            "model": "test-model",
            "request": {"sensitive_or_large": "x" * 5000},
            "response_headers": {"authorization": "not-retained"},
        }

        serialized = callouts._callout_thesis_error_json(error, diagnostics)
        repeated = callouts._callout_thesis_error_json(error, diagnostics)
        parsed = json.loads(serialized)

        self.assertEqual(serialized, repeated)
        self.assertLessEqual(
            len(serialized), callouts.CALLOUT_THESIS_ERROR_DETAILS_MAX_CHARS
        )
        self.assertEqual(parsed["error_type"], "RuntimeError")
        self.assertEqual(parsed["diagnostics"]["provider_code"], "rate_limit_exceeded")
        self.assertEqual(parsed["diagnostics"]["http_status"], 429)
        self.assertNotIn("response_headers", serialized)
        self.assertNotIn("not-retained", serialized)

    def test_thesis_retry_is_bounded_and_final_failure_is_visible(self):
        self._mark_sent()
        with (
            patch.object(
                callouts, "_open_database", side_effect=self._open_database
            ),
            patch.object(
                callouts, "configured_groq_api_keys",
                return_value=("test-key",),
            ),
            patch.object(
                callouts, "next_configured_groq_api_key",
                return_value="test-key",
            ),
            patch.object(
                callouts, "_get_groq_client", return_value=object()
            ),
            patch.object(
                callouts, "generate_token_thesis",
                side_effect=SocialAnalysisError("synthetic provider failure"),
            ),
            patch.object(
                callouts, "run_write_transaction",
                wraps=callouts.run_write_transaction,
            ) as write_transaction,
            self.assertLogs("app.callouts", level="WARNING") as captured_logs,
        ):
            self.assertTrue(callouts.process_next_callout_thesis_job())
            connection = self._open_database()
            try:
                connection.execute(
                    """UPDATE callout_thesis_jobs
                    SET next_attempt_at='2000-01-01T00:00:00+00:00'
                    WHERE callout_id=7"""
                )
                connection.commit()
            finally:
                connection.close()
            self.assertTrue(callouts.process_next_callout_thesis_job())

        self.assertTrue(
            any(
                "synthetic provider failure" in record
                for record in captured_logs.output
            )
        )
        self.assertEqual(
            [
                call.args[1]
                for call in write_transaction.call_args_list
            ],
            [
                "claim_callout_thesis_job",
                "persist_callout_thesis_failure",
                "claim_callout_thesis_job",
                "persist_callout_thesis_failure",
            ],
        )
        connection = self._open_database()
        try:
            status, attempts, last_error = connection.execute(
                """SELECT status,attempts,last_error FROM callout_thesis_jobs
                WHERE callout_id=7"""
            ).fetchone()
            narrative_status = connection.execute(
                "SELECT narrative_status FROM automatic_callouts WHERE id=7"
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual((status, attempts), ("failed", 2))
        self.assertIn("SocialAnalysisError", last_error)
        self.assertIn("synthetic provider failure", last_error)
        self.assertEqual(narrative_status, "failed")
        with patch.object(
            callouts, "_open_database", side_effect=self._open_database
        ):
            updates = callouts.get_pending_callout_thesis_message_updates()
        self.assertEqual(len(updates), 1)

    def test_saved_groq_cooldown_defers_thesis_without_consuming_attempt(self):
        self._mark_sent()
        future = (datetime.now(UTC) + timedelta(minutes=2)).isoformat()
        with patch.dict(os.environ, {"GROQ_API_KEY": "key"}, clear=True):
            selected_key_id = key_id("key")
        connection = self._open_database()
        try:
            connection.execute(
                """INSERT INTO groq_model_quota_state
                (key_id,model,cooldown_until,remaining_tokens,updated_at)
                VALUES (?, ?, ?,0,?)""",
                (
                    selected_key_id,
                    callouts.configured_groq_models()[1],
                    future,
                    callouts._now(),
                ),
            )
            connection.commit()
        finally:
            connection.close()
        with (
            patch.object(callouts, "_open_database", side_effect=self._open_database),
            patch.object(callouts, "configured_groq_api_keys", return_value=("key",)),
            patch.dict(os.environ, {"GROQ_API_KEY": "key"}, clear=True),
            patch.object(
                callouts,
                "generate_token_thesis",
                return_value={"status": "generated", "thesis": "Test thesis."},
            ) as generate,
        ):
            self.assertEqual(callouts.process_next_callout_thesis_job(), 7)
            generate.assert_not_called()
        connection = self._open_database()
        try:
            status, attempts, next_attempt_at, result_json = connection.execute(
                """SELECT status,attempts,next_attempt_at,result_json
                FROM callout_thesis_jobs WHERE callout_id=7"""
            ).fetchone()
            self.assertEqual(status, "retry")
            self.assertEqual(attempts, 0)
            self.assertGreater(
                datetime.fromisoformat(next_attempt_at), datetime.now(UTC)
            )
            self.assertIsNone(result_json)
        finally:
            connection.close()

    def test_thesis_reuses_saved_social_evidence_without_second_analysis(self):
        self._mark_sent()
        with (
            patch.object(callouts, "_open_database", side_effect=self._open_database),
            patch.object(callouts, "configured_groq_api_keys", return_value=("key",)),
            patch.dict(os.environ, {"GROQ_API_KEY": "key"}, clear=True),
            patch.object(
                callouts,
                "generate_token_thesis",
                return_value={"status": "generated", "thesis": "Test thesis."},
            ) as generate,
        ):
            self.assertEqual(callouts.process_next_callout_thesis_job(), 7)
            generate.assert_called_once()
            self.assertEqual(
                generate.call_args.kwargs["external_social_evidence"]["posts"][0]["post_id"],
                "1234567890123456789",
            )

        connection = self._open_database()
        try:
            status, attempts, next_attempt_at, result_json = connection.execute(
                "SELECT status,attempts,next_attempt_at,result_json FROM callout_thesis_jobs WHERE callout_id=7"
            ).fetchone()
            self.assertEqual(status, "completed")
            self.assertEqual(attempts, 1)
            self.assertIsNone(next_attempt_at)
            self.assertEqual(json.loads(result_json)["thesis"], "Test thesis.")
        finally:
            connection.close()


if __name__ == "__main__":
    unittest.main()
