import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import call, patch

from app import callouts, collector, rugcheck_logger
from app.callouts import _filter_profile_observation
from app.db import connect
from app.token_analysis import load_token_analysis
from app.rugcheck_evidence import classify_source_timestamp
from scripts.report import rugcheck_report


class _Response:
    def __init__(self, status, payload=None, *, error=None, headers=None):
        self.status_code = status
        self.is_success = 200 <= status < 300
        self.payload = payload
        self.error = error
        self.headers = headers or {"content-type": "application/json"}

    def json(self):
        if self.error:
            raise self.error
        return self.payload


class _Client:
    def __init__(self, response):
        self.response = response

    def get(self, *_args, **_kwargs):
        return self.response


class RugCheckValidityTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.database_path = Path(self.tempdir.name) / "rugcheck-validity.db"
        initialized = connect(self.database_path)
        initialized.close()
        with patch("app.callouts.DB_PATH", self.database_path):
            callouts.initialize_callouts()
        with patch("app.rugcheck_logger.DB_PATH", self.database_path):
            rugcheck_logger.initialize_schema()
        self.connection = sqlite3.connect(self.database_path)
        self.connection.row_factory = sqlite3.Row
        self.connection.executescript(
            """CREATE TABLE IF NOT EXISTS token_checks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                mint TEXT UNIQUE, snapshot_id INTEGER, checked_at TEXT,
                seconds_since_snapshot REAL, http_status INTEGER,
                ds_liquidity_usd REAL, ds_mcap REAL, score INTEGER,
                score_normalised REAL, rugged INTEGER,
                mint_authority_active INTEGER, freeze_authority_active INTEGER,
                creator TEXT, creator_balance_pct REAL, total_holders INTEGER,
                total_market_liquidity REAL, total_lp_providers INTEGER,
                graph_insiders INTEGER, insider_holders_in_top20 INTEGER,
                pool_held_pct REAL, top1_nonpool_pct REAL,
                top5_nonpool_pct REAL, top10_nonpool_pct REAL,
                danger_risk_count INTEGER, warn_risk_count INTEGER,
                risks_json TEXT, creator_tokens_count INTEGER,
                launchpad TEXT, top_holders_json TEXT
            );"""
        )
        self.connection.row_factory = sqlite3.Row
        self.now = datetime.now(timezone.utc).isoformat()
        self.mint_number = 0

    def tearDown(self):
        self.connection.close()
        self.tempdir.cleanup()

    def test_active_frozen_rule_fields_are_supported_by_both_gates(self):
        rule = rugcheck_logger.load_rule(
            datetime.now(timezone.utc)
        )
        configured_fields = {
            item["field"] for item in rule["conditions"]
        }
        callout_values = callouts._rule_values({})
        self.assertTrue(configured_fields.issubset(callout_values))
        rugcheck_conditions = rugcheck_logger._rugcheck_candidate_conditions(
            rule["conditions"]
        )
        self.assertTrue(all(
            item["field"] not in {
                "volume_h24_usd", "volume_to_market_cap_h24",
            }
            for item in rugcheck_conditions
        ))
        # H24 volume is Solana Tracker market data; RugCheck supplies no
        # volume field and must never become the source of that frozen rule.
        self.assertNotIn("volume_h24_usd", configured_fields)

    def test_only_confirmed_migrations_enter_migration_holder_priority(self):
        now = datetime.now(timezone.utc)
        for event_id, mint in (
            ("pre:create-signature", "pre-migration-mint"),
            ("migration-signature", "migrated-mint"),
        ):
            received_at = now.isoformat()
            self.connection.execute(
                """INSERT INTO snapshots
                (mint,ts,found,pair_address,market_cap_usd,liquidity_usd)
                VALUES (?,?,1,?,20000,10000)""",
                (mint, received_at, f"pool-{mint}"),
            )
            self.connection.execute(
                """INSERT INTO migration_enrichment_jobs
                (event_id,mint,event_received_at,holder_status,created_at,
                 updated_at)
                VALUES (?,?,?,'pending',?,?)""",
                (event_id, mint, received_at, received_at, received_at),
            )
        self.connection.commit()

        candidates = rugcheck_logger.select_migration_candidates(
            self.connection, now, limit=6
        )

        self.assertEqual(
            [candidate["mint"] for candidate in candidates],
            ["migrated-mint"],
        )

    def test_complete_migration_holder_evidence_is_not_refreshed(self):
        now = datetime.now(timezone.utc)
        mint = "stale-migration-mint"
        event_id = "stale-migration-event"
        received_at = (now - timedelta(hours=2)).isoformat()
        cursor = self.connection.execute(
            """INSERT INTO snapshots
            (mint,ts,found,pair_address,market_cap_usd,liquidity_usd)
            VALUES (?,?,1,?,40000,15000)""",
            (mint, received_at, "pool-stale-migration"),
        )
        snapshot_id = cursor.lastrowid
        self.connection.execute(
            """INSERT INTO migration_enrichment_jobs
            (event_id,mint,event_received_at,holder_status,created_at,updated_at)
            VALUES (?,?,?,'complete',?,?)""",
            (event_id, mint, received_at, received_at, received_at),
        )
        self.connection.execute(
            """INSERT INTO security_observations
            (snapshot_id,mint,observed_at,http_status,report_parse_status,
             report_semantic_status,top1_nonpool_pct,top5_nonpool_pct,
             top10_nonpool_pct,risks_json)
            VALUES (?,?,?,200,'valid','valid',1,5,10,'[]')""",
            (snapshot_id, mint, (now - timedelta(hours=1)).isoformat()),
        )
        self.connection.commit()

        candidates = rugcheck_logger.select_migration_candidates(
            self.connection, now, limit=6
        )
        self.assertEqual(candidates, [])

    def test_failed_migration_rugcheck_is_terminal_without_retry(self):
        mint = "rugcheck-single-attempt-mint"
        event_id = "rugcheck-single-attempt-event"
        requested_at = datetime.now(timezone.utc).isoformat()
        cursor = self.connection.execute(
            """INSERT INTO snapshots
            (mint,ts,found,pair_address,market_cap_usd,liquidity_usd)
            VALUES (?,?,1,'exact-pool',20000,12000)""",
            (mint, requested_at),
        )
        snapshot_id = cursor.lastrowid
        self.connection.execute(
            """INSERT INTO migration_enrichment_jobs
            (event_id,mint,pool,event_received_at,holder_status,
             search_status,created_at,updated_at)
            VALUES (?,?, 'exact-pool',?,'pending','pending',?,?)""",
            (event_id, mint, requested_at, requested_at, requested_at),
        )
        row = rugcheck_logger.make_check_row(
            {
                "mint": mint,
                "snapshot_id": snapshot_id,
                "ts": requested_at,
                "liquidity_usd": 12000,
                "mcap": 20000,
                "known_pool_addresses": ["exact-pool"],
            },
            503,
            None,
            report_parse_status="request_failed",
            error_info="synthetic RugCheck outage",
        )
        row.update({
            "migration_enrichment_event_id": event_id,
            "migration_holder_request_started_at": requested_at,
            "migration_holder_success": 0,
            "migration_holder_attempts_exhausted": True,
            "migration_holder_next_attempt_at": None,
        })
        self.connection.commit()

        rugcheck_logger.persist_rugcheck_observation(self.connection, row)

        state = self.connection.execute(
            """SELECT holder_status,holder_next_attempt_at,
                      search_status,search_next_attempt_at
            FROM migration_enrichment_jobs WHERE event_id=?""",
            (event_id,),
        ).fetchone()
        self.assertEqual(tuple(state), ("failed", None, "failed", None))
        self.assertEqual(
            rugcheck_logger.select_migration_candidates(
                self.connection, datetime.now(timezone.utc)
            ),
            [],
        )

    def test_http_400_migration_retries_are_bounded(self):
        retry_at = "2026-11-19T12:01:00+00:00"
        with patch(
            "app.rugcheck_logger.stage_retry_at",
            return_value=retry_at,
        ) as schedule_retry:
            exhausted, next_attempt_at = rugcheck_logger._migration_holder_retry(
                400, False, 1
            )
        self.assertFalse(exhausted)
        self.assertEqual(next_attempt_at, retry_at)
        schedule_retry.assert_called_once_with(
            1, base_seconds=60, maximum_seconds=300
        )

        exhausted, next_attempt_at = rugcheck_logger._migration_holder_retry(
            400, False, rugcheck_logger.MIGRATION_HTTP_400_MAX_ATTEMPTS
        )
        self.assertTrue(exhausted)
        self.assertIsNone(next_attempt_at)
        exhausted, next_attempt_at = rugcheck_logger._migration_holder_retry(
            503, False, 1
        )
        self.assertFalse(exhausted)
        self.assertIsNotNone(next_attempt_at)

    def test_retryable_migration_http_400_does_not_close_enrichment(self):
        mint = "rugcheck-http-400-retry-mint"
        event_id = "rugcheck-http-400-retry-event"
        requested_at = datetime.now(timezone.utc)
        next_attempt_at = (
            requested_at + timedelta(seconds=60)
        ).isoformat()
        cursor = self.connection.execute(
            """INSERT INTO snapshots
            (mint,ts,found,pair_address,market_cap_usd,liquidity_usd)
            VALUES (?,?,1,'exact-pool',20000,12000)""",
            (mint, requested_at.isoformat()),
        )
        snapshot_id = cursor.lastrowid
        self.connection.execute(
            """INSERT INTO pumpportal_migration_event_inbox
            (event_id,signature,mint,pool,received_at,event_json,
             processing_status)
            VALUES (?,? ,?,'exact-pool',?,?,'associated')""",
            (
                event_id, "verified-signature", mint,
                requested_at.isoformat(),
                json.dumps({
                    "txType": "migrate",
                    "mint": mint,
                    "signature": "verified-signature",
                    "pool": "exact-pool",
                }),
            ),
        )
        self.connection.execute(
            """INSERT INTO migration_enrichment_jobs
            (event_id,mint,pool,event_received_at,holder_status,
             holder_attempt_count,search_status,created_at,updated_at)
            VALUES (?,?,'exact-pool',?,'pending',1,'pending',?,?)""",
            (
                event_id, mint, requested_at.isoformat(),
                requested_at.isoformat(), requested_at.isoformat(),
            ),
        )
        self.connection.commit()
        row = rugcheck_logger.make_check_row(
            {
                "mint": mint,
                "snapshot_id": snapshot_id,
                "ts": requested_at.isoformat(),
                "liquidity_usd": 12000,
                "mcap": 20000,
                "known_pool_addresses": ["exact-pool"],
            },
            400,
            None,
            report_parse_status="not_attempted",
            error_info=rugcheck_logger._error_observation(
                "http_error", status=400,
                content_type="application/json",
            ),
        )
        row.update({
            "migration_enrichment_event_id": event_id,
            "migration_holder_request_started_at": requested_at.isoformat(),
            "migration_holder_success": 0,
            "migration_holder_attempts_exhausted": False,
            "migration_holder_next_attempt_at": next_attempt_at,
        })

        rugcheck_logger.persist_rugcheck_observation(self.connection, row)

        job = self.connection.execute(
            """SELECT holder_status,holder_next_attempt_at,search_status
            FROM migration_enrichment_jobs WHERE event_id=?""",
            (event_id,),
        ).fetchone()
        event = self.connection.execute(
            """SELECT processing_status FROM pumpportal_migration_event_inbox
            WHERE event_id=?""",
            (event_id,),
        ).fetchone()
        self.assertEqual(tuple(job), ("pending", next_attempt_at, "pending"))
        self.assertEqual(event["processing_status"], "associated")

    def _insert_holder_gate_observation(
        self, snapshot_id, percentages, semantic_status="valid", risks=None,
        danger_risk_count=0, pair_address=None, report=None,
        top_holders_json=None, creator=None,
    ):
        risks = risks or []
        mint = f"holder-gate-{snapshot_id}"
        self.connection.execute(
            """INSERT INTO security_observations
            (snapshot_id,mint,observed_at,http_status,rugged,
             danger_risk_count,warn_risk_count,risks_json,
             report_parse_status,report_semantic_status,
             top1_nonpool_pct,top5_nonpool_pct,top10_nonpool_pct,
             top_holders_json,report_json,creator)
            VALUES (?,?,?,200,0,?,?,?,'valid',?,?,?,?,?,?,?)""",
            (
                snapshot_id,
                mint,
                self.now,
                danger_risk_count,
                sum(
                    isinstance(item.get("level"), str)
                    and item["level"].strip().casefold() == "warn"
                    for item in risks
                ),
                json.dumps(risks),
                semantic_status,
                sum(percentages[:1]),
                sum(percentages[:5]),
                sum(percentages[:10]),
                top_holders_json or json.dumps([
                    {
                        "pct": value,
                        "pool": False,
                        "owner": f"owner-{index}",
                    }
                    for index, value in enumerate(percentages)
                ]),
                json.dumps(report) if report is not None else None,
                creator,
            ),
        )
        self.connection.commit()
        return callouts._rug_risk_gate(
            self.connection,
            {
                "mint": mint,
                "ts": self.now,
                "pair_address": pair_address,
            },
        )

    def test_missing_metadata_danger_alone_does_not_veto_rugcheck_gate(self):
        result = self._insert_holder_gate_observation(
            9010,
            [30, 10, 8, 6, 6, 1, 1, 1, 1, 1],
            risks=[{"name": "Missing metadata", "level": "danger"}],
            danger_risk_count=1,
        )
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(
            result["ignored_danger_risks"], ["Missing metadata"]
        )
        self.assertEqual(
            result["reason"],
            "missing_metadata_only_rugcheck_danger_ignored",
        )

    def test_creator_history_danger_alone_is_exempt_for_respected_creator(self):
        creators = (
            "7ufmve7ZSFCzuNcKRunYrGtyb2Ka1MXzkWwf7jZhVsmL",
            "CoSBdHyBnZA8uAeu3fJn1mByCK3qeX2q6mqUVTsagDDT",
            "RZt69VG7ECgdL2EMGYuQpzSiB1QYGzchz6qv1Yemzq8",
        )
        for snapshot_id, creator in enumerate(creators, start=9015):
            with self.subTest(creator=creator):
                result = self._insert_holder_gate_observation(
                    snapshot_id,
                    [30, 10, 8, 6, 6, 1, 1, 1, 1, 1],
                    risks=[{
                        "name": "Creator history of rugged tokens",
                        "level": "danger",
                    }],
                    danger_risk_count=1,
                    creator=creator,
                )
                self.assertEqual(result["status"], "PASS")
                self.assertEqual(
                    result["reason"],
                    "creator_history_rugcheck_danger_ignored",
                )
                self.assertEqual(
                    result["ignored_danger_risks"],
                    ["Creator history of rugged tokens"],
                )

    def test_creator_history_danger_still_blocks_unknown_creator(self):
        result = self._insert_holder_gate_observation(
            9017,
            [30, 10, 8, 6, 6, 1, 1, 1, 1, 1],
            risks=[{
                "name": "Creator history of rugged tokens",
                "level": "danger",
            }],
            danger_risk_count=1,
            creator="unknownCreatorWallet",
        )
        self.assertEqual(result["status"], "FAIL")
        self.assertIn(
            "rugcheck_reports_danger_level_risks", result["reasons"]
        )

    def test_creator_history_danger_does_not_mask_other_dangers(self):
        result = self._insert_holder_gate_observation(
            9016,
            [30, 10, 8, 6, 6, 1, 1, 1, 1, 1],
            risks=[
                {
                    "name": "Creator history of rugged tokens",
                    "level": "danger",
                },
                {"name": "High transfer fee", "level": "danger"},
            ],
            danger_risk_count=2,
            creator="7ufmve7ZSFCzuNcKRunYrGtyb2Ka1MXzkWwf7jZhVsmL",
        )
        self.assertEqual(result["status"], "FAIL")
        self.assertIn(
            "rugcheck_reports_danger_level_risks", result["reasons"]
        )
        self.assertEqual(
            result["ignored_danger_risks"],
            ["Creator history of rugged tokens"],
        )

    def test_missing_metadata_and_low_liquidity_require_market_confirmation(self):
        result = self._insert_holder_gate_observation(
            9011,
            [30, 10, 8, 6, 6, 1, 1, 1, 1, 1],
            risks=[
                {"name": "Missing metadata", "level": "danger"},
                {
                    "name": "Low Liquidity",
                    "level": "danger",
                    "value": "$0.72",
                },
            ],
            danger_risk_count=2,
            pair_address="pool-9011",
            report={
                "markets": [{
                    "pubkey": "pool-9011",
                    "mintA": "holder-gate-9011",
                    "mintB": "So11111111111111111111111111111111111111112",
                }],
            },
        )
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["ignored_danger_risks"], ["Missing metadata"])
        self.assertTrue(result["liquidity_confirmation_required"])
        self.assertEqual(
            [item["name"] for item in result["rugcheck_liquidity_risk_signals"]],
            ["Low Liquidity"],
        )

    def test_unmatched_market_dangers_are_held_for_exact_pool_confirmation(self):
        result = self._insert_holder_gate_observation(
            9013,
            [30, 10, 8, 6, 6, 1, 1, 1, 1, 1],
            risks=[
                {"name": "Large Amount of LP Unlocked", "level": "danger"},
                {"name": "Low Liquidity", "level": "danger"},
            ],
            danger_risk_count=2,
            pair_address="pump-amm-pool",
            report={
                "markets": [{
                    "pubkey": "older-meteora-pool",
                    "mintA": "holder-gate-9013",
                    "mintB": "So11111111111111111111111111111111111111112",
                }],
            },
        )

        self.assertEqual(result["status"], "PASS")
        self.assertTrue(result["liquidity_confirmation_required"])
        self.assertEqual(
            [item["name"] for item in result["rugcheck_liquidity_risk_signals"]],
            ["Large Amount of LP Unlocked", "Low Liquidity"],
        )

    def test_market_dangers_are_reconciled_with_exact_pool_market_data(self):
        result = self._insert_holder_gate_observation(
            9014,
            [30, 10, 8, 6, 6, 1, 1, 1, 1, 1],
            risks=[{"name": "Low Liquidity", "level": "danger"}],
            danger_risk_count=1,
            pair_address="matching-pool",
            report={
                "markets": [{
                    "pubkey": "matching-pool",
                    "mintA": "holder-gate-9014",
                    "mintB": "So11111111111111111111111111111111111111112",
                }],
            },
        )

        self.assertEqual(result["status"], "PASS")
        self.assertTrue(result["liquidity_confirmation_required"])
        self.assertEqual(
            result["rugcheck_liquidity_risk_signals"][0]["name"],
            "Low Liquidity",
        )

    def test_missing_metadata_and_holder_coverage_gap_are_nonblocking(self):
        result = self._insert_holder_gate_observation(
            9012,
            [],
            risks=[{"name": "Missing metadata", "level": "danger"}],
            danger_risk_count=1,
        )
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(
            result["holder_concentration_gate"]["status"], "UNSUPPORTED"
        )
        self.assertEqual(
            result["holder_concentration_gate"]["reason"],
            "holder_concentration_coverage_incomplete",
        )
        self.assertEqual(
            result["ignored_danger_risks"], ["Missing metadata"]
        )

    def test_compulsory_holder_concentration_gate_enforces_caps(self):
        # The maxima are inclusive: exactly 35/65/80 percent passes.
        passing = self._insert_holder_gate_observation(
            9001, [35, 10, 8, 6, 6, 3, 3, 3, 3, 3]
        )
        self.assertEqual(passing["status"], "PASS")
        self.assertEqual(
            passing["holder_concentration_gate"]["status"], "PASS"
        )
        self.assertEqual(
            passing["limits_pct"]["top10_nonpool_pct"], 80.0
        )

        over_single = self._insert_holder_gate_observation(
            9002, [35.01, 9.99, 8, 6, 6, 1, 1, 1, 1, 1]
        )
        self.assertEqual(over_single["status"], "FAIL")
        self.assertIn(
            "top1_nonpool_pct",
            over_single["holder_concentration_gate"]["violations"],
        )

        over_top5 = self._insert_holder_gate_observation(
            9003, [34, 10, 8, 7, 6.01, 1, 1, 1, 1, 1]
        )
        self.assertEqual(over_top5["status"], "FAIL")
        self.assertIn(
            "top5_nonpool_pct",
            over_top5["holder_concentration_gate"]["violations"],
        )

        over_top10 = self._insert_holder_gate_observation(
            9004, [34, 10, 8, 7, 6, 4, 4, 3, 3, 1.01]
        )
        self.assertEqual(over_top10["status"], "FAIL")
        self.assertIn(
            "top10_nonpool_pct",
            over_top10["holder_concentration_gate"]["violations"],
        )

    def test_holder_warning_does_not_veto_below_holder_concentration_caps(self):
        result = self._insert_holder_gate_observation(
            9015,
            [20.53, 3.05, 2.48, 2.36, 2.23, 2.07, 1.92, 1.79, 1.69, 1.59],
            risks=[{"name": "Single holder ownership", "level": "warn"}],
        )

        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["holder_concentration_gate"]["status"], "PASS")
        self.assertEqual(
            result["ignored_holder_warn_risks"],
            ["Single holder ownership"],
        )

    def test_non_holder_warning_vetoes(self):
        result = self._insert_holder_gate_observation(
            9016,
            [20.53, 3.05, 2.48, 2.36, 2.23, 2.07, 1.92, 1.79, 1.69, 1.59],
            risks=[{"name": "Low amount of LP Providers", "level": "warn"}],
        )

        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(
            result["reasons"], ["rugcheck_reports_warning_level_risks"]
        )
        self.assertEqual(
            result["blocking_warn_risks"],
            [{"name": "Low amount of LP Providers", "level": "warn"}],
        )

    def test_identity_matched_partial_report_can_use_complete_holder_evidence(self):
        result = self._insert_holder_gate_observation(
            9006,
            [30, 10, 8, 6, 6, 1, 1, 1, 1, 1],
            semantic_status="partial",
        )
        self.assertEqual(result["holder_concentration_gate"]["status"], "PASS")

    def test_incomplete_top_ten_holder_coverage_is_nonblocking(self):
        incomplete = self._insert_holder_gate_observation(
            9005, [20, 10, 8, 6, 5, 4, 3, 2, 1]
        )
        self.assertEqual(incomplete["status"], "PASS")
        self.assertEqual(
            incomplete["holder_concentration_gate"]["status"],
            "UNSUPPORTED",
        )
        self.assertEqual(
            incomplete["holder_concentration_gate"]["reason"],
            "holder_concentration_coverage_incomplete",
        )
        self.assertIn(
            "top10_nonpool_pct",
            incomplete["holder_concentration_gate"]["missing_coverage"],
        )

    def test_only_holder_coverage_gaps_are_allowed_at_callout_gate(self):
        self.assertTrue(callouts._holder_concentration_gate_allows_callout({
            "status": "UNSUPPORTED",
            "reason": "holder_concentration_coverage_incomplete",
        }))
        self.assertFalse(callouts._holder_concentration_gate_allows_callout({
            "status": "UNSUPPORTED",
            "reason": "rugcheck_observation_invalid_or_stale",
        }))
        self.assertFalse(callouts._holder_concentration_gate_allows_callout({
            "status": "FAIL",
            "reason": "holder_concentration_exceeds_maximum",
        }))

    def test_partial_holder_coverage_with_known_violation_still_fails(self):
        incomplete = self._insert_holder_gate_observation(9016, [35.01])

        self.assertEqual(incomplete["status"], "FAIL")
        self.assertEqual(
            incomplete["holder_concentration_gate"]["status"], "FAIL"
        )
        self.assertIn(
            "top1_nonpool_pct",
            incomplete["holder_concentration_gate"]["violations"],
        )

    def test_stale_rugcheck_is_requeued_only_when_other_gates_pass(self):
        now = datetime.now(timezone.utc).isoformat()
        self.connection.execute(
            """INSERT INTO migration_enrichment_jobs
            (event_id,mint,event_received_at,holder_status,holder_attempt_count,
             created_at,updated_at)
            VALUES ('event-stale','mint-stale',?,'complete',1,?,?)""",
            (now, now, now),
        )
        self.connection.commit()
        checks = {
            "profile": {"status": "ELIGIBLE"},
            "hard_market_cap_minimum": {"status": "PASS"},
            "hard_market_cap_maximum": {"status": "PASS"},
            "token_age_under_60_minutes": {"status": "PASS"},
            "frozen_rule": {"status": "PASS"},
            "rug_risk_gate": {
                "status": "UNSUPPORTED",
                "reason": "rugcheck_observation_invalid_or_stale",
            },
        }
        callouts._persist_eligibility_decision(
            self.connection,
            {
                "id": 70001,
                "mint": "mint-stale",
                "lifecycle_migration_signature": "event-stale",
            },
            "post-migration",
            checks,
        )
        queued = self.connection.execute(
            """SELECT holder_status,holder_next_attempt_at,holder_last_error
            FROM migration_enrichment_jobs WHERE event_id='event-stale'"""
        ).fetchone()
        self.assertEqual(queued[0], "pending")
        self.assertIsNotNone(queued[1])
        self.assertEqual(
            queued[2], "fresh_rugcheck_required_for_eligibility"
        )

        self.connection.execute(
            """INSERT INTO migration_enrichment_jobs
            (event_id,mint,event_received_at,holder_status,holder_attempt_count,
             created_at,updated_at)
            VALUES ('event-not-ready','mint-not-ready',?,'complete',1,?,?)""",
            (now, now, now),
        )
        self.connection.commit()
        checks["profile"] = {"status": "INELIGIBLE"}
        callouts._persist_eligibility_decision(
            self.connection,
            {"id": 70002, "mint": "mint-not-ready"},
            "post-migration",
            checks,
        )
        not_queued = self.connection.execute(
            "SELECT holder_status FROM migration_enrichment_jobs "
            "WHERE event_id='event-not-ready'"
        ).fetchone()[0]
        self.assertEqual(not_queued, "complete")

    def test_concentration_gate_aggregates_accounts_for_same_owner(self):
        self._insert_holder_gate_observation(
            9006, [20, 20, 6, 5, 4, 3, 2, 1, 1, 1]
        )
        self.connection.execute(
            "UPDATE security_observations SET top_holders_json=? "
            "WHERE snapshot_id=9006",
            (json.dumps([
                {"pct": value, "pool": False,
                 "owner": "shared-owner" if index < 2 else f"owner-{index}"}
                for index, value in enumerate(
                    [20, 20, 6, 5, 4, 3, 2, 1, 1, 1]
                )
            ]),),
        )
        self.connection.commit()
        result = callouts._rug_risk_gate(
            self.connection,
            {"mint": "holder-gate-9006", "ts": self.now},
        )
        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(
            result["holder_concentration_gate"]["violations"]
            ["top1_nonpool_pct"]["observed_pct"],
            40,
        )

    def test_holder_parser_retains_pool_excluded_coverage_for_top_ten(self):
        holders = [
            {
                "address": f"holder-{value}",
                "owner": f"owner-{value}",
                "pct": value,
            }
            for value in range(1, 12)
        ]
        holders.append({
            "address": "pool-account", "owner": "pool-owner", "pct": 90,
        })
        values = rugcheck_logger.pool_holders_data({
            "topHolders": holders,
            "knownAccounts": {"pool-account": {"type": "AMM"}},
            "markets": [],
        })
        self.assertEqual(values["top1_nonpool_pct"], 11)
        self.assertEqual(values["top5_nonpool_pct"], 45)
        self.assertEqual(values["top10_nonpool_pct"], 65)
        self.assertEqual(len(json.loads(values["top_holders_json"])), 12)

    def test_known_amm_owner_is_excluded_from_holder_concentration_gate(self):
        non_pool_percentages = [
            20.61, 4.10, 3.52, 3.39, 2.81,
            2.76, 2.62, 2.38, 2.37, 2.03,
        ]
        report = {
            "knownAccounts": {"pump-amm-owner": {"type": "AMM"}},
            "markets": [],
            "topHolders": [
                {
                    "address": "pump-amm-token-account",
                    "owner": "pump-amm-owner",
                    "pct": 100,
                },
                *[
                    {
                        "address": f"token-account-{index}",
                        "owner": f"owner-{index}",
                        "pct": percentage,
                    }
                    for index, percentage in enumerate(non_pool_percentages)
                ],
            ],
        }
        holders = rugcheck_logger.pool_holders_data(report)
        normalized_holders = json.loads(holders["top_holders_json"])

        self.assertTrue(normalized_holders[0]["pool"])
        self.assertEqual(holders["pool_held_pct"], 100)
        self.assertAlmostEqual(
            holders["top1_nonpool_pct"], non_pool_percentages[0]
        )

        result = self._insert_holder_gate_observation(
            9020,
            non_pool_percentages,
            report=report,
            top_holders_json=holders["top_holders_json"],
        )
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(
            result["holder_concentration_gate"]["status"], "PASS"
        )

    def _snapshot(self, *, http_status, parse_status, report, values=None):
        self.mint_number += 1
        mint = f"validity-mint-{self.mint_number}"
        if isinstance(report, dict) and (
            {"token", "score", "totalHolders", "risks", "mintAuthority"}
            & report.keys()
        ) and "mint" not in report:
            report = {**report, "mint": mint}
        if values is not None and isinstance(report, dict):
            values = {**rugcheck_logger.report_values(report), **values}
        self.now = datetime.now(timezone.utc).isoformat()
        snapshot_ts = (datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat()
        pair = {
            "chainId": "solana",
            "baseToken": {"address": mint},
            "quoteToken": {"address": "quote-mint"},
            "dexId": "test",
            "pairAddress": f"pair-{self.mint_number}",
            "priceUsd": 1,
            "marketCap": 10000,
            "fdv": 12000,
            "liquidity": {"usd": 5000},
            "volume": {"h24": 100},
            "txns": {"h24": {"buys": 10, "sells": 5}},
            "info": {"socials": [{"type": "website", "url": "https://example.invalid"}]},
        }
        snapshot_id, _, _ = collector.write_snapshot(
            self.connection, mint, snapshot_ts, [pair]
        )
        # Ensure the report observation is not newer than the snapshot used by
        # the analysis-time join.
        candidate = {
            "mint": mint,
            "snapshot_id": snapshot_id,
            "ts": snapshot_ts,
            "liquidity_usd": 5000,
            "mcap": 10000,
        }
        row = rugcheck_logger.make_check_row(
            candidate, http_status, values, report, parse_status
        )
        self.connection.execute(rugcheck_logger.INSERT_TOKEN_CHECK, row)
        self.connection.execute(rugcheck_logger.INSERT_SECURITY_OBSERVATION, row)
        if parse_status is None:
            self.connection.execute(
                "UPDATE security_observations SET report_parse_status=NULL "
                "WHERE snapshot_id=?", (snapshot_id,)
            )
        analysis_snapshot_id, _, _ = collector.write_snapshot(
            self.connection, mint, datetime.now(timezone.utc).isoformat(), [pair]
        )
        self.connection.commit()
        return mint, analysis_snapshot_id, row

    def test_http_200_parse_outcomes_remain_distinct(self):
        valid_payload = {
            "mint": "fixture-mint", "totalHolders": 125,
            "updatedAt": self.now,
        }
        cases = (
            (_Response(200, valid_payload), "valid", True),
            (_Response(200, error=ValueError("bad json")), "invalid_json", False),
            (_Response(200, {"unknown": True}), "invalid_payload", False),
            (_Response(503, {"error": "unavailable"}), "not_attempted", False),
        )
        for response, expected_status, expected_success in cases:
            with self.subTest(expected_status=expected_status):
                with patch("app.rugcheck_logger.pace_request", return_value=5.0):
                    status, values, succeeded, *_rest, report, parse_status, error_info = (
                        rugcheck_logger.fetch_report(
                            _Client(response), "fixture-mint", None
                        )
                    )
                self.assertEqual(status, response.status_code)
                self.assertEqual(parse_status, expected_status)
                self.assertEqual(succeeded, expected_success)
                if expected_status == "valid":
                    self.assertEqual(values["total_holders"], 125)
                    self.assertEqual(report, valid_payload)
                elif expected_status == "invalid_payload":
                    self.assertIsNone(values)
                    self.assertEqual(report, {"unknown": True})
                else:
                    self.assertIsNone(values)
                if response.status_code == 503:
                    self.assertEqual(error_info["category"], "http_error")
                    self.assertEqual(error_info["details"]["http_status"], 503)

    def test_exact_mint_identity_is_required_and_mismatch_raw_body_survives(self):
        good = {"mint": "fixture-mint", "totalHolders": 12}
        wrong = {"mint": "different-mint", "totalHolders": 99}
        missing = {"totalHolders": 99}
        for payload, expected_semantic, expected_success in (
            (good, "valid", True),
            (wrong, "identity_mismatch", False),
            (missing, "identity_missing", False),
        ):
            with self.subTest(expected=expected_semantic):
                with patch("app.rugcheck_logger.pace_request", return_value=1.0):
                    status, values, succeeded, *_rest, report, parse_status, _error_info = (
                        rugcheck_logger.fetch_report(
                            _Client(_Response(200, payload)), "fixture-mint", None
                        )
                    )
                self.assertEqual(status, 200)
                self.assertEqual(parse_status, "valid")
                self.assertEqual(succeeded, expected_success)
                row = rugcheck_logger.make_check_row(
                    {"mint": "fixture-mint", "snapshot_id": 500,
                     "ts": self.now, "liquidity_usd": 1, "mcap": 1},
                    status, values, report, parse_status,
                )
                self.assertEqual(row["report_semantic_status"], expected_semantic)
                self.assertEqual(json.loads(row["report_json"]), payload)
                if not expected_success:
                    self.assertIsNone(row["total_holders"])

    def test_report_timestamp_validation_has_no_invented_age_limit(self):
        observed = "2026-10-13T12:00:00+00:00"
        cases = (
            (None, False, "missing"),
            (None, True, "null"),
            ("not-a-date", True, "invalid"),
            ("2026-10-13T12:00:01Z", True, "future"),
            ("2026-10-13T12:00:00Z", True, "timestamped_unbounded"),
            ("2026-10-13T17:30:00+05:30", True, "timestamped_unbounded"),
            ("2026-10-13T11:59:00", True, "invalid"),
            ("2020-01-01T00:00:00Z", True, "timestamped_unbounded"),
        )
        for value, present, expected in cases:
            with self.subTest(value=value, expected=expected):
                self.assertEqual(
                    classify_source_timestamp(value, present, observed), expected
                )

    def test_real_bounded_report_fixture_is_retained_without_invented_semantics(self):
        fixture_path = Path(__file__).parent / "fixtures" / "rugcheck_live_report_fixture.json"
        report = json.loads(fixture_path.read_text(encoding="utf-8"))
        expected_mint = report["mint"]
        semantic, validation = rugcheck_logger.validate_report_identity(
            report, expected_mint
        )
        self.assertEqual(semantic, "valid")
        self.assertEqual(validation["risk_data_status"], "valid")
        self.assertEqual(validation["score_semantics"]["direction"], "undocumented")
        self.assertIn("detectedAt", validation["raw_only_observed_fields"])
        self.assertIn("token_extensions", validation["raw_only_observed_fields"])
        # The captured response uses detectedAt. The full-report contract does
        # not define that field as an update/creation timestamp, so it remains
        # raw-only instead of being promoted to a freshness timestamp.
        row = rugcheck_logger.make_check_row(
            {"mint": expected_mint, "snapshot_id": 888, "ts": self.now,
             "liquidity_usd": None, "mcap": None},
            200,
            rugcheck_logger.report_values(report),
            report,
            "valid",
        )
        self.assertIsNone(row["source_timestamp"])
        self.assertIsNone(row["source_timestamp_field"])
        self.assertEqual(row["report_freshness_status"], "missing")
        persisted = json.loads(row["report_json"])
        self.assertEqual(persisted, report)
        self.assertIn("token_extensions", persisted)
        self.assertIn("detectedAt", persisted)
        self.assertIn("lockerScanStatus", persisted)
        self.assertIsNone(persisted["markets"])
        self.assertIsNone(persisted["topHolders"])

    def test_actual_report_schema_invalid_fields_are_partial_without_semantic_guessing(self):
        fixture_path = Path(__file__).parent / "fixtures" / "rugcheck_live_report_fixture.json"
        report = json.loads(fixture_path.read_text(encoding="utf-8"))
        malformed = {
            **report, "score": True, "totalHolders": "unknown",
            "lockerOwners": [],
        }
        semantic, validation = rugcheck_logger.validate_report_identity(
            malformed, report["mint"]
        )
        self.assertEqual(semantic, "partial")
        self.assertEqual(
            validation["invalid_fields"],
            ["lockerOwners", "score", "totalHolders"],
        )
        values = rugcheck_logger.report_values(malformed)
        self.assertIsNone(values["score"])
        self.assertIsNone(values["total_holders"])
        # The raw response, including malformed values, remains available.
        row = rugcheck_logger.make_check_row(
            {"mint": report["mint"], "snapshot_id": 889, "ts": self.now,
             "liquidity_usd": None, "mcap": None},
            200, values, malformed, "valid",
        )
        self.assertEqual(json.loads(row["report_json"])["score"], True)

    def test_malformed_risks_and_holder_counts_are_unavailable_not_zero(self):
        malformed = {
            "mint": "fixture",
            "totalHolders": -2,
            "risks": None,
        }
        values = rugcheck_logger.report_values(malformed)
        self.assertIsNone(values["total_holders"])
        self.assertIsNone(values["danger_risk_count"])
        self.assertIsNone(values["warn_risk_count"])
        self.assertIsNone(values["risks_json"])
        status, validation = rugcheck_logger.validate_report_identity(
            malformed, "fixture"
        )
        self.assertEqual(status, "partial")
        self.assertIn("totalHolders", validation["invalid_fields"])
        empty_risks = rugcheck_logger.report_values({"risks": []})
        self.assertEqual(empty_risks["danger_risk_count"], 0)
        self.assertEqual(empty_risks["warn_risk_count"], 0)

    def test_score_fields_are_typed_but_never_given_an_unverified_interpretation(self):
        report = {
            "mint": "score-mint",
            "score": 810,
            "score_normalised": 81,
            "risks": [{
                "description": "fixture claim", "level": "danger",
                "name": "fixture", "score": 25, "value": "reported",
                "unknown_nested": {"preserved_in_full_report": True},
            }],
        }
        semantic, validation = rugcheck_logger.validate_report_identity(
            report, "score-mint"
        )
        self.assertEqual(semantic, "valid")
        self.assertEqual(
            validation["score_semantics"]["status"],
            "provider_reported_unverified_semantics",
        )
        self.assertEqual(validation["score_semantics"]["direction"], "undocumented")
        self.assertEqual(
            validation["score_semantics"]["rating"],
            "not documented as a full-report field",
        )
        values = rugcheck_logger.report_values(report)
        risks = json.loads(values["risks_json"])
        self.assertEqual(risks[0]["description"], "fixture claim")
        self.assertEqual(risks[0]["score"], 25)
        self.assertNotIn("unknown_nested", risks[0])

        malformed = {**report, "score_normalised": 81.5}
        status, malformed_validation = rugcheck_logger.validate_report_identity(
            malformed, "score-mint"
        )
        self.assertEqual(status, "partial")
        self.assertIn("score_normalised", malformed_validation["invalid_fields"])
        self.assertIsNone(rugcheck_logger.report_values(malformed)["score_normalised"])

    def test_analysis_score_values_are_unverified_and_do_not_turn_them_into_rules(self):
        report = {
            "score": 700, "score_normalised": 70,
            "totalHolders": 125, "risks": [],
        }
        mint, snapshot_id, _ = self._snapshot(
            http_status=200, parse_status="valid", report=report,
            values=rugcheck_logger.report_values(report),
        )
        analysis = load_token_analysis(self.connection, mint, snapshot_id=snapshot_id)
        security = analysis["security_observation"]
        self.assertEqual(security["score"], 700)
        self.assertEqual(
            security["score_evidence"]["status"],
            "provider_reported_unverified_semantics",
        )
        self.assertEqual(
            security["score_evidence"]["fields"]["score"]["unit_or_scale"],
            "undocumented",
        )
        self.assertIsNone(security["score_evidence"]["safety_verdict"])

    def test_provider_authority_legacy_values_are_tristate_and_identity_scoped(self):
        from app.mint_authority import _base58_encode

        address = _base58_encode(bytes(range(32)))
        exact = {"mint": "authority-mint", "mintAuthority": address,
                 "freezeAuthority": None}
        values = rugcheck_logger.report_values(exact)
        candidate = {
            "mint": "authority-mint", "snapshot_id": 1, "ts": self.now,
            "liquidity_usd": 1, "mcap": 1,
        }
        row = rugcheck_logger.make_check_row(candidate, 200, values, exact, "valid")
        self.assertEqual(row["mint_authority_active"], 1)
        self.assertIsNone(row["freeze_authority_active"])

        # A null claim is unknown, but does not erase a separate valid address.
        self.assertEqual(
            rugcheck_logger.rugcheck_authority_evidence(
                exact, candidate["mint"], None, self.now
            )["freeze_authority"]["status"],
            "unknown",
        )

        malformed = {**exact, "mintAuthority": {"unexpected": "shape"}}
        malformed_values = rugcheck_logger.report_values(malformed)
        malformed_row = rugcheck_logger.make_check_row(
            candidate, 200, malformed_values, malformed, "valid"
        )
        self.assertIsNone(malformed_row["mint_authority_active"])

        missing = {"mint": "authority-mint", "score": 3}
        missing_row = rugcheck_logger.make_check_row(
            candidate, 200, rugcheck_logger.report_values(missing), missing, "valid"
        )
        self.assertIsNone(missing_row["mint_authority_active"])
        self.assertIsNone(missing_row["freeze_authority_active"])

        mismatch = {**exact, "mint": "other-mint"}
        mismatch_row = rugcheck_logger.make_check_row(
            candidate, 200, rugcheck_logger.report_values(mismatch), mismatch, "valid"
        )
        self.assertIsNone(mismatch_row["mint_authority_active"])
        self.assertIsNone(mismatch_row["freeze_authority_active"])

    def test_token_analysis_requires_valid_parse_status_and_decoded_report(self):
        valid = {"totalHolders": 125, "updatedAt": self.now}
        valid_values = rugcheck_logger.report_values(valid)
        valid_mint, valid_snapshot, _ = self._snapshot(
            http_status=200,
            parse_status="valid",
            report=valid,
            values=valid_values,
        )
        invalid_mint, invalid_snapshot, _ = self._snapshot(
            http_status=200,
            parse_status="invalid_payload",
            report={"unknown": True},
        )
        invalid_json_mint, invalid_json_snapshot, _ = self._snapshot(
            http_status=200,
            parse_status="invalid_json",
            report=None,
        )
        legacy_mint, legacy_snapshot, _ = self._snapshot(
            http_status=200,
            parse_status=None,
            report=valid,
            values=valid_values,
        )

        for mint, snapshot_id, expected in (
            (valid_mint, valid_snapshot, "observed"),
            (invalid_mint, invalid_snapshot, "invalid_response"),
            (invalid_json_mint, invalid_json_snapshot, "invalid_response"),
            (legacy_mint, legacy_snapshot, "unknown"),
        ):
            with self.subTest(status=expected):
                analysis = load_token_analysis(
                    self.connection, mint, snapshot_id=snapshot_id
                )
                self.assertEqual(
                    analysis["coverage"]["security_observation_status"],
                    expected,
                )
        valid_analysis = load_token_analysis(
            self.connection, valid_mint, snapshot_id=valid_snapshot
        )
        self.assertEqual(
            valid_analysis["security_observation"]["total_holders"], 125
        )
        self.assertEqual(
            valid_analysis["coverage"]["security_observation_freshness_status"],
            "timestamped_unbounded",
        )
        self.assertIsNone(
            load_token_analysis(
                self.connection, legacy_mint, snapshot_id=legacy_snapshot
            )["security_observation"]["total_holders"]
        )

    def test_mismatched_and_future_reports_are_not_exposed_as_current_evidence(self):
        mismatch_mint, mismatch_snapshot, _ = self._snapshot(
            http_status=200,
            parse_status="valid",
            report={"mint": "other-mint", "totalHolders": 500},
            values={"total_holders": 500},
        )
        future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
        future_mint, future_snapshot, _ = self._snapshot(
            http_status=200,
            parse_status="valid",
            report={"totalHolders": 500, "updatedAt": future},
            values={"total_holders": 500},
        )
        mismatch_analysis = load_token_analysis(
            self.connection, mismatch_mint, snapshot_id=mismatch_snapshot
        )
        self.assertEqual(
            mismatch_analysis["coverage"]["security_observation_status"],
            "identity_mismatch",
        )
        self.assertIsNone(
            mismatch_analysis["security_observation"]["total_holders"]
        )
        future_analysis = load_token_analysis(
            self.connection, future_mint, snapshot_id=future_snapshot
        )
        self.assertEqual(
            future_analysis["coverage"]["security_observation_status"],
            "invalid_timestamp",
        )
        self.assertEqual(
            future_analysis["coverage"]["security_observation_freshness_status"],
            "future",
        )
        self.assertIsNone(
            future_analysis["security_observation"]["total_holders"]
        )
        self.assertEqual(
            future_analysis["security_observation"]["score_evidence"]["fields"]["score"]["state"],
            "unavailable_due_to_observation_status",
        )

    def test_partial_report_keeps_only_fields_that_pass_validation(self):
        report = {"totalHolders": 125, "score": "bad"}
        mint, snapshot_id, _ = self._snapshot(
            http_status=200,
            parse_status="valid",
            report=report,
            values=rugcheck_logger.report_values(report),
        )
        analysis = load_token_analysis(
            self.connection, mint, snapshot_id=snapshot_id
        )
        self.assertEqual(
            analysis["coverage"]["security_observation_status"], "partial"
        )
        self.assertEqual(
            analysis["security_observation"]["total_holders"], 125
        )
        self.assertIsNone(analysis["security_observation"]["score"])

    def test_current_migrated_callout_profile_does_not_add_holder_gate(self):
        base = {
            "profile_security_snapshot_id": 1,
            "profile_total_holders": 1000,
            "profile_http_status": 200,
            "profile_report_json_present": 1,
            "profile_source_timestamp": self.now,
            "profile_observed_at": self.now,
            "profile_report_parse_status": "invalid_payload",
            "profile_launchpad": None,
        }
        snapshot = {"ts": self.now, "market_cap_usd": 3000, "dex_id": "raydium",
                    "txns_h24": 100, "has_social": 1, "raw_json": None}
        observation = _filter_profile_observation(base, snapshot)
        self.assertNotIn("total_holders", observation)

    def test_legacy_report_separates_http_200_from_valid_parse(self):
        valid = {"totalHolders": 125, "updatedAt": self.now}
        valid_values = rugcheck_logger.report_values(valid)
        self._snapshot(
            http_status=200,
            parse_status="valid",
            report=valid,
            values=valid_values,
        )
        invalid_mint, _invalid_snapshot, _ = self._snapshot(
            http_status=200,
            parse_status="invalid_payload",
            report={"unknown": True},
        )
        self.connection.execute(
            "UPDATE token_checks SET danger_risk_count=99,rugged=1,"
            "top1_nonpool_pct=99 WHERE mint=?",
            (invalid_mint,),
        )
        self._snapshot(
            http_status=503,
            parse_status="not_attempted",
            report=None,
        )

        result = rugcheck_report(self.connection)
        self.assertEqual(result[2], 2)  # HTTP 200 is transport status only.
        self.assertEqual(result[3], 1)  # One linked, successfully parsed report.
        self.assertIsNone(result[5])  # Missing risk data is not a zero-risk result.
        self.assertEqual(result[6], 0)
        self.assertEqual(result[7], 0)
        self.assertIsNone(result[8])
        self.assertEqual(result[9], 0)

    def test_legacy_report_does_not_infer_validity_without_parse_history(self):
        connection = sqlite3.connect(":memory:")
        try:
            connection.execute(
                """CREATE TABLE token_checks (
                    mint TEXT, snapshot_id INTEGER, checked_at TEXT,
                    http_status INTEGER, danger_risk_count INTEGER,
                    rugged INTEGER, top1_nonpool_pct REAL
                )"""
            )
            connection.execute(
                """INSERT INTO token_checks
                VALUES ('legacy', 1, ?, 200, NULL, NULL, NULL)""",
                (self.now,),
            )
            result = rugcheck_report(connection)
            self.assertEqual(result[2], 1)
            self.assertIsNone(result[3])
            self.assertEqual(result[5:], (None, None, None, None, None))
        finally:
            connection.close()

    def test_failed_refresh_preserves_prior_success_and_its_timestamps(self):
        report = {"totalHolders": 125, "updatedAt": self.now}
        valid_values = rugcheck_logger.report_values(report)
        mint, _analysis_snapshot_id, _row = self._snapshot(
            http_status=200,
            parse_status="valid",
            report=report,
            values=valid_values,
        )
        previous = self.connection.execute(
            "SELECT snapshot_id,observed_at,source_timestamp,report_json "
            "FROM security_observations WHERE mint=? ORDER BY id LIMIT 1",
            (mint,),
        ).fetchone()
        old_values = tuple(previous)

        pair = {
            "chainId": "solana",
            "baseToken": {"address": mint},
            "quoteToken": {"address": "quote-mint"},
            "pairAddress": "refresh-pair",
            "liquidity": {"usd": 5000},
        }
        snapshot_id, _, _ = collector.write_snapshot(
            self.connection, mint, datetime.now(timezone.utc).isoformat(), [pair]
        )
        failed_row = rugcheck_logger.make_check_row(
            {
                "mint": mint,
                "snapshot_id": snapshot_id,
                "ts": datetime.now(timezone.utc).isoformat(),
                "liquidity_usd": 5000,
                "mcap": 10000,
            },
            503,
            None,
            None,
            "not_attempted",
        )
        self.connection.execute(
            rugcheck_logger.INSERT_SECURITY_OBSERVATION, failed_row
        )
        self.connection.commit()

        retained = self.connection.execute(
            "SELECT snapshot_id,observed_at,source_timestamp,report_json "
            "FROM security_observations WHERE mint=? ORDER BY id LIMIT 1",
            (mint,),
        ).fetchone()
        self.assertEqual(tuple(retained), old_values)
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM security_observations WHERE mint=?", (mint,)
            ).fetchone()[0],
            2,
        )
        analysis_snapshot_id, _, _ = collector.write_snapshot(
            self.connection, mint, datetime.now(timezone.utc).isoformat(),
            [{
                "chainId": "solana",
                "baseToken": {"address": mint},
                "quoteToken": {"address": "quote-mint"},
                "pairAddress": "analysis-after-failure",
                "liquidity": {"usd": 5000},
            }],
        )
        self.connection.commit()
        analysis = load_token_analysis(
            self.connection, mint, analysis_snapshot_id
        )
        self.assertEqual(
            analysis["coverage"]["security_observation_status"], "failed"
        )
        self.assertIsNone(
            analysis["security_observation"]["total_holders"]
        )
        report_summary = rugcheck_report(self.connection)
        self.assertEqual(report_summary[2], 1)  # Legacy token_checks is one row per mint.
        self.assertEqual(report_summary[3], 1)  # Only the valid parse counts.

    def test_failed_attempt_error_details_persist_safely_without_replacing_success(self):
        report = {"mint": "fixture", "totalHolders": 125}
        good = self._snapshot(
            http_status=200,
            parse_status="valid",
            report=report,
            values=rugcheck_logger.report_values(report),
        )
        mint = good[0]
        response = _Response(
            403,
            {"error": "denied", "api_key": "do-not-persist-this"},
            headers={"content-type": "application/json", "authorization": "Bearer secret"},
        )
        with patch("app.rugcheck_logger.pace_request", return_value=1.0), patch(
            "app.rugcheck_logger.append_error"
        ):
            result = rugcheck_logger.fetch_report(
                _Client(response), mint, None
            )
        status, values, succeeded, _rate_limits, _request_at, decoded, parse_status, error_info = result
        self.assertEqual(status, 403)
        self.assertIsNone(values)
        self.assertFalse(succeeded)
        self.assertIsNone(decoded)  # Error body is not retained as a report.
        self.assertEqual(parse_status, "not_attempted")
        row = rugcheck_logger.make_check_row(
            {
                "mint": mint,
                "snapshot_id": 999,
                "ts": self.now,
                "liquidity_usd": 5000,
                "mcap": 10000,
            },
            status,
            values,
            decoded,
            parse_status,
            error_info,
        )
        self.connection.execute(rugcheck_logger.INSERT_SECURITY_OBSERVATION, row)
        stored = self.connection.execute(
            "SELECT error_category,error_details,report_json FROM "
            "security_observations WHERE snapshot_id=999"
        ).fetchone()
        self.assertEqual(stored["error_category"], "http_error")
        details = json.loads(stored["error_details"])
        self.assertEqual(details["http_status"], 403)
        self.assertEqual(details["reason_phrase"], "Forbidden")
        self.assertNotIn("authorization", details)
        self.assertNotIn("secret", stored["error_details"])
        self.assertNotIn("do-not-persist-this", stored["error_details"])
        self.assertIsNone(stored["report_json"])
        prior = self.connection.execute(
            "SELECT report_json FROM security_observations WHERE mint=? "
            "AND snapshot_id<>999 ORDER BY observed_at DESC LIMIT 1", (mint,)
        ).fetchone()
        self.assertIsNotNone(prior[0])

    def test_transport_timeout_and_invalid_json_are_classified_without_messages(self):
        class RaisingClient:
            def __init__(self, error):
                self.error = error

            def get(self, *_args, **_kwargs):
                raise self.error

        with patch("app.rugcheck_logger.pace_request", return_value=1.0), patch(
            "app.rugcheck_logger.append_error"
        ):
            timeout_result = rugcheck_logger.fetch_report(
                RaisingClient(__import__("httpx").TimeoutException(
                    "api_key=secret-value"
                )), "fixture-mint", None
            )
            connection_result = rugcheck_logger.fetch_report(
                RaisingClient(__import__("httpx").ConnectError(
                    "connection failed"
                )), "fixture-mint", None
            )
            unexpected_result = rugcheck_logger.fetch_report(
                RaisingClient(RuntimeError("authorization: Bearer private")),
                "fixture-mint", None,
            )
            invalid_result = rugcheck_logger.fetch_report(
                _Client(_Response(200, error=ValueError("Bearer hidden-value"))),
                "fixture-mint",
                None,
            )
        self.assertEqual(timeout_result[0], 0)
        self.assertEqual(timeout_result[7]["category"], "timeout")
        self.assertEqual(
            timeout_result[7]["details"]["exception_type"], "TimeoutException"
        )
        self.assertEqual(connection_result[7]["category"], "connection_error")
        self.assertEqual(unexpected_result[7]["category"], "request_exception")
        self.assertEqual(invalid_result[7]["category"], "invalid_json")
        invalid_row = rugcheck_logger.make_check_row(
            {"mint": "fixture-mint", "snapshot_id": 1001,
             "ts": self.now, "liquidity_usd": None, "mcap": None},
            *(
                invalid_result[0], invalid_result[1], invalid_result[5],
                invalid_result[6], invalid_result[7],
            ),
        )
        # Persisted details contain only the exception class, never its message.
        self.assertNotIn("hidden-value", str(timeout_result[7]))
        self.assertEqual(invalid_row["error_category"], "invalid_json")
        self.assertNotIn("hidden-value", invalid_row["error_details"])
        self.connection.execute(
            rugcheck_logger.INSERT_SECURITY_OBSERVATION, invalid_row
        )
        stored = self.connection.execute(
            "SELECT error_category,error_details FROM security_observations "
            "WHERE snapshot_id=1001"
        ).fetchone()
        self.assertEqual(stored["error_category"], "invalid_json")
        self.assertEqual(
            json.loads(stored["error_details"])["exception_type"], "ValueError"
        )
        self.assertNotIn(
            "secret-value",
            rugcheck_logger._sanitize_error_text(
                'authorization: Bearer abc; api_key=secret-value; '
                '"token":"private-token"'
            ),
        )
        self.assertNotIn(
            "abc",
            rugcheck_logger._sanitize_error_text("authorization: Bearer abc"),
        )
        self.assertNotIn(
            "private-token",
            rugcheck_logger._sanitize_error_text('"token":"private-token"'),
        )


class FinalRugCheckLiquidityTests(unittest.TestCase):
    def test_final_rugcheck_holder_warning_does_not_block(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            return_value={
                "http_status": 200,
                "succeeded": True,
                "report": {
                    "totalMarketLiquidity": 12000.0,
                    "risks": [
                        {"name": "Single holder ownership", "level": "warn"}
                    ],
                },
            },
        ) as fetch:
            result = callouts._final_rugcheck_liquidity_check(
                "mint", retry_attempt=True
            )

        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["action"], "allow")
        fetch.assert_called_once()

    def test_final_rugcheck_non_holder_warning_blocks(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            return_value={
                "http_status": 200,
                "succeeded": True,
                "report": {
                    "totalMarketLiquidity": 12000.0,
                    "risks": [
                        {"name": "Low amount of LP Providers", "level": "warn"}
                    ],
                },
            },
        ) as fetch:
            result = callouts._final_rugcheck_liquidity_check("mint")

        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["action"], "block")
        self.assertEqual(result["reason"], "final_rugcheck_warning_present")
        self.assertEqual(result["warn_risk_count"], 1)
        fetch.assert_called_once()

    def test_final_rugcheck_missing_risks_fails_closed(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            return_value={
                "http_status": 200,
                "succeeded": True,
                "report": {"totalMarketLiquidity": 12000.0},
            },
        ) as fetch:
            result = callouts._final_rugcheck_liquidity_check("mint")

        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["action"], "block")
        self.assertEqual(
            result["reason"], "final_rugcheck_risk_evidence_unavailable"
        )
        self.assertEqual(fetch.call_count, 3)

    def test_main_initial_check_below_6000_blocks_confirmation(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            return_value={
                "http_status": 200,
                "succeeded": True,
                "report": {"totalMarketLiquidity": 5999.99, "risks": []},
            },
        ):
            result = callouts._final_rugcheck_liquidity_check("mint")

        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["action"], "block")
        self.assertEqual(result["observed_value_usd"], 5999.99)
        self.assertEqual(result["required"]["value_usd"], 6000.0)
        self.assertEqual(result["source"], "totalMarketLiquidity")

    def test_main_initial_check_at_6000_schedules_11000_confirmation(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            return_value={
                "http_status": 200,
                "succeeded": True,
                "report": {"totalMarketLiquidity": 6000.0, "risks": []},
            },
        ) as fetch:
            result = callouts._final_rugcheck_liquidity_check("mint")

        self.assertEqual(result["status"], "RETRY")
        self.assertEqual(result["action"], "defer")
        self.assertEqual(result["observed_value_usd"], 6000.0)
        self.assertEqual(result["retry_after_seconds"], 15)
        self.assertEqual(result["required_on_retry"]["value_usd"], 11000.0)
        fetch.assert_called_once()

    def test_main_confirmation_at_11000_passes_inclusive_minimum(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            return_value={
                "http_status": 200,
                "succeeded": True,
                "report": {"totalMarketLiquidity": 11000.0, "risks": []},
            },
        ):
            result = callouts._final_rugcheck_liquidity_check(
                "mint", retry_attempt=True
            )

        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["required"]["operator"], ">=")
        self.assertEqual(result["required"]["value_usd"], 11000.0)

    def test_main_confirmation_below_11000_fails(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            return_value={
                "http_status": 200,
                "succeeded": True,
                "report": {"totalMarketLiquidity": 10999.99, "risks": []},
            },
        ):
            result = callouts._final_rugcheck_liquidity_check(
                "mint", retry_attempt=True
            )

        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["required"]["value_usd"], 11000.0)

    def test_test_only_initial_and_confirmation_thresholds_are_distinct(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            return_value={
                "http_status": 200,
                "succeeded": True,
                "report": {"totalMarketLiquidity": 6000.0, "risks": []},
            },
        ):
            initial = callouts._final_rugcheck_liquidity_check(
                "mint", metric_set="test_only"
            )
        self.assertEqual(initial["status"], "RETRY")
        self.assertEqual(initial["required_on_retry"]["value_usd"], 10000.0)

        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            return_value={
                "http_status": 200,
                "succeeded": True,
                "report": {"totalMarketLiquidity": 9999.99, "risks": []},
            },
        ):
            below_threshold = callouts._final_rugcheck_liquidity_check(
                "mint", retry_attempt=True, metric_set="test_only"
            )
        self.assertEqual(below_threshold["status"], "FAIL")
        self.assertEqual(below_threshold["required"]["value_usd"], 10000.0)

        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            return_value={
                "http_status": 200,
                "succeeded": True,
                "report": {"totalMarketLiquidity": 10000.0, "risks": []},
            },
        ):
            confirmation = callouts._final_rugcheck_liquidity_check(
                "mint", retry_attempt=True, metric_set="test_only"
            )
        self.assertEqual(confirmation["status"], "PASS")
        self.assertEqual(confirmation["required"]["value_usd"], 10000.0)

    def test_zero_final_liquidity_retries_immediately_once_then_blocks(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            side_effect=[
                {
                    "http_status": 200,
                    "succeeded": True,
                    "report": {"totalMarketLiquidity": 0, "risks": []},
                },
                {
                    "http_status": 200,
                    "succeeded": True,
                    "report": {"totalMarketLiquidity": 0, "risks": []},
                },
            ],
        ) as fetch:
            result = callouts._final_rugcheck_liquidity_check("mint")

        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["action"], "block")
        self.assertEqual(
            result["reason"],
            "final_rugcheck_liquidity_still_zero_after_retry",
        )
        self.assertEqual(result["attempts"], 2)
        fetch.assert_has_calls([
            call("mint", immediate=False),
            call("mint", immediate=True),
        ])

    def test_nonzero_zero_liquidity_retry_resumes_initial_threshold(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            side_effect=[
                {
                    "http_status": 200,
                    "succeeded": True,
                    "report": {"totalMarketLiquidity": 0, "risks": []},
                },
                {
                    "http_status": 200,
                    "succeeded": True,
                    "report": {"totalMarketLiquidity": 6000, "risks": []},
                },
            ],
        ) as fetch:
            result = callouts._final_rugcheck_liquidity_check("mint")

        self.assertEqual(result["status"], "RETRY")
        self.assertEqual(
            result["reason"], "final_rugcheck_confirmation_retry_required"
        )
        self.assertEqual(result["observed_value_usd"], 6000)
        self.assertEqual(result["required_on_retry"]["value_usd"], 11000)
        self.assertEqual(
            fetch.call_args_list,
            [
                call("mint", immediate=False),
                call("mint", immediate=True),
            ],
        )

    def test_zero_confirmation_read_retries_immediately_at_confirmation_threshold(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            side_effect=[
                {
                    "http_status": 200,
                    "succeeded": True,
                    "report": {"totalMarketLiquidity": 0, "risks": []},
                },
                {
                    "http_status": 200,
                    "succeeded": True,
                    "report": {"totalMarketLiquidity": 11000, "risks": []},
                },
            ],
        ) as fetch:
            result = callouts._final_rugcheck_liquidity_check(
                "mint", retry_attempt=True
            )

        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["required"]["value_usd"], 11000)
        self.assertEqual(
            fetch.call_args_list,
            [
                call("mint", immediate=False),
                call("mint", immediate=True),
            ],
        )

        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            side_effect=[
                {
                    "http_status": 200,
                    "succeeded": True,
                    "report": {"totalMarketLiquidity": 0, "risks": []},
                },
                {
                    "http_status": 200,
                    "succeeded": True,
                    "report": {"totalMarketLiquidity": 0, "risks": []},
                },
            ],
        ):
            second_zero = callouts._final_rugcheck_liquidity_check(
                "mint", retry_attempt=True
            )

        self.assertEqual(second_zero["status"], "FAIL")
        self.assertEqual(
            second_zero["reason"],
            "final_rugcheck_liquidity_still_zero_after_retry",
        )

    def test_unavailable_final_rugcheck_is_deferred_for_retry(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            return_value={
                "http_status": 503,
                "succeeded": False,
                "report": None,
                "error": {"category": "http_error"},
            },
        ):
            result = callouts._final_rugcheck_liquidity_check("mint")

        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["action"], "block")

    def test_final_check_without_liquidity_data_is_deferred_for_retry(self):
        with patch(
            "app.callouts._fetch_final_rugcheck_report",
            return_value={
                "http_status": 200,
                "succeeded": True,
                "report": {"risks": []},
            },
        ):
            result = callouts._final_rugcheck_liquidity_check("mint")

        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["action"], "block")


class SolanaTrackerExactPoolLiquidityTests(unittest.TestCase):
    def _snapshot(self, liquidity):
        observed_at = datetime.now(timezone.utc).isoformat()
        return {
            "mint": "mint",
            "target_token_mint": "mint",
            "pair_address": "pool",
            "market_source": "solana_tracker",
            "market_data_status": "complete",
            "pairing_status": "verified_exact_mint",
            "market_source_ts": observed_at,
            "eligibility_as_of": observed_at,
            "ts": observed_at,
            "liquidity_usd": liquidity,
        }

    def test_main_and_test_only_exact_pool_liquidity_thresholds(self):
        main_below = callouts._solana_tracker_exact_pool_liquidity_gate(
            self._snapshot(10999.99)
        )
        main_at_threshold = callouts._solana_tracker_exact_pool_liquidity_gate(
            self._snapshot(11000.0)
        )
        test_only_below = callouts._solana_tracker_exact_pool_liquidity_gate(
            self._snapshot(10999.99),
            callouts.TEST_ONLY_SOLANA_TRACKER_MIN_LIQUIDITY_USD,
        )
        test_only_at_threshold = callouts._solana_tracker_exact_pool_liquidity_gate(
            self._snapshot(11000.0),
            callouts.TEST_ONLY_SOLANA_TRACKER_MIN_LIQUIDITY_USD,
        )

        self.assertEqual(main_below["status"], "FAIL")
        self.assertEqual(main_below["required"]["value_usd"], 11000.0)
        self.assertEqual(main_at_threshold["status"], "PASS")
        self.assertEqual(test_only_below["status"], "FAIL")
        self.assertEqual(test_only_below["required"]["value_usd"], 11000.0)
        self.assertEqual(test_only_at_threshold["status"], "PASS")


if __name__ == "__main__":
    unittest.main()
