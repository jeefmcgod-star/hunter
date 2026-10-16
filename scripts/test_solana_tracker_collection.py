import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from app.db import connect
from app.providers.solana_tracker import SolanaTrackerError
from app.solana_tracker_collection import (
    TOKEN_INFO_INTERVAL_SECONDS,
    TOKEN_INFO_RETRY_SECONDS,
    SolanaTrackerCollectionWorker,
    _token_authority_evidence,
)


class FakeSolanaTrackerClient:
    def __init__(self):
        self.calls = []
        self.latest_payload = []
        self.latest_error = None
        self.token_info_error = None
        self.token_info_payload = {
            "token": {"mint": "mint-1"},
            "pools": [{
                "poolId": "pool-1",
                "tokenAddress": "mint-1",
                "security": {
                    "mintAuthority": None,
                    "freezeAuthority": None,
                },
            }],
            "risk": {
                "fees": {"total": 12.5, "network": 2},
                "bundlers": {
                    "count": 3, "totalBalance": 2500,
                    "totalPercentage": 8.25,
                    "wallets": [{"address": "wallet-1", "percentage": 8.25}],
                },
            },
        }

    def get_latest_tokens(self, page=1):
        self.calls.append(("latest", page))
        if self.latest_error is not None:
            raise self.latest_error
        return self.latest_payload

    def get_token_info(self, mint):
        self.calls.append(("token_info", mint))
        if self.token_info_error is not None:
            raise self.token_info_error
        return self.token_info_payload





class SolanaTrackerCollectionTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "hunter.db"
        self.now = datetime(2026, 10, 15, 3, 0, tzinfo=timezone.utc)
        self.mint = "mint-1"
        connection = connect(self.db_path)
        connection.execute(
            """INSERT INTO candidates
            (mint,first_seen_at,last_pool_seen_at)
            VALUES (?,?,?)""",
            (self.mint, self.now.isoformat(), self.now.isoformat()),
        )
        cursor = connection.execute(
            """INSERT INTO snapshots
            (mint,ts,market_source_ts,found,pair_address,market_cap_usd,
             has_social,pairing_status,target_token_mint)
            VALUES (?,?,?,1,'pool-1',25000,1,'verified_exact_mint',?)""",
            (self.mint, self.now.isoformat(), self.now.isoformat(), self.mint),
        )
        self.snapshot_id = cursor.lastrowid
        self._insert_lifecycle(connection, self.snapshot_id, self.now)
        connection.commit()
        connection.close()
        self.api = FakeSolanaTrackerClient()
        self.worker = SolanaTrackerCollectionWorker(
            self.api,
            db_path=self.db_path,
            pool_limit=1,
        )

    def tearDown(self):
        self.temp_dir.cleanup()

    def _insert_lifecycle(
        self, connection, snapshot_id, observed_at, status="MIGRATED_CONFIRMED",
        mint=None,
    ):
        mint = mint or self.mint
        evidence = {
            "pumpportal_migration_event": status == "MIGRATED_CONFIRMED",
            "received_at": observed_at.isoformat(),
            "event": {
                "txType": "migrate",
                "mint": mint,
                "signature": "signature",
                "pool": "pool-1",
            } if status == "MIGRATED_CONFIRMED" else None,
        }
        connection.execute(
            """INSERT INTO token_lifecycle_observations
            (snapshot_id,mint,launchpad,status,observed_at,source,
             migration_signature,destination_pool,evidence_json)
            VALUES (?,?,?,?,?,'pumpportal',?,?,?)""",
            (
                snapshot_id,
                mint,
                "pump.fun",
                status,
                observed_at.isoformat(),
                "signature" if status == "MIGRATED_CONFIRMED" else None,
                "pool-1" if status == "MIGRATED_CONFIRMED" else None,
                json.dumps(evidence),
            ),
        )

    def test_collects_only_token_info_for_eligible_migrated_tokens(self):
        result = self.worker.collect_once(now=self.now)

        self.assertEqual(
            result,
            {
                "eligible_tokens": 1,
                "discovery_requests": 1,
                "discovery_status": "completed",
                "discovery_records": 0,
                "discovery_candidates_added": 0,
                "token_info_requests": 1,
                "token_info_failures": 0,
            },
        )
        self.assertEqual(
            self.api.calls,
            [("latest", 1), ("token_info", self.mint)],
        )
        connection = sqlite3.connect(self.db_path)
        row = connection.execute(
            """SELECT mint,snapshot_id,status,risk_fee_total,risk_fees_json,
                      authority_status,authority_evidence_json,bundler_status,
                      bundler_count,bundler_total_percentage,risk_bundlers_json
            FROM solana_tracker_token_info_observations"""
        ).fetchone()
        scheduled = connection.execute(
            """SELECT last_attempt_at,next_attempt_at
            FROM solana_tracker_token_info_schedule WHERE mint=?""",
            (self.mint,),
        ).fetchone()
        connection.close()
        self.assertEqual(row[:4], (self.mint, self.snapshot_id, "success", 12.5))
        self.assertEqual(json.loads(row[4]), {"total": 12.5, "network": 2})
        self.assertEqual(row[7:10], ("observed", 3, 8.25))
        self.assertEqual(json.loads(row[10])["wallets"][0]["address"], "wallet-1")
        authority = json.loads(row[6])
        self.assertEqual(row[5], "valid")
        self.assertEqual(
            {
                name: authority["fields"][name]["status"]
                for name in ("mint_authority", "freeze_authority")
            },
            {"mint_authority": "absent", "freeze_authority": "absent"},
        )
        self.assertEqual(scheduled[0], self.now.isoformat())
        self.assertEqual(
            scheduled[1],
            (self.now + timedelta(seconds=TOKEN_INFO_INTERVAL_SECONDS)).isoformat(),
        )

    def test_authority_parser_fails_closed_for_missing_or_malformed_fields(self):
        base = {
            "token": {"mint": "mint-1"},
            "pools": [{
                "poolId": "pool-1",
                "tokenAddress": "mint-1",
                "security": {
                    "mintAuthority": None,
                    "freezeAuthority": None,
                },
            }],
        }
        missing = {
            **base,
            "pools": [{
                **base["pools"][0],
                "security": {"mintAuthority": None},
            }],
        }
        malformed = {
            **base,
            "pools": [{
                **base["pools"][0],
                "security": {
                    "mintAuthority": {"unexpected": "shape"},
                    "freezeAuthority": None,
                },
            }],
        }
        mismatched = {
            **base,
            "token": {"mint": "different-mint"},
        }
        for payload in (missing, malformed, mismatched):
            with self.subTest(payload=payload):
                evidence = _token_authority_evidence(payload, "mint-1")
                self.assertEqual(evidence["status"], "unknown")
                self.assertTrue(
                    any(
                        field["status"] == "unknown"
                        for field in evidence["fields"].values()
                    )
                )

    def test_conflicting_pool_authority_values_remain_unknown(self):
        authority_address = "11111111111111111111111111111111"
        evidence = _token_authority_evidence(
            {
                "token": {"mint": "mint-1"},
                "pools": [
                    {
                        "poolId": "pool-1",
                        "tokenAddress": "mint-1",
                        "security": {
                            "mintAuthority": None,
                            "freezeAuthority": None,
                        },
                    },
                    {
                        "poolId": "pool-2",
                        "tokenAddress": "mint-1",
                        "security": {
                            "mintAuthority": authority_address,
                            "freezeAuthority": None,
                        },
                    },
                ],
            },
            "mint-1",
        )
        self.assertEqual(evidence["status"], "unknown")
        self.assertEqual(
            evidence["fields"]["mint_authority"]["status"], "unknown"
        )
        self.assertEqual(
            evidence["fields"]["freeze_authority"]["status"], "absent"
        )

    def test_excluded_mint_is_not_eligible_for_token_info(self):
        connection = connect(self.db_path)
        connection.execute(
            """INSERT INTO candidate_tracking_exclusions
            (mint,excluded_at,snapshot_id,failed_criteria_json)
            VALUES (?,?,?,?)""",
            (self.mint, self.now.isoformat(), self.snapshot_id, "{}"),
        )
        connection.commit()
        eligible = self.worker._eligible_tokens(connection, self.now)
        connection.close()

        self.assertEqual(eligible, [])

    def test_unmigrated_unsocial_low_cap_and_unverified_pairs_are_not_requested(self):
        connection = connect(self.db_path)
        for index, updates in enumerate((
            {"status": "CURVE_ACTIVE"},
            {"status": "MIGRATED_CONFIRMED", "has_social": 0},
            {"status": "MIGRATED_CONFIRMED", "market_cap_usd": 19_999},
            {"status": "MIGRATED_CONFIRMED", "pairing_status": "unverified"},
        ), start=2):
            mint = f"mint-{index}"
            connection.execute(
                "INSERT INTO candidates(mint,first_seen_at) VALUES (?,?)",
                (mint, self.now.isoformat()),
            )
            columns = {
                "mint": mint,
                "ts": (self.now + timedelta(seconds=index)).isoformat(),
                "market_source_ts": (self.now + timedelta(seconds=index)).isoformat(),
                "found": 1,
                "pair_address": f"pool-{index}",
                "market_cap_usd": 25_000,
                "has_social": 1,
                "pairing_status": "verified_exact_mint",
                "target_token_mint": mint,
            }
            columns.update({k: v for k, v in updates.items() if k != "status"})
            cursor = connection.execute(
                """INSERT INTO snapshots
                (mint,ts,market_source_ts,found,pair_address,market_cap_usd,
                 has_social,pairing_status,target_token_mint)
                VALUES (:mint,:ts,:market_source_ts,:found,:pair_address,
                        :market_cap_usd,:has_social,:pairing_status,
                        :target_token_mint)""",
                columns,
            )
            self._insert_lifecycle(
                connection,
                cursor.lastrowid,
                self.now + timedelta(seconds=index),
                status=updates["status"],
                mint=mint,
            )
        connection.commit()
        connection.close()

        result = self.worker.collect_once(now=self.now + timedelta(minutes=1))

        self.assertEqual(result["eligible_tokens"], 1)
        self.assertEqual(result["token_info_requests"], 1)
        self.assertEqual(
            [call for call in self.api.calls if call[0] == "token_info"],
            [("token_info", self.mint)],
        )

    def test_successful_requests_are_limited_to_daily_interval(self):
        self.worker.collect_once(now=self.now)
        before_due = self.worker.collect_once(now=self.now + timedelta(hours=23))
        next_day = self.now + timedelta(days=1)
        connection = connect(self.db_path)
        connection.execute(
            "UPDATE snapshots SET ts=?,market_source_ts=? WHERE id=?",
            (next_day.isoformat(), next_day.isoformat(), self.snapshot_id),
        )
        connection.execute(
            """UPDATE token_lifecycle_observations
            SET observed_at=?,evidence_json=json_set(
                evidence_json,'$.received_at',?
            ) WHERE snapshot_id=?""",
            (next_day.isoformat(), next_day.isoformat(), self.snapshot_id),
        )
        connection.commit()
        connection.close()
        due = self.worker.collect_once(now=next_day)

        self.assertEqual(before_due["token_info_requests"], 0)
        self.assertEqual(due["token_info_requests"], 1)
        self.assertEqual(
            [call[0] for call in self.api.calls].count("token_info"),
            2,
        )

    def test_failed_request_retries_after_one_hour(self):
        self.api.token_info_error = SolanaTrackerError("temporary failure")
        first = self.worker.collect_once(now=self.now)
        too_soon = self.worker.collect_once(now=self.now + timedelta(minutes=59))
        self.api.token_info_error = None
        retry = self.worker.collect_once(now=self.now + timedelta(hours=1))

        self.assertEqual(first["token_info_failures"], 1)
        self.assertEqual(too_soon["token_info_requests"], 0)
        self.assertEqual(retry["token_info_requests"], 1)
        self.assertEqual(TOKEN_INFO_RETRY_SECONDS, 60 * 60)
        connection = sqlite3.connect(self.db_path)
        statuses = connection.execute(
            """SELECT status FROM solana_tracker_token_info_observations
            ORDER BY id"""
        ).fetchall()
        connection.close()
        self.assertEqual(statuses, [("failed",), ("success",)])

    def test_invalid_fee_payload_counts_as_failure_and_retries(self):
        self.api.token_info_payload = {"risk": {"fees": {"total": "unknown"}}}
        result = self.worker.collect_once(now=self.now)
        self.assertEqual(result["token_info_failures"], 1)
        connection = sqlite3.connect(self.db_path)
        row = connection.execute(
            """SELECT status,risk_fee_total,error
            FROM solana_tracker_token_info_observations"""
        ).fetchone()
        connection.close()
        self.assertEqual(row[0], "invalid_response")
        self.assertIsNone(row[1])
        self.assertIn("token mint", row[2])

    def test_latest_tokens_discovery_adds_candidates_and_pool_metadata(self):
        new_mint = "So11111111111111111111111111111111111111112"
        self.api.latest_payload = [
            {
                "token": {"mint": new_mint, "symbol": "SOL"},
                "pools": [{"poolId": "pool-new", "marketCap": {"usd": 12000.0}}],
            }
        ]

        result = self.worker.discover_if_due(now=self.now)

        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["records_returned"], 1)
        self.assertEqual(result["candidates_added"], 1)
        connection = sqlite3.connect(self.db_path)
        candidate = connection.execute(
            """SELECT symbol,first_mcap,last_pool_seen_at
            FROM candidates WHERE mint=?""",
            (new_mint,),
        ).fetchone()
        pool = connection.execute(
            "SELECT mint FROM pools WHERE pool_address='pool-new'"
        ).fetchone()
        connection.close()
        self.assertEqual(candidate[:2], ("SOL", 12000.0))
        self.assertEqual(candidate[2], self.now.isoformat())
        self.assertEqual(pool, (new_mint,))

    def test_latest_tokens_discovery_does_not_restore_excluded_mint(self):
        excluded_mint = "So11111111111111111111111111111111111111112"
        connection = connect(self.db_path)
        connection.execute(
            "INSERT INTO candidates(mint,first_seen_at) VALUES (?,?)",
            (excluded_mint, self.now.isoformat()),
        )
        connection.execute(
            """INSERT INTO candidate_tracking_exclusions
            (mint,excluded_at,snapshot_id,failed_criteria_json)
            VALUES (?,?,?,?)""",
            (excluded_mint, self.now.isoformat(), self.snapshot_id, "{}"),
        )
        connection.commit()
        connection.close()
        self.api.latest_payload = [
            {
                "token": {"mint": excluded_mint, "symbol": "SOL"},
                "pools": [{"poolId": "pool-excluded"}],
            }
        ]

        result = self.worker.discover_if_due(now=self.now)

        self.assertEqual(result["candidates_added"], 0)
        connection = sqlite3.connect(self.db_path)
        pool = connection.execute(
            "SELECT 1 FROM pools WHERE pool_address='pool-excluded'"
        ).fetchone()
        connection.close()
        self.assertIsNone(pool)

    def test_discovery_is_rate_limited_and_budget_rejections_are_not_http_requests(self):
        first = self.worker.discover_if_due(now=self.now)
        second = self.worker.discover_if_due(now=self.now + timedelta(minutes=29))
        self.api.latest_error = SolanaTrackerError(
            "Solana Tracker monthly request budget is exhausted."
        )
        rejected = self.worker.discover_if_due(now=self.now + timedelta(minutes=31))

        self.assertEqual(first["requests"], 1)
        self.assertEqual(second["status"], "not_due")
        self.assertEqual(second["requests"], 0)
        self.assertEqual(rejected["requests"], 0)
        self.assertEqual(rejected["status"], "failed")

    def test_discovery_429_retry_after_overrides_normal_interval(self):
        self.api.latest_error = SolanaTrackerError(
            "rate limited",
            http_status=429,
            retry_after_seconds=120,
        )

        first = self.worker.discover_if_due(now=self.now)
        before_retry = self.worker.discover_if_due(
            now=self.now + timedelta(seconds=119)
        )
        retry = self.worker.discover_if_due(
            now=self.now + timedelta(seconds=120)
        )

        self.assertEqual(first["status"], "failed")
        self.assertEqual(before_retry["status"], "not_due")
        self.assertEqual(retry["status"], "failed")
        self.assertEqual([call[0] for call in self.api.calls].count("latest"), 2)

    def test_token_info_429_retry_after_overrides_normal_interval(self):
        self.api.token_info_error = SolanaTrackerError(
            "rate limited",
            http_status=429,
            retry_after_seconds=120,
        )

        first = self.worker.collect_once(now=self.now)
        before_retry = self.worker.collect_once(
            now=self.now + timedelta(seconds=119)
        )
        retry = self.worker.collect_once(
            now=self.now + timedelta(seconds=120)
        )

        self.assertEqual(first["token_info_failures"], 1)
        self.assertEqual(before_retry["token_info_requests"], 0)
        self.assertEqual(retry["token_info_failures"], 1)
        self.assertEqual(
            [call[0] for call in self.api.calls].count("token_info"),
            2,
        )


if __name__ == "__main__":
    unittest.main()
