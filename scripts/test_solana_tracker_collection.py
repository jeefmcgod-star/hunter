import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from app import callouts
from app.db import (
    SQLITE_RUNTIME_BUSY_TIMEOUT_MS,
    connect as connect_hunter_database,
    initialize_callout_schema,
    initialize_pumpportal_schema,
)
from app.providers.solana_tracker import SolanaTrackerError
from app.solana_tracker_collection import (
    CALLOUT_WATCH_INTERVAL_SECONDS,
    MAX_CALLOUT_WATCH_TOKEN_INFO_ATTEMPTS_PER_MINT,
    MAX_MIGRATION_POOL_STATS_FAILURES,
    RUGCHECK_RECHECK_SECONDS,
    SolanaTrackerCollectionWorker,
    _search_fee_result,
    _token_authority_evidence,
    _token_profile_metadata,
)


def connect(path):
    initialized = connect_hunter_database(path)
    initialized.close()
    schema_connection = sqlite3.connect(path)
    initialize_callout_schema(schema_connection)
    schema_connection.commit()
    schema_connection.close()
    return sqlite3.connect(
        path, timeout=SQLITE_RUNTIME_BUSY_TIMEOUT_MS / 1000
    )


class FakeSolanaTrackerClient:
    def __init__(self):
        self.calls = []
        self.latest_payload = []
        self.latest_error = None
        self.token_info_error = None
        self.pool_stats_error = None
        self.pool_stats_payload = {}
        self.token_info_payload = {
            "token": {
                "mint": "mint-1",
                "name": "Test Token",
                "symbol": "TEST",
                "description": "Provider profile description.",
                "image": "https://cdn.example/test.png",
                "strictSocials": {
                    "twitter": "https://x.com/test?tracking=ignored",
                    "telegram": {"url": "https://t.me/test"},
                    "website": "http://insecure.example/test",
                    "invalid": "https://user:pass@example.com/test",
                },
            },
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
        self.search_payload = {
            "status": "success",
            "data": [{"mint": "mint-1", "fees": {"total": 3.0}}],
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

    def search_tokens(self, query, *, max_fees_total=None, limit=100):
        self.calls.append(("search", query, max_fees_total, limit))
        return self.search_payload

    def get_pool_stats(self, mint, pool_id):
        self.calls.append(("pool_stats", mint, pool_id))
        if self.pool_stats_error is not None:
            raise self.pool_stats_error
        return self.pool_stats_payload





class SolanaTrackerCollectionTests(unittest.TestCase):
    def test_premigration_search_fee_floor_is_inclusive_at_2_5_sol(self):
        mint = "TrackedMint"
        passed, total, _ = _search_fee_result(
            {"data": [{"mint": mint, "fees": {"total": 2.5}}]},
            mint,
            minimum_fees_sol=2.5,
        )
        rejected, rejected_total, _ = _search_fee_result(
            {"data": [{"mint": mint, "fees": {"total": 2.499}}]},
            mint,
            minimum_fees_sol=2.5,
        )

        self.assertEqual((passed, total), ("passed", 2.5))
        self.assertEqual((rejected, rejected_total), ("rejected", 2.499))

    def test_callout_watch_does_not_spend_solana_tracker_requests(self):
        self.assertEqual(CALLOUT_WATCH_INTERVAL_SECONDS, 60 * 60)
        self.assertEqual(MAX_CALLOUT_WATCH_TOKEN_INFO_ATTEMPTS_PER_MINT, 0)

    def test_unsupported_pre_migration_cluster_evidence_is_not_required(self):
        with (
            patch(
                "app.callouts._rug_risk_gate",
                return_value={"status": "PASS"},
            ),
            patch(
                "app.callouts._premigration_single_cluster_gate",
                return_value={
                    "status": "UNSUPPORTED",
                    "reason": "rugcheck_cluster_share_schema_not_verified",
                },
            ),
        ):
            gate = callouts._premigration_rug_gate(
                None, {"mint": "mint-1", "ts": "2026-01-01T00:00:00+00:00"}
            )

        self.assertEqual(gate["status"], "PASS")
        self.assertEqual(
            gate["single_cluster_concentration_gate"]["status"],
            "NOT_REQUIRED",
        )
        self.assertEqual(
            gate["single_cluster_concentration_gate"]["evidence_status"],
            "UNSUPPORTED",
        )
        self.assertEqual(
            gate["single_cluster_concentration_gate"]["evidence_reason"],
            "rugcheck_cluster_share_schema_not_verified",
        )

    def test_pre_migration_hard_rugcheck_fail_is_not_relaxed(self):
        with patch(
            "app.callouts._rug_risk_gate",
            return_value={
                "status": "FAIL",
                "reasons": ["rugcheck_reports_danger_level_risks"],
            },
        ) as risk_gate:
            gate = callouts._premigration_rug_gate(
                None, {"mint": "mint-1", "ts": "2026-01-01T00:00:00+00:00"}
            )

        self.assertEqual(gate["status"], "FAIL")
        risk_gate.assert_called_once()

    def test_migration_market_data_uses_one_request_per_endpoint(self):
        self.assertEqual(MAX_MIGRATION_POOL_STATS_FAILURES, 1)

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "hunter.db"
        # Leave a small future margin so the worker's real request-completion
        # timestamps remain before the deterministic simulated retry times.
        self.now = (
            datetime.now(timezone.utc) + timedelta(seconds=10)
        ).replace(microsecond=0)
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
        self.rugcheck_gate_patch = patch(
            "app.callouts._rug_risk_gate", return_value={"status": "PASS"}
        )
        self.rugcheck_gate_patch.start()
        self.worker = SolanaTrackerCollectionWorker(
            self.api,
            db_path=self.db_path,
            pool_limit=1,
        )

    def tearDown(self):
        self.rugcheck_gate_patch.stop()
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
                "signature": f"signature-{mint}",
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
                f"signature-{mint}" if status == "MIGRATED_CONFIRMED" else None,
                "pool-1" if status == "MIGRATED_CONFIRMED" else None,
                json.dumps(evidence),
            ),
        )

    def _insert_migration_job(
        self, connection, event_id, *, mint=None, received_at=None,
        pool="pump-amm",
    ):
        mint = mint or self.mint
        received_at = received_at or self.now
        signature = f"{event_id}-signature"
        event = {
            "txType": "migrate",
            "mint": mint,
            "signature": signature,
            "pool": pool,
        }
        connection.execute(
            """INSERT INTO pumpportal_migration_event_inbox
            (event_id,signature,mint,pool,received_at,event_json,processing_status)
            VALUES (?,?,?,?,?,?,'associated')""",
            (
                event_id, signature, mint, pool, received_at.isoformat(),
                json.dumps(event),
            ),
        )
        connection.execute(
            """INSERT INTO migration_enrichment_jobs
            (event_id,mint,pool,event_received_at,created_at,updated_at)
            VALUES (?,?,?,?,?,?)""",
            (
                event_id, mint, pool, received_at.isoformat(),
                received_at.isoformat(), received_at.isoformat(),
            ),
        )

    def _insert_premigration_job(
        self, connection, event_id="create-signature", *,
        mint=None, received_at=None,
    ):
        mint = mint or self.mint
        received_at = (received_at or self.now).isoformat()
        connection.execute(
            """INSERT INTO pumpportal_token_creation_event_inbox
            (event_id,mint,received_at,event_json,processing_status)
            VALUES (?,?,?,?, 'candidate_saved')""",
            (
                event_id,
                mint,
                received_at,
                json.dumps({
                    "txType": "create",
                    "mint": mint,
                    "signature": event_id,
                }),
            ),
        )
        connection.execute(
            """INSERT INTO migration_enrichment_jobs
            (event_id,mint,event_received_at,search_status,search_fee_total,
             search_data_received_at,created_at,updated_at)
            VALUES (?,?,?,'complete',2.5,?,?,?)""",
            (
                f"pre:{event_id}",
                mint,
                received_at,
                received_at,
                received_at,
                received_at,
            ),
        )
        connection.execute(
            """INSERT INTO pumpportal_curve_tracking
            (mint,created_at,updated_at)
            VALUES (?,?,?)""",
            (mint, received_at, received_at),
        )

    def test_premigration_token_info_rejects_below_market_or_liquidity_floor(self):
        pair = {
            "pairAddress": "pre-pool",
            "baseToken": {"address": self.mint},
            "marketCap": 7_999,
            "priceUsd": 0.01,
            "liquidity": {"usd": 9_000},
        }
        connection = connect(self.db_path)
        self._insert_premigration_job(connection)
        connection.commit()
        connection.close()

        with (
            patch(
                "app.callouts._premigration_rug_gate",
                return_value={"status": "PASS"},
            ),
            patch(
                "app.callouts._premigration_token_age_gate",
                return_value={"status": "PASS"},
            ),
            patch(
                "app.solana_tracker_collection._solana_tracker_market_pair",
                return_value=pair,
            ),
            patch(
                "app.collector.write_snapshot",
                return_value=(999, "pre-pool", True),
            ),
            patch(
                "app.solana_tracker_collection.enqueue_latest_callout_recheck"
            ),
        ):
            failures, requested = self.worker._request_premigration_token_info(
                [{
                    "event_id": "pre:create-signature",
                    "creation_event_id": "create-signature",
                    "mint": self.mint,
                    "premigration_pending": True,
                }],
                self.now,
            )

        connection = connect(self.db_path)
        try:
            statuses = connection.execute(
                """SELECT fee_status,dex_status
                FROM migration_enrichment_jobs
                WHERE event_id='pre:create-signature'"""
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual((failures, requested), (1, 0))
        self.assertEqual(statuses, ("rejected", "rejected"))
        self.assertFalse(any(
            call[0] == "pool_stats" for call in self.api.calls
        ))

    def test_premigration_token_info_accepts_market_and_liquidity_floors(self):
        pair = {
            "pairAddress": "pre-pool",
            "baseToken": {"address": self.mint},
            "marketCap": 8_000,
            "priceUsd": 0.01,
            "liquidity": {"usd": 9_000},
        }
        connection = connect(self.db_path)
        self._insert_premigration_job(connection)
        connection.commit()
        connection.close()

        with (
            patch(
                "app.callouts._premigration_rug_gate",
                return_value={"status": "PASS"},
            ),
            patch(
                "app.callouts._premigration_token_age_gate",
                return_value={"status": "PASS"},
            ),
            patch(
                "app.solana_tracker_collection._solana_tracker_market_pair",
                return_value=pair,
            ),
            patch(
                "app.collector.write_snapshot",
                return_value=(999, "pre-pool", True),
            ),
            patch(
                "app.solana_tracker_collection.enqueue_latest_callout_recheck"
            ),
        ):
            failures, requested = self.worker._request_premigration_token_info(
                [{
                    "event_id": "pre:create-signature",
                    "creation_event_id": "create-signature",
                    "mint": self.mint,
                    "premigration_pending": True,
                }],
                self.now,
            )

        self.assertEqual((failures, requested), (0, 1))
        self.assertEqual(
            [call[0] for call in self.api.calls],
            ["token_info", "pool_stats"],
        )

    def test_premigration_search_defers_until_required_evidence_is_ready(self):
        connection = connect(self.db_path)
        self._insert_premigration_job(connection)
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET search_status='pending',search_fee_total=NULL,
                search_data_received_at=NULL
            WHERE event_id='pre:create-signature'"""
        )
        connection.commit()
        connection.close()

        with (
            patch(
                "app.callouts._premigration_rug_gate",
                return_value={"status": "PASS"},
            ),
            patch(
                "app.callouts._premigration_token_age_gate",
                return_value={
                    "status": "UNSUPPORTED",
                    "reason": "verified_exact_mint_creation_time_missing",
                },
            ),
        ):
            requested = self.worker._request_premigration_search(
                [{
                    "event_id": "pre:create-signature",
                    "mint": self.mint,
                    "search_pending": True,
                }],
                self.now,
            )

        connection = connect(self.db_path)
        try:
            row = connection.execute(
                """SELECT search_status,search_next_attempt_at,
                          search_last_error,fee_status,dex_status,holder_status
                FROM migration_enrichment_jobs
                WHERE event_id='pre:create-signature'"""
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(requested, 0)
        self.assertEqual(row[0], "pending")
        self.assertGreater(
            datetime.fromisoformat(row[1]),
            self.now,
        )
        self.assertIn("verified_exact_mint_creation_time_missing", row[2])
        self.assertEqual(tuple(row[3:]), ("pending", "pending", "pending"))
        self.assertEqual(self.api.calls, [])

    def test_premigration_search_retries_after_creation_time_is_verified(self):
        connection = connect(self.db_path)
        self._insert_premigration_job(connection)
        connection.execute(
            """UPDATE migration_enrichment_jobs SET search_status='pending'
            WHERE event_id='pre:create-signature'"""
        )
        connection.commit()
        connection.close()

        with (
            patch(
                "app.callouts._premigration_rug_gate",
                return_value={"status": "PASS"},
            ),
            patch(
                "app.callouts._premigration_token_age_gate",
                side_effect=[
                    {
                        "status": "UNSUPPORTED",
                        "reason": "verified_exact_mint_creation_time_missing",
                    },
                    {"status": "PASS"},
                ],
            ),
        ):
            requested = self.worker._request_premigration_search(
                [{
                    "event_id": "pre:create-signature",
                    "mint": self.mint,
                    "search_pending": True,
                }],
                self.now,
            )

        connection = connect(self.db_path)
        try:
            connection.execute(
                """UPDATE migration_enrichment_jobs
                SET search_next_attempt_at=?
                WHERE event_id='pre:create-signature'""",
                (self.now.isoformat(),),
            )
            connection.commit()
        finally:
            connection.close()

        with (
            patch(
                "app.callouts._premigration_rug_gate",
                return_value={"status": "PASS"},
            ),
            patch(
                "app.callouts._premigration_token_age_gate",
                return_value={"status": "PASS"},
            ),
        ):
            retry_requested = self.worker._request_premigration_search(
                [{
                    "event_id": "pre:create-signature",
                    "mint": self.mint,
                    "search_pending": True,
                }],
                self.now,
            )

        connection = connect(self.db_path)
        try:
            row = connection.execute(
                """SELECT search_status,search_next_attempt_at,
                          fee_status,dex_status,holder_status
                FROM migration_enrichment_jobs
                WHERE event_id='pre:create-signature'"""
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(requested, 0)
        self.assertEqual(retry_requested, 1)
        self.assertEqual(
            row,
            (
                "complete", None, "pending", "pending", "pending",
            ),
        )
        self.assertEqual(self.api.calls[0][0], "search")

    def test_restores_recent_jobs_rejected_before_creation_time_was_verified(self):
        connection = connect(self.db_path)
        eligible_mint = self.mint
        stale_mint = "mint-stale"
        migrated_mint = "mint-migrated"
        self._insert_premigration_job(
            connection, "eligible-create", mint=eligible_mint
        )
        self._insert_premigration_job(
            connection,
            "stale-create",
            mint=stale_mint,
            received_at=self.now - timedelta(minutes=61),
        )
        self._insert_premigration_job(
            connection, "migrated-create", mint=migrated_mint
        )
        connection.execute(
            "UPDATE pumpportal_curve_tracking SET migration_seen=1 WHERE mint=?",
            (migrated_mint,),
        )
        for mint, block_time in (
            (eligible_mint, self.now - timedelta(minutes=5)),
            (stale_mint, self.now - timedelta(minutes=61)),
            (migrated_mint, self.now - timedelta(minutes=5)),
        ):
            connection.execute(
                """INSERT INTO mint_creation_observations
                (mint,signature,observed_at,block_time,verification_status,
                 evidence_json)
                VALUES (?,?,?,?,'verified','{}')""",
                (
                    mint, f"verified-{mint}", self.now.isoformat(),
                    block_time.isoformat(),
                ),
            )
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET search_status='rejected',search_attempt_count=0,
                search_first_request_at=NULL,
                search_last_error=
                    'premigration_rugcheck_unsupported:'
                    || 'verified_exact_mint_creation_time_missing',
                fee_status='skipped_eligibility',
                dex_status='skipped_eligibility',
                holder_status='skipped_eligibility'
            WHERE event_id IN ('pre:eligible-create',
                               'pre:stale-create',
                               'pre:migrated-create')"""
        )
        connection.commit()
        connection.close()

        restored = self.worker._restore_verified_premigration_jobs(self.now)

        connection = connect(self.db_path)
        try:
            statuses = connection.execute(
                """SELECT event_id,search_status,fee_status,dex_status,
                          holder_status
                FROM migration_enrichment_jobs
                WHERE event_id IN ('pre:eligible-create',
                                   'pre:stale-create',
                                   'pre:migrated-create')
                ORDER BY event_id"""
            ).fetchall()
        finally:
            connection.close()

        self.assertEqual(restored, 1)
        self.assertEqual(
            [tuple(row) for row in statuses],
            [
                (
                    "pre:eligible-create", "pending", "pending", "pending",
                    "pending",
                ),
                (
                    "pre:migrated-create", "rejected",
                    "skipped_eligibility", "skipped_eligibility",
                    "skipped_eligibility",
                ),
                (
                    "pre:stale-create", "rejected",
                    "skipped_eligibility", "skipped_eligibility",
                    "skipped_eligibility",
                ),
            ],
        )

    def test_premigration_search_discards_failed_candidates_and_keeps_scanning(self):
        connection = connect(self.db_path)
        self._insert_premigration_job(connection)
        second_event_id = "create-signature-2"
        received_at = self.now.isoformat()
        connection.execute(
            """INSERT INTO pumpportal_token_creation_event_inbox
            (event_id,mint,received_at,event_json,processing_status)
            VALUES (?,?,?,?,'candidate_saved')""",
            (
                second_event_id, self.mint, received_at,
                json.dumps({
                    "txType": "create",
                    "mint": self.mint,
                    "signature": second_event_id,
                }),
            ),
        )
        connection.execute(
            """INSERT INTO migration_enrichment_jobs
            (event_id,mint,event_received_at,search_status,created_at,updated_at)
            VALUES (?,?,?,'pending',?,?)""",
            (
                f"pre:{second_event_id}", self.mint, received_at,
                received_at, received_at,
            ),
        )
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET search_status='pending',search_fee_total=NULL,
                search_data_received_at=NULL
            WHERE event_id='pre:create-signature'"""
        )
        connection.commit()
        connection.close()

        with (
            patch(
                "app.callouts._premigration_rug_gate",
                side_effect=[
                    {
                        "status": "FAIL",
                        "reasons": ["rugcheck_reports_danger_level_risks"],
                    },
                    {"status": "PASS"},
                ],
            ),
            patch(
                "app.callouts._premigration_token_age_gate",
                return_value={"status": "PASS"},
            ),
        ):
            requested = self.worker._request_premigration_search(
                [
                    {
                        "event_id": "pre:create-signature",
                        "mint": self.mint,
                        "search_pending": True,
                    },
                    {
                        "event_id": f"pre:{second_event_id}",
                        "mint": self.mint,
                        "search_pending": True,
                    },
                ],
                self.now,
            )

        connection = connect(self.db_path)
        try:
            statuses = connection.execute(
                """SELECT event_id,search_status
                FROM migration_enrichment_jobs
                WHERE event_id IN ('pre:create-signature',
                                   'pre:create-signature-2')
                ORDER BY event_id"""
            ).fetchall()
        finally:
            connection.close()
        self.assertEqual(requested, 1)
        self.assertEqual(
            [tuple(row) for row in statuses],
            [
                ("pre:create-signature", "rejected"),
                ("pre:create-signature-2", "complete"),
            ],
        )
        self.assertEqual(
            [call[0] for call in self.api.calls],
            ["search"],
        )

    def test_premigration_jobs_are_terminal_after_migration(self):
        connection = connect(self.db_path)
        self._insert_premigration_job(connection)
        connection.execute(
            """UPDATE pumpportal_curve_tracking SET migration_seen=1
            WHERE mint=?""",
            (self.mint,),
        )
        connection.commit()
        connection.close()

        count = self.worker._expire_premigration_jobs(self.now)

        connection = connect(self.db_path)
        try:
            row = connection.execute(
                """SELECT search_status,fee_status,dex_status,holder_status,
                          search_next_attempt_at,fee_next_attempt_at,
                          dex_next_attempt_at,holder_next_attempt_at
                FROM migration_enrichment_jobs
                WHERE event_id='pre:create-signature'"""
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(count, 1)
        self.assertEqual(
            row,
            (
                "complete", "skipped_eligibility", "skipped_eligibility",
                "skipped_eligibility", None, None, None, None,
            ),
        )

    def test_premigration_retries_do_not_starve_newer_creation_events(self):
        connection = connect(self.db_path)
        self._insert_premigration_job(connection)
        second_received_at = (self.now - timedelta(seconds=5)).isoformat()
        connection.execute(
            """INSERT INTO pumpportal_token_creation_event_inbox
            (event_id,mint,received_at,event_json,processing_status)
            VALUES ('create-signature-2',?,?,?,'candidate_saved')""",
            (
                self.mint,
                second_received_at,
                json.dumps({
                    "txType": "create",
                    "mint": self.mint,
                    "signature": "create-signature-2",
                }),
            ),
        )
        connection.execute(
            """INSERT INTO migration_enrichment_jobs
            (event_id,mint,event_received_at,search_status,created_at,updated_at)
            VALUES ('pre:create-signature-2',?,?,'pending',?,?)""",
            (
                self.mint,
                second_received_at,
                second_received_at,
                second_received_at,
            ),
        )
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET search_status='pending',search_next_attempt_at=?,
                updated_at=?
            WHERE event_id='pre:create-signature'""",
            (
                (self.now + timedelta(seconds=5)).isoformat(),
                self.now.isoformat(),
            ),
        )
        connection.commit()

        due = self.worker._eligible_premigration_tokens(
            connection, self.now + timedelta(seconds=5)
        )

        connection.close()
        self.assertEqual(
            [token["event_id"] for token in due],
            ["pre:create-signature-2"],
        )

    def test_collects_only_token_info_for_eligible_migrated_tokens(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-eligible")
        connection.commit()
        connection.close()
        result = self.worker.collect_once(now=self.now)

        self.assertEqual(
            result,
            {
                "eligible_tokens": 1,
                "premigration_eligible_tokens": 0,
                "premigration_search_requests": 0,
                "premigration_token_info_requests": 0,
                "premigration_token_info_failures": 0,
                "discovery_requests": 0,
                "discovery_status": "disabled",
                "discovery_records": 0,
                "discovery_candidates_added": 0,
                "search_requests": 1,
                "token_info_requests": 1,
                "token_info_failures": 0,
            },
        )
        self.assertEqual(
            self.api.calls,
            [
                ("search", self.mint, None, 100),
                ("token_info", self.mint),
            ],
        )
        connection = sqlite3.connect(self.db_path)
        row = connection.execute(
            """SELECT mint,snapshot_id,status,risk_fee_total,risk_fees_json,
                      authority_status,authority_evidence_json,bundler_status,
                      bundler_count,bundler_total_percentage,risk_bundlers_json,
                      token_profile_json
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
        profile = json.loads(row[11])
        self.assertEqual(profile["status"], "available")
        self.assertEqual(profile["mint"], self.mint)
        self.assertEqual(profile["description"], "Provider profile description.")
        self.assertEqual(profile["image_url"], "https://cdn.example/test.png")
        self.assertEqual(
            profile["social_links"],
            [
                {"platform": "twitter", "url": "https://x.com/test"},
                {"platform": "telegram", "url": "https://t.me/test"},
            ],
        )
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
            datetime.fromisoformat(scheduled[1]).year, 9999
        )

    def test_exact_pumpswap_recovery_is_eligible_for_fee_observation(self):
        connection = connect(self.db_path)
        evidence = {
            "migration_market_recovery": True,
            "provider": "dexscreener",
            "dex_id": "pumpswap",
            "pair_address": "pool-1",
            "market_source_ts": self.now.isoformat(),
            "pairing_context": {
                "pairing_status": "verified_exact_mint",
                "target_token_mint": self.mint,
            },
        }
        connection.execute(
            """UPDATE token_lifecycle_observations
            SET source='dexscreener_pumpswap',migration_signature=NULL,
                evidence_json=? WHERE snapshot_id=?""",
            (json.dumps(evidence), self.snapshot_id),
        )
        connection.execute(
            "DELETE FROM migration_enrichment_jobs WHERE mint=?",
            (self.mint,),
        )
        connection.execute(
            "DELETE FROM pumpportal_migration_event_inbox WHERE mint=?",
            (self.mint,),
        )
        eligible = self.worker._eligible_tokens(connection, self.now)
        connection.close()
        self.assertEqual(eligible, [])

    def test_token_profile_requires_exact_mint_and_filters_unsafe_links(self):
        mismatched = _token_profile_metadata(
            {"token": {"mint": "different-mint", "description": "Wrong token"}},
            self.mint,
        )
        self.assertEqual(mismatched["status"], "identity_mismatch")
        self.assertEqual(mismatched["social_links"], [])

        profile = _token_profile_metadata(
            {
                "token": {
                    "mint": self.mint,
                    "description": "d" * 1300,
                    "strictSocials": {
                        "valid": "https://example.com/profile?secret=ignored",
                        "direct_tweet": "https://x.com/dev/status/2111577001563693181",
                        "http": "http://example.com/profile",
                        "credentials": "https://user:pass@example.com/profile",
                        "malformed": "https://[broken",
                        "oversized": "https://example.com/" + "x" * 1000,
                    },
                }
            },
            self.mint,
        )
        self.assertEqual(len(profile["description"]), 1200)
        self.assertEqual(
            profile["social_links"],
            [
                {"platform": "valid", "url": "https://example.com/profile"},
                {
                    "platform": "direct_tweet",
                    "url": "https://x.com/dev/status/2111577001563693181",
                },
            ],
        )

    def test_latest_token_discovery_stays_disabled(self):
        self.api.latest_payload = [{
            "token": {"mint": "So11111111111111111111111111111111111111112", "symbol": "SOL"},
            "pools": [],
        }]
        result = self.worker.discover_if_due(now=self.now)
        self.assertEqual(result["status"], "disabled")
        self.assertEqual(result["requests"], 0)
        self.assertEqual(self.api.calls, [])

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

    def test_confirmed_migration_overrides_old_candidate_exclusion(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-excluded")
        connection.execute(
            """INSERT INTO candidate_tracking_exclusions
            (mint,excluded_at,snapshot_id,failed_criteria_json)
            VALUES (?,?,?,?)""",
            (self.mint, self.now.isoformat(), self.snapshot_id, "{}"),
        )
        connection.commit()
        eligible = self.worker._eligible_tokens(connection, self.now)
        connection.close()

        self.assertEqual([row["mint"] for row in eligible], [self.mint])

    def test_only_verified_migrated_pairs_are_requested_even_below_market_cap(self):
        self.api.search_payload["data"][0]["mint"] = "mint-3"
        connection = connect(self.db_path)
        for index, updates in enumerate((
            {"status": "CURVE_ACTIVE"},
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
            if (
                updates["status"] == "MIGRATED_CONFIRMED"
                and columns["pairing_status"] == "verified_exact_mint"
            ):
                self._insert_migration_job(
                    connection,
                    f"event-{mint}",
                    mint=mint,
                    received_at=self.now + timedelta(seconds=index),
                )
        connection.commit()
        connection.close()

        result = self.worker.collect_once(now=self.now + timedelta(minutes=1))

        self.assertEqual(result["eligible_tokens"], 1)
        self.assertEqual(result["token_info_requests"], 1)
        self.assertEqual(
            [call for call in self.api.calls if call[0] == "token_info"],
            [("token_info", "mint-3")],
        )
        self.assertEqual(
            [call[0] for call in self.api.calls],
            ["search", "token_info"],
        )

    def test_token_info_is_requested_even_when_legacy_dex_social_flag_is_null(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-null-social")
        connection.execute(
            "UPDATE snapshots SET has_social=NULL WHERE id=?",
            (self.snapshot_id,),
        )
        connection.commit()
        connection.close()

        result = self.worker.collect_once(now=self.now)

        self.assertEqual(result["eligible_tokens"], 1)
        self.assertEqual(result["token_info_requests"], 1)
        self.assertIn(("token_info", self.mint), self.api.calls)

    def test_unmigrated_candidate_is_not_enriched(self):
        result = self.worker.collect_once(now=self.now)
        self.assertEqual(result["search_requests"], 0)
        self.assertEqual(result["token_info_requests"], 0)
        self.assertEqual(self.api.calls, [])

    def test_failed_migration_request_remains_queued_for_retry(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-retry")
        connection.commit()
        connection.close()
        self.api.token_info_error = SolanaTrackerError("temporary failure")
        first = self.worker.collect_once(now=self.now)
        self.api.token_info_error = None
        later = self.worker.collect_once(now=self.now + timedelta(days=2))

        self.assertEqual(first["token_info_failures"], 1)
        self.assertEqual(later["token_info_requests"], 1)
        self.assertEqual(
            [call[0] for call in self.api.calls].count("token_info"), 2
        )
        connection = sqlite3.connect(self.db_path)
        statuses = connection.execute(
            """SELECT status FROM solana_tracker_token_info_observations
            ORDER BY id"""
        ).fetchall()
        connection.close()
        self.assertEqual(statuses, [("failed",), ("success",)])

    def test_market_stats_failure_keeps_fee_result_and_retries(self):
        self.api.token_info_payload["pools"] = [{
            "poolId": "11111111111111111111111111111111",
            "tokenAddress": self.mint,
            "quoteToken": "So11111111111111111111111111111111111111112",
            "market": "pumpswap",
            "price": {"usd": 0.01},
            "marketCap": {"usd": 25_000},
            "tokenSupply": 1000000,
            "liquidity": {"usd": 10000},
        }]
        self.api.pool_stats_error = SolanaTrackerError("temporary stats failure")
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-1")
        connection.commit()
        connection.close()

        result = self.worker.collect_once(now=self.now)
        connection = sqlite3.connect(self.db_path)
        observation = connection.execute(
            """SELECT status,market_stats_status FROM
            solana_tracker_token_info_observations ORDER BY id DESC LIMIT 1"""
        ).fetchone()
        job = connection.execute(
            """SELECT fee_status,dex_status,dex_attempt_count,
                      dex_next_attempt_at,dex_last_error
            FROM migration_enrichment_jobs WHERE event_id='event-1'"""
        ).fetchone()
        connection.close()

        self.assertEqual(result["token_info_failures"], 0)
        self.assertEqual(observation, ("success", "failed"))
        self.assertEqual(job[:3], ("complete", "pending", 1))
        self.assertIsNotNone(job[3])
        self.assertIn("temporary stats failure", job[4])

        self.assertEqual(
            [call[0] for call in self.api.calls].count("pool_stats"), 1
        )

    def test_migration_stats_are_skipped_when_token_info_fee_gate_fails(self):
        pool_id = "11111111111111111111111111111111"
        self.api.token_info_payload["risk"]["fees"]["total"] = 0.1
        self.api.token_info_payload["pools"] = [{
            "poolId": pool_id,
            "tokenAddress": self.mint,
            "quoteToken": "So11111111111111111111111111111111111111112",
            "market": "pumpswap",
            "price": {"usd": 0.01},
            "tokenSupply": 1_000_000,
            "marketCap": {"usd": 10_000},
            "liquidity": {"usd": 10_000},
        }]
        self.api.pool_stats_payload = {
            "24h": {"buys": 60, "sells": 40, "volume": {"total": 500}},
        }
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-fee-fail")
        connection.commit()
        connection.close()

        result = self.worker.collect_once(now=self.now)

        self.assertEqual(result["token_info_failures"], 0)
        self.assertNotIn(("pool_stats", self.mint, pool_id), self.api.calls)
        connection = sqlite3.connect(self.db_path)
        observation = connection.execute(
            """SELECT market_stats_status FROM
            solana_tracker_token_info_observations ORDER BY id DESC LIMIT 1"""
        ).fetchone()
        job = connection.execute(
            "SELECT dex_status FROM migration_enrichment_jobs "
            "WHERE event_id='event-fee-fail'"
        ).fetchone()
        snapshot = connection.execute(
            "SELECT buys_h24,sells_h24,volume_h24_usd FROM snapshots "
            "WHERE id=(SELECT MAX(id) FROM snapshots WHERE mint=?)",
            (self.mint,),
        ).fetchone()
        connection.close()
        self.assertEqual(observation, ("skipped_preeligibility",))
        self.assertEqual(job, ("skipped_ineligible",))
        self.assertEqual(snapshot, (None, None, None))

    def test_migration_waits_for_rugcheck_pass_before_tracker_request(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-rugcheck-pending")
        connection.commit()
        connection.close()

        with patch(
            "app.callouts._rug_risk_gate",
            return_value={"status": "UNSUPPORTED", "reason": "not_observed"},
        ):
            result = self.worker.collect_once(now=self.now)

        self.assertEqual(result["token_info_requests"], 0)
        self.assertEqual(self.api.calls, [])
        connection = sqlite3.connect(self.db_path)
        job = connection.execute(
            """SELECT search_status,search_next_attempt_at,
                      holder_status,holder_next_attempt_at
            FROM migration_enrichment_jobs
            WHERE event_id='event-rugcheck-pending'"""
        ).fetchone()
        connection.close()
        self.assertEqual(job[0], "pending")
        self.assertIsNotNone(job[1])
        retry_at = datetime.fromisoformat(job[1])
        self.assertLessEqual(
            retry_at,
            self.now + timedelta(seconds=RUGCHECK_RECHECK_SECONDS + 1),
        )
        self.assertGreaterEqual(
            retry_at,
            self.now + timedelta(seconds=RUGCHECK_RECHECK_SECONDS - 1),
        )
        self.assertEqual(job[2], "pending")
        self.assertIsNotNone(job[3])

    def test_rugcheck_rejection_closes_search_and_migration_event(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-rugcheck-rejected")
        connection.commit()
        connection.close()

        with patch(
            "app.callouts._rug_risk_gate",
            return_value={
                "status": "FAIL",
                "reasons": ["danger_risk_present"],
            },
        ):
            result = self.worker.collect_once(now=self.now)

        self.assertEqual(result["search_requests"], 0)
        self.assertEqual(self.api.calls, [])
        connection = sqlite3.connect(self.db_path)
        job = connection.execute(
            """SELECT search_status,fee_status,dex_status
            FROM migration_enrichment_jobs
            WHERE event_id='event-rugcheck-rejected'"""
        ).fetchone()
        event = connection.execute(
            """SELECT processing_status,processing_error
            FROM pumpportal_migration_event_inbox
            WHERE event_id='event-rugcheck-rejected'"""
        ).fetchone()
        connection.close()
        self.assertEqual(
            job,
            ("rejected", "skipped_rugcheck_rejected",
             "skipped_rugcheck_rejected"),
        )
        self.assertEqual(event[0], "rejected_rugcheck")
        self.assertIn("danger_risk_present", event[1])

    def test_rugcheck_defer_does_not_starve_later_migration(self):
        connection = connect(self.db_path)
        self._insert_migration_job(
            connection,
            "event-older",
            mint="mint-older",
            received_at=self.now,
        )
        self._insert_migration_job(
            connection,
            "event-newer",
            mint="mint-newer",
            received_at=self.now + timedelta(seconds=1),
        )
        connection.commit()
        connection.close()
        gated_mints = []

        def rugcheck_gate(_connection, snapshot):
            gated_mints.append(snapshot["mint"])
            return {"status": "UNSUPPORTED", "reason": "report_stale"}

        with patch("app.callouts._rug_risk_gate", side_effect=rugcheck_gate):
            self.worker.collect_once(now=self.now + timedelta(seconds=2))
            self.worker.collect_once(now=self.now + timedelta(seconds=3))

        self.assertEqual(gated_mints, ["mint-older", "mint-newer"])

    def test_existing_rugcheck_rejections_close_unresolved_search_stage(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-old-rugcheck-reject")
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET fee_status='skipped_rugcheck_rejected',
                dex_status='skipped_rugcheck_rejected',
                holder_status='complete',holder_data_received_at=?
            WHERE event_id='event-old-rugcheck-reject'""",
            (self.now.isoformat(),),
        )
        connection.execute(
            """UPDATE pumpportal_migration_event_inbox
            SET processing_status='pending'
            WHERE event_id='event-old-rugcheck-reject'"""
        )
        initialize_pumpportal_schema(connection)
        row = connection.execute(
            """SELECT search_status,search_next_attempt_at
            FROM migration_enrichment_jobs
            WHERE event_id='event-old-rugcheck-reject'"""
        ).fetchone()
        event_status = connection.execute(
            """SELECT processing_status FROM pumpportal_migration_event_inbox
            WHERE event_id='event-old-rugcheck-reject'"""
        ).fetchone()[0]
        connection.close()
        self.assertEqual(row[0], "rejected")
        self.assertIsNone(row[1])
        self.assertEqual(event_status, "rejected_rugcheck")

    def test_old_fee_ceiling_rejections_are_requeued_for_minimum_rule(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-old-fee-ceiling")
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET search_status='rejected',search_fee_total=7.1,
                search_data_received_at=?,search_last_error=
                    'total_fees_paid_above_2_7_sol',
                fee_status='skipped_fee_ceiling',
                dex_status='skipped_fee_ceiling'
            WHERE event_id='event-old-fee-ceiling'""",
            (self.now.isoformat(),),
        )
        initialize_pumpportal_schema(connection)
        row = connection.execute(
            """SELECT search_status,search_fee_total,search_data_received_at,
                      search_last_error,fee_status,dex_status
            FROM migration_enrichment_jobs
            WHERE event_id='event-old-fee-ceiling'"""
        ).fetchone()
        connection.close()
        self.assertEqual(
            tuple(row),
            ("pending", None, None, None, "pending", "pending"),
        )

    def test_search_minimum_total_fees_rejects_before_token_info(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-fees-below-minimum")
        connection.commit()
        connection.close()
        self.api.search_payload = {
            "status": "success",
            "data": [{"mint": self.mint, "fees": {"total": 2.69}}],
        }

        result = self.worker.collect_once(now=self.now)

        self.assertEqual(result["search_requests"], 1)
        self.assertEqual(result["token_info_requests"], 0)
        self.assertNotIn(("token_info", self.mint), self.api.calls)
        connection = sqlite3.connect(self.db_path)
        status = connection.execute(
            """SELECT search_status,search_fee_total,fee_status,dex_status
            FROM migration_enrichment_jobs
            WHERE event_id='event-fees-below-minimum'"""
        ).fetchone()
        connection.close()
        self.assertEqual(
            status,
            ("rejected", 2.69, "skipped_fee_minimum", "skipped_fee_minimum"),
        )

    def test_missing_search_fee_evidence_remains_queued_for_retry(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-search-retry")
        connection.commit()
        connection.close()
        self.api.search_payload = {"status": "success", "data": []}

        first = self.worker.collect_once(now=self.now)
        later = self.worker.collect_once(now=self.now + timedelta(days=2))

        self.assertEqual(first["search_requests"], 1)
        self.assertEqual(later["search_requests"], 1)
        self.assertEqual(first["token_info_requests"], 0)
        self.assertEqual(later["token_info_requests"], 0)
        self.assertEqual(
            [call[0] for call in self.api.calls].count("search"), 2
        )
        connection = sqlite3.connect(self.db_path)
        job = connection.execute(
            """SELECT search_status,search_attempt_count,search_next_attempt_at
            FROM migration_enrichment_jobs WHERE event_id='event-search-retry'"""
        ).fetchone()
        connection.close()
        self.assertEqual(job[0:2], ("pending", 2))
        self.assertIsNotNone(job[2])

    def test_due_migration_events_are_processed_oldest_first(self):
        connection = connect(self.db_path)
        self._insert_migration_job(
            connection,
            "event-newer",
            mint="mint-newer",
            received_at=self.now + timedelta(seconds=2),
        )
        self._insert_migration_job(
            connection,
            "event-older",
            mint="mint-older",
            received_at=self.now + timedelta(seconds=1),
        )
        connection.commit()
        connection.close()

        self.worker.collect_once(now=self.now + timedelta(minutes=1))

        self.assertEqual(self.api.calls[0][0:2], ("search", "mint-older"))

    def test_search_minimum_total_fees_gate_is_inclusive(self):
        connection = connect(self.db_path)
        connection.row_factory = sqlite3.Row
        self._insert_migration_job(connection, "event-fees-boundary")
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET search_status='complete',search_fee_total=3.0,
                search_data_received_at=? WHERE event_id='event-fees-boundary'""",
            (self.now.isoformat(),),
        )
        snapshot = {
            "mint": self.mint,
            "lifecycle_migration_signature": "event-fees-boundary-signature",
            "ts": (self.now + timedelta(seconds=1)).isoformat(),
        }
        passing = callouts._migration_search_fee_gate(connection, snapshot)
        connection.execute(
            """UPDATE migration_enrichment_jobs SET search_fee_total=2.99
            WHERE event_id='event-fees-boundary'"""
        )
        failing = callouts._migration_search_fee_gate(connection, snapshot)
        connection.close()
        self.assertEqual(passing["status"], "PASS")
        self.assertEqual(failing["status"], "FAIL")

    def test_legacy_failed_migration_is_not_retried(self):
        pool_id = "11111111111111111111111111111111"
        self.api.token_info_payload["pools"] = [{
            "poolId": pool_id,
            "tokenAddress": self.mint,
            "quoteToken": "So11111111111111111111111111111111111111112",
            "market": "pumpswap",
            "price": {"usd": 0.01},
            "tokenSupply": 1_000_000,
            "marketCap": {"usd": 10_000},
            "liquidity": {"usd": 10_000},
        }]
        self.api.pool_stats_payload = {
            "24h": {"buys": 60, "sells": 40},
        }
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "legacy-event")
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET search_status='complete',search_fee_total=2.0,
                search_data_received_at=?,fee_status='complete',
                fee_attempt_count=2,dex_status='failed',dex_attempt_count=2,
                dex_last_error=?,updated_at=?
            WHERE event_id='legacy-event'""",
            (
                self.now.isoformat(),
                "Solana Tracker exact migration market remained unavailable "
                "after 2 attempts; market fields remain unknown.",
                self.now.isoformat(),
            ),
        )
        connection.execute(
            """INSERT INTO solana_tracker_token_info_schedule
            (mint,last_attempt_at,next_attempt_at,updated_at)
            VALUES (?,?,?,?)""",
            (
                self.mint,
                self.now.isoformat(),
                "9999-12-31T23:59:59+00:00",
                self.now.isoformat(),
            ),
        )
        connection.commit()
        connection.close()

        result = self.worker.collect_once(now=self.now)

        self.assertEqual(result["token_info_requests"], 0)
        self.assertNotIn(("pool_stats", self.mint, pool_id), self.api.calls)
        connection = sqlite3.connect(self.db_path)
        job = connection.execute(
            "SELECT dex_status,dex_attempt_count,dex_last_error "
            "FROM migration_enrichment_jobs WHERE event_id='legacy-event'"
        ).fetchone()
        connection.close()
        self.assertEqual(job[:2], ("failed", 2))
        self.assertIn("remained unavailable", job[2])

    def test_market_stats_without_h24_buy_sell_counts_remain_incomplete(self):
        pool_id = "11111111111111111111111111111111"
        self.api.token_info_payload["pools"] = [{
            "poolId": pool_id,
            "tokenAddress": self.mint,
            "quoteToken": "So11111111111111111111111111111111111111112",
            "market": "pumpswap",
            "price": {"usd": 0.01},
            "marketCap": {"usd": 25_000},
            "tokenSupply": 1_000_000,
            "liquidity": {"usd": 10_000},
        }]
        self.api.pool_stats_payload = {"1h": {"buys": 10, "sells": 2}}
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-missing-h24")
        connection.commit()
        connection.close()

        self.worker.collect_once(now=self.now)

        connection = sqlite3.connect(self.db_path)
        observation = connection.execute(
            """SELECT market_stats_status,market_stats_error FROM
            solana_tracker_token_info_observations ORDER BY id DESC LIMIT 1"""
        ).fetchone()
        job = connection.execute(
            "SELECT dex_status,dex_next_attempt_at FROM migration_enrichment_jobs "
            "WHERE event_id='event-missing-h24'"
        ).fetchone()
        connection.close()
        self.assertEqual(observation[0], "failed")
        self.assertIn("required 24h buy/sell counts", observation[1])
        self.assertEqual(job[0], "pending")
        self.assertIsNotNone(job[1])

    def test_invalid_fee_payload_counts_as_failure_and_retries(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-invalid-fees")
        connection.commit()
        connection.close()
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

    def test_latest_tokens_discovery_does_not_add_candidates(self):
        new_mint = "So11111111111111111111111111111111111111112"
        self.api.latest_payload = [
            {
                "token": {"mint": new_mint, "symbol": "SOL"},
                "pools": [{"poolId": "pool-new", "marketCap": {"usd": 12000.0}}],
            }
        ]

        result = self.worker.discover_if_due(now=self.now)

        self.assertEqual(result["status"], "disabled")
        self.assertEqual(result["records_returned"], 0)
        self.assertEqual(result["candidates_added"], 0)
        connection = sqlite3.connect(self.db_path)
        candidate = connection.execute(
            "SELECT 1 FROM candidates WHERE mint=?",
            (new_mint,),
        ).fetchone()
        pool = connection.execute(
            "SELECT mint FROM pools WHERE pool_address='pool-new'"
        ).fetchone()
        connection.close()
        self.assertIsNone(candidate)
        self.assertIsNone(pool)
        self.assertEqual(self.api.calls, [])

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

    def test_latest_tokens_does_not_reactivate_dormant_exact_mint(self):
        mint = "So11111111111111111111111111111111111111112"
        connection = connect(self.db_path)
        connection.execute(
            "INSERT INTO candidates(mint,first_seen_at) VALUES (?,?)",
            (mint, self.now.isoformat()),
        )
        connection.execute(
            """INSERT INTO candidate_tracking_exclusions
            (mint,excluded_at,snapshot_id,failed_criteria_json,exclusion_type)
            VALUES (?,?,?,?,'below_market_cap')""",
            (
                mint, self.now.isoformat(), self.snapshot_id,
                '{"threshold_usd":20000}',
            ),
        )
        connection.commit()
        connection.close()
        self.api.latest_payload = [
            {
                "token": {"mint": mint, "symbol": "SOL"},
                "pools": [{
                    "poolId": "pool-reactivated",
                    "tokenAddress": mint,
                    "marketCap": {"usd": 25000.0},
                }],
            }
        ]

        result = self.worker.discover_if_due(now=self.now)

        self.assertEqual(result["status"], "disabled")
        self.assertEqual(result["candidates_added"], 0)
        connection = connect(self.db_path)
        try:
            self.assertIsNotNone(connection.execute(
                "SELECT 1 FROM candidate_tracking_exclusions WHERE mint=?",
                (mint,),
            ).fetchone())
            self.assertIsNone(connection.execute(
                "SELECT 1 FROM pools WHERE pool_address='pool-reactivated'"
            ).fetchone())
        finally:
            connection.close()

    def test_disabled_discovery_does_not_call_latest_tokens(self):
        first = self.worker.discover_if_due(now=self.now)
        second = self.worker.discover_if_due(now=self.now + timedelta(minutes=4))
        self.api.latest_error = SolanaTrackerError(
            "Solana Tracker monthly request budget is exhausted.",
            quota_exhausted=True,
        )
        rejected = self.worker.discover_if_due(now=self.now + timedelta(minutes=30))

        self.assertEqual(first["status"], "disabled")
        self.assertEqual(first["requests"], 0)
        self.assertEqual(second["status"], "disabled")
        self.assertEqual(second["requests"], 0)
        self.assertEqual(rejected["requests"], 0)
        self.assertEqual(rejected["status"], "disabled")
        self.assertEqual(self.api.calls, [])

    def test_disabled_discovery_does_not_retry_rate_limited_latest_request(self):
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

        self.assertEqual(first["status"], "disabled")
        self.assertEqual(before_retry["status"], "disabled")
        self.assertEqual(retry["status"], "disabled")
        self.assertEqual(self.api.calls, [])

    def test_token_info_429_remains_queued_for_retry(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-429")
        connection.commit()
        connection.close()
        self.api.token_info_error = SolanaTrackerError(
            "rate limited",
            http_status=429,
            retry_after_seconds=120,
        )

        first = self.worker.collect_once(now=self.now)
        self.api.token_info_error = None
        retry = self.worker.collect_once(now=self.now + timedelta(days=1))

        self.assertEqual(first["token_info_failures"], 1)
        self.assertEqual(retry["token_info_requests"], 1)
        self.assertEqual(
            [call[0] for call in self.api.calls].count("token_info"),
            2,
        )


if __name__ == "__main__":
    unittest.main()
