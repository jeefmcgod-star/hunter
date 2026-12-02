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
from app.pumpportal import PumpPortalMigrationWorker
from app.providers.solana_tracker import SolanaTrackerError
from app.solana_tracker_collection import (
    CALLOUT_WATCH_INTERVAL_SECONDS,
    MAX_CALLOUT_WATCH_TOKEN_INFO_ATTEMPTS_PER_MINT,
    SolanaTrackerCollectionWorker,
    _apply_authoritative_h24_stats,
    _solana_tracker_pool,
    _search_fee_result,
    _token_activity_risk_summary,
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
        self.holder_pages = {}
        self.holder_error = None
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
                "score": 0,
                "dev": {"percentage": 0, "amount": 0},
                "risks": [],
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

    def get_pool_stats(self, mint, pool_id):
        self.calls.append(("pool_stats", mint, pool_id))
        if self.pool_stats_error is not None:
            raise self.pool_stats_error
        return self.pool_stats_payload

    def get_token_holders_page(self, mint, *, limit=5000, cursor=None):
        self.calls.append(("holders", mint, limit, cursor))
        if self.holder_error is not None:
            raise self.holder_error
        return self.holder_pages[(mint, cursor)]

    def search_tokens(self, query, *, max_fees_total=None, limit=100):
        self.calls.append(("search", query, max_fees_total, limit))
        return self.search_payload

class SolanaTrackerCollectionTests(unittest.TestCase):

    def test_callout_watch_does_not_spend_solana_tracker_requests(self):
        self.assertEqual(CALLOUT_WATCH_INTERVAL_SECONDS, 60 * 60)
        self.assertEqual(MAX_CALLOUT_WATCH_TOKEN_INFO_ATTEMPTS_PER_MINT, 0)

    def test_kol_holder_scan_requests_one_page_when_two_wallets_are_found(self):
        wallets = [
            "5o5P6jK1suNxykvh8Rj8JLYCPTi5HRNrpTvRmHw9iZsC",
            "So11111111111111111111111111111111111111112",
        ]
        connection = connect(self.db_path)
        connection.executemany(
            "INSERT INTO tracked_kol_wallets(address,name) VALUES (?,?)",
            [(wallet, wallet) for wallet in wallets],
        )
        connection.execute(
            """INSERT INTO solana_tracker_kol_holder_scans
            (mint,status,requested_at,next_attempt_at,tracked_wallets_json)
            VALUES (?,'pending',?,?,?)""",
            (
                self.mint,
                self.now.isoformat(),
                (self.now - timedelta(seconds=1)).isoformat(),
                json.dumps(wallets),
            ),
        )
        connection.commit()
        connection.close()
        self.api.holder_pages[(self.mint, None)] = {
            "total": 12000,
            "accounts": [
                {"wallet": wallets[0], "amount": 1},
                {"wallet": wallets[1], "amount": 2},
            ],
            "cursor": "page-2",
            "hasMore": True,
            "limit": 5000,
        }

        self.assertEqual(
            self.worker._request_kol_holder_scan_page(self.now), 1
        )
        self.assertEqual(
            self.worker._request_kol_holder_scan_page(
                self.now + timedelta(seconds=1)
            ),
            0,
        )

        connection = connect(self.db_path)
        scan = connection.execute(
            """SELECT status,pages_fetched,matched_wallets_json
            FROM solana_tracker_kol_holder_scans WHERE mint=?""",
            (self.mint,),
        ).fetchone()
        connection.close()
        self.assertEqual(scan[0], "matched")
        self.assertEqual(scan[1], 1)
        self.assertEqual(json.loads(scan[2]), sorted(wallets))
        self.assertEqual(
            [call[3] for call in self.api.calls if call[0] == "holders"],
            [None],
        )

    def test_kol_holder_scan_defers_after_one_page_without_two_wallets(self):
        wallet = "5o5P6jK1suNxykvh8Rj8JLYCPTi5HRNrpTvRmHw9iZsC"
        connection = connect(self.db_path)
        connection.execute(
            "INSERT INTO tracked_kol_wallets(address,name) VALUES (?,?)",
            (wallet, "Tracked KOL"),
        )
        connection.execute(
            """INSERT INTO solana_tracker_kol_holder_scans
            (mint,status,requested_at,next_attempt_at,tracked_wallets_json)
            VALUES ('mint-no-two','pending',?,?,?)""",
            (
                self.now.isoformat(),
                (self.now - timedelta(seconds=1)).isoformat(),
                json.dumps([wallet]),
            ),
        )
        connection.commit()
        connection.close()
        self.api.holder_pages[("mint-no-two", None)] = {
            "total": 6000,
            "accounts": [{"wallet": "11111111111111111111111111111111", "amount": 1}],
            "cursor": "page-2",
            "hasMore": True,
            "limit": 5000,
        }
        self.assertEqual(
            self.worker._request_kol_holder_scan_page(self.now), 1
        )
        self.assertEqual(
            self.worker._request_kol_holder_scan_page(
                self.now + timedelta(seconds=1)
            ),
            0,
        )

        connection = connect(self.db_path)
        scan = connection.execute(
            """SELECT status,pages_fetched,matched_wallets_json
            FROM solana_tracker_kol_holder_scans WHERE mint='mint-no-two'"""
        ).fetchone()
        connection.close()
        self.assertEqual(scan[0], "complete")
        self.assertEqual(scan[1], 1)
        self.assertEqual(json.loads(scan[2]), [])
        self.assertEqual(
            [call[3] for call in self.api.calls if call[0] == "holders"],
            [None],
        )

    def test_kol_holder_scan_recovers_from_malformed_persisted_matches(self):
        wallet = "5o5P6jK1suNxykvh8Rj8JLYCPTi5HRNrpTvRmHw9iZsC"
        connection = connect(self.db_path)
        connection.execute(
            "INSERT INTO tracked_kol_wallets(address,name) VALUES (?,?)",
            (wallet, "Tracked KOL"),
        )
        connection.execute(
            """INSERT INTO solana_tracker_kol_holder_scans
            (mint,status,requested_at,next_attempt_at,cursor,
             matched_wallets_json,tracked_wallets_json)
            VALUES ('mint-malformed','pending',?,?, 'stale-cursor',?,?)""",
            (
                self.now.isoformat(),
                (self.now - timedelta(seconds=1)).isoformat(),
                "{not-json",
                json.dumps([wallet]),
            ),
        )
        connection.commit()
        connection.close()
        self.api.holder_pages[("mint-malformed", None)] = {
            "total": 0,
            "accounts": [],
            "cursor": None,
            "hasMore": False,
            "limit": 5000,
        }

        self.assertEqual(
            self.worker._request_kol_holder_scan_page(self.now), 1
        )

        connection = connect(self.db_path)
        scan = connection.execute(
            """SELECT status,pages_fetched,matched_wallets_json
            FROM solana_tracker_kol_holder_scans WHERE mint='mint-malformed'"""
        ).fetchone()
        connection.close()
        self.assertEqual(scan[0], "complete")
        self.assertEqual(scan[1], 1)
        self.assertEqual(json.loads(scan[2]), [])
        self.assertEqual(
            [call[3] for call in self.api.calls if call[0] == "holders"],
            [None],
        )

    def test_kol_holder_scan_does_not_retry_a_failed_request(self):
        wallet = "5o5P6jK1suNxykvh8Rj8JLYCPTi5HRNrpTvRmHw9iZsC"
        connection = connect(self.db_path)
        connection.execute(
            "INSERT INTO tracked_kol_wallets(address,name) VALUES (?,?)",
            (wallet, "Tracked KOL"),
        )
        connection.execute(
            """INSERT INTO solana_tracker_kol_holder_scans
            (mint,status,requested_at,next_attempt_at,tracked_wallets_json)
            VALUES ('mint-failed-once','pending',?,?,?)""",
            (
                self.now.isoformat(),
                (self.now - timedelta(seconds=1)).isoformat(),
                json.dumps([wallet]),
            ),
        )
        connection.commit()
        connection.close()
        self.api.holder_error = SolanaTrackerError("temporary API failure")

        self.assertEqual(
            self.worker._request_kol_holder_scan_page(self.now), 1
        )
        self.assertEqual(
            self.worker._request_kol_holder_scan_page(
                self.now + timedelta(minutes=5)
            ),
            0,
        )

        connection = connect(self.db_path)
        status = connection.execute(
            """SELECT status FROM solana_tracker_kol_holder_scans
            WHERE mint='mint-failed-once'"""
        ).fetchone()[0]
        connection.close()
        self.assertEqual(status, "unavailable")
        self.assertEqual(
            [call[3] for call in self.api.calls if call[0] == "holders"],
            [None],
        )



    def test_exact_pool_h24_stats_override_token_info_aggregates(self):
        market_pair = {
            "volume": {"h24": 169289.16},
            "txns": {"h24": {"buys": 2045, "sells": 1846}},
            "_provider_stats": {"24h": {"volume": {"total": 169289.16}}},
        }
        stats = {
            "24h": {
                "volume": {"total": 7618.763498461161},
                "buys": 77,
                "sells": 78,
            }
        }

        normalized = _apply_authoritative_h24_stats(market_pair, stats)

        self.assertEqual(
            normalized["volume"]["h24"], 7618.763498461161
        )
        self.assertEqual(
            normalized["txns"]["h24"],
            {"buys": 77, "sells": 78, "total": 155},
        )
        self.assertEqual(normalized["_provider_stats"], stats)

    def test_migration_pool_falls_back_to_unique_positive_liquidity_pool(self):
        payload = {
            "token": {"mint": "mint-1"},
            "pools": [
                {
                    "poolId": "11111111111111111111111111111111",
                    "tokenAddress": "mint-1",
                    "market": "meteora-dlmm",
                    "liquidity": {"usd": 1928.0},
                },
                {
                    "poolId": "So11111111111111111111111111111111111111112",
                    "tokenAddress": "mint-1",
                    "market": "pumpfun",
                    "liquidity": {"usd": 0},
                },
            ],
        }
        pool = _solana_tracker_pool(payload, "mint-1", "pump-amm")
        self.assertEqual(pool["poolId"], "11111111111111111111111111111111")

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
        pool="pump-amm", holder_status="complete",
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
            (event_id,mint,pool,event_received_at,holder_status,
             created_at,updated_at)
            VALUES (?,?,?,?,?,?,?)""",
            (
                event_id, mint, pool, received_at.isoformat(), holder_status,
                received_at.isoformat(), received_at.isoformat(),
            ),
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

    def test_existing_noncanonical_migration_job_is_never_selected(self):
        connection = connect(self.db_path)
        canonical_id = "event-canonical"
        duplicate_id = "event-coalesced"
        self._insert_migration_job(connection, canonical_id)
        connection.execute(
            """UPDATE pumpportal_migration_event_inbox
            SET processing_status='rejected_eligibility'
            WHERE event_id=?""",
            (canonical_id,),
        )
        duplicate_event = {
            "txType": "migrate",
            "mint": self.mint,
            "signature": "coalesced-signature",
            "pool": "pump-amm",
        }
        duplicate_received_at = (self.now + timedelta(seconds=1)).isoformat()
        connection.execute(
            """INSERT INTO pumpportal_migration_event_inbox
            (event_id,signature,mint,pool,received_at,event_json,
             processing_status,processing_error)
            VALUES (?,?,?,?,?,?,'pending',?)""",
            (
                duplicate_id, duplicate_event["signature"], self.mint,
                duplicate_event["pool"], duplicate_received_at,
                json.dumps(duplicate_event),
                f"duplicate_of:{canonical_id}",
            ),
        )
        connection.execute(
            """INSERT INTO migration_enrichment_jobs
            (event_id,mint,pool,event_received_at,created_at,updated_at,
             holder_status)
            VALUES (?,?,?,?,?,?,'complete')""",
            (
                duplicate_id, self.mint, duplicate_event["pool"],
                duplicate_received_at, duplicate_received_at,
                duplicate_received_at,
            ),
        )
        connection.commit()

        self.worker._eligible_tokens(connection, self.now)
        status = connection.execute(
            """SELECT processing_status FROM pumpportal_migration_event_inbox
            WHERE event_id=?""",
            (duplicate_id,),
        ).fetchone()[0]
        self.assertEqual(status, "pending")
        self.assertEqual(
            connection.execute(
                """SELECT COUNT(*) FROM migration_enrichment_jobs
                WHERE event_id=?""",
                (duplicate_id,),
            ).fetchone()[0],
            1,
        )
        eligible = self.worker._eligible_tokens(connection, self.now)
        connection.close()
        self.assertEqual(eligible, [])

    def test_duplicate_migration_signatures_make_one_provider_request_sequence(self):
        mint = "So11111111111111111111111111111111111111112"
        connection = connect(self.db_path)
        initialize_pumpportal_schema(connection)
        connection.execute(
            """INSERT INTO candidates
            (mint,first_seen_at,last_pool_seen_at) VALUES (?,?,?)""",
            (mint, self.now.isoformat(), self.now.isoformat()),
        )
        connection.execute(
            """INSERT INTO snapshots
            (mint,ts,market_source_ts,found,pair_address,market_cap_usd,
             has_social,pairing_status,target_token_mint)
            VALUES (?,?,?,1,'pump-amm',25000,1,'verified_exact_mint',?)""",
            (mint, self.now.isoformat(), self.now.isoformat(), mint),
        )
        connection.commit()

        writer = PumpPortalMigrationWorker(
            db_path=self.db_path, api_key="test-key"
        )
        received_at = self.now.isoformat()
        self.assertTrue(writer._persist_event(
            connection,
            {
                "txType": "migrate",
                "mint": mint,
                "signature": "pumpportal-signature",
                "pool": "pump-amm",
            },
            received_at=received_at,
            source="pumpportal",
        ))
        self.assertTrue(writer._persist_event(
            connection,
            {
                "txType": "migrate",
                "mint": mint,
                "signature": "rpc-signature",
                "pool": "pump-amm",
            },
            received_at=(self.now + timedelta(seconds=2)).isoformat(),
            source="solana_tracker_rpc",
        ))
        connection.execute(
            """UPDATE migration_enrichment_jobs SET holder_status='complete'
            WHERE mint=?""",
            (mint,),
        )
        connection.commit()
        connection.close()

        self.api.search_payload = {
            "status": "success",
            "data": [{"mint": mint, "fees": {"total": 3.0}}],
        }
        self.api.token_info_payload["token"]["mint"] = mint
        self.api.token_info_payload["pools"][0]["tokenAddress"] = mint
        result = self.worker.collect_once(now=self.now)

        self.assertEqual(result["search_requests"], 1)
        self.assertEqual(result["token_info_requests"], 1)
        self.assertEqual(
            [call[0] for call in self.api.calls],
            ["search", "token_info"],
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
        connection.commit()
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

    def test_activity_risk_summary_requires_score_dev_percentage_and_risks(self):
        complete = _token_activity_risk_summary({
            "score": 5,
            "dev": {"percentage": 30.39, "amount": 303_900},
            "risks": [],
        })
        self.assertEqual(complete["status"], "observed")
        self.assertEqual(complete["score"], 5)
        self.assertEqual(complete["dev"]["percentage"], 30.39)
        self.assertEqual(complete["missing_fields"], [])

        incomplete = _token_activity_risk_summary({
            "score": 2,
            "risks": [],
        })
        self.assertEqual(incomplete["status"], "incomplete")
        self.assertEqual(incomplete["missing_fields"], ["dev.percentage"])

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

    def test_failed_migration_request_is_recorded_without_repeating_token_info(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-retry")
        connection.commit()
        connection.close()
        self.api.token_info_error = SolanaTrackerError("temporary failure")
        first = self.worker.collect_once(now=self.now)
        self.api.token_info_error = None
        later = self.worker.collect_once(now=self.now + timedelta(days=2))

        self.assertEqual(first["token_info_failures"], 1)
        self.assertEqual(later["token_info_requests"], 0)
        self.assertEqual(
            [call[0] for call in self.api.calls].count("token_info"), 1
        )
        connection = sqlite3.connect(self.db_path)
        statuses = connection.execute(
            """SELECT status FROM solana_tracker_token_info_observations
            ORDER BY id"""
        ).fetchall()
        connection.close()
        self.assertEqual(statuses, [("failed",)])

    def test_incomplete_h24_stats_fall_back_without_retrying_token_info(self):
        self.api.token_info_payload["pools"] = [{
            "poolId": "11111111111111111111111111111111",
            "tokenAddress": self.mint,
            "quoteToken": "So11111111111111111111111111111111111111112",
            "market": "pumpswap",
            "price": {"usd": 0.01},
            "marketCap": {"usd": 25_000},
            "tokenSupply": 1000000,
            "liquidity": {"usd": 20000},
        }]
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
        self.assertEqual(job[:3], ("complete", "failed", 1))
        self.assertIsNone(job[3])
        self.assertIn("pool-stats response lacked required 24h buy/sell counts", job[4])

        self.assertEqual(
            [call[0] for call in self.api.calls].count("token_info"), 1
        )
        self.assertIn(
            ("pool_stats", self.mint, "11111111111111111111111111111111"),
            self.api.calls,
        )

    def test_migration_stats_are_skipped_when_token_info_fee_gate_fails(self):
        pool_id = "11111111111111111111111111111111"
        self.api.search_payload = {
            "status": "success",
            "data": [{"mint": self.mint, "fees": {"total": 0.1}}],
        }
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
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-fee-fail")
        connection.commit()
        connection.close()

        result = self.worker.collect_once(now=self.now)

        self.assertEqual(result["token_info_failures"], 0)
        self.assertEqual(result["token_info_requests"], 0)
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
        self.assertIsNone(observation)
        self.assertEqual(job, ("skipped_fee_minimum",))
        self.assertEqual(snapshot, (None, None, None))

    def test_migration_waits_for_initial_rugcheck_without_retry_scheduling(self):
        connection = connect(self.db_path)
        self._insert_migration_job(
            connection, "event-rugcheck-pending", holder_status="pending"
        )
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
        self.assertIsNone(job[1])
        self.assertEqual(job[2], "pending")
        self.assertIsNone(job[3])

    def test_migration_search_resumes_when_initial_rugcheck_finishes(self):
        connection = connect(self.db_path)
        self._insert_migration_job(
            connection, "event-rugcheck-refresh", holder_status="pending"
        )
        connection.commit()
        connection.close()

        with patch(
            "app.callouts._rug_risk_gate",
            return_value={"status": "UNSUPPORTED", "reason": "not_observed"},
        ):
            first_result = self.worker.collect_once(now=self.now)

        self.assertEqual(first_result["search_requests"], 0)
        connection = sqlite3.connect(self.db_path)
        connection.execute(
            """UPDATE migration_enrichment_jobs SET holder_status='complete'
            WHERE event_id='event-rugcheck-refresh'"""
        )
        connection.commit()
        connection.close()
        with patch(
            "app.callouts._rug_risk_gate",
            return_value={"status": "PASS"},
        ):
            retry_result = self.worker.collect_once(
                now=self.now + timedelta(seconds=3)
            )

        self.assertEqual(retry_result["search_requests"], 1)
        self.assertEqual(
            [call[0] for call in self.api.calls].count("search"), 1
        )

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

    def test_migration_rugcheck_context_uses_only_associated_snapshot_pool(self):
        connection = connect(self.db_path)
        connection.row_factory = sqlite3.Row
        self._insert_migration_job(connection, "event-matched-pool")
        connection.execute(
            """UPDATE pumpportal_migration_event_inbox
            SET matched_snapshot_id=? WHERE event_id=?""",
            (self.snapshot_id, "event-matched-pool"),
        )

        snapshot = self.worker._migration_rug_snapshot(
            connection,
            {"event_id": "event-matched-pool", "mint": self.mint},
            self.now,
        )

        self.assertEqual(snapshot["pair_address"], "pool-1")
        self.assertEqual(snapshot["mint"], self.mint)
        connection.close()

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

    def test_unattempted_migration_search_precedes_repeated_rugcheck_retries(self):
        connection = connect(self.db_path)
        for event_id, mint, seconds_ago, attempts in (
            ("event-stale-1", "mint-stale-1", 180, 225),
            ("event-stale-2", "mint-stale-2", 120, 160),
        ):
            received_at = self.now - timedelta(seconds=seconds_ago)
            self._insert_migration_job(
                connection, event_id, mint=mint, received_at=received_at
            )
            connection.execute(
                """UPDATE migration_enrichment_jobs
                SET search_last_error='holder_concentration_coverage_incomplete',
                    search_next_attempt_at=?,holder_attempt_count=?
                WHERE event_id=?""",
                (self.now.isoformat(), attempts, event_id),
            )
        self._insert_migration_job(
            connection,
            "event-new",
            mint="mint-new",
            received_at=self.now - timedelta(seconds=60),
        )
        connection.commit()
        connection.close()

        gated_mints = []

        def rugcheck_gate(_connection, snapshot):
            gated_mints.append(snapshot["mint"])
            return {"status": "PASS"}

        with patch("app.callouts._rug_risk_gate", side_effect=rugcheck_gate):
            result = self.worker.collect_once(now=self.now)

        self.assertEqual(result["search_requests"], 1)
        self.assertEqual(gated_mints, ["mint-new"])
        self.assertEqual(self.api.calls[0][0:2], ("search", "mint-new"))

    def test_creator_history_rugcheck_rejection_is_reactivated_only(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-creator-history")
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET search_status='rejected',
                search_last_error='RugCheck rejected migration: '
                    || 'rugcheck_reports_danger_level_risks',
                fee_status='skipped_rugcheck_rejected',
                dex_status='skipped_rugcheck_rejected'
            WHERE event_id='event-creator-history'"""
        )
        connection.execute(
            """UPDATE pumpportal_migration_event_inbox
            SET processing_status='rejected_rugcheck',
                processing_error='RugCheck rejected migration: '
                    || 'rugcheck_reports_danger_level_risks'
            WHERE event_id='event-creator-history'"""
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS token_checks (
                id INTEGER PRIMARY KEY,
                mint TEXT,
                snapshot_id INTEGER,
                checked_at TEXT,
                danger_risk_count INTEGER,
                creator TEXT,
                risks_json TEXT
            )"""
        )
        connection.execute(
            """INSERT INTO token_checks
            (mint,snapshot_id,checked_at,danger_risk_count,creator,risks_json)
            VALUES (?,?,?,?,?,?)""",
            (
                self.mint,
                self.snapshot_id,
                self.now.isoformat(),
                1,
                "RZt69VG7ECgdL2EMGYuQpzSiB1QYGzchz6qv1Yemzq8",
                json.dumps([{
                    "name": "Creator history of rugged tokens",
                    "level": "danger",
                }]),
            ),
        )
        connection.commit()

        self.worker._reactivate_creator_history_rugcheck_rejections(
            connection, self.now
        )

        job = connection.execute(
            """SELECT search_status,fee_status,dex_status
            FROM migration_enrichment_jobs
            WHERE event_id='event-creator-history'"""
        ).fetchone()
        event_status = connection.execute(
            """SELECT processing_status
            FROM pumpportal_migration_event_inbox
            WHERE event_id='event-creator-history'"""
        ).fetchone()[0]
        connection.close()
        self.assertEqual(job, ("pending", "pending", "pending"))
        self.assertEqual(event_status, "pending")

    def test_exhausted_rugcheck_jobs_are_closed_from_active_inbox(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-rugcheck-exhausted")
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET holder_status='failed',search_status='failed',
                search_last_error='RugCheck report unavailable or incomplete; '
                    || 'no retry scheduled.',
                fee_status='skipped_rugcheck_unavailable',
                dex_status='skipped_rugcheck_unavailable'
            WHERE event_id='event-rugcheck-exhausted'"""
        )
        connection.execute(
            """UPDATE pumpportal_migration_event_inbox
            SET processing_status='pending',
                processing_error='waiting_for_market_snapshot'
            WHERE event_id='event-rugcheck-exhausted'"""
        )
        connection.commit()

        count = self.worker._reconcile_exhausted_rugcheck_migrations(
            connection, self.now
        )

        state = connection.execute(
            """SELECT p.processing_status,p.processing_error,
                      p.next_discovery_at,j.search_status,j.holder_status
            FROM pumpportal_migration_event_inbox p
            JOIN migration_enrichment_jobs j USING(event_id)
            WHERE p.event_id='event-rugcheck-exhausted'"""
        ).fetchone()
        connection.close()
        self.assertEqual(count, 1)
        self.assertEqual(state[0], "failed_rugcheck_unavailable")
        self.assertEqual(
            state[1],
            "RugCheck report unavailable or incomplete; no retry scheduled.",
        )
        self.assertIsNone(state[2])
        self.assertEqual(state[3:], ("failed", "failed"))

    def test_later_valid_rugcheck_reopens_search_after_prior_exhaustion(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-rugcheck-recovered")
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET holder_status='complete',search_status='failed',
                search_last_error='RugCheck report unavailable or incomplete; '
                    || 'no retry scheduled.',
                fee_status='skipped_rugcheck_unavailable',
                dex_status='skipped_rugcheck_unavailable'
            WHERE event_id='event-rugcheck-recovered'"""
        )
        connection.execute(
            """UPDATE pumpportal_migration_event_inbox
            SET processing_status='failed_rugcheck_unavailable',
                processing_error='RugCheck report unavailable or incomplete; '
                    || 'no retry scheduled.'
            WHERE event_id='event-rugcheck-recovered'"""
        )
        connection.execute(
            """INSERT INTO security_observations
            (snapshot_id,mint,observed_at,http_status,report_parse_status,
             report_semantic_status,report_freshness_status,total_holders,
             top_holders_json)
            VALUES (?,?,?,200,'valid','valid','missing',250,'[]')""",
            (self.snapshot_id, self.mint, self.now.isoformat()),
        )
        connection.commit()

        count = self.worker._reactivate_market_index_waiting_migrations(
            connection, self.now
        )

        job = connection.execute(
            """SELECT search_status,search_last_error,fee_status,dex_status
            FROM migration_enrichment_jobs
            WHERE event_id='event-rugcheck-recovered'"""
        ).fetchone()
        event = connection.execute(
            """SELECT processing_status,processing_error
            FROM pumpportal_migration_event_inbox
            WHERE event_id='event-rugcheck-recovered'"""
        ).fetchone()
        connection.close()
        self.assertEqual(count, 1)
        self.assertEqual(job, ("pending", None, "pending", "pending"))
        self.assertEqual(event, ("pending", "waiting_for_market_snapshot"))

    def test_incomplete_holder_coverage_failure_is_reactivated_once(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-holder-coverage")
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET search_status='failed',
                search_last_error='RugCheck did not pass; no retry scheduled: '
                    || 'holder_concentration_coverage_incomplete',
                fee_status='skipped_rugcheck_unavailable',
                dex_status='skipped_rugcheck_unavailable'
            WHERE event_id='event-holder-coverage'"""
        )
        connection.execute(
            """UPDATE pumpportal_migration_event_inbox
            SET processing_status='failed_rugcheck_unavailable',
                processing_error='RugCheck did not pass; no retry scheduled: '
                    || 'holder_concentration_coverage_incomplete'
            WHERE event_id='event-holder-coverage'"""
        )
        connection.commit()
        connection.close()

        result = self.worker.collect_once(now=self.now)

        self.assertEqual(result["search_requests"], 1)
        self.assertEqual(self.api.calls[0][0:2], ("search", self.mint))
        connection = connect(self.db_path)
        connection.row_factory = sqlite3.Row
        job = connection.execute(
            """SELECT search_status,search_last_error,fee_status,dex_status
            FROM migration_enrichment_jobs
            WHERE event_id='event-holder-coverage'"""
        ).fetchone()
        event = connection.execute(
            """SELECT processing_status,processing_error
            FROM pumpportal_migration_event_inbox
            WHERE event_id='event-holder-coverage'"""
        ).fetchone()
        connection.close()
        self.assertEqual(job["search_status"], "complete")
        self.assertIsNone(job["search_last_error"])
        self.assertEqual(job["fee_status"], "complete")
        self.assertEqual(job["dex_status"], "pending")
        self.assertEqual(event["processing_status"], "pending")
        self.assertIsNone(event["processing_error"])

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
            "data": [{"mint": self.mint, "fees": {"total": 1.29}}],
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
            ("rejected", 1.29, "skipped_fee_minimum", "skipped_fee_minimum"),
        )

    def test_missing_search_fee_evidence_is_terminal_without_second_request(self):
        connection = connect(self.db_path)
        self._insert_migration_job(connection, "event-search-retry")
        connection.commit()
        connection.close()
        self.api.search_payload = {"status": "success", "data": []}

        first = self.worker.collect_once(now=self.now)
        later = self.worker.collect_once(now=self.now + timedelta(days=2))

        self.assertEqual(first["search_requests"], 1)
        self.assertEqual(later["search_requests"], 0)
        self.assertEqual(first["token_info_requests"], 0)
        self.assertEqual(later["token_info_requests"], 0)
        self.assertEqual(
            [call[0] for call in self.api.calls].count("search"), 1
        )
        connection = sqlite3.connect(self.db_path)
        job = connection.execute(
            """SELECT search_status,search_attempt_count,search_next_attempt_at
            FROM migration_enrichment_jobs WHERE event_id='event-search-retry'"""
        ).fetchone()
        connection.close()
        self.assertEqual(job[0:2], ("failed", 1))
        self.assertIsNone(job[2])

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
            SET search_status='complete',search_fee_total=1.3,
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
            """UPDATE migration_enrichment_jobs SET search_fee_total=1.29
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
            "liquidity": {"usd": 20_000},
        }]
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
        self.assertIn("pool-stats response lacked required 24h buy/sell counts", observation[1])
        self.assertEqual(job[0], "failed")
        self.assertIsNone(job[1])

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

    def test_token_info_429_is_recorded_as_failure_without_special_retry(self):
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
        self.assertEqual(retry["token_info_requests"], 0)
        self.assertEqual(
            [call[0] for call in self.api.calls].count("token_info"),
            1,
        )


if __name__ == "__main__":
    unittest.main()
