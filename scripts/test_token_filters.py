import unittest
import json
import sqlite3
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from app import callouts
from app import token_analysis
from app.db import connect_runtime, run_write_transaction
from app.pumpportal import PumpPortalMigrationWorker
from app.token_filters import (
    CriterionStatus,
    ObservedField,
    OverallStatus,
    evaluate_profile,
    get_profile,
    resolve_protocol,
)


PROVIDER_RESPONSE_FIXTURES = {
    "raydium": {"dex_id": "raydium"},
    "pumpAmm": {"dex_id": "pumpswap"},
    "orca": {"dex_id": "orca"},
}


def _verified_authority_evidence(mint, as_of, *, mint_status="absent",
                                 freeze_status="absent"):
    claim = {
        "mint": mint,
        "source": "direct_rpc_getAccountInfo",
        "source_kind": "direct_on_chain_account",
        "verification_status": "verified_on_chain_at_observation",
        "parse_status": "verified",
        "observed_at": as_of,
    }
    fields = {}
    for name, status in (
        ("mint_authority", mint_status),
        ("freeze_authority", freeze_status),
    ):
        claim[name] = {"status": status, "address": None}
        fields[name] = {
            "status": status,
            "current_status": status,
            "freshness_status": "fresh",
            "direct_claim": claim,
        }
    return {
        "source_kind": "authority_evidence_resolution",
        "as_of": as_of,
        "fields": fields,
    }


def _provider_authority_evidence(mint, as_of, *, freshness="fresh",
                                 mint_status="absent",
                                 freeze_status="absent"):
    return {
        "source_kind": "authority_evidence_resolution",
        "as_of": as_of,
        "solana_tracker": {
            "source": "solana_tracker_token_info",
            "source_kind": "provider_reported",
            "mint": mint,
            "as_of": as_of,
            "observed_at": as_of,
            "freshness_status": freshness,
            "status": "valid",
            "fields": {
                "mint_authority": {
                    "status": mint_status,
                    "address": None,
                },
                "freeze_authority": {
                    "status": freeze_status,
                    "address": None,
                },
            },
        },
    }


class TokenFilterProfileTests(unittest.TestCase):
    def test_pre_migration_filters_are_configured_but_disabled(self):
        config_path = Path(__file__).resolve().parents[1] / "config" / "pre_migration_rule.json"
        config = json.loads(config_path.read_text(encoding="utf-8"))
        profile = get_profile("pre_bond")

        self.assertFalse(config["enabled"])
        self.assertIs(config["requires_bonded"], False)
        self.assertEqual(config["market_cap_usd"], {
            "minimum": 8_000, "maximum": 40_000,
        })
        self.assertEqual(config["pool_liquidity_usd"]["minimum"], 8_000)
        self.assertEqual(config["buy_ratio_h24"]["minimum"], 0.60)
        self.assertEqual(config["volume_to_market_cap_h24"]["minimum"], 0.01)
        self.assertEqual(config["price_change_m5_pct"]["minimum"], 30)
        self.assertIsNone(config["price_change_h1_pct"])
        self.assertEqual(config["fees_paid_sol"]["minimum"], 1)
        self.assertEqual(config["holder_concentration_max_pct"], {
            "top1": 35, "top5": 65, "top10": 75,
        })
        self.assertEqual(profile["bounds"]["marketCap"], {
            "min": 8_000, "max": 40_000,
        })
        self.assertEqual(profile["bounds"]["liquidity"]["min"], 8_000)
        self.assertEqual(profile["bounds"]["fees"]["min"], 1)

        with self.assertLogs(callouts.LOGGER, level="WARNING"):
            self.assertFalse(callouts._filter_profile_allows_snapshot(
                None, {}, {"mint": "fixture"}, "pre-migration"
            ))

    def test_retired_helius_authority_observation_cannot_satisfy_current_gate(self):
        as_of = "2026-10-15T12:00:00+00:00"
        historical_claim = {
            "mint": "mint",
            "source": "helius_rpc_getAccountInfo",
            "source_kind": "direct_on_chain_account",
            "verification_status": "verified_on_chain_at_observation",
            "parse_status": "verified",
            "observed_at": as_of,
            "mint_authority": {"status": "absent", "address": None},
            "freeze_authority": {"status": "absent", "address": None},
        }
        connection = sqlite3.connect(":memory:")
        try:
            with patch.object(
                token_analysis,
                "latest_authority_claims",
                return_value=(historical_claim, None),
            ):
                authority = token_analysis._authority_resolution(
                    connection, "mint", as_of
                )
        finally:
            connection.close()

        result = evaluate_profile(
            "post_bond",
            {
                "mint": "mint",
                "as_of": as_of,
                "market_cap_usd": 30_000,
                "fees": 10,
                "has_social": 1,
                "authority_evidence": authority,
            },
        )
        self.assertEqual(
            result.criteria["mint_authority_disabled"].status,
            CriterionStatus.NOT_CONFIGURED,
        )
        self.assertEqual(
            result.criteria["freeze_authority_disabled"].status,
            CriterionStatus.NOT_CONFIGURED,
        )


    def test_post_bond_market_cap_is_unsupported_without_as_of_market_time(self):
        row = {
            "profile_security_snapshot_id": None,
            "profile_launchpad": None,
        }
        snapshot = {
            "mint": "mint",
            "market_cap_usd": 20_000,
            "dex_id": "pumpswap",
            "txns_h24": 100,
            "ts": "2026-01-01T12:00:00+00:00",
            "market_source_ts": "2026-01-01T12:00:01+00:00",
            "has_social": 0,
            "raw_json": "{}",
        }
        observation = callouts._filter_profile_observation(row, snapshot)
        result = evaluate_profile("post_bond", observation)
        self.assertEqual(
            result.criteria["marketCap"].status,
            CriterionStatus.UNSUPPORTED,
        )
        self.assertEqual(result.status, OverallStatus.BLOCKED)

    def test_post_bond_requires_both_authorities_verified_absent(self):
        as_of = "2026-01-01T12:00:00+00:00"
        observation = {
            "mint": "mint",
            "as_of": as_of,
            "authority_evidence": _verified_authority_evidence("mint", as_of),
            "market_cap_usd": 20_000,
            "dex_id": "pumpswap",
        }
        passed = evaluate_profile("post_bond", observation)
        self.assertEqual(
            passed.criteria["mint_authority_disabled"].status,
            CriterionStatus.PASS,
        )
        self.assertEqual(
            passed.criteria["freeze_authority_disabled"].status,
            CriterionStatus.PASS,
        )

    def test_fresh_sol_tracker_authorities_are_context_not_a_required_gate(self):
        as_of = "2026-01-01T12:00:00+00:00"
        result = evaluate_profile(
            "post_bond",
            {
                "mint": "mint",
                "as_of": as_of,
                "authority_evidence": _provider_authority_evidence(
                    "mint", as_of,
                ),
                "market_cap_usd": 20_000,
                "has_social": True,
                "global_fees_paid_sol": 10,
            },
        )
        for name in ("mint_authority_disabled", "freeze_authority_disabled"):
            self.assertEqual(result.criteria[name].status, CriterionStatus.NOT_CONFIGURED)
            self.assertIn(
                "Direct on-chain", result.criteria[name].source_field
            )
        self.assertEqual(result.status, OverallStatus.ELIGIBLE)

    def test_stale_or_malformed_sol_tracker_authority_evidence_is_unknown(self):
        as_of = "2026-01-01T12:00:00+00:00"
        stale = _provider_authority_evidence(
            "mint", as_of, freshness="stale"
        )
        malformed_cases = []
        malformed_address = _provider_authority_evidence("mint", as_of)
        malformed_address["solana_tracker"]["fields"]["mint_authority"][
            "address"
        ] = {"unexpected": "shape"}
        malformed_cases.append(malformed_address)
        missing_address = _provider_authority_evidence("mint", as_of)
        del missing_address["solana_tracker"]["fields"]["mint_authority"][
            "address"
        ]
        malformed_cases.append(missing_address)
        for evidence in (stale, *malformed_cases):
            result = evaluate_profile(
                "post_bond",
                {
                    "mint": "mint",
                    "as_of": as_of,
                    "authority_evidence": evidence,
                    "market_cap_usd": 20_000,
                },
            )
            self.assertEqual(
                result.criteria["mint_authority_disabled"].status,
                CriterionStatus.NOT_CONFIGURED,
            )

    def test_authority_resolution_rejects_stale_provider_observation(self):
        as_of = "2026-01-02T12:00:00+00:00"
        observed_at = "2026-01-01T09:59:59+00:00"
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        connection.execute(
            """CREATE TABLE solana_tracker_token_info_observations (
                id INTEGER PRIMARY KEY,mint TEXT,observed_at TEXT,
                authority_status TEXT,authority_evidence_json TEXT
            )"""
        )
        evidence = _provider_authority_evidence("mint", observed_at)
        evidence["solana_tracker"]["as_of"] = observed_at
        evidence["solana_tracker"]["observed_at"] = observed_at
        connection.execute(
            """INSERT INTO solana_tracker_token_info_observations
            VALUES (1,?,?, 'valid',?)""",
            ( "mint", observed_at, json.dumps(
                evidence["solana_tracker"]
            )),
        )
        try:
            with patch.object(
                token_analysis, "latest_authority_claims",
                return_value=(None, None),
            ):
                resolved = token_analysis._authority_resolution(
                    connection, "mint", as_of
                )
            result = evaluate_profile(
                "post_bond",
                {
                    "mint": "mint",
                    "as_of": as_of,
                    "authority_evidence": resolved,
                },
            )
            self.assertEqual(
                resolved["solana_tracker"]["freshness_status"], "stale"
            )
            self.assertEqual(
                result.criteria["mint_authority_disabled"].status,
                CriterionStatus.NOT_CONFIGURED,
            )
        finally:
            connection.close()

    def test_post_bond_missing_authority_data_is_unknown_and_nonblocking(self):
        as_of = "2026-01-01T12:00:00+00:00"
        base = {
            "mint": "mint",
            "as_of": as_of,
            "market_cap_usd": 20_000,
            "dex_id": "pumpswap",
            "has_social": True,
            "global_fees_paid_sol": 10,
        }
        result = evaluate_profile(
            "post_bond",
            base,
        )
        self.assertEqual(
            result.criteria["mint_authority_disabled"].status,
            CriterionStatus.NOT_CONFIGURED,
        )
        self.assertEqual(
            result.criteria["freeze_authority_disabled"].status,
            CriterionStatus.NOT_CONFIGURED,
        )
        self.assertEqual(result.status, OverallStatus.ELIGIBLE)

    def test_post_bond_blocks_if_either_authority_remains_enabled(self):
        as_of = "2026-01-01T12:00:00+00:00"
        evidence = _verified_authority_evidence(
            "mint", as_of, freeze_status="present"
        )
        result = evaluate_profile(
            "post_bond",
            {
                "mint": "mint",
                "as_of": as_of,
                "authority_evidence": evidence,
                "market_cap_usd": 20_000,
                "has_social": True,
                "global_fees_paid_sol": 10,
            },
        )
        self.assertEqual(
            result.criteria["mint_authority_disabled"].status,
            CriterionStatus.PASS,
        )
        self.assertEqual(
            result.criteria["freeze_authority_disabled"].status,
            CriterionStatus.FAIL,
        )
        self.assertEqual(result.status, OverallStatus.INELIGIBLE)

    def test_verified_active_direct_authority_still_fails_when_provider_conflicts(self):
        as_of = "2026-01-01T12:00:00+00:00"
        evidence = _verified_authority_evidence(
            "mint", as_of, mint_status="present"
        )
        field = evidence["fields"]["mint_authority"]
        field["status"] = "conflicting"
        field["current_status"] = "conflicting"
        result = evaluate_profile(
            "post_bond",
            {
                "mint": "mint",
                "as_of": as_of,
                "authority_evidence": evidence,
                "market_cap_usd": 20_000,
                "has_social": True,
                "global_fees_paid_sol": 10,
            },
        )
        self.assertEqual(
            result.criteria["mint_authority_disabled"].status,
            CriterionStatus.FAIL,
        )
        self.assertEqual(result.status, OverallStatus.INELIGIBLE)

    def test_post_bond_does_not_accept_stale_or_mismatched_authority_claims(self):
        as_of = "2026-01-01T12:00:00+00:00"
        stale = _verified_authority_evidence("mint", as_of)
        stale["fields"]["mint_authority"]["freshness_status"] = "stale"
        mismatched = _verified_authority_evidence("other-mint", as_of)
        for evidence in (stale, mismatched):
            with self.subTest(evidence=evidence):
                result = evaluate_profile(
                    "post_bond",
                    {
                        "mint": "mint",
                        "as_of": as_of,
                        "authority_evidence": evidence,
                    },
                )
                self.assertEqual(
                    result.criteria["mint_authority_disabled"].status,
                    CriterionStatus.NOT_CONFIGURED,
                )
















class TokenFilterProtocolAndRemainingTests(unittest.TestCase):




    def test_launchpad_identifiers_without_provider_evidence_stay_unresolved(self):
        for identifier in ("pump", "pumpAmm", "liquidAf", "liquidAfAmm",
                           "moonshot", "moonshotApp"):
            with self.subTest(identifier=identifier):
                resolved, _, _ = resolve_protocol({"provider_protocol": identifier})
                self.assertIsNone(resolved)





    def test_post_bond_has_no_configured_holder_or_transaction_requirement(self):
        as_of = "2026-01-01T12:00:00+00:00"
        result = evaluate_profile(
            "post_bond", {
                "mint": "mint",
                "as_of": as_of,
                "authority_evidence": _verified_authority_evidence("mint", as_of),
                "market_cap_usd": 20_000,
                "has_social": True,
                "global_fees_paid_sol": 10,
            }
        )

        self.assertEqual(result.criteria["holders"].status, CriterionStatus.NOT_CONFIGURED)
        self.assertEqual(
            result.criteria["transactions"].status, CriterionStatus.NOT_CONFIGURED
        )
        self.assertEqual(result.criteria["marketCap"].status, CriterionStatus.PASS)
        self.assertEqual(
            result.criteria["atLeastOneSocial"].status,
            CriterionStatus.PASS,
        )
        self.assertEqual(result.criteria["fees"].status, CriterionStatus.PASS)
        self.assertEqual(result.status, OverallStatus.ELIGIBLE)


class ActiveCalloutProfileIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database_path = Path(self.temp_dir.name) / "hunter-test.db"
        connection = sqlite3.connect(self.database_path)
        connection.executescript(
            """
            CREATE TABLE candidates (mint TEXT PRIMARY KEY);
            CREATE TABLE snapshots (
                id INTEGER PRIMARY KEY,
                mint TEXT, target_token_mint TEXT, ts TEXT, market_source_ts TEXT,
                market_source TEXT, market_data_status TEXT,
                found INTEGER, dex_id TEXT, pair_address TEXT,
                pairing_status TEXT, mcap REAL, market_cap_usd REAL,
                fdv_usd REAL, price_usd REAL, liquidity_usd REAL,
                volume_h24_usd REAL, price_change_m5_pct REAL,
                price_change_h1_pct REAL,
                buys_h24 INTEGER, sells_h24 INTEGER, txns_h24 INTEGER,
                pair_created_at_ms INTEGER,
                has_social INTEGER, raw_json TEXT
            );
            CREATE TABLE token_lifecycle_observations (
                snapshot_id INTEGER PRIMARY KEY,
                mint TEXT NOT NULL,launchpad TEXT,status TEXT NOT NULL,
                observed_at TEXT NOT NULL,source TEXT NOT NULL,
                curve_address TEXT,curve_slot INTEGER,
                migration_signature TEXT,destination_pool TEXT,evidence_json TEXT,
                error TEXT
            );
            """
        )
        callouts.initialize_callout_schema(connection)
        from app.rugcheck_logger import _initialize_database_schema
        _initialize_database_schema(connection)
        connection.execute(
            """INSERT INTO automatic_callout_scan_state
            (id,last_snapshot_id,updated_at) VALUES (1,0,?)""",
            (datetime.now(timezone.utc).isoformat(),),
        )
        connection.commit()
        connection.close()

    def tearDown(self):
        self.temp_dir.cleanup()

    def _insert_candidate(
        self,
        *,
        stage,
        market_cap,
        mint=None,
        lifecycle_status=None,
        lifecycle_observed_at=None,
        dex_id="unmapped-dex",
        has_social=1,
        raw_json=None,
        txns_h24=100,
        liquidity_usd=10_000,
        volume_h24_usd=None,
        buys_h24=60,
        sells_h24=40,
        lifecycle_source="pumpportal",
        lifecycle_launchpad="pump.fun",
        lifecycle_evidence=None,
        fee_total=10,
        kol_holder_scan=True,
    ):
        snapshot_time = datetime.now(timezone.utc).isoformat()
        mint = mint or f"mint-{stage}-{market_cap}"
        pair_json = raw_json or json.dumps({
            "chainId": "solana",
            "pairAddress": "pair",
            "dexId": dex_id,
            "baseToken": {"address": mint, "symbol": "TOKEN"},
            "quoteToken": {"address": "QuoteMint", "symbol": "QUOTE"},
        })
        if (
            volume_h24_usd is None
            and isinstance(market_cap, (int, float))
            and not isinstance(market_cap, bool)
            and market_cap > 0
        ):
            volume_h24_usd = market_cap * 0.05
        connection = sqlite3.connect(self.database_path)
        connection.execute(
            """INSERT INTO candidates (mint) VALUES (?)""",
            (mint,),
        )
        snapshot_cursor = connection.execute(
            """INSERT INTO snapshots
            (mint,target_token_mint,ts,market_source_ts,market_source,market_data_status,found,
             dex_id,pair_address,pairing_status,market_cap_usd,price_usd,
             liquidity_usd,volume_h24_usd,price_change_m5_pct,has_social,raw_json,txns_h24,
             buys_h24,sells_h24)
            VALUES (?,?,?,?,'solana_tracker','complete',1,?,?,
                    'verified_exact_mint',?,1,?,?,?,?,?,?,?,?)""",
            (
                mint,
                mint,
                snapshot_time,
                snapshot_time,
                dex_id,
                "pair",
                market_cap,
                liquidity_usd,
                volume_h24_usd,
                50.0,
                has_social,
                pair_json,
                txns_h24,
                buys_h24,
                sells_h24,
            ),
        )
        snapshot_id = snapshot_cursor.lastrowid
        default_status = {
            "post-migration": "MIGRATED_CONFIRMED",
        }.get(stage)
        observed_status = (
            default_status if lifecycle_status is None else lifecycle_status
        )
        if observed_status == "MIGRATED_CONFIRMED":
            tracked_wallets = [
                f"fixture-kol-wallet-{index}" for index in (1, 2)
            ]
            for index in (1, 2):
                wallet = f"fixture-kol-wallet-{index}"
                connection.execute(
                    """INSERT OR IGNORE INTO tracked_kol_wallets
                    (address,name) VALUES (?,?)""",
                    (wallet, f"Fixture KOL {index}"),
                )
            if kol_holder_scan:
                connection.execute(
                    """INSERT INTO solana_tracker_kol_holder_scans
                    (mint,status,requested_at,next_attempt_at,observed_at,
                     pages_fetched,total_holders,matched_wallets_json,
                     tracked_wallets_json)
                    VALUES (?,'matched',?,?,?,?,?,?,?)""",
                    (
                        mint, snapshot_time, snapshot_time, snapshot_time,
                        1, 100, json.dumps(tracked_wallets),
                        json.dumps(tracked_wallets),
                    ),
                )
            holder_rows = [
                {"owner": f"owner-{index}", "pool": False, "pct": pct}
                for index, pct in enumerate([20, 10, 8, 6, 5, 4, 3, 2, 1, 1])
            ]
            connection.execute(
                """INSERT INTO security_observations
                (snapshot_id,mint,observed_at,http_status,rugged,
                 report_parse_status,report_semantic_status,
                 top_holders_json,risks_json,danger_risk_count,warn_risk_count)
                VALUES (?,?,?,200,0,'valid','valid',?,'[]',0,0)""",
                (snapshot_id, mint, snapshot_time, json.dumps(holder_rows)),
            )
            profile = {
                "status": "available",
                "mint": mint,
                "social_links_status": "available",
                "social_links": [{
                    "platform": "twitter",
                    "url": "https://x.com/fixture",
                }],
            }
            connection.execute(
                """INSERT INTO solana_tracker_token_info_observations
                (mint,snapshot_id,observed_at,status,token_profile_json,
                 risk_activity_json)
                VALUES (?,?,?,'success',?,
                        '{"status":"observed","score":0,"dev":{"percentage":0},"risks":[]}')""",
                (mint, snapshot_id, snapshot_time, json.dumps(profile)),
            )
        if observed_status is not None:
            event_time = lifecycle_observed_at or snapshot_time
            evidence = lifecycle_evidence if lifecycle_evidence is not None else {
                "pumpportal_migration_event": observed_status == "MIGRATED_CONFIRMED",
                "received_at": event_time,
                "event": {
                    "txType": "migrate",
                    "mint": mint,
                    "signature": "fixture-signature",
                    "pool": "fixture-pool",
                } if observed_status == "MIGRATED_CONFIRMED" else None,
            }
            if observed_status == "MIGRATED_CONFIRMED" and fee_total is not None:
                connection.execute(
                    """INSERT INTO solana_tracker_token_info_observations
                    (mint,snapshot_id,observed_at,status,risk_fee_total,
                     risk_fees_json,risk_activity_json)
                    VALUES (?,?,?,'success',?,'{"total":10}',
                            '{"status":"observed","score":0,"dev":{"percentage":0},"risks":[]}')""",
                    (mint, snapshot_id, snapshot_time, fee_total),
                )
            connection.execute(
                """INSERT INTO token_lifecycle_observations
                (snapshot_id,mint,launchpad,status,observed_at,source,
                 migration_signature,destination_pool,evidence_json)
                VALUES (?,?,?,?,?,?,?,?,?)""",
                (
                    snapshot_id,
                    mint,
                    lifecycle_launchpad,
                    observed_status,
                    lifecycle_observed_at or snapshot_time,
                    lifecycle_source,
                    "fixture-signature" if observed_status == "MIGRATED_CONFIRMED" else None,
                    "fixture-pool" if observed_status == "MIGRATED_CONFIRMED" else None,
                    json.dumps(evidence),
                ),
            )
            migration_event = evidence.get("event")
            if (
                observed_status == "MIGRATED_CONFIRMED"
                and lifecycle_source == "pumpportal"
                and lifecycle_launchpad == "pump.fun"
                and evidence.get("pumpportal_migration_event") is True
                and isinstance(migration_event, dict)
                and migration_event.get("txType") == "migrate"
                and migration_event.get("mint") == mint
                and migration_event.get("signature") == "fixture-signature"
                and migration_event.get("pool") == "fixture-pool"
            ):
                event_id = f"fixture-migration-{mint}"
                event_received_at = lifecycle_observed_at or snapshot_time
                connection.execute(
                    """INSERT INTO pumpportal_migration_event_inbox
                    (event_id,signature,mint,pool,received_at,event_json,
                     processing_status)
                    VALUES (?,?,?,?,?,?,'associated')""",
                    (
                        event_id,
                        "fixture-signature",
                        mint,
                        "fixture-pool",
                        event_received_at,
                        json.dumps(migration_event),
                    ),
                )
                connection.execute(
                    """INSERT INTO migration_enrichment_jobs
                    (event_id,mint,pool,event_received_at,search_status,
                     search_fee_total,search_data_received_at,created_at,updated_at)
                    VALUES (?,?,?,?,'complete',3.0,?,?,?)""",
                    (
                        event_id,
                        mint,
                        "fixture-pool",
                        event_received_at,
                        snapshot_time,
                        snapshot_time,
                        snapshot_time,
                    ),
                )
        connection.commit()
        connection.close()
        return snapshot_id

    def test_kol_holder_gate_requires_two_distinct_tracked_wallets(self):
        mint = "kol-distinct-holder-gate"
        snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=20_000,
            mint=mint,
            kol_holder_scan=False,
        )
        connection = sqlite3.connect(self.database_path)
        try:
            snapshot = connection.execute(
                "SELECT mint,ts FROM snapshots WHERE id=?",
                (snapshot_id,),
            ).fetchone()
            tracked_wallets = [
                "fixture-kol-wallet-1",
                "fixture-kol-wallet-2",
            ]
            connection.execute(
                """INSERT INTO solana_tracker_kol_holder_scans
                (mint,status,requested_at,next_attempt_at,observed_at,
                 pages_fetched,total_holders,matched_wallets_json,
                 tracked_wallets_json)
                VALUES (?,'matched',?,?,?,?,?,?,?)""",
                (
                    mint, snapshot[1], snapshot[1], snapshot[1],
                    2, 100, json.dumps([tracked_wallets[0]]),
                    json.dumps(tracked_wallets),
                ),
            )
            connection.commit()

            deferred = callouts._kol_wallet_holder_gate(
                connection, {"mint": mint, "ts": snapshot[1]}
            )
            self.assertEqual(deferred["status"], "DEFER")
            self.assertEqual(deferred["distinct_tracked_holders"], 1)

            connection.execute(
                """UPDATE solana_tracker_kol_holder_scans
                SET matched_wallets_json=? WHERE mint=?""",
                (json.dumps(tracked_wallets), mint),
            )
            connection.commit()
            passed = callouts._kol_wallet_holder_gate(
                connection, {"mint": mint, "ts": snapshot[1]}
            )
            self.assertEqual(passed["status"], "PASS")
            self.assertEqual(passed["distinct_tracked_holders"], 2)
        finally:
            connection.close()

    def test_kol_holder_gate_defers_and_rechecks_one_page_scan(self):
        mint = "kol-pending-recheck"
        snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=20_000,
            mint=mint,
            liquidity_usd=15_000,
            kol_holder_scan=False,
        )
        connection = sqlite3.connect(self.database_path)
        connection.commit()
        connection.close()

        self.assertEqual(self._scan(), 0)
        connection = sqlite3.connect(self.database_path)
        try:
            decisions = connection.execute(
                """SELECT decision_status,checks_json
                FROM callout_eligibility_decisions
                WHERE snapshot_id=?""",
                (snapshot_id,),
            ).fetchone()
            recheck = connection.execute(
                """SELECT reason,next_attempt_at FROM callout_snapshot_rechecks
                WHERE snapshot_id=?""",
                (snapshot_id,),
            ).fetchone()
            holder_scan = connection.execute(
                """SELECT status,tracked_wallets_json
                FROM solana_tracker_kol_holder_scans WHERE mint=?""",
                (mint,),
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(decisions[0], "PENDING")
        self.assertEqual(
            json.loads(decisions[1])["kol_wallet_holder_gate"]["status"],
            "DEFER",
        )
        self.assertIsNotNone(recheck)
        self.assertEqual(recheck[0], "kol_wallet_holder_threshold")
        self.assertIsNotNone(recheck[1])
        self.assertEqual(holder_scan[0], "pending")
        self.assertEqual(
            json.loads(holder_scan[1]),
            ["fixture-kol-wallet-1", "fixture-kol-wallet-2"],
        )

        connection = sqlite3.connect(self.database_path)
        now = datetime.now(timezone.utc).isoformat()
        connection.execute(
            """UPDATE solana_tracker_kol_holder_scans
            SET status='matched',observed_at=?,pages_fetched=1,
                total_holders=100,matched_wallets_json=?
            WHERE mint=?""",
            (
                now,
                json.dumps([
                    "fixture-kol-wallet-1",
                    "fixture-kol-wallet-2",
                ]),
                mint,
            ),
        )
        connection.execute(
            "UPDATE snapshots SET volume_h24_usd=0 WHERE id=?",
            (snapshot_id,),
        )
        connection.execute(
            """UPDATE callout_snapshot_rechecks
            SET next_attempt_at='2000-01-01T00:00:00+00:00'
            WHERE snapshot_id=?""",
            (snapshot_id,),
        )
        connection.commit()
        connection.close()

        self.assertEqual(self._scan(), 0)
        connection = sqlite3.connect(self.database_path)
        try:
            refreshed = connection.execute(
                """SELECT decision_status,checks_json
                FROM callout_eligibility_decisions WHERE snapshot_id=?""",
                (snapshot_id,),
            ).fetchone()
            remaining_rechecks = connection.execute(
                "SELECT COUNT(*) FROM callout_snapshot_rechecks WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(refreshed[0], "INELIGIBLE")
        self.assertEqual(
            json.loads(refreshed[1])["kol_wallet_holder_gate"]["status"],
            "PASS",
        )
        self.assertEqual(remaining_rechecks, 0)

    def test_completed_kol_holder_scan_only_restarts_for_roster_changes(self):
        mint = "kol-one-page-per-roster"
        self._insert_candidate(
            stage="post-migration",
            market_cap=20_000,
            mint=mint,
        )
        now = datetime.now(timezone.utc)
        connection = sqlite3.connect(self.database_path)
        connection.execute(
            """UPDATE solana_tracker_kol_holder_scans
            SET observed_at='2000-01-01T00:00:00+00:00'
            WHERE mint=?""",
            (mint,),
        )
        snapshot = connection.execute(
            "SELECT mint,ts FROM snapshots WHERE mint=?",
            (mint,),
        ).fetchone()

        self.assertEqual(
            callouts._kol_wallet_holder_gate(
                connection, {"mint": snapshot[0], "ts": snapshot[1]}
            )["status"],
            "PASS",
        )
        self.assertFalse(callouts._queue_kol_holder_scan(connection, mint, now))
        connection.execute(
            """INSERT INTO tracked_kol_wallets(address,name)
            VALUES ('fixture-kol-wallet-3','Fixture KOL 3')"""
        )
        self.assertTrue(callouts._queue_kol_holder_scan(connection, mint, now))
        scan = connection.execute(
            """SELECT status,pages_fetched,observed_at,matched_wallets_json,
                      tracked_wallets_json
            FROM solana_tracker_kol_holder_scans WHERE mint=?""",
            (mint,),
        ).fetchone()
        connection.close()

        self.assertEqual(scan[0], "pending")
        self.assertEqual(scan[1], 0)
        self.assertIsNone(scan[2])
        self.assertEqual(json.loads(scan[3]), [])
        self.assertEqual(
            json.loads(scan[4]),
            [
                "fixture-kol-wallet-1",
                "fixture-kol-wallet-2",
                "fixture-kol-wallet-3",
            ],
        )

    def _scan(
        self, *, mint_status="absent", freeze_status="absent",
        authority_available=True, fee_observation=None,
        timing_assessment=None,
        metrics=None, snapshot_features_mock=None, x_followers=500,
        x_views=1_500, x_post_freshness="fresh",
        guarded_database=False,
    ):
        def open_test_database():
            connection = (
                connect_runtime(self.database_path, validate_schema=False)
                if guarded_database
                else sqlite3.connect(self.database_path)
            )
            connection.row_factory = sqlite3.Row
            return connection

        def verified_authority(_connection, mint, as_of):
            if not authority_available:
                return None
            return _verified_authority_evidence(
                mint,
                as_of,
                mint_status=mint_status,
                freeze_status=freeze_status,
            )

        with (
            patch.object(callouts, "_open_database", side_effect=open_test_database),
            patch.object(
                callouts,
                "_authority_resolution",
                side_effect=verified_authority,
            ),
            patch.object(
                callouts,
                "scrape_x_evidence",
                return_value={
                    "status": "available",
                    "x_profile": {
                        "status": "available",
                        "handle": "fixture",
                        "followers_count": x_followers,
                        "observed_at": datetime.now(timezone.utc).isoformat(),
                    },
                    "posts": [{
                        "post_id": "fixture-post",
                        "views_count": x_views,
                        "freshness": x_post_freshness,
                        "published_at": datetime.now(timezone.utc).isoformat(),
                    }],
                },
            ),
            patch.object(
                callouts,
                "_snapshot_features",
                new=snapshot_features_mock or Mock(return_value=(
                    {
                        "metrics": metrics if metrics is not None else {
                            "price_return_m5_pct": 1.0,
                            "price_return_h1_pct": 1.0,
                        }
                    },
                    {},
                )),
            ),
            patch.object(
                callouts,
                "next_configured_groq_api_key",
                return_value=None,
            ),
            patch.object(
                callouts,
                "_pre_dispatch_timing_assessment",
                return_value=timing_assessment,
            ) if timing_assessment is not None else patch(
                "app.callouts._pre_dispatch_timing_assessment",
                wraps=callouts._pre_dispatch_timing_assessment,
            ),
            patch.object(
                callouts,
                "_tracker_fee_observation",
                return_value=fee_observation,
            ) if fee_observation is not None else patch(
                "app.callouts._tracker_fee_observation",
                wraps=callouts._tracker_fee_observation,
            ),
            patch.object(callouts, "_process_ml_shadow_cycle"),
            patch.object(callouts, "_capture_ml_shadow_decision"),
        ):
            return callouts.scan_new_snapshots()

    def test_active_freeze_authority_blocks_post_bond_callout(self):
        self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap"
        )

        with self.assertLogs(callouts.LOGGER, level="WARNING") as captured:
            self.assertEqual(self._scan(freeze_status="present"), 0)
        self.assertIn(
            '"freeze_authority_disabled":',
            captured.records[0].getMessage(),
        )

    def test_active_mint_authority_blocks_post_bond_callout(self):
        self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap"
        )

        with self.assertLogs(callouts.LOGGER, level="WARNING") as captured:
            self.assertEqual(self._scan(mint_status="present"), 0)
        self.assertIn(
            '"mint_authority_disabled":',
            captured.records[0].getMessage(),
        )

    def test_missing_authority_observations_do_not_block_otherwise_eligible_callout(self):
        self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap"
        )

        self.assertEqual(self._scan(authority_available=False), 1)
        connection = sqlite3.connect(self.database_path)
        try:
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM automatic_callouts"
                ).fetchone()[0],
                1,
            )
        finally:
            connection.close()

    def test_missing_price_history_allows_callout_and_clears_timing_hold(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap"
        )
        connection = sqlite3.connect(self.database_path)
        mint, snapshot_time = connection.execute(
            "SELECT mint,ts FROM snapshots WHERE id=?", (snapshot_id,)
        ).fetchone()
        connection.execute(
            """INSERT INTO callout_timing_holds
            (mint,first_deferred_at,last_deferred_at,next_observation_at,reason)
            VALUES (?,?,?,?,?)""",
            (
                mint,
                snapshot_time,
                snapshot_time,
                snapshot_time,
                "insufficient_price_history",
            ),
        )
        connection.commit()
        connection.close()

        self.assertEqual(self._scan(metrics={}), 1)

        connection = sqlite3.connect(self.database_path)
        try:
            assessment_json, hold_count = connection.execute(
                """SELECT a.assessment_json,
                          (SELECT COUNT(*) FROM callout_timing_holds
                           WHERE mint=a.mint)
                FROM automatic_callouts a WHERE a.snapshot_id=?""",
                (snapshot_id,),
            ).fetchone()
        finally:
            connection.close()
        timing = json.loads(assessment_json)["pre_dispatch_timing"]
        self.assertEqual(timing["reason"], "momentum_unknown")
        self.assertEqual(timing["momentum_status"], "unknown")
        self.assertIsNone(timing["short_window"]["change_pct"])
        self.assertEqual(hold_count, 0)

    def test_recent_exact_pair_observation_is_loaded_by_callout_scan(self):
        mint = "mint-post-migration-recent-pair"
        connection = sqlite3.connect(self.database_path)
        previous_time = (
            datetime.now(timezone.utc) - timedelta(minutes=4)
        ).isoformat()
        connection.execute(
            """INSERT INTO snapshots
            (mint,ts,market_source_ts,market_source,market_data_status,found,
             dex_id,pair_address,pairing_status,market_cap_usd,price_usd,
             liquidity_usd)
            VALUES (?,?,?,?,?,1,?,'pair','verified_exact_mint',?,0.9,?)""",
            (
                mint,
                previous_time,
                previous_time,
                "dexscreener",
                "complete",
                "pumpswap",
                20_000,
                10_000,
            ),
        )
        connection.commit()
        connection.close()
        snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=20_000,
            mint=mint,
            dex_id="pumpswap",
        )

        self.assertEqual(self._scan(metrics={}), 1)

        connection = sqlite3.connect(self.database_path)
        try:
            assessment_json = connection.execute(
                "SELECT assessment_json FROM automatic_callouts "
                "WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchone()[0]
        finally:
            connection.close()
        timing = json.loads(assessment_json)["pre_dispatch_timing"]
        self.assertEqual(timing["short_window"]["source"], "same_pair_observations")
        self.assertAlmostEqual(
            timing["short_window"]["observed_window_seconds"], 240, places=1
        )

    def test_final_gate_collects_due_tracker_link_evidence_with_selected_key(self):
        mint = "mint-post-migration-20000"
        self._insert_candidate(
            stage="post-migration",
            market_cap=20_000,
            dex_id="pumpswap",
        )

        self.assertEqual(
            self._scan(),
            1,
        )


    def test_groq_decision_does_not_control_callout_eligibility(self):
        self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap"
        )

        self.assertEqual(self._scan(), 1)
        connection = sqlite3.connect(self.database_path)
        try:
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM automatic_callouts"
                ).fetchone()[0],
                1,
            )
            status, checks_json = connection.execute(
                """SELECT decision_status,checks_json
                FROM callout_eligibility_decisions"""
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(status, "ELIGIBLE")
        self.assertNotIn("groq_final_gate", json.loads(checks_json))

    def test_missing_groq_key_does_not_hold_eligibility(self):
        self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap"
        )

        self.assertEqual(self._scan(), 1)

        connection = sqlite3.connect(self.database_path)
        try:
            queued = connection.execute(
                "SELECT COUNT(*) FROM automatic_callouts"
            ).fetchone()[0]
            groq_rechecks = connection.execute(
                "SELECT COUNT(*) FROM callout_snapshot_rechecks "
                "WHERE reason IN ('assessment_failed', 'no_configured_groq_api_keys')"
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(queued, 1)
        self.assertEqual(groq_rechecks, 0)

    def test_timing_defer_happens_without_a_groq_eligibility_request(self):
        self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap"
        )
        snapshot_features = Mock(return_value=({}, {}))

        self.assertEqual(
            self._scan(timing_assessment={
                "status": "defer",
                "reason": "synthetic_timing_defer",
            }, snapshot_features_mock=snapshot_features),
            0,
        )
        snapshot_features.assert_not_called()
        connection = sqlite3.connect(self.database_path)
        try:
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM callout_timing_holds"
                ).fetchone()[0],
                1,
            )
            checks_json = connection.execute(
                "SELECT checks_json FROM callout_eligibility_decisions"
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertNotIn("groq_final_gate", json.loads(checks_json))


    def test_market_cap_failure_blocks_callout_without_stopping_tracking(self):
        mint = "mint-post-migration-19999"
        self._insert_candidate(
            stage="post-migration",
            market_cap=19_999,
            dex_id="pumpswap",
        )

        self.assertEqual(self._scan(), 0)

        connection = sqlite3.connect(self.database_path)
        exclusion = connection.execute(
            "SELECT 1 FROM candidate_tracking_exclusions WHERE mint=?",
            (mint,),
        ).fetchone()
        candidate_count = connection.execute(
            "SELECT COUNT(*) FROM candidates WHERE mint=?",
            (mint,),
        ).fetchone()[0]
        snapshot_count = connection.execute(
            "SELECT COUNT(*) FROM snapshots WHERE mint=?",
            (mint,),
        ).fetchone()[0]
        decision = connection.execute(
            "SELECT decision_status,checks_json FROM callout_eligibility_decisions WHERE snapshot_id=(SELECT id FROM snapshots WHERE mint=?)",
            (mint,),
        ).fetchone()
        connection.close()

        self.assertIsNone(exclusion)
        self.assertEqual(candidate_count, 1)
        self.assertEqual(snapshot_count, 1)
        self.assertIsNotNone(decision)
        self.assertEqual(decision[0], "INELIGIBLE")
        self.assertEqual(
            json.loads(decision[1])["hard_market_cap_minimum"]["reason"],
            "market_cap_below_minimum",
        )

    def test_missing_rugcheck_final_liquidity_defers_callout_even_without_price_history(self):
        mint = "mint-post-migration-price-history-pending"
        snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=35_000,
            mint=mint,
            dex_id="pumpfun-amm",
            liquidity_usd=12_000,
        )
        connection = sqlite3.connect(self.database_path)
        connection.execute(
            """UPDATE snapshots
            SET price_change_m5_pct=NULL,price_change_h1_pct=NULL
            WHERE id=?""",
            (snapshot_id,),
        )
        connection.commit()
        connection.close()

        with patch.object(
            callouts,
            "_final_rugcheck_liquidity_check",
            return_value={
                "status": "RETRY",
                "action": "defer",
                "reason": "final_rugcheck_report_unavailable",
            },
        ):
            self.assertEqual(self._scan(), 0)

        connection = sqlite3.connect(self.database_path)
        connection.execute(
            "UPDATE callout_snapshot_rechecks "
            "SET attempts=1,next_attempt_at='2000-01-01T00:00:00+00:00' "
            "WHERE snapshot_id=?",
            (snapshot_id,),
        )
        connection.commit()
        connection.close()

        with patch.object(
            callouts,
            "_final_rugcheck_liquidity_check",
            return_value={
                "status": "RETRY",
                "action": "defer",
                "reason": "final_rugcheck_report_unavailable",
            },
        ):
            self.assertEqual(self._scan(), 0)

        connection = sqlite3.connect(self.database_path)
        try:
            event_status = connection.execute(
                """SELECT processing_status FROM pumpportal_migration_event_inbox
                WHERE mint=?""",
                (mint,),
            ).fetchone()[0]
            decision_status, decision = connection.execute(
                """SELECT decision_status,checks_json
                FROM callout_eligibility_decisions
                WHERE snapshot_id=?""",
                (snapshot_id,),
            ).fetchone()
            callout_count = connection.execute(
                "SELECT COUNT(*) FROM automatic_callouts WHERE mint=?",
                (mint,),
            ).fetchone()[0]
        finally:
            connection.close()

        self.assertEqual(event_status, "rejected_eligibility")
        self.assertEqual(decision_status, "INELIGIBLE")
        self.assertEqual(callout_count, 0)

    def test_zero_final_rugcheck_liquidity_retries_once_then_rejects_candidate(self):
        mint = "zero-final-rugcheck-liquidity-mint"
        snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=30_000,
            mint=mint,
            dex_id="pumpswap",
            liquidity_usd=12_000,
        )
        zero_report = {
            "http_status": 200,
            "succeeded": True,
            "report": {"totalMarketLiquidity": 0, "risks": []},
        }
        with patch.object(
            callouts,
            "_fetch_final_rugcheck_report",
            side_effect=[zero_report, zero_report],
        ) as fetch:
            self.assertEqual(self._scan(), 0)
        self.assertEqual(fetch.call_count, 2)
        self.assertEqual(fetch.call_args_list[0].args, (mint,))
        self.assertEqual(
            fetch.call_args_list[0].kwargs, {"immediate": False}
        )
        self.assertEqual(fetch.call_args_list[1].args, (mint,))
        self.assertEqual(
            fetch.call_args_list[1].kwargs, {"immediate": True}
        )

        connection = sqlite3.connect(self.database_path)
        try:
            statuses = connection.execute(
                """SELECT decision_status
                FROM callout_eligibility_decisions
                WHERE snapshot_id=?
                UNION ALL
                SELECT decision_status
                FROM test_only_callout_eligibility_decisions
                WHERE snapshot_id=?""",
                (snapshot_id, snapshot_id),
            ).fetchall()
            recheck_count = connection.execute(
                "SELECT COUNT(*) FROM callout_snapshot_rechecks "
                "WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchone()[0]
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM automatic_callouts WHERE mint=?",
                    (mint,),
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM test_only_callouts WHERE mint=?",
                    (mint,),
                ).fetchone()[0],
                0,
            )
        finally:
            connection.close()
        self.assertEqual(
            [status[0] for status in statuses],
            ["INELIGIBLE", "INELIGIBLE"],
        )
        self.assertEqual(recheck_count, 0)

    def test_test_only_metrics_queue_separate_callout_when_main_buy_ratio_fails(self):
        mint = "test-only-buy-ratio-mint"
        snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=30_000,
            mint=mint,
            dex_id="pumpswap",
            liquidity_usd=12_000,
            buys_h24=45,
            sells_h24=55,
        )
        initial = {
            "status": "RETRY",
            "action": "defer",
            "reason": "final_rugcheck_confirmation_retry_required",
            "observed_value_usd": 8_000,
            "required_on_retry": {"operator": ">=", "value_usd": 10_000},
        }
        with patch.object(
            callouts,
            "_final_rugcheck_liquidity_check",
            return_value=initial,
        ) as rugcheck:
            self.assertEqual(self._scan(guarded_database=True), 0)
        rugcheck.assert_called_once_with(
            mint,
            retry_attempt=False,
            metric_set="test_only",
        )

        connection = sqlite3.connect(self.database_path)
        connection.execute(
            """UPDATE callout_snapshot_rechecks
            SET next_attempt_at='2000-01-01T00:00:00+00:00'
            WHERE snapshot_id=?""",
            (snapshot_id,),
        )
        connection.commit()
        connection.close()

        with patch.object(
            callouts,
            "_final_rugcheck_liquidity_check",
            return_value={
                "status": "PASS",
                "action": "allow",
                "reason": "final_rugcheck_retry_liquidity_at_or_above_threshold",
                "observed_value_usd": 10_000,
                "required": {"operator": ">=", "value_usd": 10_000},
            },
        ) as rugcheck:
            self.assertEqual(self._scan(guarded_database=True), 1)
        rugcheck.assert_called_once_with(
            mint,
            retry_attempt=True,
            metric_set="test_only",
        )

        connection = sqlite3.connect(self.database_path)
        try:
            main_count = connection.execute(
                "SELECT COUNT(*) FROM automatic_callouts WHERE mint=?",
                (mint,),
            ).fetchone()[0]
            test_callout = connection.execute(
                """SELECT delivery_status,assessment_json,
                          access_mention_status
                FROM test_only_callouts WHERE snapshot_id=?""",
                (snapshot_id,),
            ).fetchone()
            test_decision = connection.execute(
                """SELECT decision_status,checks_json
                FROM test_only_callout_eligibility_decisions
                WHERE snapshot_id=?""",
                (snapshot_id,),
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(main_count, 0)
        self.assertIsNotNone(test_callout)
        self.assertEqual(test_callout[0], "queued")
        self.assertEqual(test_callout[2], "pending")
        self.assertEqual(
            json.loads(test_callout[1])["metric_set"], "TEST ONLY"
        )
        self.assertEqual(test_decision[0], "ELIGIBLE")
        self.assertEqual(
            json.loads(test_decision[1])["frozen_rule"]["criteria"]
            ["buy_ratio_h24"]["required"]["value"],
            0.45,
        )

        connection = sqlite3.connect(self.database_path)
        connection.execute(
            """UPDATE test_only_callouts
            SET next_attempt_at='2999-01-01T00:00:00+00:00'
            WHERE snapshot_id=?""",
            (snapshot_id,),
        )
        connection.commit()
        connection.close()

        def open_test_database():
            connection = sqlite3.connect(self.database_path)
            connection.row_factory = sqlite3.Row
            return connection

        with patch.object(
            callouts, "_open_database", side_effect=open_test_database
        ):
            self.assertEqual(callouts.get_queued_test_only_callouts(), [])

        connection = sqlite3.connect(self.database_path)
        connection.execute(
            """UPDATE test_only_callouts
            SET next_attempt_at='2000-01-01T00:00:00+00:00'
            WHERE snapshot_id=?""",
            (snapshot_id,),
        )
        connection.commit()
        connection.close()
        with patch.object(
            callouts, "_open_database", side_effect=open_test_database
        ):
            self.assertEqual(
                len(callouts.get_queued_test_only_callouts()), 1
            )

    def test_market_cap_above_100k_blocks_callout_without_stopping_tracking(self):
        mint = "mint-post-migration-100001"
        self._insert_candidate(
            stage="post-migration",
            market_cap=100_001,
            dex_id="pumpswap",
        )

        self.assertEqual(self._scan(), 0)

        connection = sqlite3.connect(self.database_path)
        try:
            self.assertIsNone(connection.execute(
                "SELECT 1 FROM candidate_tracking_exclusions WHERE mint=?",
                (mint,),
            ).fetchone())
            decision = connection.execute(
                """SELECT decision_status,checks_json
                FROM callout_eligibility_decisions
                WHERE snapshot_id=(SELECT id FROM snapshots WHERE mint=?)""",
                (mint,),
            ).fetchone()
        finally:
            connection.close()

        self.assertIsNotNone(decision)
        self.assertEqual(decision[0], "INELIGIBLE")
        self.assertEqual(
            json.loads(decision[1])["hard_market_cap_maximum"]["reason"],
            "market_cap_above_maximum",
        )

    def test_market_cap_100k_upper_boundary_remains_callout_eligible(self):
        self._insert_candidate(
            stage="post-migration",
            market_cap=100_000,
            dex_id="pumpswap",
        )

        self.assertEqual(self._scan(), 1)

    def test_x_account_below_minimum_followers_is_ineligible(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration", market_cap=30_000, dex_id="pumpswap"
        )

        self.assertEqual(self._scan(x_followers=17), 0)

        connection = sqlite3.connect(self.database_path)
        try:
            decision = connection.execute(
                "SELECT decision_status,checks_json "
                "FROM callout_eligibility_decisions WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchone()
        finally:
            connection.close()
        checks = json.loads(decision[1])
        self.assertEqual(decision[0], "INELIGIBLE")
        self.assertEqual(checks["x_account_attention_gate"]["status"], "FAIL")
        self.assertEqual(checks["x_account_attention_gate"]["observed_followers"], 17)

    def test_unavailable_x_follower_count_does_not_block_callout(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration", market_cap=30_000, dex_id="pumpswap"
        )

        self.assertEqual(self._scan(x_followers=None), 1)

        connection = sqlite3.connect(self.database_path)
        try:
            decision = connection.execute(
                "SELECT decision_status,checks_json "
                "FROM callout_eligibility_decisions WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchone()
        finally:
            connection.close()
        checks = json.loads(decision[1])
        self.assertEqual(decision[0], "ELIGIBLE")
        self.assertEqual(
            checks["x_account_attention_gate"]["status"], "NOT_CONFIGURED"
        )

    def test_recent_x_post_below_minimum_views_is_ineligible(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration", market_cap=30_000, dex_id="pumpswap"
        )

        self.assertEqual(self._scan(x_views=999), 0)

        connection = sqlite3.connect(self.database_path)
        try:
            decision = connection.execute(
                "SELECT decision_status,checks_json "
                "FROM callout_eligibility_decisions WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchone()
        finally:
            connection.close()
        checks = json.loads(decision[1])
        self.assertEqual(decision[0], "INELIGIBLE")
        gate = checks["x_account_attention_gate"]
        self.assertEqual(gate["status"], "FAIL")
        self.assertEqual(gate["observed_post_views"], 999)

    def test_missing_x_post_view_count_does_not_block_callout(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration", market_cap=30_000, dex_id="pumpswap"
        )

        self.assertEqual(self._scan(x_views=None), 1)

        connection = sqlite3.connect(self.database_path)
        try:
            decision = connection.execute(
                "SELECT decision_status,checks_json "
                "FROM callout_eligibility_decisions WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchone()
        finally:
            connection.close()
        checks = json.loads(decision[1])
        self.assertEqual(decision[0], "ELIGIBLE")
        gate = checks["x_account_attention_gate"]
        self.assertEqual(gate["status"], "NOT_CONFIGURED")
        self.assertEqual(gate["views_status"], "NOT_CONFIGURED")

    def test_stale_x_post_does_not_block_callout(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration", market_cap=30_000, dex_id="pumpswap"
        )

        self.assertEqual(self._scan(x_post_freshness="stale"), 1)

        connection = sqlite3.connect(self.database_path)
        try:
            decision = connection.execute(
                "SELECT decision_status,checks_json "
                "FROM callout_eligibility_decisions WHERE snapshot_id=?",
                (snapshot_id,),
            ).fetchone()
        finally:
            connection.close()
        checks = json.loads(decision[1])
        self.assertEqual(decision[0], "ELIGIBLE")
        self.assertEqual(
            checks["x_account_attention_gate"]["status"], "NOT_CONFIGURED"
        )

    def test_callout_does_not_depend_on_mint_creation_tracking(self):
        mint = "mint-post-migration-age-unknown"
        self._insert_candidate(
            stage="post-migration",
            market_cap=30_000,
            mint=mint,
            dex_id="pumpswap",
        )

        self.assertEqual(self._scan(), 1)
        connection = sqlite3.connect(self.database_path)
        try:
            decision = connection.execute(
                """SELECT decision_status,checks_json
                FROM callout_eligibility_decisions
                WHERE snapshot_id=(SELECT id FROM snapshots WHERE mint=?)""",
                (mint,),
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(decision[0], "ELIGIBLE", decision[1])
        self.assertNotIn("token_age", json.loads(decision[1]))

    def test_callout_hard_guard_rejects_low_cap_even_if_profile_is_misrouted(self):
        snapshot = {
            "id": 99,
            "mint": "low-cap-mint",
            "market_cap_usd": 3_000,
            "mcap": 50_000,
            "fdv_usd": 80_000,
        }
        with self.assertLogs(callouts.LOGGER, level="WARNING") as captured:
            allowed = callouts._filter_profile_allows_snapshot(
                None, {}, snapshot, "post-migration"
            )
        self.assertFalse(allowed)
        self.assertIn("market_cap_below_minimum", captured.records[0].getMessage())


    def test_unsupported_gate_evidence_does_not_exclude_candidate(self):
        mint = "mint-post-migration-20000"
        self._insert_candidate(
            stage="post-migration",
            market_cap=20_000,
            dex_id="pumpswap",
            fee_total=None,
        )

        self.assertEqual(self._scan(), 0)

        connection = sqlite3.connect(self.database_path)
        exclusion_count = connection.execute(
            "SELECT COUNT(*) FROM candidate_tracking_exclusions WHERE mint=?",
            (mint,),
        ).fetchone()[0]
        connection.close()
        self.assertEqual(exclusion_count, 0)

    def test_persisted_pair_identity_conflict_blocks_callout_eligibility(self):
        snapshot = {
            "id": 1,
            "mint": "candidate-mint",
            "pair_address": "stored-pool",
            "dex_id": "pumpswap",
            "raw_json": json.dumps({
                "chainId": "solana",
                "pairAddress": "different-pool",
                "dexId": "pumpswap",
                "baseToken": {
                    "address": "candidate-mint",
                    "symbol": "TOKEN",
                },
                "quoteToken": {
                    "address": "QuoteMint",
                    "symbol": "QUOTE",
                },
            }),
        }
        with self.assertLogs(callouts.LOGGER, level="WARNING") as captured:
            allowed = callouts._filter_profile_allows_snapshot(
                None, {}, snapshot, "post-migration"
            )
        self.assertFalse(allowed)
        self.assertIn(
            "pairing_status=conflicting_persisted_pairing",
            captured.records[0].getMessage(),
        )

    def _blocked_log(self, stage, cap):
        self._insert_candidate(stage=stage, market_cap=cap)
        with self.assertLogs(callouts.LOGGER, level="WARNING") as captured:
            inserted = self._scan()
        self.assertEqual(inserted, 0)
        self.assertEqual(len(captured.records), 1)
        message = captured.records[0].getMessage()
        connection = sqlite3.connect(self.database_path)
        checks_json = connection.execute(
            "SELECT checks_json FROM callout_eligibility_decisions ORDER BY snapshot_id DESC LIMIT 1"
        ).fetchone()[0]
        connection.close()
        payload = json.loads(checks_json)
        criteria = payload["profile"]["criteria"]
        criteria["hard_market_cap_minimum"] = payload["hard_market_cap_minimum"]
        connection = sqlite3.connect(self.database_path)
        queued = connection.execute(
            "SELECT COUNT(*) FROM automatic_callouts"
        ).fetchone()[0]
        connection.close()
        self.assertEqual(queued, 0)
        return message, criteria


    def test_post_migration_uses_destination_dex_not_launchpad_as_protocol(self):
        as_of = datetime.now(timezone.utc).isoformat()
        observation = callouts._filter_profile_observation(
            {
                "profile_security_snapshot_id": None,
                "profile_launchpad": "pump.fun",
            },
            {
                "market_cap_usd": 20_000,
                "dex_id": "pumpswap",
                "txns_h24": 100,
                "ts": as_of,
                "market_source_ts": as_of,
                "has_social": 1,
                "raw_json": "{}",
            },
            ObservedField(10),
            _verified_authority_evidence("mint", as_of),
            {
                "source": "solana_tracker_token_info",
                "mint": "mint",
                "observed_at": as_of,
                "social_links": [{"url": "https://x.com/example"}],
            },
        )
        self.assertNotIn("launchpad", observation)
        result = evaluate_profile("post_bond", observation)
        self.assertNotIn("protocols", result.criteria)
        self.assertEqual(result.criteria["marketCap"].status, CriterionStatus.PASS)
        self.assertEqual(result.criteria["fees"].status, CriterionStatus.PASS)

    def test_verified_pumpswap_migration_can_create_post_migration_callout(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=20_000,
            fee_total=10,
            dex_id="pumpswap",
            buys_h24=50,
            sells_h24=50,
        )

        connection = sqlite3.connect(self.database_path)
        snapshot_time = connection.execute(
            "SELECT ts FROM snapshots WHERE id=?", (snapshot_id,)
        ).fetchone()[0]
        connection.execute(
            """INSERT INTO solana_tracker_token_info_observations
            (mint,snapshot_id,observed_at,status,risk_fee_total,
             risk_fees_json,token_profile_json)
            VALUES (?,?,?,'success',10,'{"total":10}',?)""",
            (
                "mint-post-migration-20000", snapshot_id, snapshot_time,
                json.dumps({
                    "status": "available",
                    "mint": "mint-post-migration-20000",
                    "social_links_status": "available",
                    "social_links": [{
                        "platform": "twitter",
                        "url": "https://x.com/example",
                    }],
                }),
            ),
        )
        connection.commit()
        connection.close()

        self.assertEqual(self._scan(), 1)

        connection = sqlite3.connect(self.database_path)
        created = connection.execute(
            "SELECT stage FROM automatic_callouts"
        ).fetchone()
        connection.close()
        self.assertEqual(created[0], "post-migration")

    def test_solana_tracker_risk_score_blocks_only_scores_above_eight(self):
        boundary_snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=20_000,
            mint="risk-score-boundary",
            dex_id="pumpswap",
            liquidity_usd=12_000,
        )
        high_snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=20_001,
            mint="risk-score-high",
            dex_id="pumpswap",
            liquidity_usd=12_000,
        )

        connection = sqlite3.connect(self.database_path)
        for snapshot_id, score in (
            (boundary_snapshot_id, 8),
            (high_snapshot_id, 8.01),
        ):
            connection.execute(
                """UPDATE solana_tracker_token_info_observations
                SET risk_activity_json=?
                WHERE snapshot_id=?""",
                (
                    json.dumps({
                        "status": "observed",
                        "score": score,
                        "dev": {"percentage": 0},
                        "risks": [],
                    }),
                    snapshot_id,
                ),
            )
        connection.commit()
        connection.close()

        with patch.object(
            callouts,
            "_final_rugcheck_liquidity_check",
            return_value={
                "status": "PASS",
                "action": "allow",
                "reason": "fixture_final_liquidity_pass",
                "observed_value_usd": 12_000,
                "required": {"operator": ">=", "value_usd": 11_000},
            },
        ):
            self._scan()

        connection = sqlite3.connect(self.database_path)
        try:
            for snapshot_id, expected_status, expected_decision in (
                (boundary_snapshot_id, "PASS", None),
                (high_snapshot_id, "DEFER", "PENDING"),
            ):
                for table in (
                    "callout_eligibility_decisions",
                    "test_only_callout_eligibility_decisions",
                ):
                    decision_status, checks_json = connection.execute(
                        f"""SELECT decision_status,checks_json FROM {table}
                        WHERE snapshot_id=?""",
                        (snapshot_id,),
                    ).fetchone()
                    gate = json.loads(checks_json)[
                        "solana_tracker_risk_score_gate"
                    ]
                    self.assertEqual(gate["status"], expected_status)
                    if expected_decision is not None:
                        self.assertEqual(decision_status, expected_decision)
                    else:
                        self.assertNotEqual(decision_status, "INELIGIBLE")

            for table in ("automatic_callouts", "test_only_callouts"):
                high_count = connection.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE mint=?",
                    ("risk-score-high",),
                ).fetchone()[0]
                self.assertEqual(high_count, 0)
        finally:
            connection.close()

    def test_active_selection_uses_fresh_token_info_fee_proxy(self):
        self._insert_candidate(
            stage="post-migration", market_cap=30_000, fee_total=2.09
        )
        self.assertEqual(self._scan(), 0)

        self._insert_candidate(
            stage="post-migration", market_cap=30_001, fee_total=2.1
        )
        self.assertEqual(self._scan(), 1)

    def test_minimum_total_fees_paid_blocks_callout(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration", market_cap=30_000
        )
        connection = sqlite3.connect(self.database_path)
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET search_fee_total=1.29 WHERE mint=?""",
            ("mint-post-migration-30000",),
        )
        connection.commit()
        connection.close()

        self.assertEqual(self._scan(), 0)
        connection = sqlite3.connect(self.database_path)
        decision = connection.execute(
            """SELECT decision_status,checks_json
            FROM callout_eligibility_decisions WHERE snapshot_id=?""",
            (snapshot_id,),
        ).fetchone()
        connection.close()
        self.assertEqual(decision[0], "INELIGIBLE")
        self.assertEqual(
            json.loads(decision[1])["minimum_total_fees_paid"]["status"], "FAIL"
        )

    def test_active_post_migration_selection_uses_post_bond_threshold_only(self):
        below_message, below = self._blocked_log("post-migration", 19999)

        self.assertIn("profile=post_bond", below_message)
        self.assertEqual(below["marketCap"]["status"], "FAIL")
        self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="unmapped-dex"
        )
        self.assertEqual(self._scan(), 1)

    def test_low_h24_volume_blocks_post_migration_callout(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=30_000,
            volume_h24_usd=500,
        )

        self.assertEqual(self._scan(), 0)
        connection = sqlite3.connect(self.database_path)
        decision = connection.execute(
            """SELECT decision_status,checks_json
            FROM callout_eligibility_decisions WHERE snapshot_id=?""",
            (snapshot_id,),
        ).fetchone()
        connection.close()
        self.assertEqual(decision[0], "INELIGIBLE")
        frozen_rule = json.loads(decision[1])["frozen_rule"]
        self.assertEqual(
            frozen_rule["criteria"]["volume_to_market_cap_h24"]["status"],
            "FAIL",
        )

    def test_missing_h24_volume_blocks_post_migration_callout(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=30_000,
        )
        connection = sqlite3.connect(self.database_path)
        connection.execute(
            "UPDATE snapshots SET volume_h24_usd=NULL WHERE id=?",
            (snapshot_id,),
        )
        connection.commit()
        connection.close()

        self.assertEqual(self._scan(), 0)
        connection = sqlite3.connect(self.database_path)
        decision = connection.execute(
            """SELECT decision_status,checks_json
            FROM callout_eligibility_decisions WHERE snapshot_id=?""",
            (snapshot_id,),
        ).fetchone()
        connection.close()
        self.assertEqual(decision[0], "INELIGIBLE")
        criteria = json.loads(decision[1])["frozen_rule"]["criteria"]
        self.assertEqual(
            criteria["volume_to_market_cap_h24"]["status"], "UNSUPPORTED"
        )

    def test_active_selection_never_uses_legacy_mcap_or_fdv(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=None,
        )
        connection = sqlite3.connect(self.database_path)
        connection.execute(
            "UPDATE snapshots SET mcap=90000,fdv_usd=100000 WHERE id=1"
        )
        connection.commit()
        connection.close()

        with self.assertLogs(callouts.LOGGER, level="WARNING") as captured:
            self.assertEqual(self._scan(), 0)
        message = captured.records[0].getMessage()
        connection = sqlite3.connect(self.database_path)
        checks_json = connection.execute(
            "SELECT checks_json FROM callout_eligibility_decisions ORDER BY snapshot_id DESC LIMIT 1"
        ).fetchone()[0]
        connection.close()
        payload = json.loads(checks_json)
        self.assertEqual(payload["profile"]["criteria"]["marketCap"]["status"], "UNSUPPORTED")
        self.assertIsNone(payload["hard_market_cap_minimum"]["observed_value"])

    def test_active_selection_rejects_nonroutable_lifecycle_and_stale_evidence(self):
        for index, status in enumerate((
            "CURVE_COMPLETE_NOT_MIGRATED",
            "UNKNOWN",
            "CONFLICTING_EVIDENCE",
        )):
            self._insert_candidate(
                stage=f"unknown-{index}", market_cap=3000 + index,
                lifecycle_status=status,
            )
            self.assertEqual(self._scan(), 0, status)
        stale = (datetime.now(timezone.utc) - timedelta(minutes=4)).isoformat()
        self._insert_candidate(
            stage="stale", market_cap=3000, lifecycle_status="CURVE_ACTIVE",
            lifecycle_observed_at=stale,
        )
        self.assertEqual(self._scan(), 0)
        connection = sqlite3.connect(self.database_path)
        self.assertEqual(
            connection.execute("SELECT COUNT(*) FROM automatic_callouts").fetchone()[0],
            0,
        )
        connection.close()

    def test_active_selection_routes_pumpportal_verified_pump_migration(self):
        self._insert_candidate(stage="post-migration", market_cap=20_000)
        self.assertEqual(
            self._scan(fee_observation=ObservedField(5)), 1
        )

    def test_active_selection_rejects_unverified_lifecycle_source(self):
        self._insert_candidate(
            stage="post-migration", market_cap=20_000,
            lifecycle_source="unsupported_provider",
        )
        self.assertEqual(self._scan(), 0)
        connection = sqlite3.connect(self.database_path)
        try:
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM automatic_callouts").fetchone()[0],
                0,
            )
        finally:
            connection.close()

    def test_missing_lifecycle_evidence_advances_scan_cursor(self):
        self._insert_candidate(stage="unknown", market_cap=3000, lifecycle_status=None)
        self.assertEqual(self._scan(), 0)
        connection = sqlite3.connect(self.database_path)
        cursor = connection.execute(
            "SELECT last_snapshot_id FROM automatic_callout_scan_state WHERE id=1"
        ).fetchone()[0]
        self.assertEqual(cursor, 1)
        connection.close()


    def test_missing_social_links_block_post_migration_callout(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration",
            market_cap=20_000,
            dex_id="pumpswap",
            has_social=0,
        )
        connection = sqlite3.connect(self.database_path)
        connection.execute(
            "UPDATE solana_tracker_token_info_observations "
            "SET token_profile_json=NULL WHERE snapshot_id=?",
            (snapshot_id,),
        )
        connection.commit()
        connection.close()
        with self.assertLogs(callouts.LOGGER, level="WARNING") as captured:
            self.assertEqual(self._scan(), 0)
        connection = sqlite3.connect(self.database_path)
        checks_json = connection.execute(
            "SELECT checks_json FROM callout_eligibility_decisions ORDER BY snapshot_id DESC LIMIT 1"
        ).fetchone()[0]
        connection.close()
        criteria = json.loads(checks_json)["profile"]["criteria"]
        self.assertEqual(criteria["atLeastOneSocial"]["status"], "UNSUPPORTED")

    def test_sol_tracker_profile_links_drive_social_eligibility(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap",
            fee_total=10,
            has_social=0,
        )
        connection = sqlite3.connect(self.database_path)
        snapshot_time = connection.execute(
            "SELECT ts FROM snapshots WHERE id=?", (snapshot_id,)
        ).fetchone()[0]
        connection.execute(
            """INSERT INTO solana_tracker_token_info_observations
            (mint,snapshot_id,observed_at,status,risk_fee_total,
             risk_fees_json,token_profile_json)
            VALUES (?,?,?,'success',10,'{"total":10}',?)""",
            (
                "mint-post-migration-20000", snapshot_id, snapshot_time,
                json.dumps({
                    "status": "available",
                    "mint": "mint-post-migration-20000",
                    "social_links_status": "available",
                    "social_links": [{
                        "platform": "twitter",
                        "url": "https://x.com/example",
                    }],
                }),
            ),
        )
        connection.commit()
        connection.close()

        self.assertEqual(self._scan(), 1)

    def test_dex_social_flag_cannot_satisfy_social_eligibility(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap",
            has_social=1,
        )
        connection = sqlite3.connect(self.database_path)
        connection.execute(
            "UPDATE solana_tracker_token_info_observations "
            "SET token_profile_json=NULL WHERE snapshot_id=?",
            (snapshot_id,),
        )
        connection.commit()
        connection.close()
        self.assertEqual(self._scan(), 0)
        connection = sqlite3.connect(self.database_path)
        checks_json = connection.execute(
            "SELECT checks_json FROM callout_eligibility_decisions "
            "ORDER BY snapshot_id DESC LIMIT 1"
        ).fetchone()[0]
        connection.close()
        criteria = json.loads(checks_json)["profile"]["criteria"]
        self.assertEqual(criteria["atLeastOneSocial"]["status"], "UNSUPPORTED")

    def test_rugcheck_failure_keeps_compulsory_holder_gate_unknown(self):
        self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap"
        )
        connection = sqlite3.connect(self.database_path)
        snapshot_id = connection.execute(
            "SELECT MAX(id) FROM snapshots"
        ).fetchone()[0]
        mint = connection.execute(
            "SELECT mint FROM snapshots WHERE id=?", (snapshot_id,)
        ).fetchone()[0]
        connection.execute(
            """UPDATE security_observations
            SET http_status=503, report_parse_status='request_failed',
                report_semantic_status='unavailable', top_holders_json=NULL
            WHERE snapshot_id=? AND mint=?""",
            (snapshot_id, mint),
        )
        connection.commit()
        connection.close()

        self.assertEqual(self._scan(), 0)

    def _test_connection(self):
        connection = sqlite3.connect(self.database_path)
        connection.row_factory = sqlite3.Row
        return connection

    def _open_test_database(self):
        connection = sqlite3.connect(self.database_path)
        connection.row_factory = sqlite3.Row
        return connection


if __name__ == "__main__":
    unittest.main()
