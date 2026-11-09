import unittest
import json
import sqlite3
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from app import callouts
from app import token_analysis
from app.db import initialize_mint_creation_schema, run_write_transaction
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

    def test_post_bond_profile_has_only_requested_filters(self):
        almost = get_profile("almost_bonded")
        post = get_profile("post_bond")

        self.assertEqual(almost["bounds"]["marketCap"], {"min": 20000, "max": 100000})
        self.assertEqual(almost["bounds"]["holders"], {"min": 100, "max": None})
        self.assertEqual(almost["bounds"]["fees"], {"min": 4, "max": None})
        self.assertEqual(almost["bounds"]["transactions"], {"min": 100, "max": None})
        self.assertEqual(post["bounds"]["marketCap"], {"min": 20000, "max": 100000})
        self.assertEqual(post["bounds"]["holders"], {"min": None, "max": None})
        self.assertEqual(post["bounds"]["transactions"], {"min": None, "max": None})
        self.assertEqual(post["bounds"]["fees"], {"min": 1, "max": None})
        self.assertTrue(post["atLeastOneSocial"])
        self.assertEqual(
            post["required_disabled_authorities"],
            ("mint_authority", "freeze_authority"),
        )
        self.assertNotIn("protocols", post)
        self.assertEqual(
            almost["protocols"]["disabled"],
            [
                "raydium", "pumpAmm", "meteoraAmm", "meteoraAmmV2",
                "liquidAfAmm", "orca", "wavebreak",
            ],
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

    def test_almost_bonded_protocol_mappings_remain_distinct(self):
        almost = get_profile("almost_bonded")["protocols"]
        all_names = set(almost["enabled"]) | set(almost["disabled"])

        self.assertEqual(len(all_names), 30)
        self.assertEqual(
            set(almost["enabled"]) & set(almost["disabled"]),
            set(),
        )
        supported = set(PROVIDER_RESPONSE_FIXTURES)
        for name in all_names:
            with self.subTest(protocol=name):
                resolved_protocol, _, _ = resolve_protocol(
                    PROVIDER_RESPONSE_FIXTURES.get(name, {"dex_id": name})
                )
                result = evaluate_profile(
                    "almost_bonded",
                    PROVIDER_RESPONSE_FIXTURES.get(name, {"dex_id": name}),
                )
                expected_status = (
                    CriterionStatus.PASS
                    if name in supported and name in almost["enabled"]
                    else CriterionStatus.FAIL
                    if name in supported and name in almost["disabled"]
                    else CriterionStatus.UNSUPPORTED
                )
                self.assertEqual(
                    result.criteria["protocols"].status, expected_status
                )
                self.assertEqual(
                    resolved_protocol, name if name in supported else None
                )

    def test_profile_copies_do_not_share_mutable_configuration(self):
        almost = get_profile("almost_bonded")
        post = get_profile("post_bond")
        almost["protocols"]["enabled"].clear()
        almost["bounds"]["marketCap"]["min"] = 1
        almost["display"]["showQuoteTokens"]["sol"] = False

        self.assertEqual(len(get_profile("almost_bonded")["protocols"]["enabled"]), 23)
        self.assertNotIn("protocols", post)
        self.assertEqual(get_profile("almost_bonded")["bounds"]["marketCap"]["min"], 20000)
        self.assertEqual(post["bounds"]["marketCap"]["min"], 20000)
        self.assertTrue(post["display"]["showQuoteTokens"]["sol"])

    def test_market_cap_minimum_is_inclusive_for_both_profiles(self):
        cases = (
            ("almost_bonded", 20000, CriterionStatus.PASS),
            ("almost_bonded", 19999, CriterionStatus.FAIL),
            ("almost_bonded", 20001, CriterionStatus.PASS),
            ("almost_bonded", 90000, CriterionStatus.PASS),
            ("almost_bonded", 100000, CriterionStatus.PASS),
            ("almost_bonded", 100001, CriterionStatus.FAIL),
            ("post_bond", 20000, CriterionStatus.PASS),
            ("post_bond", 19999, CriterionStatus.FAIL),
            ("post_bond", 20001, CriterionStatus.PASS),
            ("post_bond", 90000, CriterionStatus.PASS),
            ("post_bond", 100000, CriterionStatus.PASS),
            ("post_bond", 100001, CriterionStatus.FAIL),
        )
        for profile, market_cap, expected in cases:
            with self.subTest(profile=profile, market_cap=market_cap):
                result = evaluate_profile(
                    profile, {"market_cap_usd": market_cap}
                )
                self.assertEqual(result.criteria["marketCap"].status, expected)
                self.assertEqual(
                    result.criteria["marketCap"].observed_value, market_cap
                )
                self.assertEqual(
                    result.criteria["marketCap"].source_field,
                    "exact-mint market snapshot market_cap_usd (USD)",
                )

    def test_market_cap_missing_null_zero_negative_and_malformed_are_distinct(self):
        missing = evaluate_profile("almost_bonded", {})
        null = evaluate_profile("almost_bonded", {"market_cap_usd": None})
        zero = evaluate_profile("almost_bonded", {"market_cap_usd": 0})
        negative = evaluate_profile("almost_bonded", {"market_cap_usd": -1})
        malformed = evaluate_profile("almost_bonded", {"market_cap_usd": "3000"})
        boolean = evaluate_profile("almost_bonded", {"market_cap_usd": True})
        oversized = evaluate_profile(
            "almost_bonded", {"market_cap_usd": 10**1000}
        )

        self.assertEqual(missing.criteria["marketCap"].status, CriterionStatus.UNSUPPORTED)
        self.assertEqual(missing.criteria["marketCap"].observed_value, {"state": "missing"})
        self.assertEqual(null.criteria["marketCap"].status, CriterionStatus.UNSUPPORTED)
        self.assertIsNone(null.criteria["marketCap"].observed_value)
        self.assertEqual(zero.criteria["marketCap"].status, CriterionStatus.FAIL)
        self.assertEqual(negative.criteria["marketCap"].status, CriterionStatus.UNSUPPORTED)
        self.assertEqual(malformed.criteria["marketCap"].status, CriterionStatus.UNSUPPORTED)
        self.assertEqual(boolean.criteria["marketCap"].status, CriterionStatus.UNSUPPORTED)
        self.assertEqual(oversized.criteria["marketCap"].status, CriterionStatus.UNSUPPORTED)

    def test_market_cap_never_falls_back_to_fdv_or_legacy_mcap(self):
        result = evaluate_profile(
            "almost_bonded", {"fdv_usd": 90000, "mcap": 70000}
        )

        self.assertEqual(result.criteria["marketCap"].status, CriterionStatus.UNSUPPORTED)
        self.assertEqual(result.criteria["marketCap"].observed_value, {"state": "missing"})
        self.assertIn("market_cap_usd", result.criteria["marketCap"].source_field)

    def test_stale_market_cap_is_unsupported_and_retains_timestamp(self):
        result = evaluate_profile(
            "almost_bonded",
            {
                "market_cap_usd": ObservedField(
                    5000, stale=True, observed_at="2026-01-01T00:00:00Z"
                )
            },
        )

        self.assertEqual(result.criteria["marketCap"].status, CriterionStatus.UNSUPPORTED)
        self.assertEqual(result.criteria["marketCap"].observed_value, 5000)
        self.assertIn("2026-01-01", result.criteria["marketCap"].reason)

    def test_rugcheck_holder_count_supports_almost_bonded_only(self):
        almost = evaluate_profile("almost_bonded", {"total_holders": 100})
        below = evaluate_profile("almost_bonded", {"total_holders": 99})
        post = evaluate_profile("post_bond", {})

        self.assertEqual(almost.criteria["holders"].status, CriterionStatus.PASS)
        self.assertEqual(
            almost.criteria["holders"].source_field,
            "RugCheck.totalHolders -> security_observations.total_holders",
        )
        self.assertEqual(below.criteria["holders"].status, CriterionStatus.FAIL)
        self.assertEqual(post.criteria["holders"].status, CriterionStatus.NOT_CONFIGURED)

    def test_holder_null_missing_invalid_and_stale_values_are_not_passes(self):
        cases = (
            ({}, CriterionStatus.UNSUPPORTED),
            ({"total_holders": None}, CriterionStatus.UNSUPPORTED),
            ({"total_holders": -1}, CriterionStatus.UNSUPPORTED),
            ({"total_holders": 100.5}, CriterionStatus.UNSUPPORTED),
            ({"total_holders": True}, CriterionStatus.UNSUPPORTED),
            ({"total_holders": ObservedField(100, stale=True)}, CriterionStatus.UNSUPPORTED),
            ({"total_holders": 0}, CriterionStatus.FAIL),
        )
        for fields, expected in cases:
            with self.subTest(fields=fields):
                result = evaluate_profile("almost_bonded", fields)
                self.assertEqual(result.criteria["holders"].status, expected)

    def test_fee_threshold_settings_are_preserved_but_not_mapped_to_other_metrics(self):
        result = evaluate_profile(
            "almost_bonded",
            {
                "fees": 99,
                "transactions_h24": 1000,
                "dex_id": "pumpswap",
            },
        )

        self.assertEqual(result.criteria["fees"].status, CriterionStatus.UNSUPPORTED)
        self.assertEqual(result.criteria["fees"].configured_value["min"], 4)
        self.assertEqual(result.criteria["transactions"].configured_value["min"], 100)
        self.assertEqual(
            result.criteria["fees"].observed_value,
            {"state": "missing"},
        )
        self.assertEqual(result.criteria["transactions"].observed_value, 1000)
        self.assertEqual(result.criteria["transactions"].status, CriterionStatus.PASS)
        self.assertEqual(result.criteria["protocols"].observed_value, "pumpAmm")
        self.assertIn("global_fees_paid_sol", result.criteria["fees"].reason)
        self.assertIn("h24 buys + sells", result.criteria["transactions"].source_field)

    def test_fee_threshold_boundaries_for_both_profiles(self):
        cases = (
            ("almost_bonded", 3.99, CriterionStatus.UNSUPPORTED),
            ("almost_bonded", 4, CriterionStatus.UNSUPPORTED),
            ("almost_bonded", 4.01, CriterionStatus.UNSUPPORTED),
            ("post_bond", 0.99, CriterionStatus.FAIL),
            ("post_bond", 1, CriterionStatus.PASS),
            ("post_bond", 1.01, CriterionStatus.PASS),
        )
        for profile_name, amount, expected in cases:
            with self.subTest(profile=profile_name, amount=amount):
                field = "global_fees_paid_sol" if profile_name == "post_bond" else "fees"
                result = evaluate_profile(profile_name, {field: amount})
                self.assertEqual(result.criteria["fees"].status, expected)

    def test_fee_unavailable_invalid_and_stale_states_do_not_pass(self):
        for profile_name in ("almost_bonded",):
            for value in (
                None, -1, "", "5", True, {"lamports": 5},
                ObservedField(99, stale=True),
                ObservedField(None, unavailable_reason="Provider request failed."),
            ):
                with self.subTest(profile=profile_name, value=value):
                    result = evaluate_profile(profile_name, {"fees": value})
                    self.assertEqual(
                        result.criteria["fees"].status,
                        CriterionStatus.UNSUPPORTED,
                    )
        self.assertEqual(
            evaluate_profile("almost_bonded", {}).criteria["fees"].status,
            CriterionStatus.UNSUPPORTED,
        )
        self.assertEqual(
            evaluate_profile("post_bond", {"global_fees_paid_sol": 99})
            .criteria["fees"].status,
            CriterionStatus.PASS,
        )

    def test_incomplete_global_fee_aggregate_remains_unsupported(self):
        result = evaluate_profile(
            "almost_bonded",
            {"fees": ObservedField(
                5,
                observed_at="2026-10-12T00:00:00+00:00",
                unavailable_reason="Historical pool coverage is incomplete.",
            )},
        )
        self.assertEqual(result.criteria["fees"].status, CriterionStatus.UNSUPPORTED)

    def test_fee_missing_stale_failure_and_malformed_states_are_unsupported(self):
        cases = (
            ("missing", {}),
            ("null", {"fees": None}),
            ("negative", {"fees": ObservedField(-1, unavailable_reason="Invalid source value.")}),
            ("malformed", {"fees": ObservedField("4 SOL", unavailable_reason="Malformed value.")}),
            ("stale", {"fees": ObservedField(4, stale=True, unavailable_reason="Stale pool data.")}),
            ("failed source", {"fees": ObservedField(None, unavailable_reason="provider request failed.")}),
        )
        self.assertEqual(
            evaluate_profile("almost_bonded", {"fees": 0}).criteria["fees"].status,
            CriterionStatus.UNSUPPORTED,
        )
        for label, fields in cases:
            with self.subTest(state=label):
                self.assertEqual(
                    evaluate_profile("almost_bonded", fields).criteria["fees"].status,
                    CriterionStatus.UNSUPPORTED,
                )
                self.assertEqual(
                    evaluate_profile(
                        "post_bond",
                        {
                            "global_fees_paid_sol": fields.get(
                                "global_fees_paid_sol",
                                fields.get("fees"),
                            )
                        },
                    ).criteria["fees"].status,
                    CriterionStatus.UNSUPPORTED,
                )

    def test_unverified_fee_data_never_satisfies_threshold_evidence(self):
        self.assertEqual(
            get_profile("almost_bonded")["bounds"]["fees"]["min"], 4
        )
        for value in (3.99, 4, 4.01):
            result = evaluate_profile(
                "almost_bonded",
                {"transaction_fee_sol": value, "fees": value},
            )
            self.assertEqual(
                result.criteria["fees"].status, CriterionStatus.UNSUPPORTED
            )
        self.assertEqual(get_profile("post_bond")["bounds"]["fees"]["min"], 1)
        self.assertEqual(
            evaluate_profile(
                "post_bond",
                {"global_fees_paid_sol": ObservedField(3.9818671023060306)},
            ).criteria["fees"].status,
            CriterionStatus.PASS,
        )
        self.assertEqual(
            evaluate_profile("post_bond", {"global_fees_paid_sol": 99})
            .criteria["fees"].status,
            CriterionStatus.PASS,
        )
        self.assertEqual(
            evaluate_profile("almost_bonded", {})
            .criteria["fees"].status,
            CriterionStatus.UNSUPPORTED,
        )


class TokenFilterProtocolAndRemainingTests(unittest.TestCase):
    def test_transaction_count_h24_boundaries_and_invalid_states(self):
        cases = (
            (100, CriterionStatus.PASS),
            (99, CriterionStatus.FAIL),
            (0, CriterionStatus.FAIL),
            (-1, CriterionStatus.UNSUPPORTED),
            (None, CriterionStatus.UNSUPPORTED),
            ("", CriterionStatus.UNSUPPORTED),
            ("100", CriterionStatus.UNSUPPORTED),
            (ObservedField(100, stale=True), CriterionStatus.UNSUPPORTED),
            (
                ObservedField(None, unavailable_reason="DexScreener request failed."),
                CriterionStatus.UNSUPPORTED,
            ),
        )
        for value, expected in cases:
            with self.subTest(value=value):
                result = evaluate_profile("almost_bonded", {"transactions_h24": value})
                self.assertEqual(result.criteria["transactions"].status, expected)
        missing = evaluate_profile("almost_bonded", {})
        self.assertEqual(missing.criteria["transactions"].status, CriterionStatus.UNSUPPORTED)
        post = evaluate_profile("post_bond", {"transactions_h24": 0})
        self.assertEqual(post.criteria["transactions"].status, CriterionStatus.NOT_CONFIGURED)

    def test_unknown_ambiguous_and_missing_almost_bonded_protocol_mapping_never_passes(self):
        for observed in (
            {},
            {"dex_id": "unrecognized-dex"},
            {"dex_id": "pumpswap", "launchpad": "some-launchpad"},
            {"provider_protocol": "pump"},
            {"provider_protocol": "unknown"},
            {"launchpad": "pump.fun"},
        ):
            with self.subTest(observed=observed):
                result = evaluate_profile("almost_bonded", observed)
                self.assertEqual(
                    result.criteria["protocols"].status,
                    CriterionStatus.UNSUPPORTED,
                )

    def test_unverified_transaction_evidence_does_not_guess_protocol_identity(self):
        unverified_transaction = {
            "type": "SWAP",
            "source": "UNKNOWN_SOURCE",
            "feePayer": "fixture-fee-payer",
            "tokenTransfers": [{"mint": "fixture-mint", "tokenAmount": 1}],
            "nativeTransfers": [],
            "instructions": [
                {"programId": "fixture-program-id", "accounts": ["fixture-account"]}
            ],
        }
        cases = (
            {"provider_evidence": [unverified_transaction]},
            {"provider_protocol": "unknown"},
            {"provider_evidence": []},
        )
        for observation in cases:
            with self.subTest(observation=observation):
                self.assertIsNone(resolve_protocol(observation)[0])
                self.assertEqual(
                    evaluate_profile("almost_bonded", observation)
                    .criteria["protocols"].status,
                    CriterionStatus.UNSUPPORTED,
                )
                self.assertNotIn(
                    "protocols",
                    evaluate_profile("post_bond", observation).criteria,
                )
        self.assertEqual(
            resolve_protocol({
                "dex_id": "pumpswap",
                "provider_protocol": "raydium",
            })[0],
            "pumpAmm",
        )

    def test_provider_fixture_mappings_pass_when_enabled_and_fail_when_disabled(self):
        for protocol, fixture in PROVIDER_RESPONSE_FIXTURES.items():
            with self.subTest(protocol=protocol):
                almost = evaluate_profile("almost_bonded", fixture).criteria["protocols"]
                self.assertEqual(almost.status, CriterionStatus.FAIL)
                self.assertNotIn(
                    "protocols",
                    evaluate_profile("post_bond", fixture).criteria,
                )
                self.assertEqual(almost.observed_value, protocol)

    def test_launchpad_identifiers_without_provider_evidence_stay_unresolved(self):
        for identifier in ("pump", "pumpAmm", "liquidAf", "liquidAfAmm",
                           "moonshot", "moonshotApp"):
            with self.subTest(identifier=identifier):
                resolved, _, _ = resolve_protocol({"provider_protocol": identifier})
                self.assertIsNone(resolved)

    def test_empty_keywords_unset_bounds_and_display_fields_are_not_rules(self):
        profile = get_profile("almost_bonded")
        result = evaluate_profile("almost_bonded", {})

        self.assertEqual(profile["searchKeywords"], [])
        self.assertEqual(profile["excludeKeywords"], [])
        self.assertEqual(profile["twitterHandles"], [])
        self.assertEqual(result.criteria["searchKeywords"].status, CriterionStatus.NOT_CONFIGURED)
        self.assertEqual(result.criteria["excludeKeywords"].status, CriterionStatus.NOT_CONFIGURED)
        self.assertEqual(result.criteria["twitterHandles"].status, CriterionStatus.NOT_CONFIGURED)
        for name in (
            "age", "userCount", "axiomCommunityMembers", "liquidity",
            "volume", "numBuys", "numSells", "tweetAgeMins",
        ):
            self.assertEqual(result.criteria[name].status, CriterionStatus.NOT_CONFIGURED)
        self.assertNotIn("display", result.criteria)
        self.assertTrue(profile["display"]["showPumpOffchain"])
        self.assertTrue(profile["display"]["showCashback"])
        self.assertTrue(profile["display"]["showBoosted"])
        self.assertTrue(profile["display"]["showAgents"])
        self.assertTrue(all(profile["display"]["showQuoteTokens"].values()))
        self.assertEqual(profile["display"]["tab"], "finalStretch")

    def test_social_presence_semantics_differ_without_inverting_false(self):
        almost_missing = evaluate_profile("almost_bonded", {})
        almost_present = evaluate_profile("almost_bonded", {"has_social": True})
        almost_absent = evaluate_profile("almost_bonded", {"has_social": False})
        post_absent = evaluate_profile("post_bond", {"has_social": False})

        self.assertEqual(
            almost_missing.criteria["atLeastOneSocial"].status,
            CriterionStatus.UNSUPPORTED,
        )
        self.assertEqual(
            almost_present.criteria["atLeastOneSocial"].status,
            CriterionStatus.PASS,
        )
        self.assertEqual(
            almost_absent.criteria["atLeastOneSocial"].status,
            CriterionStatus.FAIL,
        )
        self.assertEqual(
            post_absent.criteria["atLeastOneSocial"].status,
            CriterionStatus.FAIL,
        )
        self.assertTrue(get_profile("post_bond")["atLeastOneSocial"])

    def test_false_attribute_settings_are_preserved_but_not_inverted(self):
        result = evaluate_profile("almost_bonded", {})
        profile = get_profile("almost_bonded")

        for key in (
            "dexPaid", "twitterExists", "website", "telegram", "tiktok",
            "isStreaming", "mustEndInPump",
        ):
            self.assertFalse(profile[key])
            self.assertEqual(result.criteria[key].status, CriterionStatus.NOT_CONFIGURED)

    def test_overall_result_is_blocked_when_required_criteria_are_unsupported(self):
        result = evaluate_profile(
            "almost_bonded",
            {
                "market_cap_usd": 20000,
                "total_holders": 100,
                "has_social": True,
            },
        )

        self.assertEqual(result.criteria["marketCap"].status, CriterionStatus.PASS)
        self.assertEqual(result.criteria["holders"].status, CriterionStatus.PASS)
        self.assertEqual(result.criteria["fees"].status, CriterionStatus.UNSUPPORTED)
        self.assertEqual(result.criteria["transactions"].status, CriterionStatus.UNSUPPORTED)
        self.assertEqual(result.criteria["protocols"].status, CriterionStatus.UNSUPPORTED)
        self.assertEqual(result.status, OverallStatus.BLOCKED)
        self.assertGreater(result.summary["UNSUPPORTED"], 0)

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
                mint TEXT, ts TEXT, market_source_ts TEXT,
                market_source TEXT, market_data_status TEXT,
                found INTEGER, dex_id TEXT, pair_address TEXT,
                pairing_status TEXT, mcap REAL, market_cap_usd REAL,
                fdv_usd REAL, price_usd REAL, liquidity_usd REAL,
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
        initialize_mint_creation_schema(connection)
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
        buys_h24=60,
        sells_h24=40,
        lifecycle_source="pumpportal",
        lifecycle_launchpad="pump.fun",
        lifecycle_evidence=None,
        fee_total=10,
    ):
        snapshot_time = datetime.now(timezone.utc).isoformat()
        mint = mint or f"mint-{stage}-{market_cap}"
        pair_json = raw_json
        if pair_json is None:
            pair_json = json.dumps({
                "chainId": "solana",
                "pairAddress": "pair",
                "dexId": dex_id,
                "baseToken": {"address": mint, "symbol": "TOKEN"},
                "quoteToken": {"address": "QuoteMint", "symbol": "QUOTE"},
            })
        connection = sqlite3.connect(self.database_path)
        candidate_cursor = connection.execute(
            "INSERT INTO candidates (mint) VALUES (?)",
            (mint,),
        )
        snapshot_cursor = connection.execute(
            """INSERT INTO snapshots
            (mint,ts,market_source_ts,market_source,market_data_status,found,
             dex_id,pair_address,pairing_status,market_cap_usd,price_usd,
             liquidity_usd,has_social,raw_json,txns_h24,buys_h24,sells_h24)
            VALUES (?,?,?,'solana_tracker','complete',1,?,?,
                    'verified_exact_mint',?,1,?,?,?,?,?,?)""",
            (
                mint,
                snapshot_time,
                snapshot_time,
                dex_id,
                "pair",
                market_cap,
                None if stage == "pre-migration" else liquidity_usd,
                has_social,
                pair_json,
                txns_h24,
                buys_h24,
                sells_h24,
            ),
        )
        snapshot_id = snapshot_cursor.lastrowid
        connection.execute(
            """INSERT INTO mint_creation_observations
            (mint,signature,observed_at,block_time,verification_status,
             attempt_count,evidence_json)
            VALUES (?,?,?,?, 'verified',1,'{}')""",
            (
                mint,
                f"create-signature-{mint}",
                snapshot_time,
                (
                    datetime.fromisoformat(snapshot_time)
                    - timedelta(minutes=30)
                ).isoformat(),
            ),
        )
        default_status = {
            "pre-migration": "CURVE_ACTIVE",
            "post-migration": "MIGRATED_CONFIRMED",
        }.get(stage)
        observed_status = (
            default_status if lifecycle_status is None else lifecycle_status
        )
        if observed_status == "MIGRATED_CONFIRMED":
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
                (mint,snapshot_id,observed_at,status,token_profile_json)
                VALUES (?,?,?,'success',?)""",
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
                     risk_fees_json)
                    VALUES (?,?,?,'success',?,'{"total":10}')""",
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
                    VALUES (?,?,?,?,'complete',2.7,?,?,?)""",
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

    def _scan(
        self, *, mint_status="absent", freeze_status="absent",
        authority_available=True, fee_observation=None, groq_gate=None,
        groq_error=None, timing_assessment=None, groq_key="fixture-key",
        metrics=None, snapshot_features_mock=None,
    ):
        def open_test_database():
            connection = sqlite3.connect(self.database_path)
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
                return_value=groq_key,
            ),
            patch.object(
                callouts,
                "assess_callout_with_groq",
                side_effect=groq_error,
            ) if groq_error is not None else patch.object(
                callouts,
                "assess_callout_with_groq",
                return_value=groq_gate or {
                    "status": "assessed",
                    "decision": {
                        "decision": "approve",
                        "reason": "Fixture assessment approved.",
                        "evidence_ids": ["snapshot:fixture"],
                        "risks": [],
                    },
                    "social_evidence_status": "unavailable",
                },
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


    def test_groq_rejection_is_a_persisted_final_gate(self):
        self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap"
        )

        result = self._scan(groq_gate={
            "status": "assessed",
            "decision": {
                "decision": "reject",
                "reason": "The evidence does not support a timely callout.",
                "evidence_ids": ["snapshot:fixture"],
                "risks": [{
                    "text": "Current metrics are mixed.",
                    "evidence_ids": ["snapshot:fixture"],
                }],
            },
        })

        self.assertEqual(result, 0)
        connection = sqlite3.connect(self.database_path)
        try:
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM automatic_callouts"
                ).fetchone()[0],
                0,
            )
            status, checks_json = connection.execute(
                """SELECT decision_status,checks_json
                FROM callout_eligibility_decisions"""
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(status, "INELIGIBLE")
        self.assertEqual(
            json.loads(checks_json)["groq_final_gate"]["status"], "FAIL"
        )

    def test_groq_unavailable_holds_candidate_for_retry(self):
        self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap"
        )

        with patch.object(callouts, "_filter_profile_allows_snapshot", return_value=True):
            self.assertEqual(
                self._scan(groq_error=callouts.SocialAnalysisError(
                    "synthetic request failure"
                )),
                0,
            )

        connection = sqlite3.connect(self.database_path)
        try:
            queued = connection.execute(
                "SELECT COUNT(*) FROM automatic_callouts"
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(queued, 0)
        connection = sqlite3.connect(self.database_path)
        try:
            retry_count = connection.execute(
                "SELECT COUNT(*) FROM callout_snapshot_rechecks "
                "WHERE reason='assessment_failed'"
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(retry_count, 1)

    def test_missing_groq_keys_hold_candidate_without_callout(self):
        self._insert_candidate(
            stage="post-migration", market_cap=20_000, dex_id="pumpswap"
        )

        with (
            patch.object(callouts, "configured_groq_api_keys", return_value=()),
            patch.object(callouts, "_filter_profile_allows_snapshot", return_value=True),
        ):
            self.assertEqual(self._scan(groq_key=None), 0)

        connection = sqlite3.connect(self.database_path)
        try:
            queued = connection.execute(
                "SELECT COUNT(*) FROM automatic_callouts"
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(queued, 0)
        connection = sqlite3.connect(self.database_path)
        try:
            retry_count = connection.execute(
                "SELECT COUNT(*) FROM callout_snapshot_rechecks "
                "WHERE reason='no_configured_groq_api_keys'"
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(retry_count, 1)

    def test_timing_defer_happens_before_groq_request(self):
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

    def test_pumpportal_migration_waits_when_authority_evidence_is_unknown(self):
        mint = "So11111111111111111111111111111111111111112"
        self._insert_candidate(
            stage="pre-migration",
            market_cap=20_000,
            mint=mint,
            dex_id="pumpswap",
        )
        connection = sqlite3.connect(self.database_path)
        snapshot_id, snapshot_time = connection.execute(
            "SELECT id,ts FROM snapshots WHERE mint=?", (mint,)
        ).fetchone()
        migration_time = (
            datetime.fromisoformat(snapshot_time) - timedelta(seconds=1)
        ).isoformat()
        worker = PumpPortalMigrationWorker(
            db_path=self.database_path, api_key="test-key"
        )
        with patch("app.pumpportal.utc_now", return_value=migration_time):
            self.assertTrue(worker._persist_event(connection, {
                "txType": "migrate",
                "mint": mint,
                "signature": "integration-migration-signature",
                "pool": "pump-amm",
            }))
        run_write_transaction(
            connection,
            "update_test_snapshot_liquidity",
            lambda: connection.execute(
                "UPDATE snapshots SET liquidity_usd=10000 WHERE id=?",
                (snapshot_id,),
            ),
            component="test",
        )
        self.assertTrue(
            worker.associate_snapshots(connection, [(snapshot_id, mint, "pair")])
        )
        lifecycle = connection.execute(
            """SELECT status,source,migration_signature,destination_pool
            FROM token_lifecycle_observations WHERE snapshot_id=?""",
            (snapshot_id,),
        ).fetchone()
        self.assertEqual(
            lifecycle,
            ("MIGRATED_CONFIRMED", "pumpportal",
             "integration-migration-signature", "pump-amm"),
        )
        connection.execute(
            """INSERT INTO solana_tracker_token_info_observations
            (mint,snapshot_id,observed_at,status,risk_fee_total,risk_fees_json,
             token_profile_json)
            VALUES (?,?,?,'success',10,'{"total":10}',?)""",
            (mint, snapshot_id, snapshot_time, json.dumps({
                "status": "available",
                "mint": mint,
                "social_links_status": "available",
                "social_links": [{
                    "platform": "twitter", "url": "https://x.com/fixture"
                }],
            })),
        )
        connection.commit()
        connection.close()

        self.assertEqual(self._scan(authority_available=False), 0)
        connection = sqlite3.connect(self.database_path)
        try:
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM automatic_callouts"
                ).fetchone()[0],
                0,
            )
        finally:
            connection.close()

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

    def test_token_older_than_one_hour_can_pass_callout_age_gate(self):
        self._insert_candidate(
            stage="post-migration",
            market_cap=30_000,
            dex_id="pumpswap",
        )
        connection = sqlite3.connect(self.database_path)
        snapshot_time = connection.execute(
            "SELECT ts FROM snapshots"
        ).fetchone()[0]
        creation_time = (
            datetime.fromisoformat(snapshot_time) - timedelta(hours=12)
        ).isoformat()
        connection.execute(
            "UPDATE mint_creation_observations SET block_time=?",
            (creation_time,),
        )
        connection.commit()
        connection.close()

        self.assertEqual(self._scan(), 1)

    def test_verified_token_older_than_one_hour_can_pass_callout_age_gate(self):
        mint = "mint-post-migration-older-than-12-hours"
        self._insert_candidate(
            stage="post-migration",
            market_cap=30_000,
            mint=mint,
            dex_id="pumpswap",
        )
        connection = sqlite3.connect(self.database_path)
        snapshot_time = connection.execute(
            "SELECT ts FROM snapshots WHERE mint=?", (mint,)
        ).fetchone()[0]
        creation_time = (
            datetime.fromisoformat(snapshot_time)
            - timedelta(hours=12, seconds=1)
        ).isoformat()
        connection.execute(
            "UPDATE mint_creation_observations SET block_time=? WHERE mint=?",
            (creation_time, mint),
        )
        connection.commit()
        connection.close()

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
        self.assertEqual(decision[0], "ELIGIBLE")

    def test_unknown_token_age_does_not_block_callout(self):
        mint = "mint-post-migration-age-unknown"
        self._insert_candidate(
            stage="post-migration",
            market_cap=30_000,
            mint=mint,
            dex_id="pumpswap",
        )
        connection = sqlite3.connect(self.database_path)
        connection.execute(
            "DELETE FROM mint_creation_observations WHERE mint=?", (mint,)
        )
        connection.commit()
        connection.close()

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

    def test_almost_bonded_3000_cap_is_not_eligible_anymore(self):
        result = evaluate_profile("almost_bonded", {"market_cap_usd": 3_000})
        self.assertEqual(result.criteria["marketCap"].status, CriterionStatus.FAIL)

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

    def test_pre_migration_candidates_are_never_evaluated_for_callout(self):
        self._insert_candidate(stage="pre-migration", market_cap=30_000)

        def open_test_database():
            connection = sqlite3.connect(self.database_path)
            connection.row_factory = sqlite3.Row
            return connection

        with (
            patch.object(
                callouts, "_open_database", side_effect=open_test_database
            ),
            patch.object(
                callouts,
                "_filter_profile_allows_snapshot",
                side_effect=AssertionError(
                    "Pre-migration snapshots must not reach callout eligibility."
                ),
            ),
            patch.object(callouts, "_snapshot_features"),
            patch.object(callouts, "_process_ml_shadow_cycle"),
            patch.object(callouts, "_capture_ml_shadow_decision"),
        ):
            self.assertEqual(callouts.scan_new_snapshots(), 0)

        connection = sqlite3.connect(self.database_path)
        self.assertEqual(
            connection.execute(
                "SELECT COUNT(*) FROM automatic_callouts"
            ).fetchone()[0],
            0,
        )
        connection.close()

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

    def test_active_selection_uses_fresh_token_info_fee_proxy(self):
        self._insert_candidate(
            stage="post-migration", market_cap=30_000, fee_total=0.99
        )
        self.assertEqual(self._scan(), 0)

        self._insert_candidate(
            stage="post-migration", market_cap=30_001, fee_total=1
        )
        self.assertEqual(self._scan(), 1)

    def test_minimum_total_fees_paid_blocks_callout(self):
        snapshot_id = self._insert_candidate(
            stage="post-migration", market_cap=30_000
        )
        connection = sqlite3.connect(self.database_path)
        connection.execute(
            """UPDATE migration_enrichment_jobs
            SET search_fee_total=2.69 WHERE mint=?""",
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

    def test_queued_old_snapshot_recheck_is_processed_without_rewinding_cursor(self):
        mint = "mint-queued-old-snapshot"
        self._insert_candidate(
            stage="pre-migration", market_cap=20_000, dex_id="pumpswap",
            mint=mint,
        )
        connection = sqlite3.connect(self.database_path)
        snapshot_time = connection.execute(
            "SELECT ts FROM snapshots WHERE mint=?", (mint,)
        ).fetchone()[0]
        snapshot_id = connection.execute(
            "SELECT id FROM snapshots WHERE mint=?", (mint,)
        ).fetchone()[0]
        connection.execute(
            """INSERT INTO solana_tracker_token_info_observations
            (mint,snapshot_id,observed_at,status,risk_fee_total,
             risk_fees_json,token_profile_json)
            VALUES (?,?,?,'success',10,'{"total":10}',?)""",
            (mint, snapshot_id, snapshot_time, json.dumps({
                "status": "available", "mint": mint,
                "social_links_status": "available",
                "social_links": [{"platform": "twitter", "url": "https://x.com/a"}],
            })),
        )
        # First scan sees no migration and advances past the snapshot.
        connection.execute(
            "DELETE FROM token_lifecycle_observations WHERE snapshot_id=?",
            (snapshot_id,),
        )
        connection.execute(
            "UPDATE snapshots SET liquidity_usd=10000 WHERE id=?",
            (snapshot_id,),
        )
        connection.commit()
        connection.close()
        self.assertEqual(self._scan(), 0)

        connection = sqlite3.connect(self.database_path)
        connection.execute(
            """INSERT INTO token_lifecycle_observations
            (snapshot_id,mint,launchpad,status,observed_at,source,
             migration_signature,destination_pool,evidence_json)
            SELECT id,mint,'pump.fun','MIGRATED_CONFIRMED',ts,'pumpportal',
                   'late-signature','late-pool',?
            FROM snapshots WHERE id=?""",
            (
                json.dumps({
                    "pumpportal_migration_event": True,
                    "received_at": snapshot_time,
                    "event": {
                        "txType": "migrate",
                        "mint": mint,
                        "signature": "late-signature",
                        "pool": "late-pool",
                    },
                }),
                snapshot_id,
            ),
        )
        connection.execute(
            """INSERT INTO callout_snapshot_rechecks
            (snapshot_id,mint,reason,created_at)
            VALUES (?,?,?,?)""",
            (
                snapshot_id,
                mint,
                "pumpportal_migration_evidence",
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        connection.commit()
        connection.close()

        # Missing RugCheck holder evidence remains unknown and cannot pass the
        # compulsory holder-concentration gate; the durable recheck is still
        # consumed without rewinding the normal scan cursor.
        self.assertEqual(self._scan(fee_observation=ObservedField(10)), 0)
        connection = sqlite3.connect(self.database_path)
        cursor = connection.execute(
            "SELECT last_snapshot_id FROM automatic_callout_scan_state WHERE id=1"
        ).fetchone()[0]
        remaining = connection.execute(
            "SELECT COUNT(*) FROM callout_snapshot_rechecks WHERE snapshot_id=?",
            (snapshot_id,),
        ).fetchone()[0]
        connection.close()
        self.assertEqual(cursor, snapshot_id)
        self.assertEqual(remaining, 0)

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
