import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx

from app import collector
from app.callouts import _assessment, _snapshot_features
from app.db import connect

from app.sources import _dexscreener_get, dexscreener_lookup
from app.token_analysis import load_token_analysis


def _pair(address, base, quote, *, chain="solana", liquidity=100, **extras):
    return {
        "chainId": chain,
        "dexId": "raydium",
        "pairAddress": address,
        "baseToken": {"address": base, "name": "Base", "symbol": "BASE"},
        "quoteToken": {"address": quote, "name": "Quote", "symbol": "QUOTE"},
        "priceUsd": "2.5",
        "marketCap": 25000,
        "fdv": 30000,
        "priceChange": {"h1": 3.0},
        "liquidity": {"usd": liquidity, "base": 10, "quote": 20},
        "volume": {"h24": 500},
        "txns": {"h24": {"buys": 7, "sells": 2}},
        "info": {"websites": [{"url": "https://base.example"}],
                 "socials": [{"platform": "x", "handle": "base"}]},
        **extras,
    }


class DexScreenerPairMatchingTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        database_path = Path(self.tempdir.name) / "pairs.db"
        initialized = connect(database_path)
        initialized.close()
        self.connection = sqlite3.connect(database_path)
        self.connection.row_factory = collector.sqlite3.Row

    def tearDown(self):
        self.connection.close()
        self.tempdir.cleanup()

    def test_groups_exact_base_and_quote_addresses_only_on_solana(self):
        base = _pair("base-pool", "MintBase", "QuoteA")
        quote = _pair("quote-pool", "BaseB", "MintQuote")
        wrong_chain = _pair("wrong-chain", "BaseC", "MintQuote", chain="ethereum")
        unrelated = _pair("unrelated", "OtherBase", "OtherQuote")
        malformed = {"chainId": "solana", "quoteToken": {"address": "MintQuote"}}
        grouped = collector._pairs_by_candidate(
            [base, quote, wrong_chain, unrelated, None, malformed],
            ["MintBase", "MintQuote"],
        )
        self.assertEqual(grouped, {"MintBase": [base], "MintQuote": [quote]})

    def test_source_keeps_malformed_individual_pairs_for_safe_row_filtering(self):
        expected = [None, _pair("valid", "Mint", "Quote")]

        class Response:
            status_code = 200
            is_error = False
            text = "[]"

            @staticmethod
            def json():
                return expected

        class Client:
            @staticmethod
            def get(_url):
                return Response()

        pairs, status, error = dexscreener_lookup(Client(), ["Mint"])
        self.assertEqual((pairs, status, error), (expected, 200, None))

    def test_dexscreener_request_clock_accepts_an_empty_mutable_list(self):
        response = SimpleNamespace(status_code=200)

        class Client:
            @staticmethod
            def get(_url, **_kwargs):
                return response

        last_call = []
        with patch("app.sources.time.monotonic", return_value=123.0):
            result = _dexscreener_get(
                Client(), "https://example.invalid", last_call=last_call
            )
        self.assertIs(result, response)
        self.assertEqual(last_call, [123.0])

    def test_dexscreener_retry_updates_empty_clock_list_after_transport_error(self):
        response = SimpleNamespace(status_code=200)

        class Client:
            calls = 0

            def get(self, _url, **_kwargs):
                self.calls += 1
                if self.calls == 1:
                    request = httpx.Request("GET", "https://example.invalid")
                    raise httpx.ConnectError("offline", request=request)
                return response

        last_call = []
        with (
            patch("app.sources.time.monotonic", side_effect=[1.0, 1.2, 2.0]),
            patch("app.sources.time.sleep"),
        ):
            result = _dexscreener_get(
                Client(), "https://example.invalid", last_call=last_call
            )
        self.assertIs(result, response)
        self.assertEqual(last_call, [2.0])

    def test_snapshot_selects_highest_liquidity_valid_matching_pair(self):
        candidate = "TargetMint"
        wrong = _pair("unrelated-high", "Other", "Other2", liquidity=999999)
        lower = _pair("target-low", candidate, "USDC", liquidity=100)
        higher = _pair("target-high", "SOL", candidate, liquidity=500)
        snapshot_id, pair_address, _ = collector.write_snapshot(
            self.connection, candidate, "ignored", [wrong, lower, higher]
        )
        row = self.connection.execute(
            "SELECT pair_address,liquidity_usd FROM snapshots WHERE id=?",
            (snapshot_id,),
        ).fetchone()
        self.assertEqual((pair_address, row[0], row[1]), ("target-high", "target-high", 500))

    def test_snapshot_prefers_verified_migration_pool_over_higher_liquidity_pair(self):
        mint = "MigratedMint"
        observed_at = "2026-10-14T12:00:00+00:00"
        self.connection.execute(
            """INSERT INTO token_lifecycle_observations
            (snapshot_id,mint,launchpad,status,observed_at,source,migration_signature,
             destination_pool,evidence_json)
            VALUES (1,?,'pump.fun','MIGRATED_CONFIRMED',?,'pumpportal','verified-signature',
                    'pump-amm',?)""",
            (
                mint,
                observed_at,
                '{"pumpportal_migration_event":true,"event":{"txType":"migrate",'
                '"mint":"MigratedMint","signature":"verified-signature",'
                '"pool":"pump-amm"}}',
            ),
        )
        high_liquidity = _pair(
            "other-high-liquidity", mint, "QuoteMint", liquidity=500_000
        )
        migrated_pool = _pair(
            "migration-destination", mint, "QuoteMint", liquidity=100,
            dexId="pumpswap",
        )
        snapshot_id, pair_address, _ = collector.write_snapshot(
            self.connection,
            mint,
            "ignored",
            [high_liquidity, migrated_pool],
            source_attempt_ts=observed_at,
        )
        self.assertEqual(pair_address, "migration-destination")
        coverage = json.loads(
            self.connection.execute(
                "SELECT market_coverage_json FROM snapshots WHERE id=?",
                (snapshot_id,),
            ).fetchone()[0]
        )
        self.assertEqual(
            coverage["pair_selection"]["basis"],
            "verified_migration_destination_protocol",
        )
        self.assertIsNone(
            coverage["pair_selection"][
                "selected_pair_matches_migration_destination"
            ]
        )

    def test_snapshot_continues_previous_pair_when_migration_target_not_in_response(self):
        mint = "StablePairMint"
        first = _pair("selected-pair", mint, "QuoteMint", liquidity=100)
        other = _pair("new-higher-liquidity", mint, "QuoteMint", liquidity=500)
        collector.write_snapshot(self.connection, mint, "ignored", [first])
        snapshot_id, pair_address, _ = collector.write_snapshot(
            self.connection, mint, "ignored", [other, first]
        )
        self.assertEqual(pair_address, "selected-pair")
        coverage = json.loads(
            self.connection.execute(
                "SELECT market_coverage_json FROM snapshots WHERE id=?",
                (snapshot_id,),
            ).fetchone()[0]
        )
        self.assertEqual(
            coverage["pair_selection"]["basis"], "previous_snapshot_pair"
        )

    def test_quote_side_keeps_pair_metrics_but_not_base_token_price_or_valuation(self):
        candidate = "QuoteMint"
        pair = _pair("quote-pool", "BaseMint", candidate, liquidity=750,
                     custom_unknown={"keep": [True, None, "value"]})
        original = json.loads(json.dumps(pair))
        snapshot_id, pair_address, _ = collector.write_snapshot(
            self.connection, candidate, "ignored", [pair]
        )
        row = self.connection.execute(
            """SELECT pair_address,price_usd,market_cap_usd,mcap,fdv_usd,
            liquidity_usd,volume_h24_usd,txns_h24,has_social,raw_json,
            target_token_mint,base_token_mint,base_token_symbol,
            quote_token_mint,quote_token_symbol,quote_asset,target_token_side,
            pairing_status,
            market_coverage_json FROM snapshots WHERE id=?""",
            (snapshot_id,),
        ).fetchone()
        self.assertEqual(pair_address, "quote-pool")
        self.assertEqual(row[0], "quote-pool")
        self.assertEqual(tuple(row[1:5]), (None, None, None, None))
        self.assertEqual(tuple(row[5:9]), (750, 500, 9, None))
        self.assertEqual(json.loads(row[9]), original)
        self.assertEqual(
            tuple(row[10:18]),
            ("QuoteMint", "BaseMint", "BASE", "QuoteMint", "QUOTE", "QUOTE",
             "quote", "verified_exact_mint"),
        )
        coverage = json.loads(row[18])
        self.assertEqual(coverage["target_token_side"], "quote")
        self.assertIn("market_cap_usd", coverage["unsupported_token_specific_fields"])
        analysis = load_token_analysis(
            self.connection, candidate, snapshot_id=snapshot_id
        )
        self.assertEqual(analysis["pairing_context"]["target_token_mint"], candidate)
        self.assertEqual(analysis["pairing_context"]["target_token_side"], "quote")
        self.assertEqual(
            analysis["coverage"]["market"]["metric_scope"]["liquidity_usd"],
            "pair_level",
        )
        self.assertEqual(
            analysis["coverage"]["market"]["metric_scope"]["price_usd"],
            "unavailable_for_quote_side",
        )
        self.assertEqual(
            _assessment(analysis, {})["pairing_context"]["pair_address"],
            "quote-pool",
        )
        snapshot = dict(self.connection.execute(
            "SELECT * FROM snapshots WHERE id=?", (snapshot_id,)
        ).fetchone())
        with (
            patch(
                "app.callouts.build_candidate_thesis",
                return_value={
                    "token_analysis": analysis,
                    "narrative_analysis": {},
                },
            ),
            patch("app.callouts._stage", return_value="pre-migration"),
            patch("app.callouts._read_rule", return_value={}),
        ):
            features, assessment = _snapshot_features(self.connection, snapshot)
        self.assertEqual(
            features["snapshot"]["pairing_context"]["target_token_side"],
            "quote",
        )
        self.assertEqual(assessment["pairing_context"]["pair_address"], "quote-pool")

    def test_base_side_keeps_target_price_market_cap_fdv_and_raw_unknowns(self):
        pair = _pair("base-pool", "TargetMint", "QuoteMint", liquidity=300,
                     unexplored_field={"nullable": None, "enabled": False})
        original = json.loads(json.dumps(pair))
        snapshot_id, _, _ = collector.write_snapshot(
            self.connection, "TargetMint", "ignored", [pair]
        )
        row = self.connection.execute(
            "SELECT price_usd,market_cap_usd,fdv_usd,raw_json,market_coverage_json FROM snapshots WHERE id=?",
            (snapshot_id,),
        ).fetchone()
        self.assertEqual((row[0], row[1], row[2]), (2.5, 25000, 30000))
        self.assertEqual(json.loads(row[3]), original)
        self.assertEqual(json.loads(row[4])["target_token_side"], "base")

    def test_numeric_string_price_is_normalized_in_snapshot_and_coverage(self):
        pair = _pair(
            "numeric-string-price",
            "TargetMint",
            "QuoteMint",
            priceUsd="0.00002381",
        )
        snapshot_id, _, _ = collector.write_snapshot(
            self.connection, "TargetMint", "ignored", [pair]
        )
        row = self.connection.execute(
            """SELECT price_usd,market_data_status,market_coverage_json
            FROM snapshots WHERE id=?""",
            (snapshot_id,),
        ).fetchone()

        coverage = json.loads(row[2])
        self.assertEqual(row[0], 0.00002381)
        self.assertEqual(row[1], "complete")
        self.assertIn("price_usd", coverage["present_fields"])
        self.assertNotIn("price_usd", coverage["missing_fields"])
        self.assertEqual(json.loads(
            self.connection.execute(
                "SELECT raw_json FROM snapshots WHERE id=?", (snapshot_id,)
            ).fetchone()[0]
        )["priceUsd"], "0.00002381")

    def test_missing_or_malformed_fields_are_skipped_without_cross_mint_match(self):
        malformed = [None, {"chainId": "solana", "baseToken": "bad"},
                     _pair("", "TargetMint", "Q"),
                     _pair("wrong-chain", "Other", "TargetMint", chain="ethereum")]
        grouped = collector._pairs_by_candidate(malformed, ["TargetMint"])
        self.assertEqual(grouped, {})
        result = collector.write_snapshot(
            self.connection, "TargetMint", "ignored", malformed
        )
        row = self.connection.execute(
            "SELECT found FROM snapshots WHERE mint='TargetMint' ORDER BY id DESC LIMIT 1"
        ).fetchone()
        self.assertIsNone(result)
        self.assertEqual(row[0], 0)

    def test_pairing_context_persists_base_side_and_keeps_market_cap_separate_from_fdv(self):
        pair = _pair(
            "base-context-pool", "TargetMint", "UsdMint",
            marketCap=True,
            fdv=90000,
        )
        pair["baseToken"]["symbol"] = "TARGET"
        pair["quoteToken"]["symbol"] = "USDQ"
        snapshot_id, _, _ = collector.write_snapshot(
            self.connection, "TargetMint", "ignored", [pair]
        )
        row = self.connection.execute(
            """SELECT target_token_mint,base_token_mint,base_token_symbol,
            quote_token_mint,quote_token_symbol,quote_asset,target_token_side,
            pairing_status,market_cap_usd,fdv_usd,liquidity_usd,volume_h24_usd
            FROM snapshots WHERE id=?""",
            (snapshot_id,),
        ).fetchone()
        self.assertEqual(
            tuple(row[:8]),
            ("TargetMint", "TargetMint", "TARGET", "UsdMint", "USDQ",
             "USDQ", "base", "verified_exact_mint"),
        )
        self.assertIsNone(row[8])
        self.assertEqual(row[9], 90000)
        self.assertEqual((row[10], row[11]), (100, 500))
        analysis = load_token_analysis(
            self.connection, "TargetMint", snapshot_id=snapshot_id
        )
        self.assertEqual(analysis["pairing_context"]["metric_scope"]["volume"], "pair_level")
        self.assertEqual(analysis["pairing_context"]["metric_scope"]["market_cap_usd"], "token_specific")

    def test_ambiguous_same_mint_on_both_sides_is_not_selected(self):
        pair = _pair("ambiguous", "TargetMint", "TargetMint")
        self.assertEqual(
            collector._pairs_by_candidate([pair], ["TargetMint"]),
            {},
        )
        result = collector.write_snapshot(
            self.connection, "TargetMint", "ignored", [pair]
        )
        self.assertIsNone(result)

    def test_missing_or_malformed_symbol_does_not_corrupt_exact_mint_pairing(self):
        pair = _pair("symbol-gap", "TargetMint", "QuoteMint")
        pair["baseToken"]["symbol"] = " TARGET "
        pair["quoteToken"].pop("symbol")
        snapshot_id, _, _ = collector.write_snapshot(
            self.connection, "TargetMint", "ignored", [pair]
        )
        row = self.connection.execute(
            """SELECT base_token_mint,base_token_symbol,quote_token_mint,
            quote_token_symbol,quote_asset,target_token_side,pairing_status
            FROM snapshots WHERE id=?""",
            (snapshot_id,),
        ).fetchone()
        self.assertEqual(row[0], "TargetMint")
        self.assertIsNone(row[1])
        self.assertEqual(row[2], "QuoteMint")
        self.assertIsNone(row[3])
        self.assertIsNone(row[4])
        self.assertEqual(tuple(row[5:]), ("base", "verified_exact_mint"))
        analysis = load_token_analysis(
            self.connection, "TargetMint", snapshot_id=snapshot_id
        )
        self.assertEqual(
            analysis["pairing_context"]["base_token_mint"], "TargetMint"
        )
        self.assertIsNone(analysis["pairing_context"]["quote_asset"])

    def test_analysis_marks_pair_address_and_dex_id_conflicts(self):
        for field, conflicting_value in (
            ("pair_address", "different-pool"),
            ("dex_id", "different-dex"),
        ):
            with self.subTest(field=field):
                snapshot_id, _, _ = collector.write_snapshot(
                    self.connection,
                    "TargetMint",
                    "ignored",
                    [_pair(f"original-{field}", "TargetMint", "QuoteMint")],
                )
                self.connection.execute(
                    f"UPDATE snapshots SET {field}=? WHERE id=?",
                    (conflicting_value, snapshot_id),
                )
                analysis = load_token_analysis(
                    self.connection, "TargetMint", snapshot_id=snapshot_id
                )
                self.assertEqual(
                    analysis["pairing_context"]["pairing_status"],
                    "conflicting_persisted_pairing",
                )
                self.assertEqual(
                    analysis["pairing_context"]["stored_pairing"][field],
                    conflicting_value,
                )

    def test_public_analysis_excludes_helius_wallet_metrics(self):
        pair = _pair(
            "public-surface-pool",
            "TargetMint",
            "QuoteMint",
            pairCreatedAt=1_735_689_600_000,
        )
        snapshot_id, _, _ = collector.write_snapshot(
            self.connection, "TargetMint", "ignored", [pair]
        )
        analysis = load_token_analysis(
            self.connection, "TargetMint", snapshot_id=snapshot_id
        )

        self.assertEqual(analysis["snapshot"]["pair_created_at_ms"], 1_735_689_600_000)
        for field in (
            "early_buyer_top1_token_amount_share",
            "creator_in_early_buyers",
            "funding_cluster_top1_buy_token_amount_share",
            "holder_top20_share_observed",
        ):
            self.assertNotIn(field, analysis["metrics"])
        self.assertNotIn("holders", analysis["coverage"]["groups"])
        self.assertNotIn("migration", analysis["coverage"]["groups"])
        assessment = _assessment(analysis, {})
        self.assertNotIn("creator_and_bundler_evidence", assessment)


if __name__ == "__main__":
    unittest.main()
