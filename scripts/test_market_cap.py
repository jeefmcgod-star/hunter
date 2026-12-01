import math
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from app import collector
from app.callouts import (
    _mandatory_rule_checks,
    _matches_rule,
    _read_rule,
    _rule_values,
    _snapshot_features,
)
from app.db import connect
from app.token_analysis import load_token_analysis


class MarketCapTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database_path = Path(self.temp_dir.name) / "market-cap-test.db"
        initialized = connect(self.database_path)
        initialized.close()
        self.connection = sqlite3.connect(self.database_path)
        self.connection.row_factory = collector.sqlite3.Row

    def tearDown(self):
        self.connection.close()
        self.temp_dir.cleanup()

    @staticmethod
    def _pair(market_cap=15000, fdv=80000):
        return {
            "chainId": "solana",
            "baseToken": {"address": "placeholder-mint"},
            "quoteToken": {"address": "quote-mint"},
            "dexId": "test",
            "pairAddress": "pair-1",
            "priceUsd": 0.5,
            "marketCap": market_cap,
            "fdv": fdv,
            "liquidity": {"usd": 12000},
            "volume": {"h24": 3000},
            "txns": {},
            "info": {},
        }

    def _snapshot(self, mint, pair):
        pair["baseToken"] = {"address": mint}
        snapshot_id, _, _ = collector.write_snapshot(
            self.connection, mint, "2025-01-01T00:00:00+00:00", [pair]
        )
        return self.connection.execute(
            """SELECT market_cap_usd,mcap,fdv_usd,market_data_status,
                      liquidity_to_market_cap,volume_to_market_cap_h24
            FROM snapshots WHERE id=?""",
            (snapshot_id,),
        ).fetchone()

    def test_snapshot_persists_market_cap_and_fdv_separately_in_usd(self):
        row = self._snapshot("mint-valid", self._pair())

        self.assertEqual(row["market_cap_usd"], 15000)
        self.assertEqual(row["mcap"], 15000)
        self.assertEqual(row["fdv_usd"], 80000)
        self.assertEqual(row["market_data_status"], "complete")
        self.assertEqual(row["liquidity_to_market_cap"], 0.8)
        self.assertEqual(row["volume_to_market_cap_h24"], 0.2)

    def test_snapshot_persists_h24_transaction_sum_only_from_valid_counts(self):
        cases = (
            ({"buys": 70, "sells": 30}, 100),
            ({"buys": 0, "sells": 0}, 0),
            ({"buys": -1, "sells": 101}, None),
            ({"buys": 70}, None),
            ({"buys": "70", "sells": 30}, None),
            ({"buys": True, "sells": 99}, None),
        )
        for index, (counts, expected) in enumerate(cases):
            with self.subTest(counts=counts):
                pair = self._pair()
                pair["txns"] = {"h24": counts}
                pair["baseToken"] = {"address": f"mint-txns-{index}"}
                snapshot_id, _, _ = collector.write_snapshot(
                    self.connection,
                    f"mint-txns-{index}",
                    "2025-01-01T00:00:00+00:00",
                    [pair],
                )
                actual = self.connection.execute(
                    "SELECT txns_h24 FROM snapshots WHERE id=?",
                    (snapshot_id,),
                ).fetchone()[0]
                self.assertEqual(actual, expected)

    def test_missing_market_cap_is_not_filled_from_fdv(self):
        row = self._snapshot("mint-missing", self._pair(market_cap=None))

        self.assertIsNone(row["market_cap_usd"])
        self.assertIsNone(row["mcap"])
        self.assertEqual(row["fdv_usd"], 80000)
        self.assertEqual(row["market_data_status"], "partial")
        self.assertIsNone(row["liquidity_to_market_cap"])
        self.assertIsNone(row["volume_to_market_cap_h24"])

    def test_zero_and_negative_market_cap_are_retained_but_not_used(self):
        for index, value in enumerate((0, -1)):
            with self.subTest(market_cap=value):
                row = self._snapshot(
                    f"mint-invalid-{index}", self._pair(market_cap=value)
                )
                self.assertEqual(row["market_cap_usd"], value)
                self.assertEqual(row["mcap"], value)
                self.assertEqual(row["fdv_usd"], 80000)
                self.assertEqual(row["market_data_status"], "partial")
                self.assertIsNone(row["liquidity_to_market_cap"])
                self.assertIsNone(row["volume_to_market_cap_h24"])

    def test_malformed_boolean_and_non_finite_values_are_missing(self):
        for index, value in enumerate(("15000", True, math.inf, math.nan)):
            with self.subTest(market_cap=value):
                row = self._snapshot(
                    f"mint-malformed-{index}", self._pair(market_cap=value)
                )
                self.assertIsNone(row["market_cap_usd"])
                self.assertIsNone(row["mcap"])
                self.assertEqual(row["fdv_usd"], 80000)
                self.assertEqual(row["market_data_status"], "partial")

    def test_legacy_parser_reads_market_cap_only_and_preserves_zero(self):
        self.assertEqual(
            collector.parse_mcap({"marketCap": 7, "fdv": 99}), 7
        )
        self.assertEqual(
            collector.parse_mcap({"marketCap": 0, "fdv": 99}), 0
        )
        self.assertIsNone(collector.parse_mcap({"marketCap": None, "fdv": 99}))

    def test_callout_ratio_requires_positive_market_cap(self):
        base = {
            "buys_h24": 1,
            "sells_h24": 1,
            "pair_created_at_ms": None,
            "ts": "2025-01-01T00:00:00+00:00",
            "market_source_ts": "2025-01-01T00:00:00+00:00",
            "liquidity_usd": 10,
            "fdv_usd": 1000,
            "mcap": 900,
        }
        for value in (None, 0, -1):
            with self.subTest(market_cap=value):
                snapshot = {**base, "market_cap_usd": value}
                self.assertIsNone(_rule_values(snapshot)["liquidity_to_mcap"])
        snapshot = {**base, "market_cap_usd": 100}
        self.assertEqual(_rule_values(snapshot)["liquidity_to_mcap"], 0.1)

    def test_h24_volume_ratio_requires_at_least_0_04x_market_cap(self):
        snapshot = {
            "buys_h24": 55,
            "sells_h24": 45,
            "pair_created_at_ms": None,
            "ts": "2025-01-01T00:00:00+00:00",
            "market_source_ts": "2025-01-01T00:00:00+00:00",
            "liquidity_usd": 12_000,
            "market_cap_usd": 20_000,
            "volume_h24_usd": 800,
            "price_change_m5_pct": 45,
            "price_change_h1_pct": 100,
        }
        rule = _read_rule()
        fields = {condition["field"] for condition in rule["conditions"]}
        self.assertIn("volume_to_market_cap_h24", fields)
        self.assertEqual(_rule_values(snapshot)["volume_to_market_cap_h24"], 0.04)
        volume_condition = next(
            condition for condition in rule["conditions"]
            if condition["field"] == "volume_to_market_cap_h24"
        )
        self.assertEqual(volume_condition["op"], ">=")
        self.assertEqual(volume_condition["value"], 0.04)
        buy_ratio_condition = next(
            condition for condition in rule["conditions"]
            if condition["field"] == "buy_ratio_h24"
        )
        self.assertEqual(buy_ratio_condition["op"], ">=")
        self.assertEqual(buy_ratio_condition["value"], 0.55)
        self.assertEqual(_rule_values(snapshot)["buy_ratio_h24"], 0.55)
        checks = _mandatory_rule_checks(rule, _rule_values(snapshot))
        self.assertEqual(checks["buy_ratio_h24"]["status"], "PASS")
        self.assertEqual(checks["volume_to_market_cap_h24"]["status"], "PASS")
        self.assertTrue(_matches_rule(rule, _rule_values(snapshot)))
        below_buy_threshold = _mandatory_rule_checks(
            rule,
            _rule_values({**snapshot, "buys_h24": 54, "sells_h24": 46}),
        )
        self.assertEqual(
            below_buy_threshold["buy_ratio_h24"]["status"], "FAIL"
        )
        below_threshold = _mandatory_rule_checks(
            rule, _rule_values({**snapshot, "volume_h24_usd": 799})
        )
        self.assertEqual(
            below_threshold["volume_to_market_cap_h24"]["status"], "FAIL"
        )
        missing_volume = _mandatory_rule_checks(
            rule, _rule_values({**snapshot, "volume_h24_usd": None})
        )
        self.assertEqual(
            missing_volume["volume_to_market_cap_h24"]["status"], "UNSUPPORTED"
        )
        self.assertFalse(
            _matches_rule(rule, _rule_values({**snapshot, "volume_h24_usd": None}))
        )

    def test_test_only_rule_uses_38_percent_buy_ratio_and_4_percent_volume(self):
        test_rule = _read_rule("test_only")
        thresholds = {
            condition["field"]: condition["value"]
            for condition in test_rule["conditions"]
        }

        self.assertEqual(test_rule["metric_set_label"], "TEST ONLY")
        self.assertEqual(thresholds["buy_ratio_h24"], 0.38)
        self.assertEqual(thresholds["volume_to_market_cap_h24"], 0.04)
        snapshot = {
            "buys_h24": 38,
            "sells_h24": 62,
            "pair_created_at_ms": None,
            "ts": "2025-01-01T00:00:00+00:00",
            "market_source_ts": "2025-01-01T00:00:00+00:00",
            "liquidity_usd": 12_000,
            "market_cap_usd": 20_000,
            "volume_h24_usd": 800,
        }
        checks = _mandatory_rule_checks(test_rule, _rule_values(snapshot))
        self.assertEqual(checks["buy_ratio_h24"]["status"], "PASS")
        below_threshold = _mandatory_rule_checks(
            test_rule,
            _rule_values({**snapshot, "buys_h24": 37, "sells_h24": 63}),
        )
        self.assertEqual(
            below_threshold["buy_ratio_h24"]["status"], "FAIL"
        )

    def test_h1_price_change_is_not_a_hard_callout_eligibility_filter(self):
        snapshot = {
            "buys_h24": 55,
            "sells_h24": 45,
            "pair_created_at_ms": None,
            "ts": "2025-01-01T00:00:00+00:00",
            "market_source_ts": "2025-01-01T00:00:00+00:00",
            "liquidity_usd": 12_000,
            "market_cap_usd": 20_000,
            "volume_h24_usd": 2_000,
            "price_change_m5_pct": 45,
            "price_change_h1_pct": 75,
        }
        rule = _read_rule()
        self.assertNotIn(
            "price_change_h1_pct",
            {condition["field"] for condition in rule["conditions"]},
        )
        values = _rule_values(snapshot)
        self.assertTrue(_matches_rule(rule, values))

        below_threshold = _rule_values({
            **snapshot,
            "price_change_h1_pct": -500,
        })
        self.assertTrue(_matches_rule(rule, below_threshold))

        missing_value = _rule_values({
            **snapshot,
            "price_change_h1_pct": None,
        })
        self.assertTrue(_matches_rule(rule, missing_value))

    def test_callout_rule_rejects_boolean_counts_and_non_finite_liquidity(self):
        snapshot = {
            "buys_h24": True,
            "sells_h24": 0,
            "pair_created_at_ms": None,
            "ts": "2025-01-01T00:00:00+00:00",
            "liquidity_usd": math.inf,
            "market_cap_usd": 20000,
        }
        values = _rule_values(snapshot)
        self.assertIsNone(values["buys_h24"])
        self.assertIsNone(values["txns_h24"])
        self.assertIsNone(values["buy_ratio_h24"])
        self.assertIsNone(values["liquidity_usd"])
        self.assertIsNone(values["liquidity_to_mcap"])
        self.assertFalse(
            _matches_rule(
                {
                    "conditions": [
                        {
                            "field": "liquidity_usd",
                            "op": ">=",
                            "value": 10000,
                        },
                        {
                            "field": "buy_ratio_h24",
                            "op": ">=",
                            "value": 0.6,
                        },
                    ]
                },
                values,
            )
        )
        for invalid_actual in (True, math.nan, math.inf):
            self.assertFalse(
                _matches_rule(
                    {
                        "conditions": [{
                            "field": "liquidity_usd",
                            "op": ">=",
                            "value": 1,
                        }]
                    },
                    {"liquidity_usd": invalid_actual},
                )
            )
        for invalid_threshold in (True, math.nan, math.inf):
            self.assertFalse(
                _matches_rule(
                    {
                        "conditions": [{
                            "field": "liquidity_usd",
                            "op": ">=",
                            "value": invalid_threshold,
                        }]
                    },
                    {"liquidity_usd": 10},
                )
            )

    def test_callout_filter_values_require_market_evidence_at_snapshot_cutoff(self):
        base = {
            "buys_h24": 10,
            "sells_h24": 2,
            "pair_created_at_ms": 1_735_689_600_000,
            "ts": "2025-01-01T00:00:00+00:00",
            "market_source_ts": "2025-01-01T00:00:00+00:00",
            "liquidity_usd": 10_000,
            "market_cap_usd": 20_000,
            "volume_h24_usd": 30_000,
        }
        self.assertEqual(_rule_values(base)["liquidity_usd"], 10_000)
        for source_time in (
            None,
            "not-a-timestamp",
            "2025-01-01T00:00:01+00:00",
            "2025-01-01T00:00:00+01:00",
        ):
            with self.subTest(source_time=source_time):
                values = _rule_values({**base, "market_source_ts": source_time})
                self.assertIsNone(values["liquidity_usd"])
                self.assertIsNone(values["liquidity_to_mcap"])
                self.assertIsNone(values["volume_to_market_cap_h24"])
                self.assertIsNone(values["txns_h24"])
                self.assertIsNone(values["age_minutes"])

    def test_future_pair_creation_is_not_clamped_to_zero_age(self):
        snapshot = {
            "buys_h24": 1,
            "sells_h24": 1,
            "pair_created_at_ms": 1_735_689_660_000,
            "ts": "2025-01-01T00:00:00+00:00",
            "market_source_ts": "2025-01-01T00:00:00+00:00",
            "liquidity_usd": 10,
            "market_cap_usd": 100,
        }
        self.assertIsNone(_rule_values(snapshot)["age_minutes"])

    def test_token_analysis_replaces_ambiguous_legacy_mcap_alias(self):
        self._snapshot("mint-legacy-alias", self._pair(market_cap=15000, fdv=80000))
        snapshot_id = self.connection.execute(
            "SELECT id FROM snapshots WHERE mint='mint-legacy-alias' ORDER BY id DESC LIMIT 1"
        ).fetchone()[0]
        self.connection.execute(
            "UPDATE snapshots SET mcap=80000 WHERE id=?", (snapshot_id,)
        )
        analysis = load_token_analysis(
            self.connection, "mint-legacy-alias", snapshot_id=snapshot_id
        )
        self.assertEqual(analysis["metrics"]["market_cap_usd"], 15000)
        self.assertEqual(analysis["metrics"]["fdv_usd"], 80000)
        self.assertEqual(analysis["metrics"]["mcap"], 15000)

    def test_token_analysis_keeps_legacy_alias_unavailable_without_market_cap(self):
        self._snapshot("mint-legacy-only", self._pair(market_cap=None, fdv=80000))
        snapshot_id = self.connection.execute(
            "SELECT id FROM snapshots WHERE mint='mint-legacy-only' ORDER BY id DESC LIMIT 1"
        ).fetchone()[0]
        self.connection.execute(
            "UPDATE snapshots SET mcap=80000 WHERE id=?", (snapshot_id,)
        )
        analysis = load_token_analysis(
            self.connection, "mint-legacy-only", snapshot_id=snapshot_id
        )
        self.assertIsNone(analysis["metrics"]["market_cap_usd"])
        self.assertEqual(analysis["metrics"]["fdv_usd"], 80000)
        self.assertIsNone(analysis["metrics"]["mcap"])

    def test_callout_assessment_legacy_alias_uses_structured_market_cap(self):
        snapshot = {
            "id": 10, "mint": "mint-callout", "ts": "2025-01-01T00:00:00+00:00",
            "dex_id": "dex", "pair_address": "pair", "mcap": 80000,
            "market_cap_usd": 15000, "fdv_usd": 80000, "price_usd": 1,
            "liquidity_usd": 9000,
        }
        thesis = {
            "token_analysis": {"metrics": {"market_cap_usd": 15000}},
            "narrative_analysis": {},
        }
        with (
            patch("app.callouts.build_candidate_thesis", return_value=thesis),
            patch("app.callouts._assessment", return_value={}),
            patch("app.callouts._read_rule", return_value={}),
            patch("app.callouts._stage", return_value="post-migration"),
            patch("app.callouts._social_links_before", return_value=[]),
        ):
            features, _ = _snapshot_features(self.connection, snapshot)
        self.assertEqual(features["snapshot"]["market_cap_usd"], 15000)
        self.assertEqual(features["snapshot"]["mcap"], 15000)
        self.assertEqual(features["snapshot"]["fdv_usd"], 80000)

    def test_fdv_or_legacy_mcap_alone_is_not_a_usable_observation(self):
        timestamp = "2025-01-01T00:00:00+00:00"
        for row in (
            {
                "found": 1,
                "market_source_ts": timestamp,
                "price_usd": 0,
                "market_cap_usd": None,
                "mcap": 100,
                "fdv_usd": 100,
            },
            {
                "found": 1,
                "market_source_ts": timestamp,
                "price_usd": 0,
                "market_cap_usd": 0,
                "mcap": 0,
                "fdv_usd": 100,
            },
        ):
            with self.subTest(row=row):
                self.assertFalse(collector._observation_is_usable(row))


if __name__ == "__main__":
    unittest.main()
