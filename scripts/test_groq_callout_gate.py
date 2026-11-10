import json
import os
import sqlite3
import unittest
from unittest.mock import Mock, patch

from app import thesis
from app.token_analysis import load_token_analysis
from app.social_research import (
    SocialAnalysisError,
    configured_groq_api_keys,
    next_configured_groq_api_key,
)


class GroqCalloutGateTests(unittest.TestCase):
    def test_compact_thesis_contract_builds_short_social_focused_summary(self):
        response = {
            "thesis_sentences": [{
                "text": f"Evidence-supported sentence {index}.",
                "evidence_ids": ["snapshot:1"],
            } for index in range(1, 4)],
            "confidence": {
                "level": "moderate",
                "basis": "The available evidence is limited.",
            },
        }

        result = thesis._validate_token_thesis(
            response,
            {"snapshot:1": {"type": "market_snapshot"}},
        )

        self.assertEqual(
            result["core_thesis"]["text"].count("."),
            3,
        )
        self.assertNotIn("downside", result)
        self.assertEqual(result["confidence"]["level"], "medium")
        self.assertEqual(result["core_thesis"]["evidence_ids"], ["snapshot:1"])
        self.assertEqual(result["bull_case"], [])
        self.assertEqual(result["risks"], [])

    def test_compact_thesis_contract_rejects_wrong_sentence_count_or_citations(self):
        response = {
            "thesis_sentences": [],
            "confidence": {"level": "low", "basis": "Sparse evidence."},
        }
        evidence = {"snapshot:1": {"type": "market_snapshot"}}

        with self.assertRaisesRegex(
            thesis.SocialAnalysisError,
            "one to three concise sentences",
        ):
            thesis._validate_token_thesis(response, evidence)

        response["thesis_sentences"].append({
            "text": "Evidence-supported sentence four.",
            "evidence_ids": ["not-provided"],
        })
        with self.assertRaisesRegex(
            thesis.SocialAnalysisError, "invalid evidence IDs"
        ):
            thesis._validate_token_thesis(response, evidence)

        response["thesis_sentences"] = [{
            "text": f"Evidence-supported sentence {index}.",
            "evidence_ids": ["snapshot:1"],
        } for index in range(1, 5)]
        with self.assertRaisesRegex(
            thesis.SocialAnalysisError, "one to three concise sentences"
        ):
            thesis._validate_token_thesis(response, evidence)

    def test_minimal_snapshot_has_required_identity_and_optional_metrics_unknown(self):
        connection = sqlite3.connect(":memory:")
        try:
            connection.execute(
                "CREATE TABLE snapshots (id INTEGER PRIMARY KEY,mint TEXT,ts TEXT,found INTEGER)"
            )
            connection.execute(
                "INSERT INTO snapshots (id,mint,ts,found) VALUES (1,?,?,1)",
                ("exact-mint", "2026-10-19T10:00:00+00:00"),
            )
            result = load_token_analysis(connection, "exact-mint", snapshot_id=1)
            self.assertEqual(result["status"], "available")
            self.assertEqual(result["snapshot"]["id"], 1)
            self.assertIsNone(result["metrics"]["market_cap_usd"])
            self.assertIsNone(result["snapshot"]["price_usd"])
        finally:
            connection.close()

    def test_missing_snapshot_is_explicit_and_does_not_fabricate_metrics(self):
        connection = sqlite3.connect(":memory:")
        try:
            connection.execute(
                "CREATE TABLE snapshots (id INTEGER PRIMARY KEY,mint TEXT,ts TEXT,found INTEGER)"
            )
            result = load_token_analysis(connection, "missing-mint", snapshot_id=99)
            self.assertEqual(result["status"], "no_found_snapshot")
            self.assertEqual(result["metrics"], {})
        finally:
            connection.close()

    def test_callout_evidence_rebuild_requires_exact_snapshot_and_preserves_unknowns(self):
        evidence = {
            "snapshot": {
                "id": 42,
                "ts": "2026-10-19T10:00:00+00:00",
                "base_token_mint": "exact-mint",
                "market_cap_usd": 12000,
            },
            "metrics": {"market_cap_usd": 12000, "liquidity_usd": None},
            "coverage": {"groups": {"market": {"status": "partial"}}},
        }
        rebuilt = thesis._token_analysis_from_callout_evidence(
            "exact-mint", 42, evidence
        )
        self.assertEqual(rebuilt["snapshot"]["id"], 42)
        self.assertIsNone(rebuilt["metrics"]["liquidity_usd"])
        self.assertIsNone(thesis._token_analysis_from_callout_evidence(
            "other-mint", 42, evidence
        ))
        self.assertIsNone(thesis._token_analysis_from_callout_evidence(
            "exact-mint", 43, evidence
        ))

    def test_thesis_generation_uses_stored_callout_evidence_without_snapshot_row(self):
        mint = "exact-mint"
        snapshot_time = "2026-10-19T10:00:00+00:00"
        callout_evidence = {
            "snapshot": {
                "id": 42,
                "ts": snapshot_time,
                "target_token_mint": mint,
                "market_cap_usd": 12000,
                "market_source": "fixture",
                "market_source_ts": snapshot_time,
            },
            "metrics": {
                "market_cap_usd": 12000,
                "price_usd": None,
                "liquidity_usd": None,
                "volume_h24_usd": None,
            },
            "coverage": {"groups": {"market": {"status": "partial"}}},
            "security_observation": None,
            "token_profile": {},
            "pairing_context": {},
        }
        supplied = {
            "evidence": {
                "snapshot:42": {"type": "market_snapshot"},
                "snapshot:42:price_usd": {
                    "type": "token_metric",
                    "field": "price_usd",
                    "value": 0.01,
                },
                "snapshot:42:top10_holder_share_observed": {
                    "type": "token_metric",
                    "field": "top10_holder_share_observed",
                    "value": 0.5,
                },
            },
            "security_evidence": {},
            "token_profile": {"status": "unknown", "social_links": []},
            "solana_tracker": {
                "source": None,
                "fee_observation": {},
                "bundler_observation": {},
            },
            "social_momentum": {"status": "unknown"},
            "social_evidence_status": "unavailable",
            "x_social_evidence": {},
            "social_collection_coverage": [],
            "missing_metrics": {"market": ["price_usd", "liquidity_usd"]},
            "social_posts": [],
        }
        response = {
            "thesis_sentences": [{
                "text": f"Evidence-backed thesis sentence {index}.",
                "evidence_ids": ["snapshot:42"],
            } for index in range(1, 3)],
            "confidence": {"level": "low", "basis": "Sparse verified evidence."},
        }
        with (
            patch.object(thesis, "load_token_analysis", return_value={
                "status": "no_found_snapshot", "metrics": {},
            }),
            patch.object(thesis, "_solana_tracker_token_profile", return_value={}),
            patch.object(thesis, "load_token_social_analysis", return_value={
                "status": "unavailable",
            }),
            patch.object(thesis, "_token_evidence", return_value=supplied),
            patch.object(thesis, "_fit_groq_request", side_effect=lambda _s, r, _m, **_k: (r, {})),
            patch.object(thesis, "_get_groq_client", return_value=object()),
            patch.object(thesis, "_request_groq_json", return_value=response) as request,
        ):
            result = thesis.generate_token_thesis(
                object(), mint, snapshot_id=42,
                callout_evidence=callout_evidence,
                groq_api_key="fixture-key",
            )

        self.assertEqual(result["status"], "generated")
        sent_evidence = request.call_args.args[3]["evidence"]
        self.assertEqual(
            request.call_args.kwargs["max_tokens"],
            thesis.THESIS_MAX_OUTPUT_TOKENS,
        )
        available_evidence = sent_evidence["available_evidence"]
        self.assertNotIn("downside", sent_evidence["requested_output_schema"])
        self.assertNotIn("downside", result["analysis"])
        self.assertNotIn("snapshot:42:price_usd", available_evidence)
        self.assertNotIn(
            "snapshot:42:top10_holder_share_observed",
            available_evidence,
        )

    def test_token_evidence_excludes_nested_security_diagnostics(self):
        analysis = {
            "mint": "exact-test-mint",
            "as_of": "2026-10-14T12:00:00+00:00",
            "snapshot": {"id": 42},
            "metrics": {},
            "coverage": {"groups": {}},
            "security_observation": {
                "observed_at": "2026-10-14T12:00:00+00:00",
                "http_status": 200,
                "report_parse_status": "valid",
                "report_semantic_status": "valid",
                "report_freshness_status": "fresh",
                "score": 42,
                "rugged": False,
                "authority_evidence": {
                    "extensions": [{"raw_value_base64": "x" * 250_000}]
                },
                "score_evidence": {"fields": {"score": {"state": "value"}}},
            },
        }

        supplied = thesis._token_evidence(analysis, {})
        compact_security = json.dumps(
            supplied["security_evidence"], separators=(",", ":")
        )

        self.assertLess(len(compact_security), 2000)
        self.assertNotIn("authority_evidence", compact_security)
        self.assertEqual(
            supplied["security_evidence"]["score"]["value"], 42
        )
        self.assertEqual(
            supplied["security_evidence"]["rugged"]["value"], False
        )

    def test_configured_keys_rotate_persistently_without_storing_values(self):
        with patch.dict(
            os.environ,
            {
                "GROQ_API_KEY": "first-test-key",
                "GROQ_API_KEY_2": "second-test-key",
                "GROQ_API_KEY_3": "third-test-key",
                "GROQ_API_KEY_4": "fourth-test-key",
                "GROQ_API_KEY_5": "fifth-test-key",
                "GROQ_API_KEY_6": "sixth-test-key",
                "GROQ_API_KEY_7": "seventh-test-key",
                "GROQ_API_KEY_8": "eighth-test-key",
            },
            clear=True,
        ):
            self.assertEqual(
                configured_groq_api_keys(),
                (
                    "first-test-key",
                    "second-test-key",
                    "third-test-key",
                    "fourth-test-key",
                    "fifth-test-key",
                    "sixth-test-key",
                    "seventh-test-key",
                    "eighth-test-key",
                ),
            )
            connection = sqlite3.connect(":memory:")
            connection.execute(
                """CREATE TABLE groq_key_rotation_state (
                    purpose TEXT PRIMARY KEY,
                    next_key_index INTEGER NOT NULL,
                    updated_at TEXT NOT NULL
                )"""
            )
            connection.execute(
                """CREATE TABLE groq_key_health (
                    key_id TEXT PRIMARY KEY,cooldown_until TEXT,
                    failure_count INTEGER DEFAULT 0,last_status INTEGER,
                    last_error_type TEXT,updated_at TEXT NOT NULL
                )"""
            )
            connection.execute(
                """CREATE TABLE groq_key_quota_state (
                    key_id TEXT PRIMARY KEY,cooldown_until TEXT,
                    remaining_tokens INTEGER,remaining_requests INTEGER,
                    token_reset_seconds REAL,request_reset_seconds REAL,
                    last_status INTEGER,last_error_type TEXT,updated_at TEXT NOT NULL
                )"""
            )
            connection.execute(
                """CREATE TABLE groq_shared_quota_state (
                    quota_scope TEXT PRIMARY KEY,cooldown_until TEXT,
                    remaining_tokens INTEGER,remaining_requests INTEGER,
                    token_reset_seconds REAL,request_reset_seconds REAL,
                    updated_at TEXT NOT NULL
                )"""
            )
            try:
                selected = [
                    next_configured_groq_api_key(connection, "pre_callout_gate")
                    for _ in range(9)
                ]
                self.assertEqual(
                    selected,
                    [
                        "first-test-key",
                        "second-test-key",
                        "third-test-key",
                        "fourth-test-key",
                        "fifth-test-key",
                        "sixth-test-key",
                        "seventh-test-key",
                        "eighth-test-key",
                        "first-test-key",
                    ],
                )
                persisted = connection.execute(
                    "SELECT purpose,next_key_index,updated_at "
                    "FROM groq_key_rotation_state"
                ).fetchone()
                self.assertEqual(persisted[0:2], ("configured_api_key_pool", 1))
                self.assertNotIn("test-key", repr(persisted))
            finally:
                connection.close()

    def test_assessment_sends_snapshot_evidence_once_and_validates_citations(self):
        mint = "exact-test-mint"
        token_analysis = {
            "status": "available",
            "mint": mint,
            "as_of": "2026-10-14T12:00:00+00:00",
            "snapshot": {
                "id": 42,
                "base_token_mint": mint,
                "metadata_matches_mint": True,
                "token_name": "Example",
                "token_symbol": "EX",
                "chain_id": "solana",
                "pair_address": "exact-pair",
                "market_source": "dexscreener",
                "market_source_ts": "2026-10-14T12:00:00+00:00",
                "market_data_status": "partial",
            },
            "metrics": {"price_usd": 0.01},
            "coverage": {
                "groups": {"market": {"status": "partial"}},
                "market": {"status": "partial"},
                "security_observation_status": "not_observed",
            },
            "security_observation": None,
        }
        evidence = {
            "snapshot:42": {
                "type": "market_snapshot",
                "observed_at": token_analysis["as_of"],
                "source": "dexscreener",
            },
            "snapshot:42:price_usd": {
                "type": "token_metric",
                "group": "market",
                "field": "price_usd",
                "value": 0.01,
                "observed_at": token_analysis["as_of"],
            },
            "token-profile:exact-test-mint:2026-01-01T12:00:00+00:00:social-link-0": {
                "type": "token_profile_social_link",
                "source": "solana_tracker_token_info",
                "platform": "x",
                "url": "https://x.com/example",
                "observed_at": token_analysis["as_of"],
                "freshness": "fresh",
            },
            "exact-post-1": {"type": "social_post"},
        }
        supplied = {
            "metric_groups": {
                "market": {
                    "price_change_m5_pct": {
                        "value": -3.5,
                        "evidence_id": "snapshot:42:price_change_m5_pct",
                    },
                    "price_change_h1_pct": {
                        "value": -18.0,
                        "evidence_id": "snapshot:42:price_change_h1_pct",
                    },
                    "volume_m5_usd": {
                        "value": 50000,
                        "evidence_id": "snapshot:42:volume_m5_usd",
                    },
                    "volume_h1_usd": {
                        "value": 180000,
                        "evidence_id": "snapshot:42:volume_h1_usd",
                    },
                },
                "momentum": {
                    "price_return_h1_pct": {
                        "value": -17.0,
                        "evidence_id": "snapshot:42:price_return_h1_pct",
                    },
                    "price_return_h6_pct": {
                        "value": -32.0,
                        "evidence_id": "snapshot:42:price_return_h6_pct",
                    },
                    "volume_acceleration_m5_vs_h1": {
                        "value": 2.0,
                        "evidence_id": "snapshot:42:volume_acceleration_m5_vs_h1",
                    },
                },
            },
            "evidence": evidence,
            "security_evidence": {},
            "token_profile": {
                "status": "available",
                "source": "solana_tracker_token_info",
                "observed_at": token_analysis["as_of"],
                "freshness": "fresh",
                "fields": {},
                "social_links": [{
                    "platform": "x",
                    "url": "https://x.com/example",
                    "evidence_id": (
                        "token-profile:exact-test-mint:"
                        "2026-01-01T12:00:00+00:00:social-link-0"
                    ),
                }],
            },
            "solana_tracker": {
                "source": "solana_tracker_token_info",
                "fee_observation": {"status": "not_observed"},
                "bundler_observation": {"status": "unavailable"},
            },
            "social_posts": [{
                "evidence_id": "exact-post-1",
                "post_id": "exact-post-1",
                "text": "Exact-mint post evidence.",
                "published_at": token_analysis["as_of"],
            }],
            "social_momentum": {
                "status": "observed",
                "trend": "inconclusive",
            },
            "social_evidence_status": "collected_posts_available_for_relevance_review",
            "social_collection_coverage": [{"status": "complete"}],
            "missing_metrics": {"market": ["volume_h24_usd"]},
        }
        client = object()
        response = {
            "decision": "approve",
            "reason": "Current evidence supports a monitored callout.",
            "evidence_ids": ["exact-post-1"],
            "risks": [{
                "text": "Some market metrics are unavailable.",
                "evidence_ids": ["snapshot:42"],
            }],
        }
        with (
            patch.object(
                thesis, "load_token_analysis", return_value=token_analysis
            ),
            patch.object(
                thesis, "load_token_social_analysis", return_value={}
            ),
            patch.object(thesis, "_token_evidence", return_value=supplied),
            patch(
                "app.thesis.configured_groq_models",
                return_value=("fast-gate-model", "thesis-model"),
            ),
            patch(
                "app.thesis._request_groq_json", return_value=response
            ) as request,
        ):
            result = thesis.assess_callout_with_groq(
                object(),
                mint,
                snapshot_id=42,
                groq_api_key="never-log-this",
                groq_client=client,
            )

        self.assertEqual(result["decision"]["decision"], "approve")
        self.assertEqual(result["snapshot_id"], 42)
        request.assert_called_once()
        self.assertEqual(request.call_args.args[0], client)
        self.assertEqual(request.call_args.args[1], "fast-gate-model")
        self.assertEqual(request.call_args.kwargs["max_attempts"], 1)
        evidence_payload = request.call_args.args[3]["evidence"]
        self.assertNotIn("snapshot:42:price_usd", evidence_payload["available_evidence"])
        self.assertIn("exact-post-1", evidence_payload["available_evidence"])
        self.assertEqual(
            evidence_payload["social_posts"][0]["text"],
            "Exact-mint post evidence.",
        )
        self.assertIn(
            "token-profile:exact-test-mint:2026-01-01T12:00:00+00:00:social-link-0",
            evidence_payload["available_evidence"],
        )

    def test_assessment_rejects_unknown_evidence_citations(self):
        mint = "exact-test-mint"
        token_analysis = {
            "status": "available",
            "mint": mint,
            "as_of": "2026-10-14T12:00:00+00:00",
            "snapshot": {
                "id": 42,
                "base_token_mint": mint,
                "metadata_matches_mint": True,
            },
            "coverage": {"groups": {}, "market": {}},
            "security_observation": None,
        }
        supplied = {
            "evidence": {"snapshot:42": {"type": "market_snapshot"}},
            "security_evidence": {},
            "token_profile": {
                "status": "unavailable",
                "source": "solana_tracker_token_info",
                "observed_at": None,
                "freshness": "unknown",
                "fields": {},
                "social_links": [],
            },
            "solana_tracker": {
                "source": "solana_tracker_token_info",
                "fee_observation": {"status": "not_observed"},
                "bundler_observation": {"status": "unavailable"},
            },
            "social_posts": [],
            "social_momentum": {"status": "unknown"},
            "social_evidence_status": "unavailable",
            "social_collection_coverage": [],
            "missing_metrics": {},
        }
        with (
            patch.object(
                thesis, "load_token_analysis", return_value=token_analysis
            ),
            patch.object(
                thesis, "load_token_social_analysis", return_value={}
            ),
            patch.object(thesis, "_token_evidence", return_value=supplied),
            patch(
                "app.thesis.configured_groq_models",
                return_value=("fast-gate-model", "thesis-model"),
            ),
            patch(
                "app.thesis._request_groq_json",
                return_value={
                    "decision": "approve",
                    "reason": "Unsupported citation.",
                    "evidence_ids": ["not-provided"],
                    "risks": [],
                },
            ),
        ):
            with self.assertRaisesRegex(
                SocialAnalysisError, "invalid evidence IDs"
            ):
                thesis.assess_callout_with_groq(
                    object(),
                    mint,
                    snapshot_id=42,
                    groq_api_key="test-key",
                    groq_client=Mock(),
                )


if __name__ == "__main__":
    unittest.main()
