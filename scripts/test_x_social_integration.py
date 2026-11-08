import unittest
import sqlite3
from datetime import datetime, timezone
from unittest.mock import patch

from app import callouts, thesis


MINT = "exact-test-mint"
NOW = datetime.now(timezone.utc).isoformat()
PROFILE_URL = "https://x.com/example"
X_EVIDENCE = {
    "status": "available",
    "source_url": PROFILE_URL,
    "observed_at": NOW,
    "extraction_method": "x_public_html",
    "failure_reason": None,
    "elapsed_ms": 125.0,
    "tracker_profile_observed_at": NOW,
    "tracker_profile_freshness": "fresh",
    "x_profile": {
        "status": "available",
        "handle": "example",
        "description": "Building tools for creators.",
        "source_url": PROFILE_URL,
        "observed_at": NOW,
        "extraction_method": "x_public_html",
        "failure_reason": None,
    },
    "posts": [{
        "post_id": "1234567890123456789",
        "text": "A public post claims an event next week.",
        "source_url": PROFILE_URL,
        "permalink": "https://x.com/example/status/1234567890123456789",
        "published_at": NOW,
        "author": "@example",
        "extraction_method": "x_public_html",
    }],
}


def _token_analysis():
    return {
        "status": "available",
        "mint": MINT,
        "as_of": NOW,
        "snapshot": {
            "id": 42,
            "base_token_mint": MINT,
            "metadata_matches_mint": True,
            "token_name": "Example Token",
            "token_symbol": "EXT",
            "chain_id": "solana",
            "market_source": "fixture",
            "market_source_ts": NOW,
            "source_url": "https://example.test/market",
            "pair_address": "example-pair",
        },
        "metrics": {
            "price_usd": 0.01,
            "market_cap_usd": 25_000,
            "liquidity_usd": 10_000,
            "volume_h24_usd": 5_000,
        },
        "coverage": {
            "groups": {"market": {"status": "complete"}},
            "market": {"status": "complete"},
            "source_timestamps": {"market": NOW},
            "security_observation_status": "not_observed",
        },
        "security_observation": None,
    }


class XSocialIntegrationTests(unittest.TestCase):
    def test_final_social_gate_receives_profile_and_first_post_evidence(self):
        with patch.object(
            thesis, "load_token_analysis", return_value=_token_analysis()
        ), patch.object(
            thesis, "load_token_social_analysis", return_value={}
        ), patch.object(
            thesis, "_token_evidence",
            return_value={
                "evidence": {"social-post:1234567890123456789": {
                    "type": "social_post",
                }},
                "security_evidence": {},
                "token_profile": {"fields": {}, "social_links": []},
                "social_momentum": {},
                "social_posts": [{
                    "evidence_id": "social-post:1234567890123456789",
                    "text": X_EVIDENCE["posts"][0]["text"],
                }],
                "social_evidence_status": "available",
                "social_collection_coverage": [],
                "x_social_evidence": X_EVIDENCE,
            },
        ), patch.object(
            thesis, "_request_groq_json", return_value={"decision": "approve"}
        ) as request, patch.object(
            thesis, "_validate_groq_callout_assessment",
            return_value={"decision": "approve"},
        ):
            thesis.assess_callout_with_groq(
                object(),
                MINT,
                snapshot_id=42,
                groq_api_key="fixture-key",
                x_social_evidence=X_EVIDENCE,
            )

        payload = request.call_args.args[3]["evidence"]
        self.assertEqual(payload["x_social_evidence"]["x_profile"]["description"],
                         "Building tools for creators.")
        self.assertEqual(payload["social_posts"][0]["evidence_id"],
                         "social-post:1234567890123456789")

    def test_discovery_reuses_only_fresh_solana_tracker_x_link(self):
        profile = {
            "status": "available",
            "observed_at": NOW,
            "freshness": "fresh",
            "social_links": [{"platform": "x", "url": PROFILE_URL}],
        }
        with (
            patch.object(
                callouts, "_solana_tracker_token_profile", return_value=profile
            ) as tracker_profile,
            patch.object(
                callouts, "scrape_x_evidence", return_value=X_EVIDENCE
            ) as scrape,
        ):
            result = callouts._collect_callout_x_social_evidence(
                object(), MINT, NOW
            )

        tracker_profile.assert_called_once_with(unittest.mock.ANY, MINT, NOW)
        scrape.assert_called_once_with(PROFILE_URL)
        self.assertEqual(result["posts"], X_EVIDENCE["posts"])
        self.assertEqual(result["x_profile"], X_EVIDENCE["x_profile"])

        profile["freshness"] = "stale"
        with (
            patch.object(
                callouts, "_solana_tracker_token_profile", return_value=profile
            ),
            patch.object(callouts, "scrape_x_evidence") as scrape,
        ):
            stale = callouts._collect_callout_x_social_evidence(
                object(), MINT, NOW
            )
        self.assertEqual(stale["status"], "unavailable")
        self.assertEqual(
            stale["failure_reason"], "solana_tracker_profile_stale_or_unknown"
        )
        scrape.assert_not_called()

    def test_pre_callout_gate_cites_extracted_x_post(self):
        response = {
            "decision": "approve",
            "reason": "No supplied evidence establishes a material contradiction.",
            "evidence_ids": ["x-post:1234567890123456789"],
            "risks": [{
                "text": "The event is only a claim in one post.",
                "evidence_ids": ["x-post:1234567890123456789"],
            }],
        }
        with (
            patch.object(
                thesis, "load_token_analysis", return_value=_token_analysis()
            ),
            patch.object(
                thesis, "load_token_social_analysis", return_value={}
            ),
            patch(
                "app.thesis.configured_groq_models",
                return_value=("test-extraction", "test-reasoning"),
            ),
            patch(
                "app.thesis._request_groq_json", return_value=response
            ) as request,
        ):
            result = thesis.assess_callout_with_groq(
                object(),
                MINT,
                snapshot_id=42,
                groq_api_key="mock-key",
                groq_client=object(),
                x_social_evidence=X_EVIDENCE,
            )

        evidence = request.call_args.args[3]["evidence"]
        self.assertEqual(result["decision"]["decision"], "approve")
        self.assertIn(
            "x-post:1234567890123456789",
            evidence["available_evidence"],
        )
        profile_evidence_id = (
            f"x-profile-description:example:{NOW}"
        )
        self.assertEqual(
            evidence["available_evidence"][profile_evidence_id][
                "verification"
            ],
            "unverified_account_self_description",
        )
        self.assertIn("claims an event", evidence["social_posts"][0]["text"])
        self.assertEqual(
            evidence["x_social_evidence"]["x_profile"]["description"],
            "Building tools for creators.",
        )
        self.assertEqual(
            result["x_social_evidence"]["source_url"], PROFILE_URL
        )

    def test_full_thesis_consumes_x_posts_and_caps_sparse_confidence(self):
        token = _token_analysis()
        token_profile = {
            "status": "available",
            "mint": MINT,
            "source": "solana_tracker_token_info",
            "observed_at": NOW,
            "freshness": "fresh",
            "social_links": [],
        }
        analysis = {
            "core_thesis": "The supplied metrics and one post support a tentative thesis.",
            "core_thesis_evidence": {
                "text": "The supplied metrics and one post support a tentative thesis.",
                "evidence_ids": ["x-post:1234567890123456789"],
            },
            "bull_case": [],
            "bear_case": [],
            "catalysts": [],
            "risks": [],
            "invalidation_conditions": [],
            "evidence_quality": "One public post; event claim is unverified.",
            "interpretation": "The claim is not independently confirmed.",
            "confidence": {"level": "high", "basis": "Mock model output."},
        }
        with (
            patch.object(thesis, "load_token_analysis", return_value=token),
            patch.object(
                thesis, "_solana_tracker_token_profile", return_value=token_profile
            ),
            patch.object(
                thesis, "load_token_social_analysis", return_value={}
            ),
            patch(
                "app.thesis._request_groq_json", return_value={}
            ) as request,
            patch(
                "app.thesis._validate_token_thesis", return_value=analysis
            ),
            patch("app.thesis._validate_unknown_metrics_and_social"),
        ):
            result = thesis.generate_token_thesis(
                object(),
                MINT,
                snapshot_id=42,
                groq_client=object(),
                model="test-reasoning",
                external_social_evidence=X_EVIDENCE,
            )

        prompt_evidence = request.call_args.args[3]["evidence"]
        self.assertEqual(
            prompt_evidence["social_posts"][0]["evidence_id"],
            "x-post:1234567890123456789",
        )
        self.assertEqual(
            prompt_evidence["available_evidence"][
                "x-post:1234567890123456789"
            ]["permalink"],
            X_EVIDENCE["posts"][0]["permalink"],
        )
        profile_evidence_id = (
            f"x-profile-description:example:{NOW}"
        )
        self.assertEqual(
            prompt_evidence["available_evidence"][profile_evidence_id][
                "description"
            ],
            "Building tools for creators.",
        )
        self.assertNotIn(
            profile_evidence_id,
            {post["evidence_id"] for post in prompt_evidence["social_posts"]},
        )
        self.assertEqual(result["analysis"]["confidence"]["level"], "moderate")
        self.assertEqual(
            result["social_evidence"]["x_source"]["status"], "available"
        )
        self.assertIn("groq_token_thesis", result["stage_timings_ms"])

    def test_social_catalyst_must_be_unverified_and_cite_real_post(self):
        evidence = {
            "x-post:1234567890123456789": {
                "type": "social_post",
                "permalink": X_EVIDENCE["posts"][0]["permalink"],
            },
        }
        core = "A cautious thesis from one source."
        payload = {
            "core_thesis": core,
            "core_thesis_evidence": {
                "text": core,
                "evidence_ids": ["x-post:1234567890123456789"],
            },
            "bull_case": [{
                "text": "The post describes an opportunity.",
                "evidence_ids": ["x-post:1234567890123456789"],
            }],
            "bear_case": [{
                "text": "The event claim is not independently verified.",
                "evidence_ids": ["x-post:1234567890123456789"],
            }],
            "catalysts": [{
                "text": "A claimed event next week.",
                "status": "unverified",
                "evidence_ids": ["x-post:1234567890123456789"],
            }],
            "risks": [{
                "text": "One post is limited evidence.",
                "evidence_ids": ["x-post:1234567890123456789"],
            }],
            "invalidation_conditions": [{
                "text": "An official denial would invalidate the event claim.",
                "evidence_ids": ["x-post:1234567890123456789"],
            }],
            "evidence_quality": "One public post, with no independent confirmation.",
            "interpretation": "The event is a claim, not a verified catalyst.",
            "confidence": {"level": "low", "basis": "Single-source evidence."},
        }

        validated = thesis._validate_token_thesis(payload, evidence)

        self.assertEqual(validated["catalysts"][0]["status"], "unverified")
        self.assertEqual(
            validated["catalysts"][0]["evidence_ids"],
            ["x-post:1234567890123456789"],
        )
        payload["catalysts"][0]["status"] = "confirmed"
        with self.assertRaisesRegex(
            thesis.SocialAnalysisError, "cannot confirm a catalyst"
        ):
            thesis._validate_token_thesis(payload, evidence)


if __name__ == "__main__":
    unittest.main()
