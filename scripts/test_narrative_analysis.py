import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from app.narrative_analysis import analyze_narrative
from app.callouts import _assessment, _directional_assessment, _snapshot_features
from app.social_research import SocialAnalysisError
from app.social_research import _request_groq_json
from app.thesis import (
    _estimate_groq_request_tokens,
    _token_evidence,
    _validate_token_thesis,
    _validate_unknown_metrics_and_social,
    _confidence_cap,
    build_candidate_thesis,
    _validate_narrative_thesis,
    _narrative_evidence,
    generate_token_thesis,
    NARRATIVE_PROMPT_VERSION,
    NARRATIVE_SYSTEM_PROMPT,
    NARRATIVE_MAX_OUTPUT_TOKENS,
    THESIS_MAX_OUTPUT_TOKENS,
    MAX_THESIS_REQUEST_TOKENS,
    TOKEN_THESIS_TIMEOUT_SECONDS,
    generate_narrative_thesis,
)
from app.social_evidence import initialize_social_store
from app.token_analysis import (
    METRIC_GROUPS,
    _solana_tracker_fee_observation,
    kol_wallet_confidence_band,
    load_token_analysis,
)
from scripts.run_discord_bot import _callout_embed


class NarrativeAnalysisTests(unittest.TestCase):
    AS_OF = "2026-01-01T12:00:00+00:00"
    THESIS_MINT = "verified-token-mint"

    def test_confidence_cap_uses_social_evidence_not_market_statistics(self):
        source_time = datetime.now(timezone.utc).isoformat()
        token_analysis = {
            "coverage": {"groups": {"market": {"status": "complete"}}},
            "metrics": {
                "price_usd": 1,
                "market_cap_usd": 1,
                "liquidity_usd": 1,
                "volume_h24_usd": 1,
            },
            "snapshot": {"market_source_ts": source_time},
        }
        posts = [
            {
                "provider": "x_public_html",
                "freshness": "fresh",
                "username": "@one",
            },
            {
                "provider": "x_public_html",
                "freshness": "fresh",
                "username": "@one",
            },
            {
                "provider": "x_public_html",
                "freshness": "fresh",
                "username": "@two",
            },
        ]

        self.assertEqual(
            _confidence_cap(token_analysis, "high", posts), "medium"
        )
        self.assertEqual(
            _confidence_cap(
                token_analysis, "high", posts, eligibility_passed=True
            ),
            "high",
        )
        self.assertEqual(
            _confidence_cap(
                token_analysis, "medium", posts, eligibility_passed=True
            ),
            "high",
        )
        self.assertEqual(
            _confidence_cap(
                token_analysis, "high", posts[:2], eligibility_passed=True
            ),
            "medium",
        )
        token_analysis["snapshot"]["market_source_ts"] = (
            datetime.now(timezone.utc) + timedelta(minutes=1)
        ).isoformat()
        self.assertEqual(
            _confidence_cap(
                token_analysis, "high", posts, eligibility_passed=True
            ),
            "high",
        )

    def test_confidence_is_low_when_social_evidence_is_unavailable(self):
        self.assertEqual(
            _confidence_cap(
                {"security_observation": {"danger_risk_count": 0}},
                "high",
                [{"provider": "x_public_html", "freshness": "stale"}],
                eligibility_passed=True,
            ),
            "low",
        )

    def setUp(self):
        self.connection = sqlite3.connect(":memory:")
        self.connection.execute(
            """CREATE TABLE social_observations (
                id INTEGER PRIMARY KEY,
                provider TEXT NOT NULL,
                mint TEXT NOT NULL,
                observed_at TEXT NOT NULL,
                source_timestamp TEXT,
                mention_count INTEGER,
                unique_authors INTEGER,
                engagement_count INTEGER,
                promotion_activity INTEGER,
                narrative_tags_json TEXT,
                source_links_json TEXT
            )"""
        )

    def tearDown(self):
        self.connection.close()

    def _insert(
        self,
        provider,
        observed_at,
        *,
        mint="test-mint",
        source_timestamp=None,
        mentions=None,
        authors=None,
        engagement=None,
        promotion=None,
        tags=(),
        links=(),
    ):
        self.connection.execute(
            """INSERT INTO social_observations
            (provider,mint,observed_at,source_timestamp,mention_count,
             unique_authors,engagement_count,promotion_activity,
             narrative_tags_json,source_links_json)
            VALUES (?,?,?,?,?,?,?,?,?,?)""",
            (
                provider,
                mint,
                observed_at,
                source_timestamp or observed_at,
                mentions,
                authors,
                engagement,
                promotion,
                json.dumps(tags),
                json.dumps(links),
            ),
        )

    def _create_token_snapshot(self, mint=None):
        mint = mint or self.THESIS_MINT
        self.connection.execute(
            """CREATE TABLE snapshots (
                id INTEGER PRIMARY KEY,
                mint TEXT NOT NULL,
                ts TEXT NOT NULL,
                found INTEGER NOT NULL,
                dex_id TEXT,
                pair_address TEXT,
                price_usd REAL,
                market_cap_usd REAL,
                fdv_usd REAL,
                liquidity_usd REAL,
                volume_h24_usd REAL,
                market_source TEXT,
                market_source_ts TEXT,
                market_data_status TEXT,
                market_coverage_json TEXT,
                raw_json TEXT
            )"""
        )
        raw = {
            "chainId": "solana",
            "url": "https://dexscreener.com/solana/verified-pair",
            "baseToken": {
                "address": mint,
                "name": "Verified Test Token",
                "symbol": "VTT",
            },
        }
        self.connection.execute(
            """INSERT INTO snapshots
            (id,mint,ts,found,dex_id,pair_address,price_usd,market_cap_usd,
             fdv_usd,liquidity_usd,volume_h24_usd,market_source,
             market_source_ts,market_data_status,market_coverage_json,raw_json)
            VALUES (17,?,?,1,'pumpfun','verified-pair',0.00001,12500,15000,
                    2400,5300,'dexscreener',?,'partial','{}',?)""",
            (mint, self.AS_OF, self.AS_OF, json.dumps(raw)),
        )
        self.connection.execute(
            """CREATE TABLE migration_observations (
                snapshot_id INTEGER PRIMARY KEY,
                mint TEXT,
                observed_at TEXT,
                from_dex_id TEXT,
                to_dex_id TEXT,
                from_pair_address TEXT,
                to_pair_address TEXT,
                evidence_json TEXT
            )"""
        )
        self.connection.execute(
            """INSERT INTO migration_observations
            VALUES (17,?,'2026-01-01T10:00:00+00:00','old-source',
                    'old-destination','old-pair','old-pair-2','{}')""",
            (mint,),
        )
        self.connection.execute(
            """CREATE TABLE token_lifecycle_observations (
                snapshot_id INTEGER PRIMARY KEY,
                mint TEXT,
                launchpad TEXT,
                status TEXT,
                observed_at TEXT,
                source TEXT,
                migration_signature TEXT,
                destination_pool TEXT,
                evidence_json TEXT
            )"""
        )
        self.connection.execute(
            """INSERT INTO token_lifecycle_observations
            VALUES (17,?,'pump.fun','MIGRATED_CONFIRMED',
                    '2026-01-01T11:00:00+00:00','pumpportal',
                    'verified-signature','verified-pool',?)""",
            (
                mint,
                json.dumps({
                    "pumpportal_migration_event": True,
                    "received_at": "2026-01-01T11:00:00+00:00",
                    "event": {
                        "txType": "migrate",
                        "mint": mint,
                        "signature": "verified-signature",
                        "pool": "verified-pool",
                    },
                }),
            ),
        )

    def _token_thesis_response(self, evidence_id):
        core = "The recorded snapshot shows a low-cap token with limited evidence."
        return {
            "core_thesis": core,
            "core_thesis_evidence": {
                "text": core,
                "evidence_ids": [evidence_id],
            },
            "bull_case": [{
                "text": "Recorded liquidity and trading volume provide observable activity.",
                "evidence_ids": ["snapshot:17:liquidity_usd"],
            }],
            "bear_case": [{
                "text": "A single partial snapshot cannot establish sustained demand.",
                "evidence_ids": ["snapshot:17:market_cap_usd"],
            }],
            "catalysts": [],
            "risks": [{
                "text": "Market coverage is partial and wallet distribution is unavailable.",
                "evidence_ids": ["snapshot:17"],
            }],
            "invalidation_conditions": [{
                "text": "A later verified snapshot showing materially lower liquidity would weaken the current activity case.",
                "evidence_ids": ["snapshot:17:liquidity_usd"],
            }],
            "evidence_quality": "Facts are limited to the timestamped partial market snapshot.",
            "interpretation": "A single snapshot cannot establish sustained token-specific demand.",
            "confidence": {
                "level": "high",
                "basis": "Fixture response; expected to be capped by incomplete coverage.",
            },
        }

    def _narrative_response(self, citation="post-1"):
        return {
            "website_status": "present",
            "themes": [{"text": "AI tools", "evidence_ids": [citation]}],
            "attention": "One current post is observed; trend is uncertain.",
            "catalysts": [],
            "risks": [{"text": "A single post may be promotional.", "evidence_ids": [citation]}],
            "counterarguments": [{"text": "No independent confirmation is stored.", "evidence_ids": [citation]}],
            "thesis": "The evidence supports only a tentative AI theme.",
            "evidence_ids": [citation, "website:0"],
            "missing_information": ["No verified catalyst source."],
            "confidence": {"level": "low", "basis": "Sparse social evidence."},
        }

    def test_groq_narrative_rejects_invalid_citations_and_website_claim(self):
        evidence = {"post-1": {"type": "social_post"}, "website:0": {"type": "website_link", "url": "https://example.com"}, "__website_status": {"type": "website_status", "value": "present"}}
        with self.assertRaisesRegex(SocialAnalysisError, "invalid evidence IDs"):
            _validate_narrative_thesis(self._narrative_response("invented"), evidence)
        response = self._narrative_response()
        response["evidence_ids"] = ["post-1"]
        with self.assertRaisesRegex(SocialAnalysisError, "website claim lacks"):
            _validate_narrative_thesis(response, evidence)

    def test_token_evidence_accepts_social_posts_without_timestamps(self):
        supplied = _token_evidence(
            {
                "mint": self.THESIS_MINT,
                "as_of": self.AS_OF,
                "snapshot": {"id": 17},
                "metrics": {},
                "coverage": {},
            },
            {},
            external_social_evidence={
                "posts": [{
                    "post_id": "1234567890123456789",
                    "text": "A post with no timestamp.",
                }],
            },
        )
        self.assertEqual(
            supplied["social_posts"][0]["post_id"],
            "x-post:1234567890123456789",
        )

    def test_profile_description_is_social_evidence_without_posts(self):
        description = "A browser MMO. $VOXMON EnLwWRDPDY5SYdsCuea9T7PhhZCD2kTEW1pDdfgPpump"
        supplied = _token_evidence(
            {
                "mint": self.THESIS_MINT,
                "as_of": self.AS_OF,
                "snapshot": {"id": 17},
                "metrics": {},
                "coverage": {},
            },
            {},
            external_social_evidence={
                "posts": [],
                "x_profile": {
                    "status": "available",
                    "handle": "VoxmonOnline",
                    "description": description,
                    "source_url": "https://x.com/VoxmonOnline",
                    "observed_at": self.AS_OF,
                    "extraction_method": "x_public_html",
                },
            },
        )
        self.assertEqual(supplied["social_posts"], [])
        self.assertEqual(
            supplied["social_evidence_status"],
            "x_profile_description_available_posts_unavailable",
        )
        profile_evidence = next(
            item for item in supplied["evidence"].values()
            if item["type"] == "social_profile_description"
        )
        self.assertEqual(profile_evidence["description"], description)
        self.assertEqual(
            profile_evidence["verification"],
            "unverified_account_self_description",
        )

    def test_groq_narrative_handles_missing_stale_failure_and_cache(self):
        token = {"as_of": self.AS_OF, "snapshot": {"website": "https://example.com"}, "metrics": {"market_cap_usd": 25000}, "coverage": {}, "security_observation": None}
        with tempfile.TemporaryDirectory() as directory:
            store = Path(directory) / "social.db"
            social_connection = sqlite3.connect(store)
            initialize_social_store(social_connection)
            social_connection.close()
            unavailable = generate_narrative_thesis("mint-1", token, {"status": "unavailable"}, social_store_path=store)
            self.assertEqual(unavailable["status"], "insufficient_evidence")
            stale = generate_narrative_thesis("mint-1", token, {"status": "stale", "historical_context": [{"post_id": "old"}]}, social_store_path=store)
            self.assertEqual(stale["status"], "insufficient_evidence")
            social = {
                "status": "observed",
                "current_posts": [{
                    "post_id": "post-1",
                    "text": "AI assistants",
                    "published_at": self.AS_OF,
                    "permalink": "https://x.com/user/status/1",
                }],
                "source_links": [],
                "attention": {"trend": "unknown"},
            }
            context = _narrative_evidence("mint-1", token, social)
            response = self._narrative_response()
            client = Mock()
            client.chat.completions.with_raw_response = None
            client.chat.completions.create.return_value.choices = [Mock(message=Mock(content=json.dumps(response)))]
            with (
                patch("app.thesis._get_groq_client", return_value=client),
                patch("app.social_research._managed_configured_keys", return_value=()),
            ):
                generated = generate_narrative_thesis(
                    "mint-1", token, social, social_store_path=store,
                    groq_api_key="test-key",
                )
                self.assertEqual(generated["status"], "generated")
                cached = generate_narrative_thesis(
                    "mint-1", token, social, social_store_path=store,
                    groq_api_key="test-key",
                )
            self.assertEqual(cached["status"], "cached")
            self.assertEqual(client.chat.completions.create.call_count, 1)
            self.assertIn("JSON", NARRATIVE_SYSTEM_PROMPT)
            client.chat.completions.create.side_effect = RuntimeError("offline")
            other_social = {**social, "current_posts": [{**social["current_posts"][0], "post_id": "post-2"}]}
            with (
                patch("app.thesis._get_groq_client", return_value=client),
                patch("app.social_research._managed_configured_keys", return_value=()),
            ):
                with self.assertRaisesRegex(SocialAnalysisError, "Groq request failed"):
                    generate_narrative_thesis(
                        "mint-1", token, other_social, social_store_path=store,
                        groq_api_key="test-key",
                    )

    def test_missing_and_stale_evidence_are_explicit(self):
        missing = sqlite3.connect(":memory:")
        self.assertEqual(
            analyze_narrative(missing, "test-mint", self.AS_OF)["status"],
            "unavailable",
        )
        missing.close()

        self._insert(
            "provider-a",
            "2025-12-31T10:00:00+00:00",
            tags=("old-theme",),
            links=("https://example.com/old",),
        )
        result = analyze_narrative(
            self.connection, "test-mint", self.AS_OF
        )

        self.assertEqual(result["status"], "stale")
        self.assertEqual(len(result["missing_stale_contradictory_evidence"]["stale"]), 1)
        self.assertEqual(result["narrative_strength"]["level"], "weak")

    def test_repeated_linked_multi_provider_evidence_is_strong_but_bounded(self):
        self._insert(
            "provider-a",
            "2026-01-01T10:00:00+00:00",
            mentions=10,
            authors=5,
            tags=("AI",),
            links=("https://example.com/a",),
        )
        self._insert(
            "provider-a",
            "2026-01-01T11:00:00+00:00",
            mentions=18,
            authors=9,
            tags=("AI",),
            links=("https://example.com/b",),
        )
        self._insert(
            "provider-b",
            "2026-01-01T11:30:00+00:00",
            mentions=7,
            authors=4,
            tags=("AI",),
            links=("https://example.com/c",),
        )

        result = analyze_narrative(
            self.connection, "test-mint", self.AS_OF
        )

        self.assertEqual(result["narrative_strength"]["level"], "strong")
        self.assertEqual(result["narrative_category"], "AI")
        self.assertEqual(result["confidence"]["level"], "moderate")
        self.assertEqual(result["attention"]["trend"], "increased")
        self.assertEqual(
            result["attention"]["influential_accounts"]["status"],
            "unavailable",
        )
        self.assertEqual(result["catalysts"]["status"], "unavailable")
        self.assertEqual(
            result["og_derivative_assessment"]["classification"],
            "indeterminate",
        )
        self.assertIn(result["confidence"]["level"], {"low", "moderate"})

    def test_sparse_untagged_evidence_is_weak(self):
        self._insert(
            "provider-a",
            "2026-01-01T11:00:00+00:00",
            mentions=1,
        )

        result = analyze_narrative(
            self.connection, "test-mint", self.AS_OF
        )

        self.assertEqual(result["narrative_strength"]["level"], "weak")
        self.assertEqual(result["narrative_category"], "unclassified")
        self.assertEqual(result["attention"]["trend"], "unknown")
        self.assertEqual(result["positive_thesis"], [])

    def test_opposing_attention_changes_are_reported_cautiously(self):
        self._insert(
            "provider-a",
            "2026-01-01T10:00:00+00:00",
            mentions=10,
            authors=8,
            tags=("gaming",),
        )
        self._insert(
            "provider-a",
            "2026-01-01T11:00:00+00:00",
            mentions=20,
            authors=4,
            tags=("gaming",),
        )

        result = analyze_narrative(
            self.connection, "test-mint", self.AS_OF
        )

        self.assertEqual(
            result["contradictions"][0]["type"],
            "mixed_attention_signals",
        )
        self.assertIn(
            "does not establish coordinated promotion",
            result["contradictions"][0]["interpretation"],
        )

    def test_theme_overlap_does_not_claim_og_or_copycat_origin(self):
        self._insert(
            "provider-a",
            "2026-01-01T10:00:00+00:00",
            tags=("memecoin",),
            mint="candidate",
        )
        self._insert(
            "provider-b",
            "2026-01-01T10:30:00+00:00",
            tags=("memecoin",),
            mint="other-token",
        )

        result = analyze_narrative(
            self.connection, "candidate", self.AS_OF
        )

        self.assertEqual(
            result["og_derivative_assessment"]["classification"],
            "indeterminate",
        )
        self.assertIn(
            "no verified origin or copy relationship",
            result["og_derivative_assessment"]["reasoning"],
        )

    def test_candidate_thesis_includes_structured_narrative_evidence(self):
        self.connection.execute(
            "CREATE TABLE snapshots (id INTEGER PRIMARY KEY, mint TEXT, ts TEXT, found INTEGER)"
        )
        self.connection.execute(
            "INSERT INTO snapshots VALUES (1,'test-mint',?,1)",
            (self.AS_OF,),
        )
        self._insert(
            "provider-a",
            "2026-01-01T11:00:00+00:00",
            tags=("AI",),
            links=("https://example.com/evidence",),
        )

        thesis = build_candidate_thesis(self.connection, "test-mint")

        self.assertEqual(
            thesis["narrative_analysis"]["narrative_category"], "AI"
        )
        self.assertIn("### Observed facts", thesis["research_thesis"])
        self.assertIn(
            "### Evidence-based interpretation", thesis["research_thesis"]
        )
        self.assertIn(
            "https://example.com/evidence", thesis["research_thesis"]
        )

    def test_callout_assessment_preserves_structured_narrative(self):
        narrative = {
            "status": "observed",
            "narrative_category": "AI",
            "observed_facts": [{"provider": "fixture-provider"}],
        }
        analysis = {
            "metrics": {},
            "coverage": {
                "groups": {},
                "collection_status": {},
                "security_observation_status": "not_observed",
            },
            "security_observation": None,
        }

        assessment = _assessment(analysis, narrative)

        self.assertEqual(assessment["narrative_analysis"], narrative)

    def test_pro_buyer_metric_is_unavailable_not_zero_without_wallet_observations(self):
        self._create_token_snapshot()
        analysis = load_token_analysis(self.connection, self.THESIS_MINT, 17)
        self.assertNotIn("pro_buyer_count", analysis["metrics"])
        self.assertEqual(
            analysis["pro_buyer_observation"]["status"],
            "unavailable_no_wallet_trade_observations",
        )
        self.assertIsNone(analysis["pro_buyer_observation"]["qualified_wallet_count"])
        self.assertIn("insufficient data", build_candidate_thesis(
            self.connection, self.THESIS_MINT, snapshot_id=17
        )["research_thesis"].casefold())

    def test_pro_buyer_metric_uses_fresh_exact_mint_observation_and_bands(self):
        self._create_token_snapshot()
        self.connection.execute(
            """CREATE TABLE pro_buyer_observations (
            id INTEGER PRIMARY KEY, mint TEXT, qualified_wallet_count INTEGER,
            source TEXT, observed_at TEXT, status TEXT)"""
        )
        self.connection.execute(
            "INSERT INTO pro_buyer_observations VALUES (1,?,10,'stored KOL trade evidence',?,'observed')",
            (self.THESIS_MINT, "2026-01-01T11:59:00+00:00"),
        )
        analysis = load_token_analysis(self.connection, self.THESIS_MINT, 17)
        self.assertEqual(analysis["metrics"]["pro_buyer_count"], 10)
        self.assertEqual(analysis["pro_buyer_observation"]["source"], "stored KOL trade evidence")

    def test_live_kol_and_bundler_observations_are_snapshot_bounded_and_partial(self):
        self._create_token_snapshot()
        self.connection.executescript("""
            CREATE TABLE tracked_kol_wallets(address TEXT PRIMARY KEY,name TEXT);
            CREATE TABLE kol_wallet_trade_observations(
                id INTEGER PRIMARY KEY,mint TEXT,wallet TEXT,side TEXT,
                signature TEXT,provider_timestamp TEXT,received_at TEXT,
                token_amount REAL,volume_usd REAL,raw_json TEXT);
            CREATE TABLE solana_tracker_token_info_observations(
                id INTEGER PRIMARY KEY,mint TEXT,observed_at TEXT,
                bundler_status TEXT,bundler_count INTEGER,
                bundler_total_balance REAL,bundler_total_percentage REAL);
        """)
        for index in range(7):
            wallet = f"wallet-{index}"
            self.connection.execute(
                "INSERT INTO tracked_kol_wallets VALUES (?,?)", (wallet, f"KOL {index}")
            )
            self.connection.execute(
                """INSERT INTO kol_wallet_trade_observations
                (mint,wallet,side,signature,provider_timestamp,received_at,raw_json)
                VALUES (?,?, 'buy',?,?,?,'{}')""",
                (self.THESIS_MINT,wallet,f"sig-{index}","2026-01-01T11:59:00+00:00",self.AS_OF),
            )
        self.connection.execute(
            "INSERT INTO kol_wallet_trade_observations "
            "(mint,wallet,side,signature,provider_timestamp,received_at,raw_json) "
            "VALUES (?, 'future-wallet','buy','future-sig','2026-01-01T12:01:00+00:00',?,'{}')",
            (self.THESIS_MINT,self.AS_OF),
        )
        self.connection.execute(
            "INSERT INTO solana_tracker_token_info_observations "
            "VALUES (1,?,'2026-01-01T11:59:00+00:00','observed',4,50,12.5)",
            (self.THESIS_MINT,),
        )
        analysis = load_token_analysis(self.connection,self.THESIS_MINT,17)
        self.assertEqual(analysis["kol_wallet_observation"]["distinct_buyer_count"],7)
        self.assertEqual(analysis["kol_wallet_observation"]["confidence_band"],"high")
        self.assertEqual(analysis["kol_wallet_observation"]["status"],"partial_live_history")
        self.assertFalse(analysis["kol_wallet_observation"]["coverage_complete"])
        self.assertEqual(analysis["bundler_observation"]["total_percentage"],12.5)

    def test_solana_tracker_fee_observation_is_snapshot_bounded(self):
        self.connection.executescript("""
            CREATE TABLE solana_tracker_token_info_observations (
                id INTEGER PRIMARY KEY, mint TEXT, observed_at TEXT,
                status TEXT, risk_fee_total REAL
            );
        """)
        self.connection.executemany(
            """INSERT INTO solana_tracker_token_info_observations
            (id,mint,observed_at,status,risk_fee_total)
            VALUES (?,?,?,?,?)""",
            (
                (
                    1, self.THESIS_MINT, "2026-01-01T11:59:00+00:00",
                    "success", 12.5,
                ),
                (
                    2, self.THESIS_MINT, "2026-01-01T12:01:00+00:00",
                    "success", 99,
                ),
            ),
        )
        observation = _solana_tracker_fee_observation(
            self.connection, self.THESIS_MINT, self.AS_OF
        )
        self.assertEqual(observation["status"], "success")
        self.assertEqual(observation["risk_fee_total"], 12.5)
        self.assertEqual(
            observation["observed_at"], "2026-01-01T11:59:00+00:00"
        )
        self.assertEqual(observation["freshness"], "fresh")

    def test_groq_evidence_includes_tracker_risk_and_social_momentum(self):
        analysis = {
            "mint": self.THESIS_MINT,
            "as_of": self.AS_OF,
            "snapshot": {"id": 17},
            "metrics": {},
            "coverage": {"groups": {}, "source_timestamps": {}},
            "security_observation": None,
            "token_profile": {
                "status": "available",
                "mint": self.THESIS_MINT,
                "source": "solana_tracker_token_info",
                "social_links": [{
                    "platform": "website",
                    "url": "https://x.com/example/status/1",
                }],
            },
            "solana_tracker_fee_observation": {
                "status": "success",
                "risk_fee_total": 12.5,
                "observed_at": self.AS_OF,
                "freshness": "fresh",
            },
            "bundler_observation": {
                "status": "observed",
                "count": 3,
                "total_balance": 8.25,
                "total_percentage": 12.5,
                "observed_at": self.AS_OF,
            },
        }
        social = {
            "current_posts": [{
                "post_id": "at://did:fixture/post/1",
                "provider": "bluesky",
                "text": f"Exact token {self.THESIS_MINT}",
                "author_id": "did:fixture",
                "username": "fixture.bsky.social",
                "published_at": self.AS_OF,
                "permalink": "https://bsky.app/profile/fixture/post/1",
                "metrics": {"like_count": 4, "repost_count": 2},
            }],
            "attention": {
                "status": "observed",
                "current_window_hours": 24,
                "current_window": {
                    "post_count": 3,
                    "distinct_authors": 2,
                    "engagement_total": 6,
                },
                "previous_window": {
                    "post_count": 1,
                    "distinct_authors": 1,
                    "engagement_total": 1,
                },
                "post_count_change_fraction": 2.0,
                "engagement_change_fraction": 5.0,
                "trend": "rising",
                "limitations": [],
            },
            "collection_coverage": [{"status": "complete"}],
        }
        supplied = _token_evidence(analysis, social)
        self.assertEqual(
            supplied["social_posts"][0]["metrics"],
            {"like_count": 4, "repost_count": 2},
        )
        self.assertEqual(supplied["social_momentum"]["trend"], "rising")
        self.assertIn("evidence_id", supplied["social_momentum"])
        self.assertEqual(
            supplied["solana_tracker"]["fee_observation"]["value"], 12.5
        )
        evidence_types = {
            value["type"] for value in supplied["evidence"].values()
        }
        self.assertIn("social_attention_summary", evidence_types)
        self.assertIn("provider_risk_metric", evidence_types)
        self.assertEqual(
            supplied["token_profile"]["social_links"][0]["platform"],
            "x",
        )
        self.assertEqual(
            supplied["token_profile"]["social_links"][0]["link_kind"],
            "direct_post",
        )

    def test_solana_tracker_profile_is_exact_mint_and_snapshot_bounded_evidence(self):
        self._create_token_snapshot()
        self.connection.execute(
            """CREATE TABLE solana_tracker_token_info_observations (
                id INTEGER PRIMARY KEY, mint TEXT, observed_at TEXT,
                token_profile_json TEXT
            )"""
        )
        profile = {
            "status": "available",
            "mint": self.THESIS_MINT,
            "name": "Provider token name",
            "symbol": "TEST",
            "description": "Provider-reported description.",
            "social_links": [{
                "platform": "x",
                "url": "https://x.com/test?tracking=removed",
            }],
            "social_links_status": "available",
        }
        self.connection.execute(
            "INSERT INTO solana_tracker_token_info_observations "
            "VALUES (1,?,?,?)",
            (
                self.THESIS_MINT,
                "2026-01-01T11:59:00+00:00",
                json.dumps(profile),
            ),
        )
        future_profile = {**profile, "description": "Future update"}
        self.connection.execute(
            "INSERT INTO solana_tracker_token_info_observations "
            "VALUES (2,?,?,?)",
            (
                self.THESIS_MINT,
                "2026-01-01T12:01:00+00:00",
                json.dumps(future_profile),
            ),
        )
        analysis = load_token_analysis(
            self.connection, self.THESIS_MINT, snapshot_id=17
        )
        self.assertEqual(analysis["token_profile"]["description"],
                         "Provider-reported description.")
        self.assertEqual(analysis["token_profile"]["freshness"], "fresh")
        self.assertEqual(
            analysis["token_profile"]["social_links"],
            [{"platform": "x", "url": "https://x.com/test"}],
        )
        supplied = _token_evidence(analysis, {})
        profile_links = [
            item for item in supplied["evidence"].values()
            if item["type"] == "token_profile_social_link"
        ]
        self.assertEqual(len(profile_links), 1)
        self.assertEqual(profile_links[0]["platform"], "x")
        self.assertEqual(supplied["social_posts"], [])
        _validate_unknown_metrics_and_social(
            {
                "interpretation": (
                    "The provider-reported profile contains an X link."
                )
            },
            {
                "metrics": {},
                "social_evidence": {"posts": []},
            },
        )
        self.connection.execute(
            "UPDATE solana_tracker_token_info_observations "
            "SET observed_at='2025-12-31T10:00:00+00:00' WHERE id=1"
        )
        stale_analysis = load_token_analysis(
            self.connection, self.THESIS_MINT, snapshot_id=17
        )
        self.assertEqual(
            stale_analysis["token_profile"]["freshness"], "stale"
        )

    def test_solana_tracker_profile_with_wrong_embedded_mint_is_rejected(self):
        self._create_token_snapshot()
        self.connection.execute(
            """CREATE TABLE solana_tracker_token_info_observations (
                id INTEGER PRIMARY KEY, mint TEXT, observed_at TEXT,
                token_profile_json TEXT
            )"""
        )
        self.connection.execute(
            "INSERT INTO solana_tracker_token_info_observations "
            "VALUES (1,?,?,?)",
            (
                self.THESIS_MINT,
                "2026-01-01T11:59:00+00:00",
                json.dumps({
                    "status": "available",
                    "mint": "different-mint",
                    "description": "Must not enter model evidence.",
                }),
            ),
        )
        analysis = load_token_analysis(
            self.connection, self.THESIS_MINT, snapshot_id=17
        )
        self.assertEqual(analysis["token_profile"]["status"], "invalid")
        self.assertEqual(analysis["token_profile"]["social_links"], [])
        supplied = _token_evidence(analysis, {})
        self.assertFalse(any(
            item["type"].startswith("token_profile")
            for item in supplied["evidence"].values()
        ))

    def test_post_callout_thesis_request_receives_current_social_profile_evidence(self):
        token_profile = {
            "status": "available",
            "mint": self.THESIS_MINT,
            "name": "Provider token name",
            "symbol": "TEST",
            "description": "Provider-reported description.",
            "social_links": [{
                "platform": "x",
                "url": "https://x.com/test",
            }],
            "social_links_status": "available",
            "source": "solana_tracker_token_info",
            "observed_at": self.AS_OF,
            "freshness": "fresh",
        }
        token_analysis = {
            "status": "available",
            "mint": self.THESIS_MINT,
            "as_of": self.AS_OF,
            "snapshot": {
                "id": 17,
                "token_name": "Snapshot name",
                "token_symbol": "TEST",
                "chain_id": "solana",
                "market_source": "dexscreener",
                "market_source_ts": self.AS_OF,
            },
            "metrics": {
                "liquidity_usd": 12_345,
                "volume_m5_usd": 6_789,
                "txns_m5": 45,
                "token_age_minutes": 12,
                "price_change_m5_pct": 20,
                "market_cap_usd": 40_000,
            },
            "coverage": {"groups": {}, "source_timestamps": {}},
            "security_observation": None,
            "token_profile": token_profile,
            "solana_tracker_fee_observation": {
                "status": "success",
                "risk_fee_total": 12.5,
                "observed_at": self.AS_OF,
                "freshness": "fresh",
            },
            "bundler_observation": {
                "status": "observed",
                "count": 3,
                "total_balance": 8.25,
                "total_percentage": 12.5,
                "observed_at": self.AS_OF,
            },
        }
        social_analysis = {
            "current_posts": [{
                "post_id": "at://did:fixture/post/1",
                "provider": "bluesky",
                "text": f"Exact token {self.THESIS_MINT}",
                "author_id": "did:fixture",
                "username": "fixture.bsky.social",
                "published_at": self.AS_OF,
                "permalink": "https://bsky.app/profile/fixture/post/1",
                "metrics": {"like_count": 4, "repost_count": 2},
            }],
            "attention": {
                "status": "observed",
                "current_window_hours": 24,
                "current_window": {"post_count": 3, "distinct_authors": 2},
                "previous_window": {"post_count": 1, "distinct_authors": 1},
                "post_count_change_fraction": 2.0,
                "engagement_change_fraction": 5.0,
                "trend": "rising",
                "limitations": [],
            },
            "collection_coverage": [{"status": "complete"}],
        }
        with (
            patch(
                "app.thesis.load_token_analysis",
                return_value=token_analysis,
            ),
            patch(
                "app.thesis._solana_tracker_token_profile",
                return_value=token_profile,
            ) as load_current_profile,
            patch(
                "app.thesis.load_token_social_analysis",
                return_value=social_analysis,
            ) as load_social,
            patch(
                "app.thesis._request_groq_json",
                return_value={},
            ) as request,
            patch(
                "app.thesis._validate_token_thesis",
                return_value={"confidence": {"level": "moderate"},
                             "catalysts": []},
            ),
            patch("app.thesis._confidence_cap", return_value="medium"),
        ):
            generate_token_thesis(
                self.connection,
                self.THESIS_MINT,
                snapshot_id=17,
                groq_client=object(),
                model="test-model",
            )

        evidence_payload = request.call_args.args[3]["evidence"]
        self.assertTrue(request.call_args.kwargs["allow_json_mode_fallback"])
        client_factory = request.call_args.kwargs["client_factory"]
        with patch("app.thesis._get_groq_client") as make_client:
            client_factory("test-key")
        make_client.assert_called_once_with(
            "test-key", timeout_seconds=TOKEN_THESIS_TIMEOUT_SECONDS
        )
        self.assertGreater(
            datetime.fromisoformat(evidence_payload["social_evidence_as_of"]),
            datetime.fromisoformat(self.AS_OF),
        )
        self.assertEqual(
            load_current_profile.call_args.args[:2],
            (self.connection, self.THESIS_MINT),
        )
        self.assertEqual(
            load_social.call_args.args[0], self.THESIS_MINT
        )
        self.assertEqual(
            load_social.call_args.args[1],
            evidence_payload["social_evidence_as_of"],
        )
        budget = _estimate_groq_request_tokens(
            request.call_args.args[2],
            request.call_args.args[3],
            request.call_args.kwargs["max_tokens"],
        )
        self.assertLessEqual(
            budget["estimated_total_tokens"], MAX_THESIS_REQUEST_TOKENS
        )
        self.assertEqual(
            evidence_payload["token_profile"]["observed_at"], self.AS_OF
        )
        profile_evidence = [
            item for item in evidence_payload["available_evidence"].values()
            if item["type"].startswith("token_profile")
        ]
        self.assertEqual(len(profile_evidence), 4)
        self.assertTrue(all(
            item["observed_at"] == self.AS_OF
            and item["freshness"] == "fresh"
            for item in profile_evidence
        ))
        self.assertEqual(
            [
                item["link_kind"]
                for item in evidence_payload["available_evidence"].values()
                if item.get("type") == "token_profile_social_link"
            ],
            ["profile_or_community"],
        )
        self.assertEqual(
            evidence_payload["social_posts"][0]["evidence_id"],
            "at://did:fixture/post/1",
        )
        self.assertIn(
            self.THESIS_MINT,
            evidence_payload["social_posts"][0]["text"],
        )
        self.assertEqual(evidence_payload["social_momentum"]["trend"], "rising")
        self.assertEqual(
            evidence_payload["social_momentum"]["current_window"],
            {"post_count": 3, "distinct_authors": 2},
        )
        token_metric_fields = {
            item["field"]
            for item in evidence_payload["available_evidence"].values()
            if item.get("type") == "token_metric"
        }
        self.assertEqual(
            token_metric_fields,
            {"liquidity_usd", "volume_m5_usd", "txns_m5", "token_age_minutes"},
        )

    def test_kol_confidence_bands_are_one_non_gating_directional_group(self):
        kol_group = lambda count, complete=False: next(
            group for group in _directional_assessment(
                {}, kol={"distinct_buyer_count":count,"coverage_complete":complete},
                bundler={"status":"observed","total_percentage":12},
            )["groups"] if group["name"] == "tracked_kol_wallet_buys_24h"
        )
        self.assertEqual(kol_wallet_confidence_band(6), "high")
        self.assertEqual(kol_wallet_confidence_band(5), "normal")
        self.assertEqual(kol_wallet_confidence_band(2), "normal")
        self.assertEqual(kol_wallet_confidence_band(1), "low")
        self.assertEqual(kol_wallet_confidence_band(0), "low")
        self.assertEqual(kol_wallet_confidence_band(None), "unavailable")
        self.assertEqual(kol_wallet_confidence_band(True), "unavailable")
        self.assertEqual(kol_group(6)["state"],"bullish_support")
        self.assertEqual(kol_group(5)["state"],"neutral")
        self.assertEqual(kol_group(2)["state"],"neutral")
        self.assertEqual(kol_group(1)["state"],"bearish_counterevidence")
        self.assertEqual(kol_group(None)["state"],"unknown")
        bands = {}
        for value in (0, 1, 10, 10.5, 11, 29, 30, 30.1):
            group = next(
                group for group in _directional_assessment(
                    {},bundler={"status":"observed","total_percentage":value}
                )["groups"] if group["name"] == "solana_tracker_bundler_supply_risk"
            )
            bands[value] = group["state"]
        self.assertEqual(bands[1],"bullish_support")
        self.assertEqual(bands[10.5],"unknown")
        self.assertEqual(bands[11],"bearish_counterevidence")
        self.assertEqual(bands[30],"unknown")
        self.assertEqual(bands[30.1],"bearish_counterevidence")

    def test_callout_assessment_includes_only_registered_public_metrics(self):
        analysis = {
            "mint": "candidate-mint",
            "metrics": {
                "price_usd": 1.25,
                "market_cap_usd": 25_000,
                "mcap": 25_000,
                "fdv_usd": 30_000,
                "volume_to_market_cap_h24": 0.8,
                "early_buyer_count": 7,
            },
            "coverage": {
                "groups": {
                    "market": {"status": "partial"},
                    "momentum": {"status": "observed"},
                },
                "collection_status": {},
                "security_observation_status": "observed",
                "security_observation_freshness_status": "fresh",
            },
            "as_of": self.AS_OF,
            "snapshot": {"market_source_ts": self.AS_OF},
            "security_observation": {
                "http_status": 200,
                "report_parse_status": "parsed",
                "report_semantic_status": "valid",
                "report_json_present": 1,
                "observed_at": self.AS_OF,
                "source_timestamp": self.AS_OF,
                "score": 12,
                "risks_json": '[{"name":"example risk"}]',
                "top_holders_json": '[{"address":"holder","pct":10}]',
            },
        }

        assessment = _assessment(analysis, {})
        groups = assessment["metric_observations"]["groups"]
        self.assertEqual(groups["market"]["observed"]["price_usd"], 1.25)
        self.assertEqual(
            groups["momentum"]["observed"]["volume_to_market_cap_h24"], 0.8
        )
        self.assertNotIn("holders", groups)
        self.assertNotIn("mcap", groups["market"]["observed"])
        self.assertNotIn("early_buyer_count", json.dumps(groups))
        self.assertEqual(
            assessment["security_evidence"]["risks"],
            [{"name": "example risk"}],
        )
        self.assertEqual(
            assessment["security_evidence"]["top_holders"],
            [{"address": "holder", "pct": 10}],
        )

    def test_directional_assessment_counts_groups_and_not_duplicate_returns(self):
        metrics = {
            "price_return_m5_pct": 1.0,
            "price_return_h1_pct": 2.0,
            "price_return_h6_pct": 3.0,
            "price_return_h24_pct": 4.0,
            "price_change_m5_pct": 1.5,
            "price_change_h1_pct": 2.5,
            "price_change_h6_pct": 3.5,
            "price_change_h24_pct": 4.5,
            "buys_h1": 12,
            "sells_h1": 8,
            "buys_h6": 20,
            "sells_h6": 10,
            "buys_h24": 40,
            "sells_h24": 20,
            "gt_buyers_m5": 5,
            "gt_sellers_m5": 3,
            "gt_buyers_h1": 8,
            "gt_sellers_h1": 4,
            "gt_buyers_h6": 12,
            "gt_sellers_h6": 6,
            "gt_buyers_h24": 20,
            "gt_sellers_h24": 10,
            "volume_acceleration_m5_vs_h1": 1.5,
            "volume_acceleration_h1_vs_h6": 1.2,
            "volume_acceleration_h6_vs_h24": 2.0,
            "liquidity_change_m5_pct": 1.0,
            "liquidity_change_h1_pct": 2.0,
            "liquidity_change_h6_pct": 3.0,
            "liquidity_change_h24_pct": 4.0,
            "max_drawdown_m5_pct": 0.0,
            "max_drawdown_h1_pct": 0.0,
            "max_drawdown_h6_pct": 0.0,
            "max_drawdown_h24_pct": 0.0,
        }
        assessment = _assessment(
            {
                "metrics": metrics,
                "as_of": self.AS_OF,
                "snapshot": {"market_source_ts": self.AS_OF},
                "coverage": {"groups": {}, "collection_status": {}},
                "security_observation": None,
            },
            {},
        )
        directional = assessment["directional_confidence"]
        self.assertEqual(directional["label"], "bullish_leaning")
        self.assertEqual(directional["counts"]["bullish_groups"], 5)
        self.assertEqual(directional["counts"]["neutral_groups"], 1)
        price_group = next(
            group for group in directional["groups"]
            if group["name"] == "price_momentum"
        )
        self.assertEqual(price_group["state"], "bullish_support")
        self.assertEqual(len(price_group["observed_values"]), 4)
        self.assertIn("not a calibrated probability", directional["interpretation"])

    def test_missing_invalid_and_conflicting_values_do_not_vote_directionally(self):
        assessment = _assessment(
            {
                "metrics": {
                    "price_return_h1_pct": 4.0,
                    "price_change_h1_pct": -3.0,
                    "buys_h1": True,
                    "sells_h1": 0,
                },
                "as_of": self.AS_OF,
                "snapshot": {"market_source_ts": self.AS_OF},
                "coverage": {"groups": {}, "collection_status": {}},
                "security_observation": None,
            },
            {},
        )
        directional = assessment["directional_confidence"]
        price_group = next(
            group for group in directional["groups"]
            if group["name"] == "price_momentum"
        )
        trade_group = next(
            group for group in directional["groups"]
            if group["name"] == "trade_pressure"
        )
        self.assertEqual(price_group["state"], "conflicting_data")
        self.assertEqual(trade_group["state"], "unknown")
        self.assertEqual(directional["label"], "insufficient_evidence")
        self.assertEqual(directional["counts"]["bullish_groups"], 0)
        self.assertEqual(directional["counts"]["bearish_groups"], 0)

    def test_clear_market_and_rugcheck_risks_lower_directional_tally(self):
        assessment = _assessment(
            {
                "metrics": {
                    "abnormal_price_jump_m5": 1,
                    "price_volume_divergence_h1": 1,
                    "price_volatility_h1_pct": 2.5,
                },
                "as_of": self.AS_OF,
                "snapshot": {"market_source_ts": self.AS_OF},
                "coverage": {
                    "groups": {},
                    "collection_status": {},
                    "security_observation_status": "observed",
                },
                "security_observation": {
                    "rugged": True,
                    "danger_risk_count": 1,
                    "warn_risk_count": 0,
                    "report_semantic_status": "valid",
                    "report_freshness_status": "fresh",
                },
            },
            {},
        )
        directional = assessment["directional_confidence"]
        self.assertEqual(directional["label"], "bearish_leaning")
        self.assertEqual(directional["counts"]["bullish_groups"], 0)
        self.assertEqual(directional["counts"]["bearish_groups"], 2)
        self.assertEqual(len(assessment["market_risk_observations"]), 3)
        self.assertIn(
            "RugCheck rugged flag: observed",
            assessment["rug_risk_observations"],
        )
        self.assertEqual(
            next(
                group for group in directional["groups"]
                if group["name"] == "market_anomaly_risk"
            )["state"],
            "bearish_counterevidence",
        )
        self.assertEqual(
            next(
                group for group in directional["groups"]
                if group["name"] == "security_provider_risk"
            )["state"],
            "bearish_counterevidence",
        )

    def test_no_rugcheck_danger_flag_is_not_positive_support(self):
        assessment = _assessment(
            {
                "metrics": {},
                "as_of": self.AS_OF,
                "snapshot": {"market_source_ts": self.AS_OF},
                "coverage": {
                    "groups": {},
                    "collection_status": {},
                    "security_observation_status": "observed",
                },
                "security_observation": {
                    "rugged": False,
                    "danger_risk_count": 0,
                    "warn_risk_count": 0,
                    "report_semantic_status": "valid",
                    "report_freshness_status": "fresh",
                },
            },
            {},
        )
        directional = assessment["directional_confidence"]
        self.assertEqual(directional["counts"]["bullish_groups"], 0)
        self.assertEqual(directional["counts"]["bearish_groups"], 0)
        security_group = next(
            group for group in directional["groups"]
            if group["name"] == "security_provider_risk"
        )
        self.assertEqual(security_group["state"], "neutral")

    def test_stale_market_source_does_not_contribute_to_directional_tally(self):
        metrics = {
            "price_return_h1_pct": 5,
            "buys_h24": 20,
            "sells_h24": 2,
            "volume_acceleration_h1_vs_h6": 2,
        }
        assessment = _assessment(
            {
                "metrics": metrics,
                "as_of": self.AS_OF,
                "snapshot": {
                    "market_source_ts": "2026-01-01T10:00:00+00:00"
                },
                "coverage": {"groups": {}, "collection_status": {}},
                "security_observation": None,
            },
            {},
        )
        directional = assessment["directional_confidence"]
        self.assertEqual(directional["market_data_status"], "stale_or_unknown")
        self.assertEqual(directional["label"], "insufficient_evidence")
        self.assertEqual(directional["counts"]["bullish_groups"], 0)
        self.assertEqual(
            directional["counts"]["unknown_groups"],
            len(directional["groups"]),
        )

    def test_callout_labels_rugcheck_lp_lock_as_unverified_provider_claim(self):
        pool = "11111111111111111111111111111111"
        analysis = {
            "mint": "candidate-mint",
            "metrics": {},
            "coverage": {
                "groups": {},
                "collection_status": {},
                "security_observation_status": "observed",
                "security_observation_freshness_status": "unknown",
            },
            "security_observation": {
                "report_semantic_status": "valid",
                "lp_lock_evidence_json": json.dumps({
                    "source": "rugcheck_v1_report",
                    "evidence_class": "provider_claim_not_independently_verified",
                    "token_mint": "candidate-mint",
                    "currentness_status": "unbounded_age",
                    "markets": [{
                        "token_mint": "candidate-mint",
                        "pool_address": pool,
                        "pool_attribution_status": "matches_hunter_observed_pool",
                        "lock_status": "provider_reported_nonzero_value",
                        "lock_percentage_status": "available",
                        "lp_locked_pct": {
                            "value": 12.5,
                            "unit": "provider_reported_numeric_value",
                        },
                    }],
                }),
            },
        }

        assessment = _assessment(analysis, {})
        lp_observation = next(
            item for item in assessment["lp_lock_observations"]
            if "RugCheck reports lpLockedPct" in item
        )
        self.assertIn("lpLockedPct: 12.5", lp_observation)
        self.assertNotIn("12.5%", lp_observation)
        self.assertIn("unverified provider claim", lp_observation)
        self.assertIn("unbounded_age", lp_observation)
        self.assertIn("does not prove custody or a withdrawal restriction", lp_observation)
        self.assertIn(pool, lp_observation)
        self.assertEqual(
            assessment["interpretation"],
            "Directional evidence is summarized as equally counted groups; "
            "the label is not a calibrated probability. Missing or conflicting "
            "measurements do not vote. Security observations remain separate; "
            "no safety verdict, predicted ceiling, or trading instruction is "
            "provided.",
        )

    def test_callout_does_not_promote_absent_rugcheck_share_to_unlocked(self):
        analysis = {
            "mint": "candidate-mint",
            "metrics": {},
            "coverage": {
                "groups": {},
                "collection_status": {},
                "security_observation_status": "observed",
            },
            "security_observation": {
                "report_semantic_status": "valid",
                "lp_lock_evidence_json": json.dumps({
                    "source": "rugcheck_v1_report",
                    "evidence_class": "provider_claim_not_independently_verified",
                    "token_mint": "candidate-mint",
                    "currentness_status": "unknown",
                    "markets": [{
                        "token_mint": "candidate-mint",
                        "pool_address": "11111111111111111111111111111111",
                        "lock_status": "provider_reported_zero_value",
                        "lock_percentage_status": "available",
                        "lp_locked_pct": {
                            "value": 0,
                            "unit": "provider_reported_numeric_value",
                        },
                    }],
                }),
            },
        }

        assessment = _assessment(analysis, {})
        lp_observation = next(
            item for item in assessment["lp_lock_observations"]
            if "RugCheck reports lpLockedPct: 0" in item
        )
        self.assertNotIn("reports lp locked", lp_observation.lower())
        self.assertNotIn("is locked", lp_observation.lower())
        self.assertNotIn("unlocked", lp_observation.lower())
        self.assertIn("unverified provider claim", lp_observation)
        self.assertIn("does not prove custody or a withdrawal restriction", lp_observation)

    def test_callout_displays_raw_numeric_edges_and_not_missing_values_as_zero(self):
        cases = (
            (100, "available", "RugCheck reports lpLockedPct: 100"),
            (4.25, "available", "RugCheck reports lpLockedPct: 4.25"),
            (0, "available", "RugCheck reports lpLockedPct: 0"),
            (100.01, "available", "RugCheck reports lpLockedPct: 100.01"),
            (None, "missing", "is missing; no numeric value is presented"),
            (None, "null", "is null; no numeric value is presented"),
            (None, "malformed", "is malformed; no numeric value is presented"),
            (None, "invalid", "is invalid; no numeric value is presented"),
        )
        for percentage, status, expected_text in cases:
            with self.subTest(percentage=percentage, status=status):
                market = {
                    "token_mint": "candidate-mint",
                    "pool_address": "11111111111111111111111111111111",
                    "pool_attribution_status": "not_cross_checked",
                    "lock_status": (
                        "provider_reported_zero_value" if percentage == 0
                        else "provider_reported_nonzero_value"
                        if percentage is not None else "unknown"
                    ),
                    "lock_percentage_status": status,
                }
                if percentage is not None:
                    market["lp_locked_pct"] = {
                        "value": percentage,
                        "unit": "provider_reported_numeric_value",
                    }
                analysis = {
                    "mint": "candidate-mint",
                    "metrics": {},
                    "coverage": {
                        "groups": {},
                        "collection_status": {},
                        "security_observation_status": "observed",
                    },
                    "security_observation": {
                        "report_semantic_status": "partial",
                        "lp_lock_evidence_json": json.dumps({
                            "source": "rugcheck_v1_report",
                            "evidence_class": "provider_claim_not_independently_verified",
                            "token_mint": "candidate-mint",
                            "currentness_status": "insufficient_timestamp",
                            "markets": [market],
                        }),
                    },
                }

                assessment = _assessment(analysis, {})
                lp_observation = assessment["lp_lock_observations"][0]
                self.assertIn(expected_text, lp_observation)
                self.assertIn("insufficient_timestamp", lp_observation)
                self.assertIn("pool attribution: not_cross_checked", lp_observation)

    def test_callout_ignores_lp_claim_with_wrong_mint_or_invalid_report(self):
        for report_status, evidence_mint in (
            ("valid", "different-mint"),
            ("invalid", "candidate-mint"),
        ):
            with self.subTest(report_status=report_status, evidence_mint=evidence_mint):
                analysis = {
                    "mint": "candidate-mint",
                    "metrics": {},
                    "coverage": {
                        "groups": {},
                        "collection_status": {},
                        "security_observation_status": "observed",
                    },
                    "security_observation": {
                        "report_semantic_status": report_status,
                        "lp_lock_evidence_json": json.dumps({
                            "source": "rugcheck_v1_report",
                            "evidence_class": "provider_claim_not_independently_verified",
                            "token_mint": evidence_mint,
                            "markets": [{
                                "token_mint": evidence_mint,
                                "pool_address": "provider-reported-pool",
                                "lock_status": "provider_reported_nonzero_value",
                            }],
                        }),
                    },
                }

                assessment = _assessment(analysis, {})
                self.assertFalse(any(
                    "RugCheck reports lpLockedPct" in item
                    for item in assessment["lp_lock_observations"]
                ))

    def test_callout_summary_does_not_add_raw_lp_evidence_to_feature_payload(self):
        analysis = {
            "mint": "candidate-mint",
            "metrics": {},
            "coverage": {
                "groups": {},
                "collection_status": {},
                "security_observation_status": "observed",
            },
            "security_observation": {
                "report_semantic_status": "valid",
                "lp_lock_evidence_json": json.dumps({
                    "source": "rugcheck_v1_report",
                    "evidence_class": "provider_claim_not_independently_verified",
                    "token_mint": "candidate-mint",
                    "currentness_status": "unbounded_age",
                    "markets": [{
                        "token_mint": "candidate-mint",
                        "pool_address": "11111111111111111111111111111111",
                        "lock_status": "provider_reported_nonzero_value",
                        "lock_amount_status": "missing",
                        "lock_percentage_status": "available",
                        "lp_locked_pct": {
                            "value": 12.5,
                            "unit": "provider_reported_numeric_value",
                        },
                    }],
                }),
            },
        }
        snapshot = {
            "id": 1,
            "ts": self.AS_OF,
            "mint": "candidate-mint",
            "dex_id": None,
            "pair_address": None,
            "market_cap_usd": None,
            "fdv_usd": None,
            "price_usd": None,
            "liquidity_usd": None,
        }

        with (
            patch(
                "app.callouts.build_candidate_thesis",
                return_value={
                    "token_analysis": analysis,
                    "narrative_analysis": {},
                },
            ),
            patch("app.callouts._stage", return_value="post-migration"),
            patch("app.callouts._read_rule", return_value={}),
        ):
            features, assessment = _snapshot_features(
                self.connection, snapshot
            )

        self.assertNotIn(
            "lp_lock_evidence_json", features["security_observation"]
        )
        self.assertTrue(any(
            "unverified provider claim" in item
            for item in assessment["lp_lock_observations"]
        ))

    def test_callout_embed_renders_lp_claim_in_dedicated_field(self):
        embed = _callout_embed({
            "decision_features_json": json.dumps({
                "snapshot": {},
                "metrics": {},
                "security_observation": {},
                "coverage": {},
            }),
            "assessment_json": json.dumps({
                "lp_lock_observations": [
                    "RugCheck reports lpLockedPct: 12.5 "
                    "(unverified provider claim; pool attribution: "
                    "matches_hunter_observed_pool; report currentness: "
                    "unbounded_age)."
                ],
                "metric_coverage": {},
                "collection_coverage": {},
                "coverage_caveats": [],
                "metric_observations": {
                    "groups": {
                        "market": {
                            "status": "partial",
                            "observed": {
                                "price_usd": 1.25,
                                "volume_h24_usd": 25000,
                            },
                            "missing_fields": ["token_age_minutes"],
                        },
                        "holders": {
                            "status": "observed",
                            "observed": {
                                "holder_distribution_status": "partial",
                                "top1_holder_share_observed": 0.25,
                            },
                            "missing_fields": [],
                        },
                    },
                    "excluded_legacy_aliases": {"mcap": "alias"},
                },
                "directional_confidence": {
                    "label": "bullish_leaning",
                    "counts": {
                        "bullish_groups": 2,
                        "bearish_groups": 1,
                        "mixed_groups": 0,
                        "unknown_groups": 3,
                    },
                    "groups": [{
                        "name": "price_momentum",
                        "state": "bullish_support",
                    }],
                },
                "market_risk_observations": ["Observed drawdown"],
            }),
            "mint": self.THESIS_MINT,
            "stage": "post-migration",
            "callout_ts": self.AS_OF,
            "entry_mcap": None,
            "entry_price": None,
            "entry_liquidity_usd": None,
            "peak_mcap": None,
            "peak_mcap_ts": None,
            "peak_price": None,
            "peak_price_ts": None,
        })
        lp_field = next(
            field for field in embed.fields
            if field.name == "Thesis"
        )
        self.assertEqual(lp_field.value, "Thesis is being generated.")
        self.assertEqual(
            [field.name for field in embed.fields],
            [
                "Confidence",
                "Thesis",
                "Price change (5m / 1h / 24h)",
                "1-hour reward rate",
                "Post-callout peak mcap",
                "Callout mcap",
                "24h volume",
            ],
        )

    def test_discord_callout_renders_registered_public_metrics_without_overflow(self):
        metric_groups = {}
        for group_name, fields in METRIC_GROUPS.items():
            metric_groups[group_name] = {
                "status": "complete",
                "observed": {
                    field: (
                        "complete" if field == "holder_distribution_status"
                        else 1
                    )
                    for field in fields
                    if field != "mcap"
                },
                "missing_fields": [],
            }
        embed = _callout_embed({
            "decision_features_json": json.dumps({
                "snapshot": {},
                "metrics": {"volume_h24_usd": 25000},
                "security_observation": {},
                "coverage": {},
            }),
            "assessment_json": json.dumps({
                "metric_observations": {"groups": metric_groups},
                "directional_confidence": {
                    "label": "mixed",
                    "counts": {},
                    "groups": [],
                },
                "metric_coverage": {},
                "collection_coverage": {},
                "coverage_caveats": [],
            }),
            "mint": self.THESIS_MINT,
            "stage": "post-migration",
            "callout_ts": self.AS_OF,
            "entry_mcap": 25000,
            "entry_price": None,
            "entry_liquidity_usd": None,
            "peak_mcap": None,
            "peak_mcap_ts": None,
            "peak_price": None,
            "peak_price_ts": None,
        })

        rendered = "\n".join(field.value for field in embed.fields)
        self.assertIn("$25,000.00", rendered)
        self.assertEqual(
            [field.name for field in embed.fields],
            [
                "Confidence",
                "Thesis",
                "Price change (5m / 1h / 24h)",
                "1-hour reward rate",
                "Post-callout peak mcap",
                "Callout mcap",
                "24h volume",
            ],
        )
        self.assertNotIn("holder_distribution_status", rendered)
        self.assertLessEqual(len(embed), 6000)

    def test_discord_callout_shows_kol_and_bundler_as_informational_metrics(self):
        embed = _callout_embed({
            "decision_features_json": json.dumps({"snapshot": {}, "metrics": {},
                                                   "security_observation": {}, "coverage": {}}),
            "assessment_json": json.dumps({
                "metric_observations": {"groups": {}},
                "directional_confidence": {"label": "mixed", "counts": {}, "groups": []},
                "kol_wallet_observation": {
                    "distinct_buyer_count": 6, "status": "partial_live_history",
                    "last_activity_at": self.AS_OF,
                    "last_activity_by_wallet": [{"name": "Trader", "side": "buy"}],
                    "holding_status": "unknown_not_fetched",
                },
                "bundler_observation": {
                    "status": "observed", "count": 4, "total_percentage": 12.5,
                    "risk_band": "moderate", "observed_at": self.AS_OF,
                },
            }),
            "mint": self.THESIS_MINT, "stage": "post-migration",
            "callout_ts": self.AS_OF, "entry_mcap": 25000, "entry_price": 1,
            "entry_liquidity_usd": 12000, "peak_mcap": None, "peak_mcap_ts": None,
            "peak_price": None, "peak_price_ts": None,
        })
        fields = {field.name: field.value for field in embed.fields}
        self.assertEqual(
            set(fields),
            {
                "Confidence",
                "Thesis",
                "Price change (5m / 1h / 24h)",
                "1-hour reward rate",
                "Post-callout peak mcap",
                "Callout mcap",
                "24h volume",
            },
        )
        self.assertLessEqual(len(embed), 6000)

    def test_discord_callout_adds_post_callout_evidence_thesis(self):
        embed = _callout_embed({
            "decision_features_json": json.dumps({
                "snapshot": {},
                "metrics": {},
                "security_observation": {},
                "coverage": {},
            }),
            "assessment_json": json.dumps({
                "metric_observations": {"groups": {}},
                "directional_confidence": {
                    "label": "mixed", "counts": {}, "groups": [],
                },
                "groq_post_callout_thesis": {
                    "status": "generated",
                    "social_evidence": {"status": "unavailable"},
                    "analysis": {
                        "core_thesis": "The snapshot supports a cautious thesis.",
                        "confidence": {
                            "level": "moderate",
                            "basis": "Current metrics are covered but incomplete.",
                        },
                        "bear_case": [{
                            "text": "Thin liquidity could amplify downside.",
                        }],
                    },
                },
            }),
            "mint": self.THESIS_MINT,
            "stage": "post-migration",
            "callout_ts": self.AS_OF,
            "entry_mcap": 25000,
            "entry_price": 1,
            "entry_liquidity_usd": 12000,
            "peak_mcap": None,
            "peak_mcap_ts": None,
            "peak_price": None,
            "peak_price_ts": None,
            "narrative_status": "generated",
        })

        fields = {field.name: field.value for field in embed.fields}
        self.assertIn("cautious thesis", fields["Thesis"])
        self.assertIn("MEDIUM", fields["Confidence"])
        self.assertEqual(fields["Confidence"], "MEDIUM")
        self.assertEqual(len(fields), 7)
        self.assertLessEqual(len(embed), 6000)

    def test_token_analysis_loads_persisted_lp_evidence_for_callout_only(self):
        self._create_token_snapshot()
        evidence = {
            "source": "rugcheck_v1_report",
            "evidence_class": "provider_claim_not_independently_verified",
            "token_mint": self.THESIS_MINT,
            "currentness_status": "unbounded_age",
            "markets": [{
                "token_mint": self.THESIS_MINT,
                "pool_address": "11111111111111111111111111111111",
                "pool_attribution_status": "matches_hunter_observed_pool",
                "lock_status": "provider_reported_nonzero_value",
                "lock_percentage_status": "available",
                "lp_locked_pct": {
                    "value": 27.4,
                    "unit": "provider_reported_numeric_value",
                },
            }],
        }
        self.connection.execute(
            """CREATE TABLE security_observations (
                id INTEGER PRIMARY KEY,
                snapshot_id INTEGER,
                mint TEXT,
                observed_at TEXT,
                http_status INTEGER,
                report_parse_status TEXT,
                report_semantic_status TEXT,
                report_freshness_status TEXT,
                report_validation_json TEXT,
                source_timestamp TEXT,
                source_timestamp_field TEXT,
                authority_evidence_json TEXT,
                lp_lock_evidence_json TEXT,
                risks_json TEXT,
                top_holders_json TEXT,
                score REAL,
                score_normalised REAL,
                rugged INTEGER,
                mint_authority_active INTEGER,
                freeze_authority_active INTEGER,
                creator TEXT,
                creator_balance_pct REAL,
                total_holders INTEGER,
                total_market_liquidity REAL,
                total_lp_providers INTEGER,
                graph_insiders INTEGER,
                insider_holders_in_top20 INTEGER,
                pool_held_pct REAL,
                top1_nonpool_pct REAL,
                top5_nonpool_pct REAL,
                top10_nonpool_pct REAL,
                danger_risk_count INTEGER,
                warn_risk_count INTEGER,
                creator_tokens_count INTEGER,
                launchpad TEXT,
                report_json TEXT
            )"""
        )
        self.connection.execute(
            """INSERT INTO security_observations (
                snapshot_id,mint,observed_at,http_status,report_parse_status,
                report_semantic_status,report_freshness_status,
                report_validation_json,source_timestamp,
                source_timestamp_field,authority_evidence_json,
                lp_lock_evidence_json,risks_json,top_holders_json,report_json
            ) VALUES (17,?,?,200,'valid','valid','timestamped_unbounded',
                      '{}',?,'updatedAt','{}',?,?,?,'{}')""",
            (
                self.THESIS_MINT,
                self.AS_OF,
                self.AS_OF,
                json.dumps(evidence),
                '[{"name":"risk","level":"danger"}]',
                '[{"address":"holder-address","pct":12.5}]',
            ),
        )

        analysis = load_token_analysis(
            self.connection, self.THESIS_MINT, snapshot_id=17
        )

        self.assertEqual(
            json.loads(analysis["security_observation"]["lp_lock_evidence_json"]),
            evidence,
        )
        self.assertEqual(
            json.loads(analysis["security_observation"]["risks_json"]),
            [{"name": "risk", "level": "danger"}],
        )
        self.assertEqual(
            json.loads(analysis["security_observation"]["top_holders_json"]),
            [{"address": "holder-address", "pct": 12.5}],
        )
        with (
            patch(
                "app.callouts.build_candidate_thesis",
                return_value={
                    "token_analysis": analysis,
                    "narrative_analysis": {},
                },
            ),
            patch("app.callouts._stage", return_value="post-migration"),
            patch("app.callouts._read_rule", return_value={}),
        ):
            features, assessment = _snapshot_features(
                self.connection,
                {
                    "id": 17,
                    "ts": self.AS_OF,
                    "mint": self.THESIS_MINT,
                    "dex_id": "pumpfun",
                    "pair_address": "verified-pair",
                    "market_cap_usd": 12500,
                    "fdv_usd": 15000,
                    "price_usd": 0.00001,
                    "liquidity_usd": 2400,
                },
            )
        self.assertNotIn(
            "lp_lock_evidence_json", features["security_observation"]
        )
        embed = _callout_embed({
            "decision_features_json": json.dumps(features),
            "assessment_json": json.dumps(assessment),
            "mint": self.THESIS_MINT,
            "stage": "post-migration",
            "callout_ts": self.AS_OF,
            "entry_mcap": 12500,
            "entry_price": 0.00001,
            "entry_liquidity_usd": 2400,
            "peak_mcap": None,
            "peak_mcap_ts": None,
            "peak_price": None,
            "peak_price_ts": None,
        })
        lp_field = next(
            field for field in embed.fields
            if field.name == "Thesis"
        )
        self.assertEqual(lp_field.value, "Thesis is being generated.")

    def test_groq_thesis_uses_exact_identity_and_missing_social_is_nonblocking(self):
        self._create_token_snapshot()
        with tempfile.TemporaryDirectory() as directory:
            absent_social_store = Path(directory) / "not-created.db"
            with patch("app.thesis.generate_narrative_thesis", return_value={"status": "generated", "thesis": "fixture"}) as request:
                thesis = build_candidate_thesis(
                    self.connection, self.THESIS_MINT, snapshot_id=17,
                    social_store_path=absent_social_store,
                    generate_groq_thesis=True, groq_client=object(),
                )
        request.assert_called_once()
        self.assertEqual(thesis["groq_narrative_thesis"]["status"], "generated")
        self.assertEqual(thesis["token_analysis"]["mint"], self.THESIS_MINT)
    def test_token_thesis_rejects_missing_or_mismatched_token_identity(self):
        self._create_token_snapshot()
        initial_changes = self.connection.total_changes
        with (
            patch("app.thesis.generate_narrative_thesis", return_value={"status": "generated"}),
            patch("app.thesis._request_groq_json") as request,
        ):
            with self.assertRaisesRegex(ValueError, "unavailable"):
                build_candidate_thesis(
                    self.connection,
                    "different-token-mint",
                    generate_groq_thesis=True,
                    groq_client=object(),
                )
        request.assert_not_called()
        self.assertEqual(self.connection.total_changes, initial_changes)

    def test_token_thesis_propagates_groq_errors_without_database_writes(self):
        self._create_token_snapshot()
        result = build_candidate_thesis(
            self.connection, self.THESIS_MINT, snapshot_id=17,
            generate_groq_thesis=True, groq_client=object(),
        )
        self.assertIn(result["groq_narrative_thesis"]["status"], {"failed", "insufficient_evidence"})
    def test_token_thesis_rejects_unknown_metric_citations(self):
        self._create_token_snapshot()
        evidence = {"snapshot:17:price_usd": {"type": "token_metric"}}
        response = self._narrative_response("invented-citation")
        with self.assertRaisesRegex(SocialAnalysisError, "invalid evidence IDs"):
            _validate_narrative_thesis(response, evidence)
    def test_token_thesis_accepts_missing_data_notes_and_rejects_unsupported_claims(self):
        token_analysis = {
            "metrics": {
                "liquidity_usd": None,
                "holder_accounts_total": None,
            },
            "social_evidence": {"posts": []},
        }
        with self.assertRaisesRegex(SocialAnalysisError, "social or community"):
            _validate_unknown_metrics_and_social(
                {"interpretation": "No social sentiment was measured."},
                token_analysis,
            )
        for statement in (
            "Liquidity data is unavailable; market depth is unassessed.",
            "There is no evidence of observed liquidity in the snapshot.",
        ):
            _validate_unknown_metrics_and_social(
                {"risks": [{"text": statement}]}, token_analysis
            )
        for statement in (
            "Liquidity is unavailable, but liquidity is low.",
            "The token has no liquidity.",
        ):
            with self.subTest(statement=statement):
                with self.assertRaisesRegex(
                    SocialAnalysisError, "treated an unavailable metric"
                ):
                    _validate_unknown_metrics_and_social(
                        {"risks": [{"text": statement}]}, token_analysis
                    )
        _validate_unknown_metrics_and_social(
            {"risks": [{"text": "The narrative lacks a verifiable catalyst."}]},
            token_analysis,
        )

    def test_thesis_request_budget_estimate_reserves_output_tokens(self):
        self.assertEqual(THESIS_MAX_OUTPUT_TOKENS, 7900)
        estimate = _estimate_groq_request_tokens(
            "system prompt",
            {"evidence": {"mint": "verified", "value": "x" * 3000}},
            1400,
        )
        self.assertGreater(estimate["estimated_input_tokens"], 1000)
        self.assertEqual(estimate["max_output_tokens"], 1400)
        self.assertEqual(
            estimate["estimated_total_tokens"],
            estimate["estimated_input_tokens"] + 1400,
        )

    def test_groq_request_can_be_limited_to_one_attempt(self):
        client = Mock()
        client.chat.completions.with_raw_response = None
        client.chat.completions.create.side_effect = RuntimeError("offline")
        with (
            patch("app.social_research._managed_configured_keys", return_value=()),
            self.assertRaisesRegex(SocialAnalysisError, "Groq request failed"),
        ):
            _request_groq_json(
                client,
                "test-model",
                "system",
                {"evidence": {}},
                100,
                max_attempts=1,
                max_key_failovers=0,
                api_key="test-key",
            )
        client.chat.completions.create.assert_called_once()

    def test_token_thesis_accepts_each_confidence_level(self):
        evidence = {
            evidence_id: {"type": "token_metric"}
            for evidence_id in (
                "snapshot:17",
                "snapshot:17:price_usd",
                "snapshot:17:liquidity_usd",
                "snapshot:17:market_cap_usd",
            )
        }
        for level in ("low", "medium", "high"):
            with self.subTest(level=level):
                response = self._token_thesis_response(
                    "snapshot:17:price_usd"
                )
                response["confidence"]["level"] = level
                validated = _validate_token_thesis(response, evidence)
                self.assertEqual(validated["confidence"]["level"], level)
                self.assertEqual(validated["confidence"]["basis"], "")

        response = self._token_thesis_response("snapshot:17:price_usd")
        response["confidence"] = "LOW"
        validated = _validate_token_thesis(response, evidence)
        self.assertEqual(validated["confidence"]["level"], "low")

    def test_token_thesis_normalizes_medium_confidence_alias(self):
        response = self._token_thesis_response("snapshot:17:price_usd")
        response["confidence"]["level"] = " Medium "
        validated = _validate_token_thesis(
            response,
            {
                evidence_id: {"type": "token_metric"}
                for evidence_id in (
                    "snapshot:17",
                    "snapshot:17:price_usd",
                    "snapshot:17:liquidity_usd",
                    "snapshot:17:market_cap_usd",
                )
            },
        )
        self.assertEqual(validated["confidence"]["level"], "medium")

    def test_token_thesis_confidence_accepts_level_string_and_rejects_malformed_types(self):
        evidence = {
            evidence_id: {"type": "token_metric"}
            for evidence_id in (
                "snapshot:17",
                "snapshot:17:price_usd",
                "snapshot:17:liquidity_usd",
                "snapshot:17:market_cap_usd",
            )
        }
        for malformed in (None, [], 1):
            with self.subTest(malformed_type=type(malformed).__name__):
                response = self._token_thesis_response(
                    "snapshot:17:price_usd"
                )
                response["confidence"] = malformed
                with self.assertRaisesRegex(
                    SocialAnalysisError,
                    r"confidence type=.*available keys=.*rejected enum value=",
                ):
                    _validate_token_thesis(response, evidence)

    def test_token_thesis_confidence_requires_level_but_not_basis(self):
        evidence = {
            evidence_id: {"type": "token_metric"}
            for evidence_id in (
                "snapshot:17",
                "snapshot:17:price_usd",
                "snapshot:17:liquidity_usd",
                "snapshot:17:market_cap_usd",
            )
        }
        missing_level = self._token_thesis_response(
            "snapshot:17:price_usd"
        )
        missing_level["confidence"] = {"basis": "Evidence-backed basis."}
        with self.assertRaisesRegex(
            SocialAnalysisError,
            r"available keys=\['basis'\]; rejected enum value=<missing>",
        ):
            _validate_token_thesis(missing_level, evidence)

        missing_basis = self._token_thesis_response(
            "snapshot:17:price_usd"
        )
        missing_basis["confidence"].pop("basis")
        self.assertEqual(
            _validate_token_thesis(missing_basis, evidence)
            ["confidence"]["level"],
            "high",
        )

    def test_token_thesis_confidence_rejects_unknown_enum_value(self):
        response = self._token_thesis_response("snapshot:17:price_usd")
        response["confidence"]["level"] = "certain"
        evidence = {
            evidence_id: {"type": "token_metric"}
            for evidence_id in (
                "snapshot:17:price_usd",
                "snapshot:17:liquidity_usd",
                "snapshot:17:market_cap_usd",
            )
        }
        with self.assertRaisesRegex(
            SocialAnalysisError,
            r"available keys=\['basis', 'level'\]; "
            r"rejected enum value='certain'",
        ):
            _validate_token_thesis(response, evidence)


if __name__ == "__main__":
    unittest.main()
