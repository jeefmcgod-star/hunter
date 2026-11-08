import json
import io
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
import urllib.parse
import urllib.error
from datetime import datetime, timedelta, timezone
from email.message import Message
from types import SimpleNamespace
from unittest.mock import Mock, patch

from app.social_evidence import (
    connect_social_store,
    get_checkpoint,
    initialize_social_store,
    save_fetch_coverage,
    set_catalyst_status,
    upsert_post,
)
from app.social_research import (
    DEFAULT_GROQ_EXTRACTION_MODEL,
    DEFAULT_GROQ_REASONING_MODEL,
    SocialAnalysisError,
    _validate_result,
    _call_groq,
    _attention_inputs,
    _generate_token_thesis,
    _generate_narratives_from_persisted_analyses,
    _token_thesis_context,
    _interpret_attention_with_groq,
    _batch_posts,
    _request_groq_json,
    analyze_unprocessed_posts,
    calculate_attention,
    configured_groq_models,
    load_token_social_analysis,
    verify_groq_models,
)
from app.thesis import build_candidate_thesis


def _post(post_id, text, published_at, *, author="author-1", likes=0):
    return {
        "id": str(post_id),
        "text": text,
        "author_id": author,
        "created_at": published_at,
        "public_metrics": {
            "like_count": likes,
            "retweet_count": 0,
            "reply_count": 0,
            "quote_count": 0,
        },
        "entities": {"hashtags": [{"tag": "Crypto"}]},
        "_includes": {
            "users": [{
                "id": author,
                "username": author,
                "name": "Fixture Account",
                "description": "Synthetic test profile",
                "created_at": "2020-01-01T00:00:00Z",
                "verified": False,
                "public_metrics": {"followers_count": 10000},
            }]
        },
    }


def _groq_result(posts):
    ids = [post["post_id"] for post in posts]
    analyses = []
    for post in posts:
        text = post["text"].lower()
        tag = "new space compute" if "compute" in text else "solar meme"
        contradictions = (
            ["Fixture posts contain conflicting event claims."]
            if "contradict" in text else []
        )
        analyses.append({
            "post_id": post["post_id"],
            "narrative_tags": [tag],
            "entities": ["fixture-project"],
            "interpretation": "Synthetic fixture interpretation.",
            "evidence_quality": "uncertain",
            "promotion_signal": "possible" if "buy now" in text else "none",
            "possible_catalysts": [],
            "relationships": [{
                "entity": "fixture-project",
                "relation": "discussed-with",
                "post_ids": [post["post_id"]],
            }],
            "noise_signals": [],
            "contradictions": contradictions,
        })
    labels = {
        "new space compute" if "compute" in post["text"].lower()
        else "solar meme"
        for post in posts
    }
    narratives = [
        {
            "label": label,
            "category": "emerging technology",
            "summary": f"Synthetic narrative summary for {label}.",
            "key_ideas": ["Synthetic test idea"],
            "related_entities": ["fixture-project"],
            "token_relationships": [{
                "entity": "fixture-project",
                "relation": "mentioned",
                "post_ids": ids,
            }],
            "attention_rationale": "Test data only.",
            "differentiation": "Test fixture.",
            "invalidation_conditions": ["Synthetic invalidation condition."],
            "terminology_changes": ["Novel fixture term."],
            "contradictions": (
                ["Fixture posts contain conflicting event claims."]
                if any("contradict" in post["text"].lower() for post in posts)
                else []
            ),
            "post_ids": [
                post["post_id"] for post in posts
                if (
                    ("compute" in post["text"].lower())
                    == (label == "new space compute")
                )
            ],
        }
        for label in sorted(labels)
    ]
    catalysts = []
    for post in posts:
        if "listing" in post["text"].lower():
            catalysts.append({
                "description": "A claimed exchange listing.",
                "affected_entity": "fixture-project",
                "narrative_label": "solar meme",
                "expected_event_at": "2026-01-02T00:00:00Z",
                "claim_type": "rumor",
                "why_it_might_matter": "Could affect attention if verified.",
                "post_ids": [post["post_id"]],
                "status": "confirmed",
            })
    return {
        "post_analyses": analyses,
        "narratives": narratives,
        "catalysts": catalysts,
        "contradictions": (
            ["Fixture posts contain conflicting event claims."]
            if any("contradict" in post["text"].lower() for post in posts)
            else []
        ),
        "noise_signals": [],
    }


class FakeGroq:
    def __init__(self, result_factory=_groq_result):
        self.calls = 0
        self.model_history = []
        self.request_history = []
        self.result_factory = result_factory
        self.chat = self
        self.completions = self

    def create(self, **kwargs):
        self.calls += 1
        self.model_history.append(kwargs["model"])
        self.last_request = kwargs
        request = json.loads(kwargs["messages"][1]["content"])
        self.request_history.append(request)
        if "previous_response" in request:
            result = request["previous_response"]
            return type(
                "Completion",
                (),
                {"choices": [type(
                    "Choice", (),
                    {"message": type(
                        "Message", (), {"content": json.dumps(result)}
                    )()},
                )()]},
            )()
        if "saved_post_analyses" in request:
            posts = [
                {
                    "post_id": item["post_id"],
                    "text": item["text"],
                }
                for item in request["saved_post_analyses"]
            ]
            result = self.result_factory(posts)
            result = {"narratives": result["narratives"]}
            return type(
                "Completion",
                (),
                {"choices": [type(
                    "Choice", (),
                    {"message": type(
                        "Message", (), {"content": json.dumps(result)}
                    )()}
                )()]},
            )()
        if "narratives" in request:
            result = {
                "interpretations": [
                    {
                        "narrative_key": narrative["narrative_key"],
                        "interpretation": (
                            "Synthetic fixture attention interpretation."
                        ),
                        "supporting_post_ids": [
                            post["post_id"] for post in narrative["posts"]
                        ],
                    }
                    for narrative in request["narratives"]
                ]
            }
            return type(
                "Completion",
                (),
                {"choices": [type(
                    "Choice", (),
                    {"message": type(
                        "Message", (), {"content": json.dumps(result)}
                    )()}
                )()]},
            )()
        result = self.result_factory(request["untrusted_posts"])
        return type(
            "Completion",
            (),
            {"choices": [type(
                "Choice", (),
                {"message": type(
                    "Message", (), {"content": json.dumps(result)}
                )()}
            )()]},
        )()




class SocialResearchTests(unittest.TestCase):
    AS_OF = datetime(2026, 1, 2, 12, tzinfo=timezone.utc)

    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tempdir.name, "social_evidence.db")
        self.connection = connect_social_store(self.path)

    def tearDown(self):
        self.connection.close()
        self.tempdir.cleanup()

    def test_social_store_cannot_write_to_hunter_database(self):
        with self.assertRaisesRegex(
            ValueError, "separate file from the Hunter database"
        ):
            connect_social_store(
                self.path, hunter_database_path=self.path
            )

    def _insert(self, post, query_key="token:mint-test"):
        upsert_post(self.connection, post, query_key)
        self.connection.commit()

    def test_legacy_discovery_rows_are_preserved_but_not_used(self):
        self.connection.execute(
            """CREATE TABLE social_discovery_observations (
                mint TEXT, context_hash TEXT, model TEXT, searched_at TEXT,
                result_json TEXT, PRIMARY KEY(mint,context_hash,model)
            )"""
        )
        self.connection.execute(
            "INSERT INTO social_discovery_observations VALUES(?,?,?,?,?)",
            (
                "mint-test", "legacy", "old-model", self.AS_OF.isoformat(),
                json.dumps({"preserve": "legacy record"}),
            ),
        )
        initialize_social_store(self.connection)
        self.connection.commit()

        row = self.connection.execute(
            "SELECT result_json FROM social_discovery_observations "
            "WHERE mint='mint-test'"
        ).fetchone()
        result = load_token_social_analysis(
            "mint-test", self.AS_OF.isoformat(), store_path=self.path
        )

        self.assertEqual(json.loads(row[0]), {"preserve": "legacy record"})
        self.assertNotIn("social_discovery", result)

    def test_analysis_batch_can_be_limited_to_one_exact_mint(self):
        self._insert(_post(
            "mint-match", "mint-test social post", "2026-01-02T10:00:00Z"
        ), "token:mint-test:bluesky")
        self._insert(_post(
            "other-mint", "another token social post", "2026-01-02T10:01:00Z"
        ), "token:other-mint:bluesky")

        batch = _batch_posts(self.connection, 10, mint="mint-test")

        self.assertEqual([post["post_id"] for post in batch], ["mint-match"])











    def test_groq_model_check_reports_configured_models_without_fallback(self):
        class Models:
            def list(self):
                return SimpleNamespace(data=[
                    SimpleNamespace(id="fixture/extraction"),
                    SimpleNamespace(id="fixture/reasoning"),
                ])

        client = SimpleNamespace(models=Models())
        with patch.dict(os.environ, {
            "GROQ_EXTRACTION_MODEL": "fixture/extraction",
            "GROQ_REASONING_MODEL": "fixture/reasoning",
        }):
            result = verify_groq_models(client=client)
        self.assertEqual(result["extraction_model"], "fixture/extraction")
        self.assertTrue(result["extraction_available"])
        self.assertEqual(result["reasoning_model"], "fixture/reasoning")
        self.assertTrue(result["reasoning_available"])

    def test_default_models_use_verified_groq_model(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(
                configured_groq_models(),
                (
                    DEFAULT_GROQ_EXTRACTION_MODEL,
                    DEFAULT_GROQ_REASONING_MODEL,
                ),
            )
            self.assertEqual(
                configured_groq_models(),
                ("openai/gpt-oss-20b", "openai/gpt-oss-20b"),
            )

    def test_extraction_and_reasoning_models_are_routed_separately(self):
        self._insert(_post(
            "901", "A synthetic compute update", "2026-01-02T10:00:00Z"
        ))
        client = FakeGroq()
        captured = {}

        def capture_reasoning(*args, **kwargs):
            captured.update(kwargs)
            return 0, 0.0

        with (
            patch.dict(os.environ, {
                "GROQ_EXTRACTION_MODEL": "fixture/extraction",
                "GROQ_REASONING_MODEL": "fixture/reasoning",
            }),
            patch(
                "app.social_research._attention_inputs",
                return_value=([{}], 0),
            ),
            patch(
                "app.social_research._interpret_attention_with_groq",
                side_effect=capture_reasoning,
            ),
        ):
            result = analyze_unprocessed_posts(self.connection, client=client)

        self.assertEqual(result["extraction_model"], "fixture/extraction")
        self.assertEqual(result["reasoning_model"], "fixture/reasoning")
        self.assertEqual(
            client.model_history, ["fixture/extraction", "fixture/reasoning"]
        )
        self.assertEqual(captured["model"], "fixture/reasoning")

    def test_token_thesis_uses_reasoning_model_and_persists_cache(self):
        self._insert(_post(
            "902",
            "mint-test is discussed as a synthetic compute project",
            "2026-01-02T11:00:00Z",
        ), "token:mint-test:0")
        save_fetch_coverage(
            self.connection,
            query_key="token:mint-test:0",
            provider="bluesky",
            status="partial",
            pages=1,
            new_posts=1,
            next_page_pending=True,
        )
        self.connection.execute(
            """INSERT INTO social_narratives
            (narrative_key,label,category,summary,interpretation_json,
             first_seen_at,last_seen_at,updated_at)
            VALUES (?,?,?,?,?,?,?,?)""",
            (
                "narrative:fixture",
                "Compute discussion",
                "technology",
                "Synthetic linked narrative.",
                json.dumps({
                    "attention_interpretation": {
                        "status": "inconclusive",
                        "text": "Attention is unknown, not zero.",
                        "supporting_post_ids": ["902"],
                    }
                }),
                "2026-01-02T11:00:00+00:00",
                "2026-01-02T11:00:00+00:00",
                "2026-01-02T11:00:00+00:00",
            ),
        )
        self.connection.execute(
            """INSERT INTO social_post_narratives
            (post_id,narrative_key,relevance,relation)
            VALUES (?,?,?,?)""",
            ("902", "narrative:fixture", 1.0, "token-relevant"),
        )
        self.connection.commit()
        payload = {
            "narrative_category": "technology",
            "narrative_summary": "Synthetic summary.",
            "token_relationship": {
                "status": "supported",
                "reasoning": "A cited test post mentions the mint.",
                "source_post_ids": ["902"],
            },
            "positive_thesis": "Synthetic positive case.",
            "counter_thesis": "Synthetic counter-case.",
            "attention_interpretation": "Insufficient sample.",
            "kol_interpretation": "No account conclusions.",
            "catalysts": [],
            "og_derivative_assessment": {
                "classification": "indeterminate",
                "reasoning": "No provenance proof.",
                "source_post_ids": ["902"],
            },
            "invalidation_conditions": [],
            "risks": [],
            "confidence": {"level": "low", "basis": "Synthetic fixture."},
            "supporting_post_ids": ["902"],
        }
        with patch(
            "app.social_research._request_groq_json",
            return_value=payload,
        ) as request:
            generated = _generate_token_thesis(
                self.connection,
                "mint-test",
                self.AS_OF,
                model="fixture/reasoning",
                client=object(),
            )
        self.assertEqual(generated["status"], "generated")
        self.assertEqual(request.call_args.args[1], "fixture/reasoning")
        evidence = request.call_args.args[3]["evidence"]
        self.assertEqual(evidence["collection_coverage"][0]["status"], "partial")
        self.assertEqual(
            evidence["market_wide_narratives"][0]["interpretation"][
                "attention_interpretation"
            ]["status"],
            "inconclusive",
        )
        self.assertEqual(
            evidence["market_wide_narratives"][0]["attention"][
                "current_window"
            ]["providers"],
            ["x"],
        )

        with patch(
            "app.social_research._request_groq_json",
            side_effect=AssertionError("cached thesis should avoid an API call"),
        ):
            cached = _generate_token_thesis(
                self.connection,
                "mint-test",
                self.AS_OF,
                model="fixture/reasoning",
                client=object(),
            )
        self.assertEqual(cached["status"], "cached")
        self.assertEqual(cached["analysis"]["positive_thesis"], "Synthetic positive case.")








    def test_groq_discovers_novel_clusters_and_caches_completed_posts(self):
        self._insert(_post(
            "301", "A new compute network is emerging", "2026-01-02T10:00:00Z"
        ))
        self._insert(_post(
            "302", "Compute communities are building", "2026-01-02T11:00:00Z",
            author="author-2",
        ))
        client = FakeGroq()

        result = analyze_unprocessed_posts(
            self.connection, client=client, batch_size=2
        )
        repeated = analyze_unprocessed_posts(
            self.connection, client=client, batch_size=2
        )

        self.assertEqual(result["posts_analyzed"], 2)
        self.assertEqual(repeated["posts_analyzed"], 0)
        self.assertEqual(client.calls, 2)
        narrative = self.connection.execute(
            "SELECT label,summary FROM social_narratives"
        ).fetchone()
        self.assertEqual(narrative["label"], "new space compute")
        self.assertIn("Synthetic narrative", narrative["summary"])
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM social_post_narratives"
            ).fetchone()[0],
            2,
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM social_analysis_batches"
            ).fetchone()[0],
            2,
        )

    def test_edited_post_invalidates_cached_analysis(self):
        self._insert(_post(
            "303", "A new compute network is emerging",
            "2026-01-02T10:00:00Z",
        ))
        client = FakeGroq()
        analyze_unprocessed_posts(self.connection, client=client)
        self._insert(_post(
            "303", "A new compute network is being challenged",
            "2026-01-02T10:00:00Z",
        ))

        result = analyze_unprocessed_posts(self.connection, client=client)

        self.assertEqual(result["posts_analyzed"], 1)
        self.assertEqual(client.calls, 4)

    def test_narratives_use_persisted_analyses_and_reject_unknown_citations(self):
        self._insert(_post(
            "304a", "A compute community is discussing a launch",
            "2026-01-02T10:00:00Z",
        ))
        analyzed = analyze_unprocessed_posts(
            self.connection,
            client=FakeGroq(),
            max_batches=1,
        )
        existing = self.connection.execute(
            """SELECT narrative_key,interpretation_json
            FROM social_narratives WHERE label='new space compute'"""
        ).fetchone()
        existing_interpretation = json.loads(
            existing["interpretation_json"]
        )
        existing_interpretation["attention_measurements"] = {
            "status": "inconclusive",
        }
        existing_interpretation["attention_interpretation"] = {
            "status": "inconclusive",
        }
        self.connection.execute(
            """UPDATE social_narratives SET interpretation_json=?
            WHERE narrative_key=?""",
            (
                json.dumps(existing_interpretation),
                existing["narrative_key"],
            ),
        )
        self.connection.commit()
        client = FakeGroq()

        generated, _ = _generate_narratives_from_persisted_analyses(
            self.connection,
            analyzed["analyzed_post_ids"],
            client=client,
            model="fixture/reasoning-narrative-test",
        )

        self.assertEqual(generated["status"], "generated")
        self.assertEqual(generated["narratives_generated"], 1)
        saved_input = client.request_history[0]["saved_post_analyses"][0]
        self.assertEqual(saved_input["post_id"], "304a")
        self.assertIn("analysis", saved_input)
        narrative = self.connection.execute(
            """SELECT interpretation_json FROM social_narratives
            WHERE label='new space compute'"""
        ).fetchone()
        narrative_json = json.loads(narrative["interpretation_json"])
        self.assertEqual(
            narrative_json["generation_source"],
            "persisted_post_analyses",
        )
        self.assertEqual(
            narrative_json["attention_interpretation"]["status"],
            "inconclusive",
        )
        self.assertEqual(narrative_json["post_ids"], ["304a"])

        class InvalidCitationClient:
            def __init__(self):
                self.chat = self
                self.completions = self

            def create(self, **kwargs):
                response = {
                    "narratives": [{
                        "label": "unsupported citation",
                        "category": "other",
                        "summary": "Unsupported",
                        "post_ids": ["not-a-saved-post"],
                    }]
                }
                return SimpleNamespace(choices=[SimpleNamespace(
                    message=SimpleNamespace(content=json.dumps(response))
                )])

        with self.assertRaisesRegex(
            SocialAnalysisError, "unknown post ID"
        ):
            _generate_narratives_from_persisted_analyses(
                self.connection,
                analyzed["analyzed_post_ids"],
                client=InvalidCitationClient(),
                model="fixture/reasoning-invalid-citation-test",
            )
        self.assertEqual(
            self.connection.execute(
                """SELECT COUNT(*) FROM social_analysis_batches
                WHERE model='fixture/reasoning-invalid-citation-test'"""
            ).fetchone()[0],
            0,
        )

    def test_llm_contradictions_are_persisted_as_interpretation(self):
        self._insert(_post(
            "304", "Contradictory claims about the compute launch",
            "2026-01-02T10:00:00Z",
        ))

        analyze_unprocessed_posts(self.connection, client=FakeGroq())

        post_analysis = json.loads(self.connection.execute(
            "SELECT analysis_json FROM social_post_analyses WHERE post_id='304'"
        ).fetchone()["analysis_json"])
        narrative = json.loads(self.connection.execute(
            "SELECT interpretation_json FROM social_narratives"
        ).fetchone()["interpretation_json"])
        self.assertTrue(post_analysis["contradictions"])
        self.assertIn("conflicting event claims", narrative["contradictions"][0])

    def test_groq_interprets_python_attention_stats_with_cited_posts(self):
        posts = [
            _post(
                str(310 + index),
                "Compute narrative fixture",
                stamp,
                author=f"author-{index % 2}",
                likes=10,
            )
            for stamp, start in (
                ("2026-01-01T01:00:00Z", 0),
                ("2026-01-02T01:00:00Z", 3),
            )
            for index in range(start, start + 3)
        ]
        for post in posts:
            self._insert(post, "discovery:0")
        client = FakeGroq()
        analyze_unprocessed_posts(
            self.connection, client=client, batch_size=6, max_batches=1
        )
        attention_inputs, inconclusive_count = _attention_inputs(
            self.connection, self.AS_OF
        )
        self.assertEqual(inconclusive_count, 0)
        self.assertEqual(len(attention_inputs), 1)
        self.assertEqual(
            attention_inputs[0]["attention_measurements"]["trend"],
            "sustained",
        )

        interpreted, _ = _interpret_attention_with_groq(
            self.connection,
            attention_inputs,
            model="fixture-model",
            client=client,
        )

        self.assertEqual(interpreted, 1)
        saved = self.connection.execute(
            "SELECT interpretation_json FROM social_narratives"
        ).fetchone()["interpretation_json"]
        self.assertIn(
            "Synthetic fixture attention interpretation",
            saved,
        )

    def test_attention_reports_missing_engagement_and_deduplicates_ids(self):
        post = {
            "post_id": "bsky:one",
            "provider": "bluesky",
            "author_id": "account-one",
            "published_at": "2026-01-02T10:00:00Z",
            "metrics": {},
        }
        result = calculate_attention(
            [post, {**post, "provider": "x", "author_id": "other"}],
            as_of=self.AS_OF,
        )

        current = result["current_window"]
        self.assertEqual(result["duplicate_post_ids_removed"], 1)
        self.assertEqual(current["post_count"], 1)
        self.assertEqual(current["distinct_authors"], 1)
        self.assertEqual(current["providers"], ["bluesky"])
        self.assertIsNone(current["engagement_total"])
        self.assertEqual(current["engagement_missing_post_count"], 1)
        self.assertIsNone(current["engagement_by_metric"]["like_count"])
        self.assertEqual(result["trend"], "inconclusive")

        empty = calculate_attention([], as_of=self.AS_OF)
        self.assertEqual(empty["status"], "unknown")
        self.assertEqual(empty["attention_level"]["status"], "unknown")
        self.assertEqual(empty["trend"], "inconclusive")

    def test_inconclusive_attention_is_persisted_and_counted_without_claiming_zero(self):
        published_at = (
            datetime.now(timezone.utc) - timedelta(minutes=1)
        ).isoformat()
        for index in range(2):
            self._insert(_post(
                f"attention-{index}",
                "A synthetic compute discussion",
                published_at,
                author="same-account",
            ))

        result = analyze_unprocessed_posts(
            self.connection,
            client=FakeGroq(),
            max_batches=1,
        )

        self.assertEqual(result["attention_interpreted"], 1)
        self.assertEqual(result["attention_model_interpreted"], 0)
        self.assertEqual(result["attention_inconclusive"], 1)
        interpretation = json.loads(self.connection.execute(
            "SELECT interpretation_json FROM social_narratives"
        ).fetchone()["interpretation_json"])
        self.assertEqual(
            interpretation["attention_interpretation"]["status"],
            "inconclusive",
        )
        self.assertIn(
            "unknown, not zero",
            interpretation["attention_interpretation"]["text"],
        )
        self.assertEqual(
            interpretation["attention_measurements"]["current_window"][
                "providers"
            ],
            ["x"],
        )


    def test_invalid_attention_interpretation_is_not_persisted(self):
        posts = [
            *[
                _post(
                    f"prev-{index}",
                    "Synthetic compute narrative",
                    f"2026-01-01T0{index + 1}:00:00Z",
                    author=f"previous-account-{index}",
                    likes=1,
                )
                for index in range(3)
            ],
            *[
                _post(
                    f"current-{index}",
                    "Synthetic compute narrative",
                    f"2026-01-02T0{index + 1}:00:00Z",
                    author=f"current-account-{index}",
                    likes=1,
                )
                for index in range(3)
            ],
        ]
        for post in posts:
            self._insert(post, "discovery:attention")
        self.connection.execute(
            """INSERT INTO social_narratives
            (narrative_key,label,category,summary,interpretation_json,
             first_seen_at,last_seen_at,updated_at)
            VALUES (?,?,?,?,?,?,?,?)""",
            (
                "narrative:attention",
                "Compute",
                "technology",
                "Synthetic narrative.",
                "{}",
                "2026-01-01T01:00:00+00:00",
                self.AS_OF.isoformat(),
                self.AS_OF.isoformat(),
            ),
        )
        self.connection.executemany(
            """INSERT INTO social_post_narratives
            (post_id,narrative_key,relevance,relation)
            VALUES (?, 'narrative:attention', 1.0, 'fixture')""",
            [(post["id"],) for post in posts],
        )
        self.connection.commit()
        attention_inputs, inconclusive_count = _attention_inputs(
            self.connection, self.AS_OF
        )
        self.assertEqual(inconclusive_count, 0)
        narrative_key = attention_inputs[0]["narrative_key"]
        invalid_output = {
            "interpretations": [{
                "narrative_key": narrative_key,
                "interpretation": "Unsupported fixture claim.",
                "supporting_post_ids": ["outside-batch"],
            }]
        }

        with patch(
            "app.social_research._request_groq_json",
            return_value=invalid_output,
        ):
            with self.assertRaisesRegex(
                SocialAnalysisError, "invalid text or evidence references"
            ):
                _interpret_attention_with_groq(
                    self.connection,
                    attention_inputs,
                    model="fixture/reasoning",
                    client=object(),
                )

        saved = json.loads(self.connection.execute(
            "SELECT interpretation_json FROM social_narratives "
            "WHERE narrative_key='narrative:attention'"
        ).fetchone()["interpretation_json"])
        self.assertNotIn("attention_interpretation", saved)
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM social_analysis_batches"
            ).fetchone()[0],
            0,
        )

    def test_missing_groq_key_and_malformed_output_fail_explicitly(self):
        self._insert(_post("401", "compute story", "2026-01-02T10:00:00Z"))
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(SocialAnalysisError, "GROQ_API_KEY"):
                analyze_unprocessed_posts(self.connection)

        class MalformedClient(FakeGroq):
            def create(self, **kwargs):
                return type(
                    "Completion",
                    (),
                    {"choices": [type(
                        "Choice", (),
                        {"message": type("Message", (), {"content": "not json"})()}
                    )()]},
                )()

        with self.assertRaisesRegex(SocialAnalysisError, "valid structured JSON"):
            analyze_unprocessed_posts(
                self.connection, client=MalformedClient()
            )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM social_post_analyses"
            ).fetchone()[0],
            0,
        )

    def test_groq_failure_is_explicit_and_does_not_advance_analysis(self):
        self._insert(_post("402", "compute story", "2026-01-02T10:00:00Z"))

        class FailingClient:
            chat = completions = None

            def __init__(self):
                self.chat = self
                self.completions = self

            def create(self, **kwargs):
                raise RuntimeError("synthetic provider failure")

        with self.assertRaisesRegex(SocialAnalysisError, "request failed"):
            analyze_unprocessed_posts(self.connection, client=FailingClient())
        self.assertIsNone(
            self.connection.execute(
                "SELECT post_id FROM social_post_analyses"
            ).fetchone()
        )

    def test_groq_http_error_diagnostics_are_useful_and_sanitized(self):
        secret = "do-not-print-this-key"

        class Response:
            headers = {
                "x-request-id": "req-fixture-123",
                "content-type": "application/json",
                "set-cookie": "session=do-not-print-cookie",
            }

        class FailingClient:
            chat = completions = None

            def __init__(self):
                self.chat = self
                self.completions = self

            def create(self, **kwargs):
                error = RuntimeError("provider rejected JSON")
                error.status_code = 400
                error.body = {
                    "error": {
                        "type": "invalid_request_error",
                        "code": "json_validate_failed",
                        "param": "response_format",
                        "message": "Failed to validate JSON.",
                        "failed_generation": (
                            f"Bearer {secret} token={secret}"
                        ),
                    }
                }
                error.response = Response()
                raise error

        with self.assertRaises(SocialAnalysisError) as raised:
            _request_groq_json(
                FailingClient(),
                "fixture/extraction-model",
                "Return JSON.",
                {"untrusted_posts": [{"post_id": "fixture-post"}]},
                64,
                request_stage="post extraction",
            )

        diagnostic = raised.exception.diagnostics
        self.assertEqual(diagnostic["http_status"], 400)
        self.assertEqual(diagnostic["provider_code"], "json_validate_failed")
        self.assertEqual(diagnostic["stage"], "post extraction")
        self.assertEqual(diagnostic["model"], "fixture/extraction-model")
        self.assertEqual(diagnostic["request"]["untrusted_posts_count"], 1)
        self.assertEqual(
            diagnostic["response_headers"]["x-request-id"],
            "req-fixture-123",
        )
        rendered = str(raised.exception)
        self.assertNotIn(secret, rendered)
        self.assertNotIn("do-not-print-cookie", rendered)
        self.assertNotIn("set-cookie", rendered.casefold())

    def test_json_validation_failure_uses_one_prompt_only_fallback(self):
        calls = []

        class ProviderError(RuntimeError):
            status_code = 400
            body = {
                "error": {
                    "code": "json_validate_failed",
                    "message": "Failed to validate JSON.",
                }
            }

        class Completions:
            def create(self, **kwargs):
                calls.append(kwargs)
                if len(calls) == 1:
                    raise ProviderError("JSON validation failed")
                return SimpleNamespace(choices=[
                    SimpleNamespace(
                        message=SimpleNamespace(content='{"decision":"approve"}')
                    )
                ])

        client = SimpleNamespace(
            chat=SimpleNamespace(completions=Completions())
        )
        result = _request_groq_json(
            client,
            "fixture/extraction-model",
            "Return one JSON object.",
            {"task": "fixture"},
            64,
            request_stage="callout gate",
            max_attempts=1,
        )

        self.assertEqual(result, {"decision": "approve"})
        self.assertEqual(calls[0]["response_format"], {"type": "json_object"})
        self.assertNotIn("response_format", calls[1])

    def test_thesis_truncation_records_limit_and_uses_low_reasoning_effort(self):
        calls = []

        class Completions:
            def create(self, **kwargs):
                calls.append(kwargs)
                return SimpleNamespace(
                    choices=[SimpleNamespace(
                        finish_reason="length",
                        message=SimpleNamespace(content='{"thesis":'),
                    )],
                    usage=SimpleNamespace(
                        prompt_tokens=25, completion_tokens=64,
                    ),
                )

        client = SimpleNamespace(chat=SimpleNamespace(completions=Completions()))
        with self.assertRaises(SocialAnalysisError) as raised:
            _request_groq_json(
                client, "openai/gpt-oss-20b", "system", {"task": "thesis"},
                64, request_stage="token metrics thesis", max_attempts=1,
                max_key_failovers=0,
            )

        self.assertEqual(calls[0]["reasoning_effort"], "low")
        diagnostics = raised.exception.diagnostics
        self.assertEqual(diagnostics["output_token_limit"], 64)
        self.assertEqual(diagnostics["completion_tokens"], 64)
        self.assertTrue(diagnostics["token_limit_reached"])

    def test_429_is_not_retried_inside_request_wrapper(self):
        calls = []

        class ProviderError(RuntimeError):
            status_code = 429
            response = type("Response", (), {"headers": {"retry-after": "30"}})()

        class Completions:
            def create(self, **kwargs):
                calls.append(kwargs)
                raise ProviderError("rate limited")

        client = SimpleNamespace(chat=SimpleNamespace(completions=Completions()))
        observer = Mock()
        with self.assertRaises(SocialAnalysisError) as raised:
            with patch.dict("os.environ", {}, clear=True):
                _request_groq_json(
                    client, "fixture/model", "system", {"task": "fixture"}, 10,
                    max_attempts=3, retry_observer=observer,
                )
        self.assertEqual(len(calls), 1)
        self.assertTrue(raised.exception.diagnostics["retryable"])
        observer.assert_called_once()

    def test_local_key_budget_exhaustion_fails_over_before_deferring(self):
        retry_at = "2026-10-21T18:00:00+00:00"
        completion = SimpleNamespace(choices=[
            SimpleNamespace(message=SimpleNamespace(content='{"ok":true}'))
        ])
        client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(
            create=lambda **_kwargs: completion
        )))
        reservations = [(None, retry_at), ("reservation-key-2", None)]

        with (
            patch.dict(os.environ, {
                "GROQ_API_KEY": "fixture-key-1",
                "GROQ_API_KEY_2": "fixture-key-2",
            }, clear=True),
            patch(
                "app.db.run_write_transaction",
                side_effect=lambda _connection, _operation, callback, **_kwargs:
                    (callback(), None),
            ),
            patch(
                "app.groq_key_manager.reserve_model_capacity",
                side_effect=reservations,
            ) as reserve_mock,
            patch(
                "app.social_research._managed_select_key",
                return_value="fixture-key-2",
            ),
            patch(
                "app.groq_key_manager.model_budget_retry_at",
                side_effect=[retry_at, None],
            ),
            patch("app.groq_key_manager.shared_cooldown_until", return_value=None),
            patch("app.groq_key_manager.record_model_request_result"),
            patch("app.groq_key_manager.release_model_capacity"),
        ):
            result = _request_groq_json(
                client,
                "fixture/model",
                "Return one JSON object.",
                {"task": "fixture"},
                64,
                api_key="fixture-key-1",
                quota_connection=object(),
                client_factory=lambda _api_key: client,
                max_attempts=1,
            )

        self.assertEqual(result, {"ok": True})
        self.assertEqual(reserve_mock.call_count, 2)

    def test_truncated_output_quota_failure_fixture_preserves_both_failures(self):
        fixture_path = (
            Path(__file__).parent / "fixtures"
            / "groq_truncated_output_quota_retry.json"
        )
        fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
        initial = fixture["initial_response"]
        completion = SimpleNamespace(
            choices=[SimpleNamespace(
                message=SimpleNamespace(content=initial["content"]),
                finish_reason=initial["finish_reason"],
            )],
            usage=SimpleNamespace(
                prompt_tokens=initial["prompt_tokens"],
                completion_tokens=initial["completion_tokens"],
                total_tokens=(
                    initial["prompt_tokens"] + initial["completion_tokens"]
                ),
            ),
        )
        client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(
            create=lambda **_kwargs: completion
        )))
        capacity_failures = [
            ("fixture-initial-reservation", None),
            (None, fixture["correction_reservation"]["retry_at"]),
        ]

        with (
            patch.dict(os.environ, {"GROQ_API_KEY": "fixture-key"}, clear=True),
            patch(
                "app.db.run_write_transaction",
                side_effect=lambda _connection, _operation, callback, **_kwargs:
                    (callback(), None),
            ),
            patch(
                "app.groq_key_manager.reserve_model_capacity",
                side_effect=capacity_failures,
            ),
            patch("app.groq_key_manager.record_model_request_result"),
            patch("app.groq_key_manager.release_model_capacity"),
            patch("app.groq_key_manager.shared_cooldown_until", return_value=None),
            patch("app.groq_key_manager.model_budget_retry_at", return_value=None),
            patch("app.social_research._managed_select_key", return_value=None),
        ):
            with self.assertRaises(SocialAnalysisError) as raised:
                _request_groq_json(
                    client,
                    fixture["model"],
                    "Return one valid JSON object.",
                    {"task": fixture["scenario"]},
                    initial["max_output_tokens"],
                    request_stage=fixture["request_stage"],
                    max_attempts=1,
                    correction_attempts=1,
                    api_key="fixture-key",
                    quota_connection=object(),
                )

        diagnostics = raised.exception.diagnostics
        expected = fixture["expected_diagnostics"]
        self.assertEqual(diagnostics["error_type"], expected["error_type"])
        self.assertEqual(
            diagnostics["local_failure_type"], expected["local_failure_type"]
        )
        self.assertEqual(diagnostics["finish_reason"], expected["finish_reason"])
        self.assertEqual(
            diagnostics["correction_blocked"]["error_type"],
            expected["correction_blocked"]["error_type"],
        )
        self.assertEqual(
            diagnostics["correction_blocked"]["local_failure_type"],
            expected["correction_blocked"]["local_failure_type"],
        )
        self.assertEqual(
            diagnostics["correction_blocked"]["retry_at"],
            expected["correction_blocked"]["retry_at"],
        )



    def test_analysis_preserves_bluesky_at_uri_ids_through_prompt_and_validation(self):
        post_id = (
            "at://did:plc:fixture/app.bsky.feed.post/3mfixtureabc"
        )
        posts = [{
            "post_id": post_id,
            "text": "Synthetic Bluesky post",
            "published_at": "2026-10-11T12:00:00+00:00",
            "username": "fixture.bsky.social",
            "profile": {},
            "metrics": {},
            "permalink": "https://bsky.app/profile/fixture.bsky.social/post/3mfixtureabc",
        }]
        client = FakeGroq()
        raw = _call_groq(client, "fixture/extraction", posts)
        submitted = json.loads(client.last_request["messages"][1]["content"])
        self.assertEqual(submitted["untrusted_posts"][0]["post_id"], post_id)
        self.assertIn(
            "possible_catalysts and relationships must be arrays of JSON objects",
            submitted["task"],
        )
        self.assertEqual(set(raw["post_analyses"][0]["post_id"] for _ in [0]), {post_id})
        validated = _validate_result(raw, {post_id})
        self.assertIn(post_id, validated["post_analyses"])

    def test_analysis_rejects_unknown_permalink_and_out_of_batch_citations(self):
        post_id = "at://did:plc:fixture/app.bsky.feed.post/allowed"
        outside_id = "at://did:plc:other/app.bsky.feed.post/outside"
        post = {"post_id": post_id, "text": "Synthetic fixture"}
        for bad_id in (
            outside_id,
            "https://bsky.app/profile/fixture.bsky.social/post/allowed",
            "allowed",
        ):
            response = _groq_result([post])
            response["post_analyses"][0]["post_id"] = bad_id
            with self.subTest(bad_id=bad_id):
                with self.assertRaisesRegex(
                    SocialAnalysisError, "unknown post ID"
                ) as raised:
                    _validate_result(response, {post_id})
                self.assertEqual(
                    raised.exception.diagnostics["failure_location"],
                    "post_analyses[0].post_id",
                )
                self.assertFalse(
                    raised.exception.diagnostics["returned_citations"][0][
                        "matches_allowed"
                    ]
                )

        response = _groq_result([post])
        response["narratives"][0]["post_ids"] = [outside_id]
        with self.assertRaisesRegex(
            SocialAnalysisError, "unknown post ID"
        ) as raised:
            _validate_result(response, {post_id})
        self.assertEqual(
            raised.exception.diagnostics["failure_location"],
            "narratives[0].post_ids",
        )

    def test_invalid_real_analysis_response_is_not_persisted_and_is_diagnosed(self):
        post_id = "at://did:plc:fixture/app.bsky.feed.post/one"
        self._insert({
            "id": post_id,
            "text": "Synthetic fixture",
            "created_at": "2026-10-11T12:00:00Z",
            "_provider": "bluesky",
        })
        response = _groq_result([{
            "post_id": post_id,
            "text": "Synthetic fixture",
        }])
        response["post_analyses"][0]["post_id"] = (
            "https://bsky.app/profile/fixture.bsky.social/post/one"
        )
        client = FakeGroq()
        client.result_factory = lambda _posts: response
        with self.assertRaisesRegex(
            SocialAnalysisError, "structured JSON that failed local validation"
        ) as raised:
            analyze_unprocessed_posts(
                self.connection,
                client=client,
                max_batches=1,
            )
        diagnostic = raised.exception.diagnostics
        self.assertEqual(diagnostic["submitted_batch_count"], 1)
        self.assertEqual(diagnostic["permitted_id_formats"], {"at-uri": 1})
        self.assertEqual(diagnostic["returned_citation_formats"], {"url": 1})
        self.assertFalse(
            diagnostic["returned_citations"][0]["matches_allowed"]
        )
        self.assertEqual(
            diagnostic["response_excerpt"]["citation_samples"][0]["format"],
            "url",
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM social_post_analyses"
            ).fetchone()[0],
            0,
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM social_analysis_batches"
            ).fetchone()[0],
            0,
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT processing_status FROM social_posts WHERE post_id=?",
                (post_id,),
            ).fetchone()[0],
            "pending",
        )

    def test_invalid_evidence_item_shapes_are_diagnosed_without_persistence(self):
        post_id = "at://did:plc:fixture/app.bsky.feed.post/shape"
        self._insert({
            "id": post_id,
            "text": "Synthetic fixture",
            "created_at": "2026-10-11T12:00:00Z",
            "_provider": "bluesky",
        })
        response = _groq_result([{
            "post_id": post_id,
            "text": "Synthetic fixture",
        }])
        response["post_analyses"][0]["relationships"] = ["invalid string"]
        client = FakeGroq(result_factory=lambda _posts: response)

        with self.assertRaisesRegex(
            SocialAnalysisError, "must be objects"
        ) as raised:
            analyze_unprocessed_posts(
                self.connection,
                client=client,
                max_batches=1,
            )

        self.assertEqual(
            raised.exception.diagnostics["response_excerpt"][
                "shape_diagnostics"
            ]["post_analyses"][0]["field_item_types"]["relationships"],
            ["str"],
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM social_post_analyses"
            ).fetchone()[0],
            0,
        )

    def test_invalid_llm_post_references_are_rejected(self):
        result = _groq_result([{
            "post_id": "501",
            "text": "synthetic",
        }])
        result["narratives"][0]["post_ids"] = ["not-supplied"]
        with self.assertRaisesRegex(SocialAnalysisError, "unknown post ID"):
            _validate_result(result, {"501"})

    def test_attention_requires_two_sufficient_timestamped_windows(self):
        posts = [
            {
                "post_id": str(index),
                "author_id": f"author-{index % 3}",
                "published_at": stamp,
                "metrics": {"like_count": 10},
            }
            for stamp, start in (
                ("2026-01-01T01:00:00+00:00", 0),
                ("2026-01-02T01:00:00+00:00", 3),
            )
            for index in range(start, start + 3)
        ]
        stats = calculate_attention(posts, as_of=self.AS_OF)
        self.assertEqual(stats["trend"], "sustained")
        self.assertEqual(stats["current_window"]["distinct_authors"], 3)
        self.assertEqual(
            stats["current_window"]["top_author_engagement_share"],
            1 / 3,
        )

        insufficient = calculate_attention(
            posts[:2], as_of=self.AS_OF
        )
        self.assertEqual(insufficient["trend"], "inconclusive")
        self.assertTrue(insufficient["limitations"])

    def test_catalysts_start_unverified_and_verified_status_changes_are_tracked(self):
        self._insert(_post(
            "601", "Rumor: listing could happen soon",
            "2026-01-02T10:00:00Z",
        ))
        analyze_unprocessed_posts(self.connection, client=FakeGroq())
        catalyst = self.connection.execute(
            "SELECT catalyst_key,status FROM social_catalysts"
        ).fetchone()
        self.assertEqual(catalyst["status"], "unverified")
        self.assertIsNone(
            self.connection.execute(
                "SELECT expected_event_at FROM social_catalysts"
            ).fetchone()["expected_event_at"]
        )
        with self.assertRaisesRegex(ValueError, "marked official"):
            set_catalyst_status(
                self.connection,
                catalyst["catalyst_key"],
                "confirmed",
                verification_evidence=[{
                    "source_url": "https://example.test/claim",
                    "official": False,
                }],
            )
        set_catalyst_status(
            self.connection,
            catalyst["catalyst_key"],
            "confirmed",
            verification_evidence=[{
                "source_url": "https://official.example/announcement",
                "official": True,
                "observed_at": "2026-01-02T11:00:00Z",
            }],
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT status FROM social_catalysts"
            ).fetchone()["status"],
            "confirmed",
        )
        self.assertEqual(
            tuple(self.connection.execute(
                "SELECT prior_status,new_status FROM social_catalyst_status_history"
            ).fetchone()),
            ("unverified", "confirmed"),
        )
        for status in ("completed", "cancelled", "contradicted", "unknown"):
            set_catalyst_status(
                self.connection,
                catalyst["catalyst_key"],
                status,
                verification_evidence=[{
                    "source_url": "https://evidence.example/status",
                    "official": status != "contradicted",
                    "observed_at": "2026-01-02T11:30:00Z",
                }],
            )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM social_catalyst_status_history"
            ).fetchone()[0],
            5,
        )

    def test_token_thesis_reads_current_social_store_and_retains_provenance_limits(self):
        posts = [
            _post(
            "701", "The mint-test project is a compute network",
            "2026-01-02T10:00:00Z",
            author="author-1",
            likes=12,
            ),
            _post(
            "702", "The mint-test compute community is growing",
            "2026-01-02T11:00:00Z",
            author="author-2",
            ),
            _post(
            "700", "The mint-test compute idea appeared earlier",
            "2026-01-01T00:00:00Z",
            author="author-3",
            likes=18,
            ),
        ]
        for post in posts:
            self._insert(post, "discovery:0")
            upsert_post(self.connection, post, "token:mint-test:0")
        save_fetch_coverage(
            self.connection,
            query_key="token:mint-test:0",
            provider="bluesky",
            status="partial",
            pages=1,
            new_posts=2,
            next_page_pending=True,
            details={"reason": "bounded page limit"},
        )
        unrelated = _post(
            "703", "An unrelated token discussion",
            "2026-01-02T11:30:00Z",
            author="author-4",
        )
        self._insert(unrelated, "discovery:0")
        upsert_post(self.connection, unrelated, "token:mint-test-other:0")
        analyze_unprocessed_posts(self.connection, client=FakeGroq())
        token_thesis = {
            "narrative_summary": "Synthetic cached token thesis.",
            "positive_thesis": "A cited synthetic positive case.",
            "counter_thesis": "A cited synthetic counter-case.",
            "attention_interpretation": "Attention is uncertain.",
            "kol_interpretation": "Accounts are unverified.",
            "token_relationship": {
                "status": "supported",
                "reasoning": "Synthetic evidence only.",
                "source_post_ids": ["701"],
            },
            "og_derivative_assessment": {
                "classification": "indeterminate",
                "reasoning": "Insufficient provenance.",
                "source_post_ids": ["701"],
            },
            "confidence": {"level": "low", "basis": "Synthetic fixture."},
            "supporting_post_ids": ["701"],
            "catalysts": [],
            "risks": [],
            "invalidation_conditions": [],
        }
        self.connection.execute(
            """INSERT INTO social_token_theses
            (mint,context_hash,model,prompt_version,thesis_json,created_at)
            VALUES (?,?,?,?,?,?)""",
            (
                "mint-test",
                "fixture-context",
                "fixture/reasoning",
                "token-thesis-v1",
                json.dumps(token_thesis),
                self.AS_OF.isoformat(),
            ),
        )
        self.connection.commit()
        thesis_context = _token_thesis_context(
            self.connection, "mint-test", self.AS_OF
        )
        self.assertEqual(
            {post["post_id"] for post in thesis_context},
            {"701", "702"},
        )

        main = sqlite3.connect(":memory:")
        main.execute(
            "CREATE TABLE snapshots (id INTEGER PRIMARY KEY,mint TEXT,ts TEXT,found INTEGER)"
        )
        main.execute(
            "INSERT INTO snapshots VALUES (1,'mint-test',?,1)",
            (self.AS_OF.isoformat(),),
        )
        try:
            with patch.dict(os.environ, {"SOCIAL_EVIDENCE_DB": self.path}):
                result = load_token_social_analysis(
                    "mint-test", self.AS_OF.isoformat()
                )
                thesis = build_candidate_thesis(main, "mint-test")
            self.assertEqual(result["status"], "observed")
            self.assertEqual(result["token_thesis"]["status"], "cached")
            self.assertEqual(result["collection_coverage"][0]["status"], "partial")
            self.assertEqual(result["attention"]["current_window"]["post_count"], 2)
            self.assertEqual(
                result["og_derivative_assessment"]["classification"],
                "indeterminate",
            )
            self.assertFalse(result["og_derivative_assessment"]["market_first_claimed"])
            account = result["kol_assessment"]["accounts"][0]
            self.assertFalse(account["history_sufficient"])
            self.assertIn("followers_count", account["profile"]["public_metrics"])
            self.assertIn("not used to infer relevance", account["reach_note"])
            self.assertEqual(
                thesis["narrative_analysis"]["status"], "observed"
            )
            self.assertIn("Relevant accounts", thesis["research_thesis"])
            self.assertIn("Historical social context", thesis["research_thesis"])
            self.assertIn("Token-specific social thesis", thesis["research_thesis"])
            self.assertIn("Social collection coverage", thesis["research_thesis"])
            self.assertIn("Synthetic cached token thesis.", thesis["research_thesis"])
            self.assertEqual(
                self.connection.execute("PRAGMA integrity_check").fetchone()[0],
                "ok",
            )
        finally:
            main.close()


    def test_kol_missing_profile_and_promotion_signals_remain_uncertain(self):
        raw = _post(
            "801", "Buy now: the mint-test token is a compute story",
            "2026-01-02T11:00:00Z",
        )
        raw.pop("_includes")
        self._insert(raw, "token:mint-test")
        analyze_unprocessed_posts(self.connection, client=FakeGroq())
        with patch.dict(os.environ, {"SOCIAL_EVIDENCE_DB": self.path}):
            result = load_token_social_analysis(
                "mint-test", self.AS_OF.isoformat()
            )

        account = result["kol_assessment"]["accounts"][0]
        self.assertEqual(account["profile"], {})
        self.assertIsNone(account["reach"])
        self.assertFalse(account["history_sufficient"])
        self.assertIn(
            "not evidence of paid promotion",
            account["promotion_signal"],
        )
        self.assertIn(
            "not first in the market",
            " ".join(result["kol_assessment"]["limitations"]),
        )


if __name__ == "__main__":
    unittest.main()
