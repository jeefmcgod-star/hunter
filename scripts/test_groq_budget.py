"""Token budget boundary and evidence-safe compaction tests."""

import unittest
import os
from unittest.mock import patch
from types import SimpleNamespace
import sqlite3
import tempfile
from datetime import datetime, timedelta, timezone

from app import thesis
from app.groq_key_manager import (
    key_id,
    record_quota_observation,
    reserve_model_capacity,
)
from app.db import run_write_transaction
from app.social_research import (
    SocialAnalysisError,
    _groq_error_diagnostics,
    _request_groq_json,
)


class GroqBudgetTests(unittest.TestCase):
    @staticmethod
    def _quota_connection(path=":memory:"):
        connection = sqlite3.connect(path)
        connection.row_factory = sqlite3.Row
        connection.executescript("""
            CREATE TABLE groq_key_rotation_state (
                purpose TEXT PRIMARY KEY,next_key_index INTEGER,updated_at TEXT);
            CREATE TABLE groq_key_health (
                key_id TEXT PRIMARY KEY,organization_id TEXT,cooldown_until TEXT,failure_count INTEGER,
                last_status INTEGER,last_error_type TEXT,updated_at TEXT);
            CREATE TABLE groq_key_quota_state (
                key_id TEXT PRIMARY KEY,cooldown_until TEXT,remaining_tokens INTEGER,
                remaining_requests INTEGER,token_reset_seconds REAL,
                request_reset_seconds REAL,last_status INTEGER,
                last_error_type TEXT,updated_at TEXT);
            CREATE TABLE groq_shared_quota_state (
                quota_scope TEXT PRIMARY KEY,cooldown_until TEXT,
                remaining_tokens INTEGER,remaining_requests INTEGER,
                token_reset_seconds REAL,request_reset_seconds REAL,updated_at TEXT);
            CREATE TABLE groq_model_quota_state (
                key_id TEXT,model TEXT,cooldown_until TEXT,remaining_tokens INTEGER,
                remaining_requests INTEGER,token_reset_seconds REAL,
                request_reset_seconds REAL,updated_at TEXT,limit_tokens INTEGER,
                limit_requests INTEGER,last_prompt_tokens INTEGER,
                last_completion_tokens INTEGER,PRIMARY KEY(key_id,model));
            CREATE TABLE groq_quota_reservations (
                reservation_id TEXT PRIMARY KEY,key_id TEXT,model TEXT,
                reserved_tokens INTEGER,expires_at TEXT,created_at TEXT);
            CREATE TABLE groq_model_request_budget (
                request_id TEXT PRIMARY KEY,key_id TEXT,organization_id TEXT,model TEXT,reserved_tokens INTEGER,
                actual_tokens INTEGER,request_status TEXT,created_at TEXT);
            CREATE TABLE groq_model_rate_limit_state (
                model TEXT PRIMARY KEY,cooldown_until TEXT,updated_at TEXT);
        """)
        return connection

    def test_exhausted_model_quota_skips_key_instead_of_attempting_it(self):
        connection = self._quota_connection()
        key = "fixture-secret-never-logged"
        calls = []
        record_quota_observation(connection, {
            "x-ratelimit-remaining-tokens": "10",
            "x-ratelimit-remaining-requests": "4",
            "x-ratelimit-reset-tokens": "20s",
        }, key, "fixture/model")
        connection.commit()

        class Provider:
            def create(self, **_kwargs):
                calls.append("called")
                return SimpleNamespace(choices=[SimpleNamespace(
                    message=SimpleNamespace(content='{"ok":true}'),
                    finish_reason="stop",
                )], usage=None)

        client = SimpleNamespace(chat=SimpleNamespace(
            completions=Provider()
        ))
        try:
            with patch.dict("os.environ", {"GROQ_API_KEY": key}, clear=True):
                with self.assertRaises(SocialAnalysisError) as caught:
                    _request_groq_json(
                        client, "fixture/model", "system",
                        {"task": "fixture"}, 20,
                        api_key=key, quota_connection=connection,
                    )
            self.assertEqual(
                caught.exception.diagnostics["error_type"],
                "quota_capacity_unavailable",
            )
            self.assertEqual(calls, [])
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM groq_quota_reservations")
                .fetchone()[0],
                0,
            )
        finally:
            connection.close()

    def test_key_scoped_429_fails_over_to_an_independent_account(self):
        connection = self._quota_connection()
        key_one = "fixture-account-one"
        key_two = "fixture-account-two"
        key_three = "fixture-account-three"
        calls = {key_one: 0, key_two: 0, key_three: 0}
        record_quota_observation(connection, {
            "x-ratelimit-remaining-tokens": "1",
            "x-ratelimit-remaining-requests": "0",
            "x-ratelimit-reset-tokens": "30s",
            "x-ratelimit-reset-requests": "30s",
        }, key_two, "fixture/model")
        record_quota_observation(connection, {
            "x-ratelimit-remaining-tokens": "10000",
            "x-ratelimit-remaining-requests": "10",
        }, key_three, "fixture/model")
        connection.commit()

        class RateLimited(Exception):
            status_code = 429
            body = {"error": {"code": "rate_limit_exceeded", "message": "limited"}}
            response = SimpleNamespace(
                status_code=429,
                headers={"retry-after": "30", "x-ratelimit-remaining-tokens": "0"},
            )

        def fake_client(key):
            def create(**_kwargs):
                calls[key] += 1
                if key == key_one:
                    raise RateLimited("limited")
                if key == key_two:
                    return SimpleNamespace(choices=[SimpleNamespace(
                        message=SimpleNamespace(content='{"ok":true}'),
                        finish_reason="stop",
                    )], usage=None)
                return SimpleNamespace(choices=[SimpleNamespace(
                    message=SimpleNamespace(content='{"ok":true}'),
                    finish_reason="stop",
                )], usage=None)
            return SimpleNamespace(chat=SimpleNamespace(
                completions=SimpleNamespace(create=create)
            ))

        try:
            with patch.dict("os.environ", {
                "GROQ_API_KEY": key_one,
                "GROQ_API_KEY_2": key_two,
                "GROQ_API_KEY_3": key_three,
            }, clear=True):
                result = _request_groq_json(
                        fake_client(key_one), "fixture/model", "system",
                        {"task": "fixture"}, 20, api_key=key_one,
                        quota_connection=connection,
                        client_factory=fake_client,
                    )
            self.assertEqual(result, {"ok": True})
            # Key two has an observed zero-request quota; round robin must
            # skip it and fail over to the next eligible independent key.
            self.assertEqual(calls, {key_one: 1, key_two: 0, key_three: 1})
            self.assertIsNone(connection.execute(
                "SELECT cooldown_until FROM groq_model_rate_limit_state "
                "WHERE model='fixture/model'"
            ).fetchone())
            first_key_quota = connection.execute(
                "SELECT cooldown_until FROM groq_model_quota_state WHERE key_id=? AND model=?",
                (key_id(key_one), "fixture/model"),
            ).fetchone()
            self.assertIsNotNone(first_key_quota)
            self.assertNotIn(key_one, repr(first_key_quota))
            self.assertEqual(connection.execute(
                "SELECT COUNT(*) FROM groq_quota_reservations"
            ).fetchone()[0], 0)
        finally:
            connection.close()

    def test_provider_failures_rotate_through_configured_keys_in_order(self):
        connection = self._quota_connection()
        keys = (
            "fixture-first-key",
            "fixture-second-key",
            "fixture-third-key",
        )
        calls = []

        class Unavailable(Exception):
            status_code = 503

        def fake_client(key):
            def create(**_kwargs):
                calls.append(key)
                if key != keys[2]:
                    raise Unavailable("temporarily unavailable")
                return SimpleNamespace(choices=[SimpleNamespace(
                    message=SimpleNamespace(content='{"ok":true}'),
                    finish_reason="stop",
                )], usage=None)
            return SimpleNamespace(chat=SimpleNamespace(
                completions=SimpleNamespace(create=create)
            ))

        try:
            with patch.dict("os.environ", {
                "GROQ_API_KEY": keys[0],
                "GROQ_API_KEY_2": keys[1],
                "GROQ_API_KEY_3": keys[2],
            }, clear=True):
                result = _request_groq_json(
                    fake_client(keys[0]), "fixture/model", "system",
                    {"task": "fixture"}, 20, api_key=keys[0],
                    quota_connection=connection,
                    client_factory=fake_client,
                )
            self.assertEqual(result, {"ok": True})
            self.assertEqual(calls, list(keys))
            self.assertEqual(len(set(calls)), len(keys))
        finally:
            connection.close()

    def test_provider_failover_skips_an_account_already_cooling_down(self):
        connection = self._quota_connection()
        keys = (
            "fixture-rate-limited-key",
            "fixture-cooling-key",
            "fixture-eligible-key",
        )
        cooldown_until = (
            datetime.now(timezone.utc) + timedelta(minutes=5)
        ).isoformat()
        connection.execute(
            """INSERT INTO groq_key_health
            (key_id,cooldown_until,updated_at) VALUES (?,?,?)""",
            (key_id(keys[1]), cooldown_until, datetime.now(timezone.utc).isoformat()),
        )
        connection.commit()
        calls = []

        class RateLimited(Exception):
            status_code = 429
            body = {"error": {"code": "rate_limit_exceeded", "message": "limited"}}
            response = SimpleNamespace(
                status_code=429,
                headers={"retry-after": "30"},
            )

        def fake_client(key):
            def create(**_kwargs):
                calls.append(key)
                if key == keys[0]:
                    raise RateLimited("limited")
                return SimpleNamespace(choices=[SimpleNamespace(
                    message=SimpleNamespace(content='{"ok":true}'),
                    finish_reason="stop",
                )], usage=None)
            return SimpleNamespace(chat=SimpleNamespace(
                completions=SimpleNamespace(create=create)
            ))

        try:
            with patch.dict("os.environ", {
                "GROQ_API_KEY": keys[0],
                "GROQ_API_KEY_2": keys[1],
                "GROQ_API_KEY_3": keys[2],
            }, clear=True):
                result = _request_groq_json(
                    fake_client(keys[0]), "fixture/model", "system",
                    {"task": "fixture"}, 20,
                    api_key=keys[0],
                    quota_connection=connection,
                    client_factory=fake_client,
                )
            self.assertEqual(result, {"ok": True})
            self.assertEqual(calls, [keys[0], keys[2]])
        finally:
            connection.close()

    def test_known_exhausted_key_is_skipped_in_rotation_order(self):
        connection = self._quota_connection()
        key_one = "fixture-exhausted-account"
        key_two = "fixture-available-account"
        record_quota_observation(connection, {
            "x-ratelimit-limit-tokens": "10000",
            "x-ratelimit-remaining-tokens": "1",
            "x-ratelimit-reset-tokens": "25s",
        }, key_one, "fixture/model")
        connection.commit()
        calls = []

        def fake_client(key):
            def create(**_kwargs):
                calls.append(key)
                return SimpleNamespace(choices=[SimpleNamespace(
                    message=SimpleNamespace(content='{"broken":'),
                    finish_reason="stop",
                )], usage=None)
            return SimpleNamespace(chat=SimpleNamespace(
                completions=SimpleNamespace(create=create)
            ))

        try:
            with patch.dict("os.environ", {
                "GROQ_API_KEY": key_one,
                "GROQ_API_KEY_2": key_two,
            }, clear=True):
                with self.assertRaises(SocialAnalysisError) as caught:
                    _request_groq_json(
                        fake_client(key_one), "fixture/model", "system",
                        {"task": "fixture"}, 20, api_key=key_one,
                        quota_connection=connection,
                        client_factory=fake_client,
                        max_attempts=1,
                        allow_json_mode_fallback=False,
                    )
            self.assertEqual(calls, [key_two])
            self.assertEqual(
                caught.exception.diagnostics["key_slots_selected"],
                ["GROQ_API_KEY", "GROQ_API_KEY_2"],
            )
            self.assertEqual(
                caught.exception.diagnostics["key_slots_attempted"],
                ["GROQ_API_KEY_2"],
            )
            self.assertEqual(
                caught.exception.diagnostics["api_key_slot"],
                "GROQ_API_KEY_2",
            )
        finally:
            connection.close()

    def test_bad_request_does_not_fail_over_to_another_key(self):
        connection = self._quota_connection()
        keys = ("fixture-bad-request-key", "fixture-unused-key")
        calls = []

        class BadRequest(Exception):
            status_code = 400
            body = {
                "error": {
                    "type": "invalid_request_error",
                    "code": "invalid_parameter",
                    "message": "Invalid request parameter.",
                }
            }

        def fake_client(key):
            def create(**_kwargs):
                calls.append(key)
                raise BadRequest("bad request")
            return SimpleNamespace(chat=SimpleNamespace(
                completions=SimpleNamespace(create=create)
            ))

        try:
            with patch.dict("os.environ", {
                "GROQ_API_KEY": keys[0],
                "GROQ_API_KEY_2": keys[1],
            }, clear=True):
                with self.assertRaises(SocialAnalysisError) as caught:
                    _request_groq_json(
                        fake_client(keys[0]),
                        "fixture/model",
                        "system",
                        {"task": "fixture"},
                        20,
                        api_key=keys[0],
                        quota_connection=connection,
                        client_factory=fake_client,
                        allow_json_mode_fallback=False,
                    )
            self.assertEqual(calls, [keys[0]])
            self.assertEqual(
                caught.exception.diagnostics["http_status"], 400
            )
            self.assertEqual(
                caught.exception.diagnostics["api_key_slot"], "GROQ_API_KEY"
            )
            self.assertEqual(
                caught.exception.diagnostics["key_slots_attempted"],
                ["GROQ_API_KEY"],
            )
        finally:
            connection.close()

    def test_organization_restricted_key_fails_over_to_independent_account(self):
        connection = self._quota_connection()
        keys = ("fixture-restricted-account", "fixture-independent-account")
        calls = []

        class OrganizationRestricted(Exception):
            status_code = 400
            body = {
                "error": {
                    "type": "invalid_request_error",
                    "code": "organization_restricted",
                    "message": "Organization has been restricted.",
                }
            }

        def fake_client(key):
            def create(**_kwargs):
                calls.append(key)
                if key == keys[0]:
                    raise OrganizationRestricted("restricted")
                return SimpleNamespace(choices=[SimpleNamespace(
                    message=SimpleNamespace(content='{"ok":true}'),
                    finish_reason="stop",
                )], usage=None)
            return SimpleNamespace(chat=SimpleNamespace(
                completions=SimpleNamespace(create=create)
            ))

        try:
            with patch.dict(os.environ, {
                "GROQ_API_KEY": keys[0], "GROQ_API_KEY_2": keys[1],
            }, clear=True):
                result = _request_groq_json(
                    fake_client(keys[0]), "fixture/model", "system",
                    {"task": "fixture"}, 20,
                    api_key=keys[0], quota_connection=connection,
                    client_factory=fake_client, max_attempts=1,
                )
            self.assertEqual(result, {"ok": True})
            self.assertEqual(calls, list(keys))
            cooldown = connection.execute(
                "SELECT cooldown_until FROM groq_key_health WHERE key_id=?",
                (key_id(keys[0]),),
            ).fetchone()[0]
            self.assertIsNotNone(cooldown)
        finally:
            connection.close()

    def test_unidentified_organization_429_fails_over_to_independent_account(self):
        connection = self._quota_connection()
        keys = ("fixture-shared-limited-key", "fixture-unneeded-key")
        calls = []

        class SharedRateLimited(Exception):
            status_code = 429
            body = {
                "error": {
                    "code": "organization_rate_limit_exceeded",
                    "message": "Organization-wide quota exceeded.",
                    "quota_scope": "organization",
                }
            }
            response = SimpleNamespace(
                status_code=429,
                headers={"retry-after": "15"},
            )

        def fake_client(key):
            def create(**_kwargs):
                calls.append(key)
                if key == keys[0]:
                    raise SharedRateLimited("shared rate limit")
                return SimpleNamespace(choices=[SimpleNamespace(
                    message=SimpleNamespace(content='{"ok":true}'),
                    finish_reason="stop",
                )], usage=None)
            return SimpleNamespace(chat=SimpleNamespace(
                completions=SimpleNamespace(create=create)
            ))

        try:
            with patch.dict("os.environ", {
                "GROQ_API_KEY": keys[0],
                "GROQ_API_KEY_2": keys[1],
            }, clear=True):
                result = _request_groq_json(
                    fake_client(keys[0]),
                    "fixture/model",
                    "system",
                    {"task": "fixture"},
                    20,
                    api_key=keys[0],
                    quota_connection=connection,
                    client_factory=fake_client,
                )
            self.assertEqual(result, {"ok": True})
            self.assertEqual(calls, list(keys))
            shared = connection.execute(
                "SELECT cooldown_until FROM groq_shared_quota_state "
                "WHERE quota_scope='groq_unattributed_quota'"
            ).fetchone()
            self.assertIsNone(shared)
        finally:
            connection.close()

    def test_429_fails_over_once_to_another_configured_key(self):
        connection = self._quota_connection()
        keys = ("fixture-limited-key", "fixture-final-key")
        calls = {key: 0 for key in keys}

        class RateLimited(Exception):
            status_code = 429
            body = {
                "error": {
                    "code": "rate_limit_exceeded",
                    "message": "Token rate limit reached.",
                }
            }
            response = SimpleNamespace(
                status_code=429,
                headers={
                    "retry-after": "12",
                    "x-ratelimit-remaining-tokens": "0",
                },
            )

        def fake_client(key):
            def create(**_kwargs):
                calls[key] += 1
                if key == keys[0]:
                    raise RateLimited("limited")
                return SimpleNamespace(choices=[SimpleNamespace(
                    message=SimpleNamespace(content='{"ok":true}'),
                    finish_reason="stop",
                )], usage=None)
            return SimpleNamespace(chat=SimpleNamespace(
                completions=SimpleNamespace(create=create)
            ))

        try:
            with patch.dict("os.environ", {
                "GROQ_API_KEY": keys[0],
                "GROQ_API_KEY_2": keys[1],
            }, clear=True):
                result = _request_groq_json(
                        fake_client(keys[0]),
                        "fixture/model",
                        "system",
                        {"task": "fixture"},
                        20,
                        api_key=keys[0],
                        quota_connection=connection,
                        client_factory=fake_client,
                        max_attempts=1,
                        allow_json_mode_fallback=False,
                    )
            self.assertEqual(result, {"ok": True})
            self.assertEqual(calls, {keys[0]: 1, keys[1]: 1})
        finally:
            connection.close()

    def test_raw_response_quota_headers_and_usage_persist_by_model(self):
        connection = self._quota_connection()
        key = "fixture-response-header-key"

        class RawResponse:
            status_code = 200
            headers = {
                "x-ratelimit-limit-tokens": "12000",
                "x-ratelimit-limit-requests": "30",
                "x-ratelimit-remaining-tokens": "8000",
                "x-ratelimit-remaining-requests": "21",
                "x-ratelimit-reset-tokens": "10s",
                "authorization": "must-not-persist",
            }

            def parse(self):
                return SimpleNamespace(
                    choices=[SimpleNamespace(
                        message=SimpleNamespace(content='{"ok":true}'),
                        finish_reason="stop",
                    )],
                    usage=SimpleNamespace(prompt_tokens=850, completion_tokens=240),
                )

        class RawEndpoint:
            def create(self, **_kwargs):
                return RawResponse()

        class Completions:
            with_raw_response = RawEndpoint()

        try:
            with patch.dict("os.environ", {"GROQ_API_KEY": key}, clear=True):
                result = _request_groq_json(
                    SimpleNamespace(chat=SimpleNamespace(
                        completions=Completions()
                    )),
                    "fixture/model", "system", {"task": "fixture"}, 20,
                    api_key=key, quota_connection=connection,
                )
            self.assertEqual(result, {"ok": True})
            state = connection.execute(
                """SELECT limit_tokens,limit_requests,remaining_tokens,
                          remaining_requests,last_prompt_tokens,last_completion_tokens
                   FROM groq_model_quota_state WHERE key_id=? AND model=?""",
                (key_id(key), "fixture/model"),
            ).fetchone()
            self.assertEqual(tuple(state), (12000, 30, 8000, 21, 850, 240))
            self.assertNotIn(
                "must-not-persist",
                connection.execute(
                    "SELECT * FROM groq_model_quota_state"
                ).fetchone().__repr__(),
            )
        finally:
            connection.close()

    def test_raw_success_quota_is_recorded_even_when_json_output_is_malformed(self):
        connection = self._quota_connection()
        key = "fixture-malformed-response-key"

        class RawResponse:
            status_code = 200
            headers = {
                "x-ratelimit-limit-tokens": "12000",
                "x-ratelimit-remaining-tokens": "8000",
                "x-ratelimit-reset-tokens": "10s",
            }

            def parse(self):
                return SimpleNamespace(
                    choices=[SimpleNamespace(
                        message=SimpleNamespace(content='{"broken":'),
                        finish_reason="length",
                    )],
                    usage=SimpleNamespace(
                        prompt_tokens=850,
                        completion_tokens=240,
                    ),
                )

        class RawEndpoint:
            def create(self, **_kwargs):
                return RawResponse()

        class Completions:
            with_raw_response = RawEndpoint()

        try:
            with patch.dict("os.environ", {"GROQ_API_KEY": key}, clear=True):
                with self.assertRaises(SocialAnalysisError):
                    _request_groq_json(
                        SimpleNamespace(chat=SimpleNamespace(
                            completions=Completions()
                        )),
                        "fixture/model",
                        "system",
                        {"task": "fixture"},
                        20,
                        api_key=key,
                        quota_connection=connection,
                        max_attempts=1,
                        allow_json_mode_fallback=False,
                    )
            state = connection.execute(
                """SELECT remaining_tokens,last_prompt_tokens,
                          last_completion_tokens
                   FROM groq_model_quota_state WHERE key_id=? AND model=?""",
                (key_id(key), "fixture/model"),
            ).fetchone()
            self.assertEqual(tuple(state), (8000, 850, 240))
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM groq_quota_reservations"
                ).fetchone()[0],
                0,
            )
        finally:
            connection.close()

    def test_quota_reservations_are_shared_between_database_connections(self):
        with tempfile.TemporaryDirectory() as directory:
            path = f"{directory}/quota.db"
            first = self._quota_connection(path)
            second = sqlite3.connect(path)
            try:
                record_quota_observation(first, {
                    "x-ratelimit-remaining-tokens": "100",
                    "x-ratelimit-remaining-requests": "4",
                }, "fixture-shared-database-key", "fixture/model")
                first.commit()
                (reservation_id, _), _ = run_write_transaction(
                    first,
                    "reserve_first_connection_capacity",
                    lambda: reserve_model_capacity(
                        first, "fixture-shared-database-key", "fixture/model", 80
                    ),
                    component="groq_quota_test",
                )
                (rejected_id, retry_at), _ = run_write_transaction(
                    second,
                    "reserve_second_connection_capacity",
                    lambda: reserve_model_capacity(
                        second, "fixture-shared-database-key", "fixture/model", 30
                    ),
                    component="groq_quota_test",
                )
                self.assertIsNotNone(reservation_id)
                self.assertIsNone(rejected_id)
                self.assertIsNotNone(retry_at)
                self.assertEqual(
                    second.execute(
                        "SELECT COUNT(*) FROM groq_quota_reservations"
                    ).fetchone()[0],
                    1,
                )
            finally:
                second.close()
                first.close()

    def test_missing_confidence_gets_one_bounded_correction(self):
        response_values = iter([
            '{"confidence":{}}',
            '{"confidence":{"level":"moderate"}}',
        ])

        class Endpoint:
            def __init__(self):
                self.calls = []

            def create(self, **kwargs):
                self.calls.append(kwargs)
                return SimpleNamespace(
                    choices=[SimpleNamespace(
                        message=SimpleNamespace(content=next(response_values)),
                        finish_reason="stop",
                    )],
                    usage=None,
                )

        endpoint = Endpoint()
        client = SimpleNamespace(chat=SimpleNamespace(
            completions=endpoint
        ))
        def validate_confidence(value):
            if value.get("confidence", {}).get("level") not in {
                "low", "moderate", "high"
            }:
                raise ValueError("confidence.level is missing or invalid")

        result = _request_groq_json(
            client, "fixture/model", "system", {"task": "fixture"}, 20,
            output_validator=validate_confidence,
            correction_attempts=1,
        )
        self.assertEqual(result, {"confidence": {"level": "moderate"}})
        self.assertEqual(len(endpoint.calls), 2)

    def test_local_json_parse_failure_records_finish_reason(self):
        client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(
            create=lambda **kwargs: SimpleNamespace(choices=[SimpleNamespace(
                message=SimpleNamespace(content='{"broken":'),
                finish_reason="length",
            )])
        )))
        with self.assertRaises(SocialAnalysisError) as caught:
            _request_groq_json(
                client, "fixture/model", "system", {"task": "fixture"}, 20,
                max_attempts=1,
                allow_json_mode_fallback=False,
            )
        self.assertEqual(caught.exception.diagnostics["local_failure_type"], "json_parse")
        self.assertEqual(caught.exception.diagnostics["finish_reason"], "length")
        self.assertEqual(caught.exception.diagnostics["http_status"], 200)

    def test_invalid_or_truncated_json_gets_one_evidence_bound_correction(self):
        responses = iter([
            ('{"thesis_sentences":[', "length"),
            ('{"thesis_sentences":[]}', "stop"),
        ])

        class Endpoint:
            def __init__(self):
                self.calls = []

            def create(self, **kwargs):
                self.calls.append(kwargs)
                content, finish_reason = next(responses)
                return SimpleNamespace(
                    choices=[SimpleNamespace(
                        message=SimpleNamespace(content=content),
                        finish_reason=finish_reason,
                    )],
                    usage=None,
                )

        endpoint = Endpoint()
        client = SimpleNamespace(chat=SimpleNamespace(
            completions=endpoint
        ))
        result = _request_groq_json(
            client,
            "fixture/model",
            "Return JSON.",
            {
                "task": "Write a concise thesis.",
                "evidence": {
                    "requested_output_schema": {"thesis_sentences": []},
                    "available_evidence": {"snapshot:1": {"type": "snapshot"}},
                },
            },
            700,
            request_stage="token metrics thesis",
            max_attempts=2,
            allow_json_mode_fallback=False,
            correction_attempts=1,
        )

        self.assertEqual(result, {"thesis_sentences": []})
        self.assertEqual(len(endpoint.calls), 2)
        correction_prompt = endpoint.calls[1]["messages"][1]["content"]
        self.assertIn("previous_response", correction_prompt)
        self.assertIn("snapshot:1", correction_prompt)
        self.assertEqual(endpoint.calls[1]["max_tokens"], 700)

    def test_http_400_provider_error_is_sanitized_and_preserved(self):
        class FakeError(Exception):
            status_code = 400
            body = {
                "error": {
                    "type": "invalid_request_error",
                    "code": "json_validate_failed",
                    "message": "Bad schema; authorization: Bearer sensitive-value",
                }
            }
            response = SimpleNamespace(
                status_code=400,
                headers={"x-request-id": "req-123", "authorization": "secret"},
            )

        diagnostics = _groq_error_diagnostics(
            FakeError("bad request"),
            model="fixture/model",
            request_stage="test",
            request_metadata={},
            attempt=1,
        )
        self.assertEqual(diagnostics["provider_code"], "json_validate_failed")
        self.assertIn("Bad schema", diagnostics["provider_message"])
        self.assertNotIn("sensitive-value", str(diagnostics))
        self.assertNotIn("authorization", diagnostics.get("response_headers", {}))

    def test_json_validation_400_uses_existing_json_mode_fallback(self):
        class FakeError(Exception):
            status_code = 400
            body = {"error": {"code": "json_validate_failed", "message": "schema rejected"}}

        class Endpoint:
            def __init__(self):
                self.calls = []

            def create(self, **kwargs):
                self.calls.append(kwargs)
                if len(self.calls) == 1:
                    raise FakeError("bad request")
                return SimpleNamespace(choices=[SimpleNamespace(
                    message=SimpleNamespace(content='{"ok":true}'),
                    finish_reason="stop",
                )], usage=None)

        endpoint = Endpoint()
        result = _request_groq_json(
            SimpleNamespace(chat=SimpleNamespace(completions=endpoint)),
            "fixture/model", "system", {"task": "fixture"}, 20,
            max_attempts=1,
        )
        self.assertEqual(result, {"ok": True})
        self.assertIn("response_format", endpoint.calls[0])
        self.assertNotIn("response_format", endpoint.calls[1])

    def test_gpt_oss_20b_skips_json_mode_from_first_request(self):
        class Endpoint:
            def __init__(self):
                self.calls = []

            def create(self, **kwargs):
                self.calls.append(kwargs)
                return SimpleNamespace(choices=[SimpleNamespace(
                    message=SimpleNamespace(content='{"ok":true}'),
                    finish_reason="stop",
                )], usage=None)

        endpoint = Endpoint()
        result = _request_groq_json(
            SimpleNamespace(chat=SimpleNamespace(completions=endpoint)),
            "openai/gpt-oss-20b",
            "Return a JSON object.",
            {"task": "fixture"},
            100,
        )

        self.assertEqual(result, {"ok": True})
        self.assertEqual(len(endpoint.calls), 1)
        self.assertNotIn("response_format", endpoint.calls[0])

    def test_json_mode_fallback_still_allows_one_local_correction(self):
        class ProviderError(Exception):
            status_code = 400
            body = {
                "error": {
                    "code": "json_validate_failed",
                    "message": "strict JSON mode unsupported",
                },
            }

        class Endpoint:
            def __init__(self):
                self.calls = []

            def create(self, **kwargs):
                self.calls.append(kwargs)
                if len(self.calls) == 1:
                    raise ProviderError("bad response format")
                content = (
                    '{"ok":false}' if len(self.calls) == 2
                    else '{"ok":true}'
                )
                return SimpleNamespace(
                    choices=[SimpleNamespace(
                        message=SimpleNamespace(content=content),
                        finish_reason="stop",
                    )],
                    usage=None,
                )

        endpoint = Endpoint()
        client = SimpleNamespace(
            chat=SimpleNamespace(completions=endpoint)
        )
        validation_calls = 0

        def validate_once(value):
            nonlocal validation_calls
            validation_calls += 1
            if value != {"ok": True}:
                raise ValueError("output did not satisfy the schema")

        with (
            patch("app.social_research._throttle_thesis_request"),
            patch("app.social_research._managed_configured_keys", return_value=()),
            patch.dict(os.environ, {"GROQ_API_KEY": ""}),
        ):
            result = _request_groq_json(
                client,
                "fixture/model",
                "Return a JSON object.",
                {
                    "task": "Generate a thesis.",
                    "evidence": {
                        "requested_output_schema": {"ok": "boolean"},
                        "available_evidence": {"snapshot:1": {"value": 1}},
                    },
                },
                100,
                request_stage="token metrics thesis",
                max_attempts=1,
                correction_attempts=1,
                output_validator=validate_once,
                api_key="",
            )

        self.assertEqual(result, {"ok": True})
        self.assertEqual(validation_calls, 2)
        self.assertIn("response_format", endpoint.calls[0])
        self.assertNotIn("response_format", endpoint.calls[1])
        self.assertNotIn("response_format", endpoint.calls[2])
        self.assertIn(
            "previous_response",
            endpoint.calls[2]["messages"][1]["content"],
        )

    def test_raw_success_headers_and_usage_are_observed_without_network(self):
        observed = []

        class RawResponse:
            headers = {
                "x-ratelimit-limit-requests": "100",
                "x-ratelimit-limit-tokens": "10000",
                "x-ratelimit-remaining-tokens": "321",
                "x-ratelimit-reset-tokens": "1.5s",
                "authorization": "Bearer must-not-log",
            }

            def parse(self):
                return SimpleNamespace(
                    choices=[SimpleNamespace(message=SimpleNamespace(content='{"ok":true}'))],
                    usage=SimpleNamespace(prompt_tokens=12, completion_tokens=4),
                )

        class RawEndpoint:
            def create(self, **kwargs):
                self.call_kwargs = kwargs
                return RawResponse()

        class Endpoint:
            with_raw_response = RawEndpoint()

        client = SimpleNamespace(chat=SimpleNamespace(completions=Endpoint()))
        result = _request_groq_json(
            client, "fixture/model", "system", {"task": "fixture"}, 10,
            quota_observer=observed.append,
        )
        self.assertEqual(result, {"ok": True})
        self.assertEqual(observed, [{
            "x-ratelimit-limit-requests": "100",
            "x-ratelimit-limit-tokens": "10000",
            "x-ratelimit-remaining-tokens": "321",
            "x-ratelimit-reset-tokens": "1.5s",
        }])

    def test_estimate_reserves_output_and_margin(self):
        with patch.object(thesis, "GROQ_TOKEN_ESTIMATE_MARGIN", 1.1):
            budget = thesis._estimate_groq_request_tokens("system", {"x": "a"}, 350)
        self.assertEqual(budget["max_output_tokens"], 350)
        self.assertGreaterEqual(budget["estimated_input_tokens"], 1)
        self.assertEqual(
            budget["estimated_total_tokens"],
            budget["estimated_input_tokens"] + 350,
        )

    def test_fit_just_below_and_at_limit(self):
        request = {"task": "x", "evidence": {"required": "evidence"}}
        estimate = thesis._estimate_groq_request_tokens("s", request, 5)
        for budget_value in (
            estimate["estimated_total_tokens"],
            estimate["estimated_total_tokens"] + 1,
        ):
            with patch.object(thesis, "MAX_THESIS_REQUEST_TOKENS", budget_value):
                fitted, diagnostics = thesis._fit_groq_request(
                    "s", request, 5, stage="test"
                )
            self.assertEqual(fitted, request)
            self.assertLessEqual(diagnostics["estimated_total_tokens"], budget_value)

    def test_fit_uses_remaining_7900_token_budget_for_output(self):
        request = {"task": "x", "evidence": {"required": "evidence"}}
        fitted, diagnostics = thesis._fit_groq_request(
            "s", request, 7900, stage="test", budget_limit=7900
        )
        self.assertEqual(fitted, request)
        self.assertEqual(diagnostics["configured_budget_tokens"], 7900)
        self.assertEqual(diagnostics["requested_max_output_tokens"], 7900)
        self.assertEqual(
            diagnostics["estimated_total_tokens"],
            diagnostics["estimated_input_tokens"]
            + diagnostics["max_output_tokens"],
        )
        self.assertLessEqual(diagnostics["estimated_total_tokens"], 7900)
        self.assertGreater(diagnostics["max_output_tokens"], 1200)

    def test_over_budget_compacts_telemetry_and_keeps_critical_evidence(self):
        request = {
            "task": "x",
            "evidence": {
                "social_posts": [{"text": "exact observed post"}],
                "security_observation": {"mint_authority_active": False},
                "social_collection_coverage": [{
                    "provider": "x", "status": "complete",
                    "attempted_at": "now", "pages": 500,
                    "new_posts": 50, "next_page_pending": True,
                }],
                "x_social_evidence": {
                    "status": "available", "elapsed_ms": 123,
                },
            },
        }
        initial = thesis._estimate_groq_request_tokens("s", request, 5)
        with patch.object(
            thesis, "MAX_THESIS_REQUEST_TOKENS",
            initial["estimated_total_tokens"] - 1,
        ):
            fitted, diagnostics = thesis._fit_groq_request(
                "s", request, 5, stage="test"
            )
        self.assertTrue(diagnostics["compacted"])
        self.assertEqual(
            fitted["evidence"]["social_posts"],
            request["evidence"]["social_posts"],
        )
        self.assertEqual(
            fitted["evidence"]["security_observation"],
            request["evidence"]["security_observation"],
        )
        self.assertEqual(
            fitted["evidence"]["social_collection_coverage"][0]["status"],
            "complete",
        )


if __name__ == "__main__":
    unittest.main()
