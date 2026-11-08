"""Focused unit tests for shared Groq quota and key selection bookkeeping."""

import os
import sqlite3
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from app.groq_key_manager import (
    SHARED_QUOTA_SCOPE,
    key_id,
    _model_budget_limits,
    record_failure,
    record_model_request_result,
    record_quota_observation,
    next_eligible_at,
    select_key,
    reserve_model_capacity,
    release_model_capacity,
    _header,
)


def memory_db():
    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE groq_key_rotation_state (purpose TEXT PRIMARY KEY,next_key_index INTEGER,updated_at TEXT)")
    connection.execute("CREATE TABLE groq_key_health (key_id TEXT PRIMARY KEY,organization_id TEXT,cooldown_until TEXT,failure_count INTEGER DEFAULT 0,last_status INTEGER,last_error_type TEXT,updated_at TEXT)")
    connection.execute("CREATE TABLE groq_key_quota_state (key_id TEXT PRIMARY KEY,cooldown_until TEXT,remaining_tokens INTEGER,remaining_requests INTEGER,token_reset_seconds REAL,request_reset_seconds REAL,last_status INTEGER,last_error_type TEXT,updated_at TEXT)")
    connection.execute("CREATE TABLE groq_shared_quota_state (quota_scope TEXT PRIMARY KEY,cooldown_until TEXT,remaining_tokens INTEGER,remaining_requests INTEGER,token_reset_seconds REAL,request_reset_seconds REAL,updated_at TEXT)")
    connection.execute("CREATE TABLE groq_model_quota_state (key_id TEXT,model TEXT,cooldown_until TEXT,remaining_tokens INTEGER,remaining_requests INTEGER,token_reset_seconds REAL,request_reset_seconds REAL,updated_at TEXT,limit_tokens INTEGER,limit_requests INTEGER,last_prompt_tokens INTEGER,last_completion_tokens INTEGER,PRIMARY KEY(key_id,model))")
    connection.execute("CREATE TABLE groq_quota_reservations (reservation_id TEXT PRIMARY KEY,key_id TEXT,model TEXT,reserved_tokens INTEGER,expires_at TEXT,created_at TEXT)")
    connection.execute("CREATE TABLE groq_model_request_budget (request_id TEXT PRIMARY KEY,key_id TEXT,organization_id TEXT,model TEXT,reserved_tokens INTEGER,actual_tokens INTEGER,request_status TEXT,created_at TEXT)")
    connection.execute("CREATE TABLE groq_model_rate_limit_state (model TEXT PRIMARY KEY,cooldown_until TEXT,updated_at TEXT)")
    return connection


class GroqKeyManagerTests(unittest.TestCase):
    def setUp(self):
        self.connection = memory_db()
        self.env = patch.dict(os.environ, {
            "GROQ_API_KEY": "secret-one",
            "GROQ_API_KEY_2": "secret-two",
            "GROQ_API_KEY_3": "secret-three",
            "GROQ_API_KEY_4": "secret-four",
            "GROQ_API_KEY_5": "secret-five",
            "GROQ_API_KEY_6": "secret-six",
            "GROQ_API_KEY_7": "secret-seven",
            "GROQ_API_KEY_8": "secret-eight",
            "GROQ_API_KEY_9": "secret-nine",
        }, clear=True)
        self.env.start()

    def tearDown(self):
        self.env.stop()
        self.connection.close()

    def test_round_robin_uses_distinct_keys(self):
        selected = [select_key(self.connection, "gate") for _ in range(10)]
        self.assertEqual(
            selected,
            [f"secret-{name}" for name in (
                "one", "two", "three", "four", "five", "six", "seven",
                "eight", "nine", "one",
            )],
        )

    def test_duplicate_key_values_are_only_selected_once(self):
        with patch.dict(os.environ, {
            "GROQ_API_KEY": "same-key",
            "GROQ_API_KEY_2": "same-key",
            "GROQ_API_KEY_9": "last-key",
        }, clear=True):
            self.assertEqual(select_key(self.connection, "dedupe"), "same-key")
            self.assertEqual(select_key(self.connection, "dedupe"), "last-key")
            self.assertEqual(select_key(self.connection, "dedupe"), "same-key")

    def test_401_records_key_health_without_changing_rotation_order(self):
        self.assertEqual(select_key(self.connection, "gate"), "secret-one")
        record_failure(self.connection, "secret-one", {
            "http_status": 401, "error_type": "AuthenticationError",
        })
        self.assertEqual(select_key(self.connection, "gate"), "secret-two")
        row = self.connection.execute(
            "SELECT key_id FROM groq_key_health"
        ).fetchone()
        self.assertEqual(row[0], key_id("secret-one"))
        self.assertNotIn("secret-one", row[0])

    def test_organization_restricted_account_is_cooled_and_others_remain_eligible(self):
        record_failure(self.connection, "secret-one", {
            "http_status": 400,
            "provider_code": "organization_restricted",
            "provider_message": "Organization has been restricted.",
            "error_type": "BadRequestError",
        }, "model-a")
        self.assertEqual(
            select_key(
                self.connection, "gate", model="model-a",
                estimated_tokens=100,
            ),
            "secret-two",
        )
        row = self.connection.execute(
            "SELECT last_status,last_error_type,cooldown_until FROM groq_key_health WHERE key_id=?",
            (key_id("secret-one"),),
        ).fetchone()
        self.assertEqual(row[0:2], (400, "organization_restricted"))
        self.assertIsNotNone(row[2])
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM groq_model_rate_limit_state"
            ).fetchone()[0],
            0,
        )

    def test_429_records_key_quota_without_changing_rotation_order(self):
        record_failure(self.connection, "secret-one", {
            "http_status": 429, "attempt": 1,
            "response_headers": {
                "retry-after": "4",
                "x-ratelimit-reset-tokens": "6s",
                "x-ratelimit-remaining-tokens": "0",
            },
        })
        row = self.connection.execute(
            "SELECT key_id,cooldown_until,remaining_tokens FROM groq_key_quota_state"
        ).fetchone()
        self.assertEqual(row[0], key_id("secret-one"))
        self.assertEqual(row[2], 0)
        self.assertIsNotNone(row[1])
        self.assertEqual(select_key(self.connection, "thesis"), "secret-one")
        self.assertEqual(select_key(self.connection, "thesis"), "secret-two")
        self.assertEqual(self.connection.execute(
            "SELECT COUNT(*) FROM groq_shared_quota_state"
        ).fetchone()[0], 0)

    def test_missing_retry_after_records_cooldown_without_blocking_rotation(self):
        record_failure(self.connection, "secret-one", {
            "http_status": 429, "attempt": 99, "response_headers": {},
        })
        self.assertEqual(select_key(self.connection, "gate"), "secret-one")
        self.assertEqual(select_key(self.connection, "gate"), "secret-two")
        expired = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
        self.connection.execute(
            "UPDATE groq_key_quota_state SET cooldown_until=? WHERE key_id=?",
            (expired, key_id("secret-one")),
        )
        self.assertEqual(select_key(self.connection, "gate"), "secret-three")

    def test_all_key_cooldowns_report_next_expiry(self):
        for key in (
            "secret-one", "secret-two", "secret-three", "secret-four",
            "secret-five", "secret-six", "secret-seven", "secret-eight",
            "secret-nine",
        ):
            record_failure(self.connection, key, {
                "http_status": 401, "error_type": "AuthenticationError",
            })
        self.assertEqual(select_key(self.connection, "gate"), "secret-one")
        self.assertIsNotNone(next_eligible_at(self.connection))

    def test_unknown_status_does_not_invent_quota_state(self):
        record_failure(self.connection, "secret-one", {"http_status": 404})
        self.assertEqual(
            self.connection.execute("SELECT COUNT(*) FROM groq_shared_quota_state").fetchone()[0],
            0,
        )

    def test_success_headers_store_observed_quota_without_key_values(self):
        record_quota_observation(self.connection, {
            "x-ratelimit-remaining-tokens": "0",
            "x-ratelimit-reset-tokens": "2.5s",
            "x-ratelimit-remaining-requests": "42",
        }, "secret-one")
        row = self.connection.execute(
            "SELECT cooldown_until,remaining_tokens,remaining_requests,token_reset_seconds FROM groq_key_quota_state WHERE key_id=?",
            (key_id("secret-one"),),
        ).fetchone()
        self.assertIsNotNone(row[0])
        self.assertEqual(row[1:], (0, 42, 2.5))

    def test_model_quota_stores_limits_remaining_and_recent_token_usage(self):
        record_quota_observation(self.connection, {
            "x-ratelimit-limit-tokens": "12000",
            "x-ratelimit-limit-requests": "30",
            "x-ratelimit-remaining-tokens": "8000",
            "x-ratelimit-remaining-requests": "21",
            "x-ratelimit-reset-tokens": "10s",
        }, "secret-one", "model-a", {
            "prompt_tokens": 850,
            "completion_tokens": 240,
        })
        row = self.connection.execute(
            """SELECT limit_tokens,limit_requests,remaining_tokens,
                      remaining_requests,last_prompt_tokens,last_completion_tokens
               FROM groq_model_quota_state WHERE key_id=? AND model=?""",
            (key_id("secret-one"), "model-a"),
        ).fetchone()
        self.assertEqual(row, (12000, 30, 8000, 21, 850, 240))

    def test_compound_provider_reset_header_is_parsed(self):
        self.assertEqual(
            _header({"x-ratelimit-reset-tokens": "1m 30.5s"},
                    "x-ratelimit-reset-tokens"),
            90.5,
        )

    def test_call_stages_share_one_round_robin_key_pool(self):
        self.assertEqual(select_key(self.connection, "pre_callout_gate"), "secret-one")
        self.assertEqual(select_key(self.connection, "thesis"), "secret-two")
        purposes = self.connection.execute(
            "SELECT purpose FROM groq_key_rotation_state"
        ).fetchall()
        self.assertEqual(purposes, [("configured_api_key_pool",)])

    def test_quota_reservations_prevent_concurrent_overcommit_per_key_model(self):
        record_quota_observation(self.connection, {
            "x-ratelimit-remaining-tokens": "100",
            "x-ratelimit-remaining-requests": "3",
            "x-ratelimit-reset-tokens": "12s",
            "x-ratelimit-reset-requests": "1m",
        }, "secret-one", "model-a")
        first, _ = reserve_model_capacity(
            self.connection, "secret-one", "model-a", 70
        )
        second, retry_at = reserve_model_capacity(
            self.connection, "secret-one", "model-a", 40
        )
        other_model, _ = reserve_model_capacity(
            self.connection, "secret-one", "model-b", 40
        )
        self.assertIsNotNone(first)
        self.assertIsNone(second)
        self.assertIsNotNone(retry_at)
        self.assertIsNotNone(other_model)
        release_model_capacity(self.connection, first)
        recovered, _ = reserve_model_capacity(
            self.connection, "secret-one", "model-a", 40
        )
        self.assertIsNotNone(recovered)

    def test_model_budget_is_independent_per_key_after_reservation_release(self):
        with patch.dict(os.environ, {
            "GROQ_RPM_LIMIT": "2",
            "GROQ_TPM_LIMIT": "100",
            "GROQ_RPD_LIMIT": "20",
            "GROQ_TPD_LIMIT": "1000",
            "GROQ_QUOTA_HEADROOM": "1",
        }):
            first, retry_at = reserve_model_capacity(
                self.connection, "secret-one", "model-a", 40
            )
            self.assertIsNotNone(first)
            self.assertIsNone(retry_at)
            record_model_request_result(
                self.connection, first, actual_tokens=30
            )
            release_model_capacity(self.connection, first)

            second, retry_at = reserve_model_capacity(
                self.connection, "secret-two", "model-a", 40
            )
            self.assertIsNotNone(second)
            self.assertIsNone(retry_at)
            record_model_request_result(
                self.connection, second, actual_tokens=35
            )
            release_model_capacity(self.connection, second)

            independent, retry_at = reserve_model_capacity(
                self.connection, "secret-three", "model-a", 10
            )

        self.assertIsNotNone(independent)
        self.assertIsNone(retry_at)
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM groq_model_request_budget "
                "WHERE model='model-a'"
            ).fetchone()[0],
            3,
        )

    def test_default_shared_budget_uses_user_safe_ceilings_without_haircut(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(_model_budget_limits(), {
                "GROQ_RPM_LIMIT": 29,
                "GROQ_TPM_LIMIT": 7900,
                "GROQ_RPD_LIMIT": 1000,
                "GROQ_TPD_LIMIT": 199999,
            })

    def test_daily_request_limit_is_independent_per_key(self):
        with patch.dict(os.environ, {
            "GROQ_RPM_LIMIT": "100",
            "GROQ_TPM_LIMIT": "10000",
            "GROQ_RPD_LIMIT": "1",
            "GROQ_TPD_LIMIT": "10000",
            "GROQ_QUOTA_HEADROOM": "1",
        }):
            first, _ = reserve_model_capacity(
                self.connection, "secret-one", "model-a", 10
            )
            record_model_request_result(
                self.connection, first, actual_tokens=8
            )
            release_model_capacity(self.connection, first)
            second, retry_at = reserve_model_capacity(
                self.connection, "secret-two", "model-a", 10
            )

        self.assertIsNotNone(second)
        self.assertIsNone(retry_at)

    def test_minute_and_daily_token_limits_are_independent_per_key(self):
        with patch.dict(os.environ, {
            "GROQ_RPM_LIMIT": "100",
            "GROQ_TPM_LIMIT": "100",
            "GROQ_RPD_LIMIT": "100",
            "GROQ_TPD_LIMIT": "100",
            "GROQ_QUOTA_HEADROOM": "1",
        }):
            first, _ = reserve_model_capacity(
                self.connection, "secret-one", "minute-model", 80
            )
            record_model_request_result(
                self.connection, first, actual_tokens=60
            )
            release_model_capacity(self.connection, first)
            minute_blocked, minute_retry = reserve_model_capacity(
                self.connection, "secret-two", "minute-model", 41
            )

            daily_first, _ = reserve_model_capacity(
                self.connection, "secret-one", "daily-model", 80
            )
            record_model_request_result(
                self.connection, daily_first, actual_tokens=70
            )
            release_model_capacity(self.connection, daily_first)
            daily_blocked, daily_retry = reserve_model_capacity(
                self.connection, "secret-two", "daily-model", 31
            )

        self.assertIsNotNone(minute_blocked)
        self.assertIsNone(minute_retry)
        self.assertIsNotNone(daily_blocked)
        self.assertIsNone(daily_retry)

    def test_same_key_budget_remains_enforced(self):
        with patch.dict(os.environ, {
            "GROQ_RPM_LIMIT": "100",
            "GROQ_TPM_LIMIT": "100",
            "GROQ_RPD_LIMIT": "100",
            "GROQ_TPD_LIMIT": "100",
            "GROQ_QUOTA_HEADROOM": "1",
        }):
            first, _ = reserve_model_capacity(
                self.connection, "secret-one", "same-key-model", 80
            )
            record_model_request_result(
                self.connection, first, actual_tokens=80
            )
            release_model_capacity(self.connection, first)
            blocked, retry_at = reserve_model_capacity(
                self.connection, "secret-one", "same-key-model", 30
            )
        self.assertIsNone(blocked)
        self.assertIsNotNone(retry_at)

    def test_known_organization_shares_budget_across_mapped_keys(self):
        with patch.dict(os.environ, {
            "GROQ_RPM_LIMIT": "100",
            "GROQ_TPM_LIMIT": "100",
            "GROQ_RPD_LIMIT": "100",
            "GROQ_TPD_LIMIT": "100",
            "GROQ_QUOTA_HEADROOM": "1",
        }):
            first, _ = reserve_model_capacity(
                self.connection, "secret-one", "org-model", 80
            )
            self.connection.execute(
                "INSERT INTO groq_key_health (key_id,organization_id,updated_at) "
                "VALUES (?,?,?)",
                (key_id("secret-one"), "org-a1b2", datetime.now(timezone.utc).isoformat()),
            )
            self.connection.execute(
                "UPDATE groq_model_request_budget SET organization_id='org-a1b2' "
                "WHERE key_id=?",
                (key_id("secret-one"),),
            )
            self.connection.execute(
                "INSERT INTO groq_key_health (key_id,organization_id,updated_at) "
                "VALUES (?,?,?)",
                (key_id("secret-two"), "org-a1b2", datetime.now(timezone.utc).isoformat()),
            )
            record_model_request_result(
                self.connection, first, actual_tokens=80
            )
            release_model_capacity(self.connection, first)
            second, retry_at = reserve_model_capacity(
                self.connection, "secret-two", "org-model", 30
            )
        self.assertIsNone(second)
        self.assertIsNotNone(retry_at)

    def test_key_scoped_429_does_not_create_model_wide_cooldown(self):
        record_failure(self.connection, "secret-one", {
            "http_status": 429,
            "response_headers": {"retry-after": "20"},
        }, "model-a")
        self.assertEqual(
            select_key(self.connection, "test", model="model-a"),
            "secret-two",
        )
        self.assertEqual(
            select_key(self.connection, "test", model="model-b"),
            "secret-three",
        )
        self.assertEqual(self.connection.execute(
            "SELECT COUNT(*) FROM groq_model_rate_limit_state"
        ).fetchone()[0], 0)

    def test_unidentified_organization_429_stays_scoped_to_request_key(self):
        record_failure(self.connection, "secret-one", {
            "http_status": 429,
            "provider_code": "organization_rate_limit_exceeded",
            "response_headers": {"retry-after": "30"},
        }, "model-a")
        self.assertEqual(
            select_key(self.connection, "test", model="model-a"),
            "secret-two",
        )
        self.assertEqual(
            select_key(self.connection, "test", model="model-a"),
            "secret-three",
        )
        self.assertEqual(self.connection.execute(
            "SELECT COUNT(*) FROM groq_shared_quota_state"
        ).fetchone()[0], 0)

    def test_identified_organization_429_cools_only_mapped_account_keys(self):
        self.connection.execute(
            """INSERT INTO groq_key_health
            (key_id,organization_id,updated_at) VALUES (?,?,?)""",
            (key_id("secret-two"), "org_12345", datetime.now(timezone.utc).isoformat()),
        )
        record_failure(self.connection, "secret-one", {
            "http_status": 429,
            "provider_code": "organization_rate_limit_exceeded",
            "provider_message": "Organization `org_12345` rate limit reached.",
            "response_headers": {"retry-after": "30"},
        }, "model-a")
        self.assertEqual(
            select_key(self.connection, "test", model="model-a"),
            "secret-three",
        )
        scope, cooldown = self.connection.execute(
            "SELECT quota_scope,cooldown_until FROM groq_shared_quota_state"
        ).fetchone()
        self.assertEqual(scope, "organization:org_12345:model-a")
        self.assertIsNotNone(cooldown)

    def test_model_capacity_is_reserved_before_other_key_selection(self):
        record_quota_observation(self.connection, {
            "x-ratelimit-remaining-tokens": "100",
            "x-ratelimit-remaining-requests": "4",
        }, "secret-one", "model-a")
        reservation, _ = reserve_model_capacity(
            self.connection, "secret-one", "model-a", 90
        )
        self.assertIsNotNone(reservation)
        self.assertEqual(
            select_key(
                self.connection, "parallel", model="model-a",
                estimated_tokens=20,
            ),
            "secret-two",
        )

    def test_expired_quota_reset_makes_old_remaining_count_stale(self):
        record_quota_observation(self.connection, {
            "x-ratelimit-remaining-tokens": "0",
            "x-ratelimit-reset-tokens": "1s",
        }, "secret-one", "model-a")
        old = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()
        self.connection.execute(
            "UPDATE groq_model_quota_state SET updated_at=?,cooldown_until=? "
            "WHERE key_id=? AND model=?",
            (old, old, key_id("secret-one"), "model-a"),
        )
        self.assertEqual(
            select_key(
                self.connection, "after_reset", model="model-a",
                estimated_tokens=100,
            ),
            "secret-one",
        )


if __name__ == "__main__":
    unittest.main()
