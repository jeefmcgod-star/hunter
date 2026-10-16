import json
import sqlite3
import sys
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.providers.solana_tracker import (
    SolanaTrackerClient,
    SolanaTrackerError,
    _parse_retry_after,
)


class SolanaTrackerProviderTests(unittest.TestCase):
    def setUp(self):
        self.usage_directory = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.usage_directory.cleanup()

    def make_client(self, **kwargs):
        kwargs.setdefault(
            "usage_db_path",
            Path(self.usage_directory.name) / "usage.db",
        )
        kwargs.setdefault("request_interval_seconds", 0)
        return SolanaTrackerClient(**kwargs)

    def test_round_robin_selects_next_key_for_each_request(self):
        seen_keys = []

        def handler(request):
            seen_keys.append(request.headers["x-api-key"])
            return httpx.Response(200, json=[])

        client = self.make_client(
            api_keys=("key-a", "key-b", "key-c"),
            client=httpx.Client(transport=httpx.MockTransport(handler)),
        )
        client.get_latest_tokens()
        client.get_latest_tokens(page=2)
        client.get_latest_tokens(page=3)
        client.get_latest_tokens(page=4)

        self.assertEqual(seen_keys, ["key-a", "key-b", "key-c", "key-a"])
        client.close()




    def test_http_429_retries_same_key_without_trying_another_key(self):
        seen_keys = []

        def handler(request):
            seen_keys.append(request.headers["x-api-key"])
            return httpx.Response(
                429,
                headers={"Retry-After": "0"},
                json={"error": "rate limited"},
            )

        client = self.make_client(
            api_keys=("key-a", "key-b", "key-c"),
            client=httpx.Client(transport=httpx.MockTransport(handler)),
        )
        with self.assertRaises(SolanaTrackerError) as context:
            client.get_latest_tokens()

        self.assertEqual(context.exception.http_status, 429)
        self.assertEqual(seen_keys, ["key-a"] * 4)
        client.close()

    def test_429_retry_recovers_and_records_latest_token_metrics(self):
        request_count = 0

        def handler(_request):
            nonlocal request_count
            request_count += 1
            if request_count == 1:
                return httpx.Response(
                    429,
                    headers={"Retry-After": "0"},
                    json={"error": "rate limited"},
                )
            return httpx.Response(200, json=[])

        usage_path = Path(self.usage_directory.name) / "usage.db"
        client = self.make_client(
            api_keys=("key-a",),
            max_retries=1,
            usage_db_path=usage_path,
            client=httpx.Client(transport=httpx.MockTransport(handler)),
        )
        self.assertEqual(client.get_latest_tokens(), [])
        client.close()

        connection = sqlite3.connect(usage_path)
        row = connection.execute(
            """SELECT endpoint,request_count,http_attempt_count,
                      http_429_count,retry_attempt_count,
                      recovered_after_429_count,failed_after_429_count
            FROM provider_endpoint_metrics"""
        ).fetchone()
        request_count = connection.execute(
            "SELECT request_count FROM monthly_usage"
        ).fetchone()[0]
        connection.close()
        self.assertEqual(
            row,
            ("latest_tokens", 1, 2, 1, 1, 1, 0),
        )
        self.assertEqual(request_count, 2)

    def test_separate_clients_share_the_provider_request_pace(self):
        usage_path = Path(self.usage_directory.name) / "usage.db"
        request_times = []

        def handler(_request):
            request_times.append(time.monotonic())
            return httpx.Response(200, json=[])

        first = self.make_client(
            api_keys=("key-a",),
            request_interval_seconds=0.05,
            usage_db_path=usage_path,
            client=httpx.Client(transport=httpx.MockTransport(handler)),
        )
        second = self.make_client(
            api_keys=("key-b",),
            request_interval_seconds=0.05,
            usage_db_path=usage_path,
            client=httpx.Client(transport=httpx.MockTransport(handler)),
        )

        first.get_latest_tokens()
        second.get_latest_tokens()

        first.close()
        second.close()
        self.assertEqual(len(request_times), 2)
        # Allow a small scheduler/timer tolerance under a loaded test runner;
        # the shared pacing gate still enforces the configured 50 ms interval.
        self.assertGreaterEqual(request_times[1] - request_times[0], 0.035)


    def test_final_429_carries_retry_after_for_worker_scheduling(self):
        client = self.make_client(
            api_keys=("key-a",),
            max_retries=0,
            client=httpx.Client(
                transport=httpx.MockTransport(
                    lambda _request: httpx.Response(
                        429,
                        headers={"Retry-After": "7"},
                        json={"error": "rate limited"},
                    )
                )
            ),
        )
        with self.assertRaises(SolanaTrackerError) as context:
            client.get_latest_tokens()
        self.assertEqual(context.exception.retry_after_seconds, 7)
        client.close()

    def test_retry_after_supports_http_dates(self):
        retry_at = "Thu, 15 Oct 2026 12:00:10 GMT"
        now = datetime(2026, 10, 15, 12, 0, tzinfo=timezone.utc)
        self.assertEqual(
            _parse_retry_after(retry_at, now=now),
            10,
        )

    def test_unexpected_json_shape_is_rejected(self):
        client = self.make_client(
            api_keys=("key-a",),
            client=httpx.Client(
                transport=httpx.MockTransport(
                    lambda request: httpx.Response(
                        200, content=json.dumps({"tokens": []}).encode()
                    )
                )
            ),
        )
        with self.assertRaises(SolanaTrackerError):
            client.get_latest_tokens()
        client.close()

    def test_invalid_page_is_rejected_before_request(self):
        client = self.make_client(api_keys=("key-a",))
        with self.assertRaises(ValueError):
            client.get_latest_tokens(page=11)
        client.close()

    def test_response_limit_is_enforced(self):
        client = self.make_client(
            api_keys=("key-a",),
            max_response_bytes=1024,
            client=httpx.Client(
                transport=httpx.MockTransport(
                    lambda request: httpx.Response(
                        200, content=b"x" * 1025
                    )
                )
            ),
        )
        with self.assertRaises(SolanaTrackerError):
            client.get_latest_tokens()
        client.close()

    def test_monthly_budget_persists_across_client_instances(self):
        calls = []
        transport = httpx.MockTransport(
            lambda request: (
                calls.append(request)
                or httpx.Response(200, json=[])
            )
        )
        options = {
            "api_keys": ("key-a", "key-b"),
            "monthly_request_budget": 1,
            "monthly_request_budget_per_key": 1,
            "usage_db_path": Path(self.usage_directory.name) / "budget.db",
        }
        first_client = SolanaTrackerClient(
            **options,
            client=httpx.Client(transport=transport),
        )
        first_client.get_latest_tokens()
        first_client.close()

        second_client = SolanaTrackerClient(
            **options,
            client=httpx.Client(transport=transport),
        )
        with self.assertRaisesRegex(
            SolanaTrackerError, "monthly request budget"
        ):
            second_client.get_latest_tokens()

        self.assertEqual(len(calls), 1)
        second_client.close()

    def test_exhausted_key_is_skipped_and_each_key_has_its_own_cap(self):
        seen_keys = []
        usage_path = Path(self.usage_directory.name) / "per-key.db"

        def handler(request):
            seen_keys.append(request.headers["x-api-key"])
            return httpx.Response(200, json=[])

        options = {
            "api_keys": ("key-a", "key-b"),
            "monthly_request_budget": None,
            "monthly_request_budget_per_key": 1,
            "usage_db_path": usage_path,
        }
        first = SolanaTrackerClient(
            **options,
            client=httpx.Client(transport=httpx.MockTransport(handler)),
        )
        first.get_latest_tokens()
        first.get_latest_tokens()
        with self.assertRaisesRegex(SolanaTrackerError, "all configured"):
            first.get_latest_tokens()
        first.close()

        connection = sqlite3.connect(usage_path)
        stored_keys = [
            row[0]
            for row in connection.execute(
                "SELECT key_fingerprint FROM monthly_key_usage"
            )
        ]
        connection.close()

        self.assertEqual(seen_keys, ["key-a", "key-b"])
        self.assertNotIn("key-a", stored_keys)
        self.assertNotIn("key-b", stored_keys)


if __name__ == "__main__":
    unittest.main()
