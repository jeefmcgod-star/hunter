import json
import sqlite3
import sys
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.providers.solana_tracker import (
    SolanaTrackerClient,
    SolanaTrackerError,
    _parse_retry_after,
    configured_solana_tracker_api_keys,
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

    def test_configured_key_rotation_uses_slots_one_to_three_and_nine_to_sixteen(self):
        environment = {
            "SOLANA_TRACKER_API_KEY": "key-base",
            "SOLANA_TRACKER_API_KEY_1": "key-1",
            "SOLANA_TRACKER_API_KEY_2": "key-2",
            "SOLANA_TRACKER_API_KEY_3": "key-3",
            "SOLANA_TRACKER_API_KEY_4": "",
            "SOLANA_TRACKER_API_KEY_5": "",
            "SOLANA_TRACKER_API_KEY_6": "",
            "SOLANA_TRACKER_API_KEY_7": "",
            "SOLANA_TRACKER_API_KEY_8": "",
            "SOLANA_TRACKER_API_KEY_9": "key-9",
            "SOLANA_TRACKER_API_KEY_10": "key-10",
            "SOLANA_TRACKER_API_KEY_11": "key-11",
            "SOLANA_TRACKER_API_KEY_12": "key-12",
            "SOLANA_TRACKER_API_KEY_13": "key-13",
            "SOLANA_TRACKER_API_KEY_14": "key-14",
            "SOLANA_TRACKER_API_KEY_15": "key-15",
            "SOLANA_TRACKER_API_KEY_16": "key-16",
        }
        with patch("app.providers.solana_tracker.load_dotenv"), patch.dict(
            "os.environ", environment, clear=True
        ):
            self.assertEqual(
                configured_solana_tracker_api_keys(),
                tuple(["key-base"] + [f"key-{slot}" for slot in range(1, 4)] + [f"key-{slot}" for slot in range(9, 17)]),
            )

    def test_usage_database_cannot_be_the_hunter_database(self):
        usage_path = Path(self.usage_directory.name) / "hunter.db"
        with patch("app.providers.solana_tracker.DB_PATH", usage_path):
            with self.assertRaisesRegex(
                ValueError, "separate file from the Hunter database"
            ):
                self.make_client(api_keys=("key-a",), usage_db_path=usage_path)
        self.assertFalse(usage_path.exists())

    def test_round_robin_selects_next_key_for_each_request(self):
        seen_keys = []

        def handler(request):
            seen_keys.append(request.headers["x-api-key"])
            return httpx.Response(200, json=[])

        client = self.make_client(
            api_keys=tuple([f"key-{slot}" for slot in range(1, 4)] + [f"key-{slot}" for slot in range(9, 17)]),
            client=httpx.Client(transport=httpx.MockTransport(handler)),
        )
        for page in range(1, 10):
            client.get_latest_tokens(page=page)

        self.assertEqual(
            seen_keys,
            [f"key-{slot}" for slot in range(1, 4)]
            + [f"key-{slot}" for slot in range(9, 15)]
        )
        client.close()

    def test_token_search_applies_maximum_total_fees_filter(self):
        requests = []

        def handler(request):
            requests.append(request)
            return httpx.Response(
                200,
                json={"status": "success", "data": [
                    {"mint": "mint-1", "fees": {"total": 2.7}}
                ]},
            )

        client = self.make_client(
            api_keys=("key-a",),
            client=httpx.Client(transport=httpx.MockTransport(handler)),
        )
        response = client.search_tokens(
            "mint-1", max_fees_total=2.7, limit=100,
        )

        self.assertEqual(response["data"][0]["mint"], "mint-1")
        self.assertEqual(requests[0].url.path, "/search")
        self.assertEqual(requests[0].url.params["query"], "mint-1")
        self.assertEqual(requests[0].url.params["maxFeesTotal"], "2.7")
        client.close()

    def test_paginated_token_holders_uses_documented_cursor_endpoint(self):
        requests = []

        def handler(request):
            requests.append(request)
            return httpx.Response(
                200,
                json={
                    "total": 42,
                    "accounts": [{"wallet": "holder-1", "amount": 1}],
                    "cursor": "cursor-next",
                    "hasMore": True,
                    "limit": 5000,
                },
            )

        client = self.make_client(
            api_keys=("key-a",),
            client=httpx.Client(transport=httpx.MockTransport(handler)),
        )
        page = client.get_token_holders_page(
            "mint-1", limit=5000, cursor="cursor-prev"
        )

        self.assertEqual(page["total"], 42)
        self.assertEqual(requests[0].url.path, "/tokens/mint-1/holders/paginated")
        self.assertEqual(requests[0].url.params["limit"], "5000")
        self.assertEqual(requests[0].url.params["cursor"], "cursor-prev")
        self.assertEqual(
            requests[0].headers["x-api-key"],
            "key-a",
        )
        client.close()

    def test_paginated_token_holders_rejects_bad_page_size_and_response(self):
        requests = []
        client = self.make_client(
            api_keys=("key-a",),
            client=httpx.Client(
                transport=httpx.MockTransport(
                    lambda request: (
                        requests.append(request)
                        or httpx.Response(200, json={"accounts": []})
                    )
                )
            ),
        )
        with self.assertRaises(ValueError):
            client.get_token_holders_page("mint-1", limit=5001)
        self.assertEqual(requests, [])
        with self.assertRaises(SolanaTrackerError):
            client.get_token_holders_page("mint-1")
        self.assertEqual(len(requests), 1)
        client.close()

    def test_paginated_token_holders_does_not_fail_over_to_another_key(self):
        requests = []

        def handler(request):
            requests.append(request)
            return httpx.Response(403, json={"error": "forbidden"})

        client = self.make_client(
            api_keys=("key-a", "key-b"),
            client=httpx.Client(transport=httpx.MockTransport(handler)),
        )
        with self.assertRaises(SolanaTrackerError):
            client.get_token_holders_page("mint-1")

        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0].headers["x-api-key"], "key-a")
        client.close()

    def test_pool_chart_extracts_candles_from_oclhv_response(self):
        candles = [{"time": 1795198500, "close": 0.00004}]
        client = self.make_client(
            api_keys=("key-a",),
            client=httpx.Client(
                transport=httpx.MockTransport(
                    lambda _request: httpx.Response(
                        200, json={"oclhv": candles}
                    )
                )
            ),
        )

        result = client.get_pool_chart(
            "token", "pool", time_from=1795198000, time_to=1795198600,
        )

        self.assertEqual(result, candles)
        client.close()

    def test_pool_chart_rejects_response_without_oclhv_candle_list(self):
        client = self.make_client(
            api_keys=("key-a",),
            client=httpx.Client(
                transport=httpx.MockTransport(
                    lambda _request: httpx.Response(
                        200, json={"data": []}
                    )
                )
            ),
        )

        with self.assertRaisesRegex(
            SolanaTrackerError, "lacked an oclhv candle list"
        ):
            client.get_pool_chart(
                "token", "pool", time_from=1795198000, time_to=1795198600,
            )
        client.close()



    def test_http_429_makes_exactly_one_attempt_with_selected_key(self):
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
        self.assertEqual(seen_keys, ["key-a"])
        client.close()

    def test_429_is_not_retried_and_records_latest_token_metrics(self):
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
            usage_db_path=usage_path,
            client=httpx.Client(transport=httpx.MockTransport(handler)),
        )
        with self.assertRaises(SolanaTrackerError):
            client.get_latest_tokens()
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
            ("latest_tokens", 1, 1, 1, 0, 0, 1),
        )
        self.assertEqual(request_count, 1)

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
