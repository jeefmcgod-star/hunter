import errno
import socket
import unittest
from unittest.mock import patch

import httpx

from app import rugcheck_logger


MINT = "So11111111111111111111111111111111111111112"


class FakeDNSClient:
    def __init__(self, resolver_errors):
        self.resolver_errors = list(resolver_errors)
        self.calls = 0

    def get(self, url, headers=None):
        self.calls += 1
        request = httpx.Request("GET", url)
        error = self.resolver_errors.pop(0)
        wrapped = httpx.ConnectError("name resolution failed", request=request)
        wrapped.__cause__ = error
        raise wrapped


class RugcheckDNSRetryTests(unittest.TestCase):
    def setUp(self):
        rugcheck_logger._reset_dns_backoff()

    def tearDown(self):
        rugcheck_logger._reset_dns_backoff()

    def test_temporary_dns_failure_retries_boundedly_then_records_unknown(self):
        resolver_error = socket.gaierror(
            getattr(socket, "EAI_AGAIN", -3), "temporary failure"
        )
        client = FakeDNSClient([resolver_error] * 3)
        with patch("app.rugcheck_logger.pace_request", return_value=1.0), \
             patch("app.rugcheck_logger.time.sleep") as sleep:
            result = rugcheck_logger.fetch_report(client, MINT, None)

        self.assertEqual(client.calls, rugcheck_logger.RUGCHECK_DNS_MAX_ATTEMPTS)
        self.assertEqual(sleep.call_count, rugcheck_logger.RUGCHECK_DNS_MAX_ATTEMPTS - 1)
        self.assertFalse(result[2])
        self.assertEqual(result[6], "not_received")
        self.assertEqual(result[7]["category"], "dns_resolution_failed")
        self.assertEqual(result[7]["details"]["hostname"], "api.rugcheck.xyz")
        self.assertEqual(result[7]["details"]["attempt"], 3)

        candidate = {
            "mint": MINT,
            "snapshot_id": 1,
            "ts": "2026-10-19T00:00:00+00:00",
            "liquidity_usd": 1,
            "mcap": 1,
        }
        row = rugcheck_logger.make_check_row(
            candidate, result[0], result[1], report=result[5],
            report_parse_status=result[6], error_info=result[7],
        )
        self.assertIsNone(row["mint_authority_active"])
        self.assertIsNone(row["freeze_authority_active"])
        self.assertEqual(row["error_category"], "dns_resolution_failed")

    def test_permanent_nxdomain_is_not_retried_and_uses_host_cooldown(self):
        client = FakeDNSClient([socket.gaierror(11001, "name not found")])
        with patch("app.rugcheck_logger.pace_request", return_value=1.0), \
             patch("app.rugcheck_logger.time.sleep") as sleep:
            first = rugcheck_logger.fetch_report(client, MINT, None)
            second = rugcheck_logger.fetch_report(client, MINT, None)

        self.assertEqual(client.calls, 1)
        self.assertEqual(sleep.call_count, 0)
        self.assertEqual(first[7]["category"], "dns_resolution_failed")
        self.assertEqual(second[7]["category"], "dns_unavailable")
        self.assertEqual(second[7]["details"]["attempt"], 0)
        self.assertGreater(second[7]["details"]["retry_after_seconds"], 0)

    def test_gaierror_classifier_distinguishes_temporary_from_nxdomain(self):
        temporary = socket.gaierror(
            getattr(socket, "EAI_AGAIN", -3), "temporary"
        )
        permanent = socket.gaierror(errno.EINVAL, "invalid")
        self.assertTrue(rugcheck_logger._dns_error_is_temporary(temporary))
        self.assertFalse(rugcheck_logger._dns_error_is_temporary(permanent))


if __name__ == "__main__":
    unittest.main()
