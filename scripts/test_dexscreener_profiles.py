import tempfile
import unittest
from pathlib import Path

from app import collector, db
from app.sources import DEX_PROFILE_URL, dexscreener_latest_profiles


SOLANA_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"


class _Response:
    status_code = 200
    is_error = False
    text = "[]"

    def __init__(self, payload, status=200):
        self.payload = payload
        self.status_code = status
        self.is_error = status >= 400

    def json(self):
        return self.payload


class _Client:
    def __init__(self, response):
        self.response = response
        self.urls = []

    def get(self, url):
        self.urls.append(url)
        return self.response


class _DiscoveryWorker:
    def __init__(self, result):
        self.result = result

    def discover_if_due(self):
        return self.result


class DexScreenerProfileTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.path = Path(self.tempdir.name) / "profiles.db"
        self.connection = db.connect(self.path)

    def tearDown(self):
        self.connection.close()
        self.tempdir.cleanup()

    def test_profile_fetch_uses_dexscreener_latest_feed(self):
        payload = [{"chainId": "solana", "tokenAddress": SOLANA_MINT}]
        client = _Client(_Response(payload))
        fetched, status, error = dexscreener_latest_profiles(client)

        self.assertEqual(client.urls, [DEX_PROFILE_URL])
        self.assertEqual(fetched, payload)
        self.assertEqual(status, 200)
        self.assertIsNone(error)

    def test_run_cycle_records_solana_tracker_discovery_metrics(self):
        worker = _DiscoveryWorker(
            {
                "status": "partial",
                "requests": 1,
                "records_returned": 1,
                "candidates_added": 1,
                "candidates_seen": 0,
                "malformed_records": 2,
                "error": None,
            }
        )
        result = collector.run_cycle(
            self.connection,
            object(),
            solana_tracker_worker=worker,
        )

        self.assertEqual(result[:5], (1, 1, 0, 1, "partial"))
        heartbeat = self.connection.execute(
            """SELECT dex_profile_returned,dex_profile_new,dex_profile_overlap,
                      dex_profile_status,dex_profile_requests
            FROM heartbeats"""
        ).fetchone()
        self.assertEqual(heartbeat, (1, 1, 0, "partial", 1))

    def test_run_cycle_records_solana_tracker_rate_limit_in_heartbeat(self):
        worker = _DiscoveryWorker(
            {
                "status": "failed",
                "requests": 1,
                "records_returned": 0,
                "candidates_added": 0,
                "candidates_seen": 0,
                "malformed_records": 0,
                "error": "Solana Tracker request failed (HTTP 429).",
            }
        )
        result = collector.run_cycle(
            self.connection,
            object(),
            solana_tracker_worker=worker,
        )

        self.assertEqual(result[1:], (0, 0, 1, "failed", worker.result["error"], 1))
        self.assertEqual(
            self.connection.execute(
                "SELECT dex_profile_429_count,http_429_count FROM heartbeats"
            ).fetchone(),
            (1, 1),
        )

    def test_run_cycle_without_tracker_worker_does_not_call_dex_profile_feed(self):
        result = collector.run_cycle(self.connection, object())

        self.assertEqual(result, (0, 0, 0, 0, "disabled", None, 0))
