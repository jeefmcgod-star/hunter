"""Offline persistence tests for complete DexScreener batch responses."""

import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event
from unittest.mock import patch

import httpx

from app import collector, db
from app.sources import DEX_BATCH_URL, DexScreenerLookupResult, dexscreener_lookup
from scripts.report import heartbeat_report


MINT = "BatchTargetMint"


def _pair(address, base=MINT, quote="QuoteMint", liquidity=100):
    return {
        "chainId": "solana",
        "dexId": "raydium",
        "pairAddress": address,
        "baseToken": {"address": base, "name": "Target", "symbol": "TGT"},
        "quoteToken": {"address": quote, "name": "Quote", "symbol": "Q"},
        "priceUsd": 1.25,
        "marketCap": 12000,
        "fdv": 15000,
        "liquidity": {"usd": liquidity},
        "volume": {"h24": 1000},
        "txns": {"h24": {"buys": 7, "sells": 3}},
        "info": {"websites": [{"url": "https://example.invalid"}]},
    }


class DexScreenerBatchObservationTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.path = Path(self.tempdir.name) / "batch-observations.db"
        initialized = db.connect(self.path)
        initialized.close()
        self.connection = sqlite3.connect(self.path)
        self.connection.row_factory = collector.sqlite3.Row
        last_seen = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
        self.connection.execute(
            "INSERT INTO candidates (mint,first_seen_at,last_pool_seen_at) "
            "VALUES (?,?,?)",
            (MINT, last_seen, last_seen),
        )
        self.connection.commit()

    def tearDown(self):
        self.connection.close()
        self.tempdir.cleanup()

    def _run(self, result):
        with patch("app.collector.dexscreener_lookup", return_value=result):
            return collector.snapshot_pass(
                Event(), [None], {"paused_until": 0}, {}, db_path=self.path
            )

    def _batch_rows(self):
        return self.connection.execute(
            """SELECT id,endpoint,requested_mints_json,fetched_at,http_status,
                      outcome,response_json,error
               FROM dexscreener_batch_observations ORDER BY id"""
        ).fetchall()

    def _latest_snapshot(self):
        return self.connection.execute(
            "SELECT * FROM snapshots WHERE mint=? ORDER BY id DESC LIMIT 1",
            (MINT,),
        ).fetchone()

    def test_report_counts_dex_requests_not_repeated_heartbeat_metrics(self):
        now = datetime.now(timezone.utc)
        for minutes_ago in (2, 1):
            self.connection.execute(
                "INSERT INTO heartbeats "
                "(ts,dex_429_count,dex_error_count,dex_empty_batches,http_429_count) "
                "VALUES (?,?,?,?,?)",
                ((now - timedelta(minutes=minutes_ago)).isoformat(), 1, 4, 16, 2),
            )
        observations = [
            (200, "success_empty") for _ in range(5)
        ] + [(None, "request_failure"), (429, "request_failure")]
        for index, (status, outcome) in enumerate(observations):
            self.connection.execute(
                """INSERT INTO dexscreener_batch_observations
                (endpoint,requested_mints_json,fetched_at,http_status,outcome)
                VALUES (?,?,?,?,?)""",
                (
                    DEX_BATCH_URL.split("{}")[0], "[]",
                    (now - timedelta(seconds=index)).isoformat(), status, outcome,
                ),
            )

        report = heartbeat_report(self.connection, now)

        self.assertEqual(report["counters"], [1, 1, 5, 4])
        self.assertEqual(report["recent_counters"], [1, 4])

    def test_successful_empty_batch_is_not_written_to_error_log(self):
        first_seen = (
            datetime.now(timezone.utc) - timedelta(minutes=5)
        ).isoformat()
        for index in range(4):
            self.connection.execute(
                "INSERT INTO candidates (mint,first_seen_at,last_pool_seen_at) "
                "VALUES (?,?,?)",
                (f"BatchTargetMint{index}", first_seen, first_seen),
            )
        self.connection.commit()
        error_log = self.path.parent / "collector_errors.log"

        with patch.object(collector, "ERROR_LOG_PATH", error_log):
            self._run(DexScreenerLookupResult(
                [], 200, None, payload_available=True, decoded_payload=[]
            ))

        self.assertFalse(error_log.exists())
        self.assertEqual(self._batch_rows()[0][5], "success_empty")

    def test_failed_batch_persists_failure_status_for_every_requested_mint(self):
        first_seen = (
            datetime.now(timezone.utc) - timedelta(minutes=5)
        ).isoformat()
        mints = [MINT]
        for index in range(4):
            mint = f"BatchFailureMint{index}"
            mints.append(mint)
            self.connection.execute(
                "INSERT INTO candidates (mint,first_seen_at,last_pool_seen_at) "
                "VALUES (?,?,?)",
                (mint, first_seen, first_seen),
            )
        self.connection.commit()

        self._run(DexScreenerLookupResult(
            None, "request error", "ReadError: [WinError 10054] reset"
        ))

        batch = self._batch_rows()[0]
        self.assertEqual(set(json.loads(batch[2])), set(mints))
        rows = self.connection.execute(
            """SELECT mint,status FROM collection_status
            WHERE provider='dexscreener' AND data_type='market_data'"""
        ).fetchall()
        self.assertEqual(
            {row[0] for row in rows}, set(mints)
        )
        self.assertTrue(all(row[1] == "request_failure" for row in rows))

    def test_failed_old_mint_stops_tracking_at_one_hour(self):
        old_seen = (
            datetime.now(timezone.utc) - timedelta(hours=8)
        ).isoformat()
        failed_at = (
            datetime.now(timezone.utc) - timedelta(minutes=2)
        ).isoformat()
        self.connection.execute(
            "UPDATE candidates SET first_seen_at=?,last_pool_seen_at=? WHERE mint=?",
            (old_seen, old_seen, MINT),
        )
        cursor = self.connection.execute(
            "INSERT INTO snapshots (mint,ts,found) VALUES (?,?,0)",
            (MINT, failed_at),
        )
        self.connection.execute(
            """INSERT INTO collection_status
            (provider,data_type,snapshot_id,mint,status,updated_at)
            VALUES ('dexscreener','market_data',?,?,'request_failure',?)""",
            (cursor.lastrowid, MINT, failed_at),
        )
        self.connection.commit()

        pair = _pair("recovered-after-retry")
        result = self._run(DexScreenerLookupResult(
            [pair], 200, None, payload_available=True, decoded_payload=[pair]
        ))

        self.assertEqual(result["provider_attempted_mints"], 0)
        latest = self._latest_snapshot()
        self.assertEqual(latest["found"], 0)
        self.assertIsNone(latest["pair_address"])

    def test_complete_batch_payload_and_selected_snapshot_are_both_preserved(self):
        selected = _pair("selected", liquidity=900)
        non_selected = _pair("non-selected", liquidity=100)
        unrelated = _pair("unrelated", "OtherBase", "OtherQuote", 999999)
        malformed_mapping = {
            "chainId": "solana", "pairAddress": None,
            "unknown": {"nullable": None, "flag": False},
        }
        payload = [
            non_selected,
            unrelated,
            None,
            malformed_mapping,
            selected | {"opaque_future_field": {"items": [None, True, 7]}},
        ]

        self._run(DexScreenerLookupResult(
            payload, 200, None, payload_available=True,
            decoded_payload=payload,
        ))

        batch = self._batch_rows()[0]
        self.assertEqual(batch[1], DEX_BATCH_URL.split("{}")[0])
        self.assertEqual(json.loads(batch[2]), [MINT])
        self.assertTrue(batch[3])
        self.assertEqual((batch[4], batch[5]), (200, "partial_result"))
        self.assertEqual(json.loads(batch[6]), payload)
        self.assertIsNone(batch[7])

        snapshot = self._latest_snapshot()
        self.assertEqual((snapshot["found"], snapshot["pair_address"]), (1, "selected"))
        self.assertEqual(json.loads(snapshot["raw_json"]), payload[-1])
        status = self.connection.execute(
            """SELECT status,records_collected,details_json FROM collection_status
               WHERE provider='dexscreener' AND data_type='market_data'
                 AND snapshot_id=?""",
            (snapshot["id"],),
        ).fetchone()
        self.assertEqual(status[0:2], ("partial_result", 2))
        details = json.loads(status[2])
        self.assertEqual(details["response_pair_count"], len(payload))
        self.assertEqual(details["malformed_entry_count"], 2)
        self.assertEqual(details["batch_observation_id"], batch[0])

    def test_separate_attempts_are_append_only_and_retrievable(self):
        first = [_pair("first", liquidity=400), _pair("first-alt", liquidity=200)]
        second = [_pair("second", liquidity=800), {"future": [None, False]}]
        self._run(DexScreenerLookupResult(
            first, 200, None, payload_available=True, decoded_payload=first
        ))
        self.connection.execute(
            "UPDATE snapshots SET ts=? WHERE mint=?",
            ((datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat(), MINT),
        )
        self.connection.commit()
        self._run(DexScreenerLookupResult(
            second, 200, None, payload_available=True, decoded_payload=second
        ))

        rows = self._batch_rows()
        self.assertEqual(len(rows), 2)
        self.assertNotEqual(rows[0][0], rows[1][0])
        self.assertEqual([json.loads(row[6]) for row in rows], [first, second])
        snapshots = self.connection.execute(
            "SELECT pair_address,raw_json FROM snapshots WHERE mint=? AND found=1 ORDER BY id",
            (MINT,),
        ).fetchall()
        self.assertEqual([row[0] for row in snapshots], ["first", "second"])

    def test_empty_failed_and_invalid_attempts_keep_status_and_do_not_refresh_old_data(self):
        original = _pair("old-good", liquidity=600)
        self._run(DexScreenerLookupResult(
            [original], 200, None, payload_available=True,
            decoded_payload=[original],
        ))
        prior = self.connection.execute(
            "SELECT market_source_ts,market_cap_usd,fdv_usd,raw_json "
            "FROM snapshots WHERE mint=? AND found=1 ORDER BY id DESC LIMIT 1",
            (MINT,),
        ).fetchone()

        attempts = [
            (DexScreenerLookupResult(
                [], 200, None, payload_available=True, decoded_payload=[]
            ), "success_empty", "[]"),
            (DexScreenerLookupResult(
                None, 503, "api_key=private", payload_available=True,
                decoded_payload={"errors": [{"reason": "unavailable"}]},
            ), "request_failure", '{"errors":[{"reason":"unavailable"}]}'),
            (DexScreenerLookupResult(
                None, 200, "unexpected DexScreener response shape",
                payload_available=True,
                decoded_payload={"unknown_envelope": {"keep": None}},
            ), "invalid_response", '{"unknown_envelope":{"keep":null}}'),
        ]
        for result, expected_outcome, expected_payload in attempts:
            self.connection.execute(
                "UPDATE snapshots SET ts=? WHERE mint=?",
                ((datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat(), MINT),
            )
            self.connection.commit()
            self._run(result)
            batch = self._batch_rows()[-1]
            self.assertEqual(batch[5], expected_outcome)
            self.assertEqual(batch[6], expected_payload)
            if expected_outcome == "request_failure":
                self.assertNotIn("private", batch[7] or "")
            latest = self._latest_snapshot()
            self.assertEqual(latest["found"], 0)
            self.assertIsNone(latest["market_source_ts"])
            status = self.connection.execute(
                "SELECT status FROM collection_status WHERE snapshot_id=?",
                (latest["id"],),
            ).fetchone()[0]
            self.assertEqual(status, expected_outcome)

        after = self.connection.execute(
            "SELECT market_source_ts,market_cap_usd,fdv_usd,raw_json "
            "FROM snapshots WHERE id=(SELECT id FROM snapshots WHERE mint=? AND found=1 ORDER BY id DESC LIMIT 1)",
            (MINT,),
        ).fetchone()
        self.assertEqual(tuple(after), tuple(prior))

    def test_actual_lookup_retains_decoded_invalid_payload_without_changing_three_value_unpacking(self):
        payload = {"meta": {"retained": True}, "data": None}

        class Response:
            status_code = 200
            is_error = False
            text = "opaque"

            @staticmethod
            def json():
                return payload

        class Client:
            @staticmethod
            def get(_url):
                return Response()

        result = dexscreener_lookup(Client(), [MINT])
        pairs, status, error = result
        self.assertEqual((pairs, status), (None, 200))
        self.assertEqual(error, "unexpected DexScreener response shape")
        self.assertTrue(result.payload_available)
        self.assertEqual(result.decoded_payload, payload)

        error_payload = {"error": {"reason": "temporarily unavailable"}}

        class ErrorResponse:
            status_code = 503
            is_error = True
            text = "service unavailable"

            @staticmethod
            def json():
                return error_payload

        class ErrorClient:
            @staticmethod
            def get(_url):
                return ErrorResponse()

        failed = dexscreener_lookup(ErrorClient(), [MINT])
        failed_pairs, failed_status, failed_error = failed
        self.assertEqual((failed_pairs, failed_status), (None, 503))
        self.assertEqual(failed_error, "service unavailable")
        self.assertTrue(failed.payload_available)
        self.assertEqual(failed.decoded_payload, error_payload)

    def test_actual_lookup_retries_one_transient_dns_connection_error(self):
        class Response:
            status_code = 200
            is_error = False

            @staticmethod
            def json():
                return []

        class Client:
            calls = 0

            def get(self, _url, params=None):
                self.calls += 1
                if self.calls == 1:
                    raise httpx.ConnectError(
                        "[Errno 11001] getaddrinfo failed"
                    )
                return Response()

        client = Client()
        result = dexscreener_lookup(client, [MINT])

        self.assertEqual((result[0], result[1], result[2]), ([], 200, None))
        self.assertEqual(client.calls, 2)

    def test_actual_lookup_retries_one_remote_connection_reset(self):
        class Response:
            status_code = 200
            is_error = False

            @staticmethod
            def json():
                return []

        class Client:
            calls = 0

            def get(self, _url, params=None):
                self.calls += 1
                if self.calls == 1:
                    raise httpx.ReadError(
                        "[WinError 10054] connection reset by peer"
                    )
                return Response()

        client = Client()
        result = dexscreener_lookup(client, [MINT])

        self.assertEqual((result[0], result[1], result[2]), ([], 200, None))
        self.assertEqual(client.calls, 2)

    def test_final_remote_reset_error_keeps_transport_class(self):
        class Client:
            @staticmethod
            def get(_url, params=None):
                raise httpx.ReadError(
                    "[WinError 10054] connection reset by peer"
                )

        result = dexscreener_lookup(Client(), [MINT])

        self.assertIsNone(result[0])
        self.assertEqual(result[1], "request error")
        self.assertIn("ReadError", result[2])

    def test_schema_migration_is_idempotent_and_keeps_existing_records(self):
        legacy_path = Path(self.tempdir.name) / "legacy.db"
        legacy = sqlite3.connect(legacy_path)
        legacy.executescript("""
            CREATE TABLE candidates (
                mint TEXT PRIMARY KEY, first_seen_at TEXT, symbol TEXT,
                first_dex_id TEXT, first_mcap REAL, last_pool_seen_at TEXT
            );
            CREATE TABLE snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT, mint TEXT, ts TEXT,
                found INTEGER, dex_id TEXT, pair_address TEXT, mcap REAL,
                liquidity_usd REAL, price_usd REAL, buys_m5 INTEGER,
                sells_m5 INTEGER, buys_h24 INTEGER, sells_h24 INTEGER,
                has_social INTEGER, pair_created_at_ms INTEGER, raw_json TEXT
            );
            INSERT INTO candidates VALUES ('KeepMint','first','KEEP',NULL,12,'last');
            INSERT INTO snapshots (mint,ts,found,pair_address,raw_json)
            VALUES ('KeepMint','snapshot-ts',1,'KeepPool','{"keep":true}');
        """)
        legacy.commit()
        legacy.close()

        connection = db.connect(legacy_path)
        try:
            with db.coordinate_database_writes(
                connection,
                component="test_schema",
                operation="reinitialize_schema",
            ):
                db._initialize_connection_schema(connection)
            row = connection.execute(
                "SELECT mint,first_seen_at,last_pool_seen_at FROM candidates"
            ).fetchone()
            snapshot = connection.execute(
                "SELECT mint,ts,pair_address,raw_json FROM snapshots"
            ).fetchone()
            tables = {
                row[0] for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            self.assertEqual(tuple(row), ("KeepMint", "first", "last"))
            self.assertEqual(
                tuple(snapshot),
                ("KeepMint", "snapshot-ts", "KeepPool", '{"keep":true}'),
            )
            self.assertIn("dexscreener_batch_observations", tables)
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM dexscreener_batch_observations"
                ).fetchone()[0],
                0,
            )
        finally:
            connection.close()


if __name__ == "__main__":
    unittest.main()
