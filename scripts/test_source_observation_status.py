import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event
from unittest.mock import patch

from app import collector, db
from app.rugcheck_logger import report_values
from app.token_analysis import load_token_analysis


class SourceObservationStatusTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.path = Path(self.tempdir.name) / "source-status.db"
        initialized = db.connect(self.path)
        initialized.close()
        self.connection = sqlite3.connect(self.path)
        self.connection.row_factory = collector.sqlite3.Row
        self.now = datetime.now(timezone.utc)
        self.mint = "StatusMint"

    def tearDown(self):
        self.connection.close()
        self.tempdir.cleanup()

    @staticmethod
    def _pair(mint="StatusMint"):
        return {
            "chainId": "solana",
            "baseToken": {"address": mint},
            "quoteToken": {"address": "QuoteMint"},
            "dexId": "test-dex",
            "pairAddress": "StatusPool",
            "priceUsd": 1.25,
            "marketCap": 12000,
            "fdv": 20000,
            "liquidity": {"usd": 5000},
            "volume": {"h24": 1000},
            "txns": {"h24": {"buys": 8, "sells": 2}},
            "info": {},
        }

    def _candidate(self, mint=None):
        mint = mint or self.mint
        seen = (self.now - timedelta(minutes=5)).isoformat()
        self.connection.execute(
            "INSERT OR REPLACE INTO candidates "
            "(mint,first_seen_at,last_pool_seen_at) VALUES (?,?,?)",
            (mint, (self.now - timedelta(minutes=30)).isoformat(), seen),
        )
        self.connection.commit()

    def _snapshot_pass(self, result, mint=None):
        mint = mint or self.mint
        with patch("app.collector.dexscreener_lookup", return_value=result):
            return collector.snapshot_pass(
                Event(), [None], {"paused_until": 0}, {}, db_path=self.path
            )

    def _latest(self, mint=None):
        mint = mint or self.mint
        return self.connection.execute(
            "SELECT * FROM snapshots WHERE mint=? ORDER BY id DESC LIMIT 1",
            (mint,),
        ).fetchone()

    def _status(self, snapshot_id, provider="dexscreener", data_type="market_data"):
        return self.connection.execute(
            """SELECT status,provider_observed_at,records_collected,error,details_json
            FROM collection_status WHERE provider=? AND data_type=? AND snapshot_id=?""",
            (provider, data_type, snapshot_id),
        ).fetchone()

    def test_success_with_matching_data_persists_source_status_and_timestamp(self):
        self._candidate()
        result = self._snapshot_pass(([self._pair()], 200, None))
        row = self._latest()
        status = self._status(row["id"])
        self.assertEqual(result["snapshots_written"], 1)
        self.assertEqual(result["candidate_count"], 1)
        self.assertEqual(result["due_mints"], 1)
        self.assertEqual(result["scheduled_mints"], 1)
        self.assertEqual(result["provider_attempted_mints"], 1)
        self.assertEqual(result["provider_fetched_mints"], 1)
        self.assertEqual(result["provider_failed_mints"], 0)
        self.assertEqual(result["data_snapshots_persisted"], 1)
        self.assertEqual(result["pass_status"], "completed")
        self.assertEqual(row["found"], 1)
        self.assertEqual(row["market_source"], "dexscreener")
        self.assertEqual(status[0], "success_with_data")
        self.assertEqual(status[1], row["market_source_ts"])
        self.assertEqual(status[2], 1)
        coverage = json.loads(row["market_coverage_json"])
        self.assertEqual(coverage["source_attempt"]["outcome"], "success_with_data")

    def test_successful_empty_result_is_no_match_not_request_failure(self):
        self._candidate()
        self._snapshot_pass(([], 200, None))
        row = self._latest()
        status = self._status(row["id"])
        self.assertEqual(row["found"], 0)
        self.assertEqual(row["market_data_status"], "no_match")
        self.assertIsNone(row["market_source_ts"])
        self.assertEqual(status[0], "success_empty")
        self.assertIsNone(status[3])

    def test_successful_empty_refresh_preserves_prior_market_values(self):
        prior_ts = (self.now - timedelta(minutes=3)).isoformat()
        with patch("app.collector.utc_now", return_value=prior_ts):
            prior_id, _, _ = collector.write_snapshot(
                self.connection, self.mint, prior_ts, [self._pair()]
            )
        attempted = self.now.isoformat()
        collector._persist_mint_snapshot(
            self.connection, self.mint, attempted, [], {}, False, {},
            {
                "outcome": "success_empty",
                "attempted_at": attempted,
                "http_status": 200,
                "records": 0,
                "details": {"response_pair_count": 0},
            },
        )
        prior = self.connection.execute(
            "SELECT market_source_ts,market_cap_usd,fdv_usd,price_usd "
            "FROM snapshots WHERE id=?", (prior_id,),
        ).fetchone()
        self.assertEqual(tuple(prior), (prior_ts, 12000, 20000, 1.25))
        latest = self._latest()
        self.assertEqual(latest["market_data_status"], "no_match")
        self.assertIsNone(latest["market_source_ts"])

    def test_timeout_http_error_and_rate_limit_are_persisted_as_failures(self):
        cases = ((None, "request error", "timeout"),
                 (None, 503, "unavailable"),
                 (None, 429, "rate limited"))
        for index, response in enumerate(cases):
            with self.subTest(response=response):
                mint = f"FailureMint{index}"
                self._candidate(mint)
                result = self._snapshot_pass(response, mint)
                row = self._latest(mint)
                status = self._status(row["id"])
                self.assertEqual(row["found"], 0)
                self.assertEqual(row["market_data_status"], "failed")
                self.assertIsNone(row["market_source_ts"])
                self.assertEqual(status[0], "request_failure")
                self.assertIsNotNone(status[3])
                self.assertEqual(result["provider_attempted_mints"], 1)
                self.assertEqual(result["provider_fetched_mints"], 0)
                self.assertEqual(result["provider_failed_mints"], 1)
                self.assertEqual(result["snapshots_written"], 1)
                self.assertEqual(result["pass_status"], "completed_with_errors")

    def test_http_success_with_invalid_payload_is_not_empty_success(self):
        self._candidate()
        self._snapshot_pass((None, 200, "unexpected response shape"))
        row = self._latest()
        self.assertEqual(row["market_data_status"], "invalid_response")
        self.assertEqual(self._status(row["id"])[0], "invalid_response")

    def test_valid_sibling_and_malformed_pair_are_recorded_as_partial(self):
        self._candidate()
        self._snapshot_pass(([self._pair(), None], 200, None))
        row = self._latest()
        status = self._status(row["id"])
        details = json.loads(status[4])
        self.assertEqual(row["found"], 1)
        self.assertEqual(status[0], "partial_result")
        self.assertEqual(details["malformed_entry_count"], 1)

    def test_failed_refresh_keeps_prior_values_and_provenance(self):
        self._candidate()
        previous_ts = (self.now - timedelta(minutes=10)).isoformat()
        self.connection.execute(
            """INSERT INTO snapshots
            (mint,ts,found,market_source,market_source_ts,market_data_status,
             market_cap_usd,fdv_usd,price_usd,raw_json)
            VALUES (?,?,1,'dexscreener',?,'complete',12000,20000,1.25,'{"saved":true}')""",
            (self.mint, previous_ts, previous_ts),
        )
        self.connection.commit()
        self._snapshot_pass((None, 503, "offline api_key=secret-value"))
        rows = self.connection.execute(
            """SELECT found,market_source_ts,market_cap_usd,fdv_usd,price_usd,raw_json
            FROM snapshots WHERE mint=? ORDER BY id""",
            (self.mint,),
        ).fetchall()
        self.assertEqual(tuple(rows[0]), (1, previous_ts, 12000, 20000, 1.25, '{"saved":true}'))
        self.assertEqual(rows[1][0], 0)
        self.assertIsNone(rows[1][1])
        failed = self._status(self._latest()["id"])
        self.assertNotIn("secret-value", failed[3])
        prior = json.loads(failed[4])["previous_successful_observation"]
        self.assertEqual(prior["observed_at"], previous_ts)

    def test_unqueried_candidate_has_no_false_empty_or_failure_observation(self):
        old = (self.now - timedelta(days=1)).isoformat()
        self.connection.execute(
            "INSERT INTO candidates (mint,first_seen_at,last_pool_seen_at) VALUES (?,?,?)",
            (self.mint, old, old),
        )
        self.connection.commit()
        with patch("app.collector.dexscreener_lookup") as lookup:
            result = collector.snapshot_pass(
                Event(), [None], {"paused_until": 0}, {}, db_path=self.path
            )
        lookup.assert_not_called()
        self.assertEqual(result["due_mints"], 0)
        self.assertEqual(result["candidate_count"], 1)
        self.assertEqual(result["scheduled_mints"], 0)
        self.assertEqual(result["skipped_not_due"], 1)
        self.assertEqual(result["pass_reason"], "no_due_candidates")
        self.assertIsNone(self._latest())

    def test_rugcheck_invalid_success_payload_is_not_reported_as_observed(self):
        with self.assertRaises(ValueError):
            report_values({"unrecognized": True})
        self.assertEqual(report_values({"totalHolders": 0})["total_holders"], 0)
        snapshot_id, _, _ = collector.write_snapshot(
            self.connection, self.mint, self.now.isoformat(), [self._pair()]
        )
        self.connection.execute(
            """INSERT INTO security_observations
            (snapshot_id,mint,observed_at,http_status,report_json,report_parse_status)
            VALUES (?,?,?,200,?,'invalid_payload')""",
            (snapshot_id, self.mint, self.now.isoformat(),
             '{"unrecognized":true}'),
        )
        self.connection.commit()
        analysis = load_token_analysis(self.connection, self.mint, snapshot_id)
        self.assertEqual(
            analysis["coverage"]["security_observation_status"],
            "invalid_response",
        )

    def test_security_evidence_without_parse_history_is_unknown_not_revoked(self):
        snapshot_id, _, _ = collector.write_snapshot(
            self.connection, self.mint, self.now.isoformat(), [self._pair()]
        )
        self.connection.execute(
            """INSERT INTO security_observations
            (snapshot_id,mint,observed_at,http_status,report_json,
             mint_authority_active,freeze_authority_active)
            VALUES (?,?,?,200,?,0,0)""",
            (snapshot_id, self.mint, self.now.isoformat(),
             '{"mintAuthority":null,"freezeAuthority":null}'),
        )
        self.connection.commit()
        analysis = load_token_analysis(self.connection, self.mint, snapshot_id)
        self.assertEqual(
            analysis["coverage"]["security_observation_status"],
            "unknown",
        )
        self.assertIsNone(
            analysis["security_observation"]["mint_authority_active"]
        )
        self.assertIsNone(
            analysis["security_observation"]["freeze_authority_active"]
        )


if __name__ == "__main__":
    unittest.main()
